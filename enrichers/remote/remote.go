// Package remote is the built-in "remote" enricher type: any small HTTP service,
// in any language, behind the same in-process cache, flags and metrics as a
// compiled-in enricher. It is declared entirely in YAML:
//
//	exporter_team:
//	  type: remote
//	  enabled: true
//	  url: http://team-lookup:8080       # POST <url>/lookup, GET <url>/list
//	  keys:                              # key field -> row column
//	    device: exporter_address         # type inferred from the column, or:
//	    # port: {column: in_if_name, type: string, norm: ifname}
//	  outputs:                           # field -> string|highcard|uint64|int64|float64|bool|[]string
//	    team: string
//	  list: true                         # the service serves /list (a listed enricher)
//	  # prefix: exporter_team_           # column prefix (default "<name>_")
//	  # bindings:                        # instead of prefix, for several lookups per flow
//	  #   - {prefix: src_team_, keys: {device: src_addr}}
//	  #   - {prefix: dst_team_, keys: {device: dst_addr}}
//
// Settings (ttl, sync_interval, ...) are given as for any enricher. A token, if
// the service wants one, comes only from SANZU_ENRICH_<NAME>_TOKEN and is sent
// as "Authorization: Bearer".
//
// Protocol:
//
//	POST <url>/lookup {"keys":[{"device":"192.0.2.1"}, ...]}
//	  -> {"results":[{"found":true,"values":{"team":"core"}}, {"found":false},
//	                 {"error":"..."}]}          one per key, same order
//	  The error text "ambiguous" means the key matched several objects.
//	GET <url>/list -> one JSON object per line: {"key":{...},"values":{...}}
//	  A line {"error":"..."} fails the list. A list that cannot be completed must
//	  end that way or by dropping the connection, never by ending cleanly.
//
// Serve (server.go) turns a Go source into such a service.
package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/metajar/sanzu/enrichers/sdk"
	"gopkg.in/yaml.v3"
)

func init() { sdk.RegisterType("remote", define) }

// AmbiguousError is the protocol's error text for sdk.ErrAmbiguous.
const AmbiguousError = "ambiguous"

type lookupRequest struct {
	Keys []map[string]any `json:"keys"`
}

type lookupResult struct {
	Found  *bool          `json:"found,omitempty"`
	Values map[string]any `json:"values,omitempty"`
	Error  string         `json:"error,omitempty"`
}

type lookupResponse struct {
	Results []lookupResult `json:"results"`
}

type listLine struct {
	Key    map[string]any `json:"key,omitempty"`
	Values map[string]any `json:"values,omitempty"`
	Error  string         `json:"error,omitempty"`
}

type spec struct {
	URL      string    `yaml:"url"`
	Doc      string    `yaml:"doc"`
	Keys     yaml.Node `yaml:"keys"`
	Outputs  yaml.Node `yaml:"outputs"`
	List     string    `yaml:"list"`
	Prefix   string    `yaml:"prefix"`
	Bindings []struct {
		Prefix string            `yaml:"prefix"`
		Keys   map[string]string `yaml:"keys"`
	} `yaml:"bindings"`
}

type keySpec struct {
	Column string `yaml:"column"`
	Type   string `yaml:"type"`
	Norm   string `yaml:"norm"`
}

// inferType picks a key type from the name of the row column.
func inferType(column string) string {
	switch {
	case strings.HasSuffix(column, "_address"), strings.HasSuffix(column, "_addr"):
		return "ip"
	case strings.HasSuffix(column, "if_index"), strings.HasSuffix(column, "_port"), strings.HasSuffix(column, "_as"), column == "proto":
		return "uint64"
	}
	return "string"
}

// strict decodes a node rejecting unknown fields.
func strict(n *yaml.Node, into any) error {
	data, err := yaml.Marshal(n)
	if err != nil {
		return err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	return dec.Decode(into)
}

// entries walks a mapping node in order.
func entries(n *yaml.Node, what string, f func(name string, v *yaml.Node) error) error {
	if n.Kind != yaml.MappingNode || len(n.Content) == 0 {
		return fmt.Errorf("%s must be a non-empty mapping", what)
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if err := f(n.Content[i].Value, n.Content[i+1]); err != nil {
			return fmt.Errorf("%s %s: %w", what, n.Content[i].Value, err)
		}
	}
	return nil
}

func define(name string, node *yaml.Node) (sdk.DynamicDef, error) {
	var d sdk.DynamicDef
	var s spec
	for i := 0; i < len(node.Content); i += 2 {
		if node.Content[i].Value == "token" {
			return d, fmt.Errorf("the token is a secret: set SANZU_ENRICH_%s_TOKEN, never YAML", strings.ToUpper(name))
		}
	}
	if err := strict(node, &s); err != nil {
		return d, err
	}
	columns := map[string]string{}
	err := entries(&s.Keys, "keys", func(field string, v *yaml.Node) error {
		var k keySpec
		if v.Kind == yaml.ScalarNode {
			k.Column = v.Value
		} else if err := strict(v, &k); err != nil {
			return err
		}
		if k.Type == "" {
			k.Type = inferType(k.Column)
		}
		dk := sdk.DynamicKey{Name: field, Type: k.Type}
		if k.Norm != "" {
			dk.Norm = strings.Split(k.Norm, ",")
		}
		columns[field] = k.Column
		d.Keys = append(d.Keys, dk)
		return nil
	})
	if err != nil {
		return d, err
	}
	err = entries(&s.Outputs, "outputs", func(field string, v *yaml.Node) error {
		if v.Kind != yaml.ScalarNode {
			return errors.New("must be a type name")
		}
		d.Outputs = append(d.Outputs, sdk.DynamicOutput{Name: field, Type: v.Value})
		return nil
	})
	if err != nil {
		return d, err
	}
	switch {
	case len(s.Bindings) > 0 && s.Prefix != "":
		return d, errors.New("give prefix or bindings, not both")
	case len(s.Bindings) > 0:
		for _, b := range s.Bindings {
			d.Bindings = append(d.Bindings, sdk.Binding{Prefix: b.Prefix, Key: b.Keys})
		}
	default:
		if s.Prefix == "" {
			s.Prefix = name + "_"
		}
		d.Bindings = []sdk.Binding{{Prefix: s.Prefix, Key: columns}}
	}
	listed := false
	switch s.List {
	case "", "false":
	case "true":
		listed = true
	default:
		return d, errors.New("list must be true or false")
	}

	d.Doc = s.Doc
	if d.Doc == "" {
		d.Doc = "remote enricher " + name
	}
	d.Secrets = []string{"token"}
	keys, outputs, base := d.Keys, d.Outputs, strings.TrimRight(s.URL, "/")
	d.Fingerprint = fmt.Sprint(base, keys, listed)
	d.New = func(secret func(string) sdk.Secret) (sdk.DynamicSource, error) {
		u, err := url.Parse(base)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return sdk.DynamicSource{}, errors.New("url must be an http(s) URL")
		}
		c := &client{base: base, token: secret("token"), keys: keys, outputs: outputs, http: &http.Client{}}
		src := sdk.DynamicSource{Lookup: c.lookup}
		if listed {
			src.List = c.list
		}
		return src, nil
	}
	return d, nil
}

type client struct {
	base    string
	token   sdk.Secret
	keys    []sdk.DynamicKey
	outputs []sdk.DynamicOutput
	http    *http.Client
}

func (c *client) do(ctx context.Context, method, path string, body []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token.Reveal())
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("%s %s: %s", method, path, resp.Status)
	}
	return resp, nil
}

// values orders a result by the declared outputs. An undeclared name is an
// error: a misspelt field must not read as an empty value for ever.
func (c *client) values(m map[string]any) ([]any, error) {
	if m == nil {
		return nil, errors.New("no values")
	}
	out := make([]any, len(c.outputs))
	n := 0
	for i, o := range c.outputs {
		if v, ok := m[o.Name]; ok {
			out[i] = v
			n++
		}
	}
	if n != len(m) {
		return nil, fmt.Errorf("values has fields that are not declared outputs")
	}
	return out, nil
}

func (c *client) lookup(ctx context.Context, key []any) ([]any, error) {
	m := make(map[string]any, len(key))
	for i, k := range c.keys {
		if ip, ok := key[i].(sdk.IP); ok {
			m[k.Name] = ip.String()
		} else {
			m[k.Name] = key[i]
		}
	}
	body, err := json.Marshal(lookupRequest{Keys: []map[string]any{m}})
	if err != nil {
		return nil, err
	}
	resp, err := c.do(ctx, http.MethodPost, "/lookup", body)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	dec := json.NewDecoder(io.LimitReader(resp.Body, 1<<20))
	dec.UseNumber()
	var r lookupResponse
	if err := dec.Decode(&r); err != nil {
		return nil, fmt.Errorf("lookup response: %w", err)
	}
	if len(r.Results) != 1 {
		return nil, fmt.Errorf("lookup response has %d results for 1 key", len(r.Results))
	}
	switch res := r.Results[0]; {
	case res.Error == AmbiguousError:
		return nil, sdk.ErrAmbiguous
	case res.Error != "":
		return nil, fmt.Errorf("service error: %.200s", res.Error)
	case res.Found == nil:
		// Neither found nor an error: never read as "not found".
		return nil, errors.New("lookup result lacks \"found\"")
	case !*res.Found:
		return nil, sdk.ErrNotFound
	default:
		return c.values(res.Values)
	}
}

func (c *client) list(ctx context.Context, emit func(key, values []any)) error {
	resp, err := c.do(ctx, http.MethodGet, "/list", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	dec := json.NewDecoder(resp.Body)
	dec.UseNumber()
	dec.DisallowUnknownFields()
	for n := 1; ; n++ {
		var l listLine
		if err := dec.Decode(&l); err != nil {
			if err == io.EOF { // not ErrUnexpectedEOF: that is a cut list
				return nil
			}
			return fmt.Errorf("list entry %d: %w", n, err)
		}
		if l.Error != "" {
			return fmt.Errorf("service error: %.200s", l.Error)
		}
		key := make([]any, len(c.keys))
		for i, k := range c.keys {
			v, ok := l.Key[k.Name]
			if !ok {
				return fmt.Errorf("list entry %d: key field %q missing", n, k.Name)
			}
			if err := checkKey(k.Type, v); err != nil {
				return fmt.Errorf("list entry %d: key field %q: %w", n, k.Name, err)
			}
			key[i] = v
		}
		vals, err := c.values(l.Values)
		if err != nil {
			return fmt.Errorf("list entry %d: %w", n, err)
		}
		for i, v := range vals {
			if err := checkValue(c.outputs[i].Type, v); err != nil {
				return fmt.Errorf("list entry %d: output %q: %w", n, c.outputs[i].Name, err)
			}
		}
		emit(key, vals)
	}
}

// checkKey and checkValue reject a badly typed list entry here, where it can
// fail the whole list: a skipped entry would read as "not found".
func checkKey(typ string, v any) error {
	switch typ {
	case "ip":
		if s, ok := v.(string); ok {
			_, err := sdk.ParseIP(s)
			return err
		}
	case "string":
		if _, ok := v.(string); ok {
			return nil
		}
	case "uint64":
		if n, ok := v.(json.Number); ok && isUint(n) {
			return nil
		}
	}
	return fmt.Errorf("not a %s", typ)
}

func isUint(n json.Number) bool {
	_, err := strconv.ParseUint(string(n), 10, 64)
	return err == nil
}

func checkValue(typ string, v any) error {
	if v == nil {
		return nil
	}
	ok := false
	switch x := v.(type) {
	case string:
		ok = typ == "string" || typ == "highcard"
	case bool:
		ok = typ == "bool"
	case json.Number:
		switch typ {
		case "uint64":
			ok = isUint(x)
		case "int64":
			_, err := strconv.ParseInt(string(x), 10, 64)
			ok = err == nil
		case "float64":
			_, err := x.Float64()
			ok = err == nil
		}
	case []any:
		ok = typ == "[]string"
		for _, e := range x {
			if _, s := e.(string); !s {
				ok = false
			}
		}
	}
	if !ok {
		return fmt.Errorf("not a %s", typ)
	}
	return nil
}
