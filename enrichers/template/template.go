// sanzu:begin doc
// Package template is a copy-me enricher: `sanzu-enrich new <name>` writes this
// file and its test into enrichers/<name>/. It looks one object up in a JSON API:
//
//	GET <url>/objects?<key field>=<value>  ->  {"results":[{...}]}
//
// sanzu:end doc
package template

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/metajar/sanzu/enrichers/sdk"
)

// Name names the flag in enrich_missing, the metrics, the YAML file and the env
// variables.
const Name = "template"

// Config is read from connect/enrichers/<name>.yaml. A sdk.Secret comes only
// from the environment (SANZU_ENRICH_<NAME>_TOKEN).
type Config struct {
	URL   string     `sanzu:"url,required"`
	Token sdk.Secret `sanzu:"token"`
}

// sanzu:begin key

// Key is what one lookup is keyed by.
type Key struct {
	ExporterAddress sdk.IP `sanzu:"exporter_address"`
}

// bindingKey maps each Key field to the row column it is read from.
var bindingKey = map[string]string{"exporter_address": "exporter_address"}

// sanzu:end key

// sanzu:begin out

// Out is what the enricher writes: one column per field, named <prefix><field>.
type Out struct {
	Team string `sanzu:"team"`
}

// apiObject is one object as the API returns it.
type apiObject struct {
	Team string `json:"team"`
}

// toOut is the only conversion from the API, so that Lookup and any List you add
// cannot disagree.
func toOut(o apiObject) Out {
	return Out{
		Team: o.Team,
	}
}

// sanzu:end out

func init() {
	sdk.Register(sdk.Def[Config, Key, Out]{
		Name:     Name,
		Doc:      "Attributes from a JSON API",
		Bindings: []sdk.Binding{{Prefix: Name + "_", Key: bindingKey}},
		New:      newSource,
	})
}

type source struct {
	base   string
	token  sdk.Secret
	client *http.Client
}

// newSource must not call the API: an error here disables the enricher until
// Connect restarts.
func newSource(c Config) (any, error) {
	u, err := url.Parse(c.URL)
	if err != nil || u.Host == "" {
		return nil, errors.New("url must be an http(s) URL")
	}
	return &source{base: strings.TrimRight(c.URL, "/"), token: c.Token, client: &http.Client{}}, nil
}

// Lookup returns sdk.ErrNotFound only when the API says there is no such object,
// sdk.ErrAmbiguous when several match, and any other error when it cannot tell.
// The SDK caches, rate-limits and retries; do none of that here.
//
// If the API can enumerate everything, also add
//
//	func (s *source) List(ctx context.Context, emit func(Key, Out)) error
//
// which makes the enricher "listed": no call per key at all. Return an error if
// any page fails.
func (s *source) Lookup(ctx context.Context, k Key) (Out, error) {
	query := url.Values{}
	for field, value := range sdk.KeyStrings(k) {
		query.Set(field, value)
	}
	var body struct {
		Results []apiObject `json:"results"`
	}
	if err := s.get(ctx, "/objects?"+query.Encode(), &body); err != nil {
		return Out{}, err
	}
	switch {
	case body.Results == nil:
		return Out{}, errors.New("the response has no results list")
	case len(body.Results) == 0:
		return Out{}, sdk.ErrNotFound
	case len(body.Results) > 1:
		return Out{}, sdk.ErrAmbiguous
	}
	return toOut(body.Results[0]), nil
}

func (s *source) get(ctx context.Context, path string, into any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.base+path, nil)
	if err != nil {
		return err
	}
	if s.token != "" {
		req.Header.Set("Authorization", "Token "+s.token.Reveal())
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	// A 404 here is a wrong URL, not a missing object: never ErrNotFound.
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("API answered %s", resp.Status)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(into)
}
