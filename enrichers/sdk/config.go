package sdk

// Loading of connect/enrichers/*.yaml. Two classes of fault, per api.go:
// configuration errors (returned: malformed YAML, unknown keys or enrichers, a
// secret written in YAML) and everything else (recorded as a problem that
// degrades only that enricher).

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

type entryConfig struct {
	def      *definition
	file     string
	enabled  bool
	settings Settings
	cfg      reflect.Value // pointer to the Config
	bindings []Binding
	problems []string
	secrets  []string // secret values, redacted from logs
}

// secretEnv is the environment variable of a Secret field.
func secretEnv(enricher, field string) string {
	return "SANZU_ENRICH_" + strings.ToUpper(enricher) + "_" + strings.ToUpper(field)
}

var envRe = regexp.MustCompile(`\$(\$?)\{([A-Za-z_][A-Za-z0-9_.]*)(?::([^}]*))?\}`)

// expandEnv applies Connect's ${VAR} / ${VAR:default}; $${VAR} is a literal.
func expandEnv(s string, env func(string) string) string {
	return envRe.ReplaceAllStringFunc(s, func(m string) string {
		g := envRe.FindStringSubmatch(m)
		if g[1] == "$" {
			return m[1:]
		}
		if v := env(g[2]); v != "" {
			return v
		}
		return g[3]
	})
}

// expandNode expands every scalar value (never a mapping key). Expansion happens
// after parsing, so an environment value can never change the document shape.
func expandNode(n *yaml.Node, env func(string) string, seen map[*yaml.Node]bool) {
	if n == nil || seen[n] {
		return
	}
	seen[n] = true
	switch n.Kind {
	case yaml.ScalarNode:
		if strings.Contains(n.Value, "${") {
			n.Value, n.Tag = expandEnv(n.Value, env), "!!str"
		}
	case yaml.MappingNode:
		for i := 1; i < len(n.Content); i += 2 {
			expandNode(n.Content[i], env, seen)
		}
	case yaml.AliasNode:
		expandNode(n.Alias, env, seen)
	default:
		for _, c := range n.Content {
			expandNode(c, env, seen)
		}
	}
}

func deref(n *yaml.Node) *yaml.Node {
	for n != nil && n.Kind == yaml.AliasNode {
		n = n.Alias
	}
	return n
}

func isNull(n *yaml.Node) bool { return n.Kind == yaml.ScalarNode && n.Tag == "!!null" }

type pair struct {
	key string
	val *yaml.Node
}

// pairs lists a mapping's entries in order, rejecting duplicate keys. A null
// node is an empty mapping.
func pairs(n *yaml.Node, what string) ([]pair, error) {
	n = deref(n)
	if isNull(n) {
		return nil, nil
	}
	if n.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("line %d: %s must be a mapping", n.Line, what)
	}
	var out []pair
	seen := map[string]bool{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		k := deref(n.Content[i])
		if k.Kind != yaml.ScalarNode || seen[k.Value] {
			return nil, fmt.Errorf("line %d: duplicate or non-text key in %s", k.Line, what)
		}
		seen[k.Value] = true
		out = append(out, pair{k.Value, deref(n.Content[i+1])})
	}
	return out, nil
}

func parseFile(path string) (*yaml.Node, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil
		}
		return nil, err
	}
	var more yaml.Node
	if err := dec.Decode(&more); !errors.Is(err, io.EOF) {
		return nil, errors.New("more than one YAML document")
	}
	if len(doc.Content) == 0 {
		return nil, nil
	}
	return doc.Content[0], nil
}

// loadConfig reads <dir>/*.yaml. A missing directory configures nothing.
const snapshotDirEnv = "SANZU_ENRICH_SNAPSHOT_DIR"

func loadConfig(dir string, env func(string) string) (map[string]*entryConfig, error) {
	if env == nil {
		env = os.Getenv
	}
	out := map[string]*entryConfig{}
	files, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(dir); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	slices.Sort(files)
	for _, file := range files {
		root, err := parseFile(file)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		if root == nil {
			continue
		}
		top, err := pairs(root, "the document")
		if err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		for _, p := range top {
			if prev, dup := out[p.key]; dup {
				return nil, fmt.Errorf("%s: %q is already configured in %s", file, p.key, prev.file)
			}
			e, err := loadEntry(p.key, p.val, env)
			if err != nil {
				return nil, fmt.Errorf("%s: %s: %w", file, p.key, err)
			}
			e.file = file
			out[p.key] = e
		}
	}
	return out, checkColumnOwners(out)
}

// checkColumnOwners rejects a YAML-declared column that another enricher writes.
func checkColumnOwners(entries map[string]*entryConfig) error {
	owner := map[string]string{}
	for _, c := range allColumns() {
		owner[c.Name] = c.Enricher
	}
	names := make([]string, 0, len(entries))
	for n := range entries {
		names = append(names, n)
	}
	slices.Sort(names)
	for _, n := range names {
		e := entries[n]
		if e.def.typ == "" {
			continue
		}
		for _, c := range e.def.columns(e.bindings) {
			if o, ok := owner[c.Name]; ok {
				return fmt.Errorf("%s: column %s is already written by %q", e.file, c.Name, o)
			}
			owner[c.Name] = n
		}
	}
	return nil
}

func loadEntry(name string, node *yaml.Node, env func(string) string) (*entryConfig, error) {
	fields, err := pairs(node, name)
	if err != nil {
		return nil, err
	}
	expandNode(node, env, map[*yaml.Node]bool{})

	e := &entryConfig{}
	typ := ""
	var settings []pair
	var configNode, enabledNode *yaml.Node
	rest := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map", Line: node.Line}
	for _, p := range fields {
		switch _, isSetting := settingKeys[p.key]; {
		case p.key == "type":
			if p.val.Kind != yaml.ScalarNode {
				return nil, errors.New("type must be text")
			}
			typ = p.val.Value
		case p.key == "enabled":
			enabledNode = p.val
		case isSetting:
			settings = append(settings, p)
		case p.key == "config":
			configNode = p.val
		default:
			rest.Content = append(rest.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: p.key}, p.val)
		}
	}

	var secrets map[string]Secret
	registeredDef := lookupDef(name)
	switch {
	case typ == "":
		if registeredDef == nil {
			return nil, fmt.Errorf("unknown enricher (registered: %s)", strings.Join(registered(), ", "))
		}
		if len(rest.Content) > 0 {
			return nil, fmt.Errorf("unknown key %q", rest.Content[0].Value)
		}
		e.def = registeredDef
	default:
		if registeredDef != nil {
			return nil, fmt.Errorf("type %q given for a compiled-in enricher", typ)
		}
		regMu.RLock()
		factory := typeRegistry[typ]
		regMu.RUnlock()
		if factory == nil {
			return nil, fmt.Errorf("unknown enricher type %q", typ)
		}
		if configNode != nil {
			return nil, fmt.Errorf("unknown key \"config\" for type %q", typ)
		}
		dd, err := factory(name, rest)
		if err != nil {
			return nil, err
		}
		secrets = map[string]Secret{}
		for _, s := range dd.Secrets {
			secrets[s] = Secret(env(secretEnv(name, s)))
			if v := secrets[s].Reveal(); v != "" {
				e.secrets = append(e.secrets, v)
			}
		}
		if e.def, err = dynamicDefinition(name, typ, dd, secrets); err != nil {
			return nil, err
		}
	}
	def := e.def

	if enabledNode != nil && !isNull(enabledNode) {
		on, err := parseBool(enabledNode.Value)
		if enabledNode.Kind != yaml.ScalarNode || (err != nil && enabledNode.Value != "") {
			// Unreadable intent: run degraded so that the rows say so.
			e.problems = append(e.problems, "enabled: not a boolean")
			on = true
		}
		e.enabled = on
	}

	e.cfg = def.newConfig()
	if typ == "" {
		if err := e.loadFields(name, configNode, env); err != nil {
			return nil, err
		}
	}

	e.settings = mergeSettings(DefaultSettings, def.defaults)
	// The deployment's snapshot directory; a non-empty snapshot_dir overrides it.
	snapshots := env(snapshotDirEnv)
	if snapshots != "" {
		e.settings.SnapshotDir = snapshots
	}
	for _, p := range settings {
		if p.val.Kind != yaml.ScalarNode {
			e.problems = append(e.problems, p.key+": must be a single value")
			continue
		}
		if isNull(p.val) || p.val.Value == "" {
			continue
		}
		if err := setSetting(&e.settings, p.key, p.val.Value); err != nil {
			e.problems = append(e.problems, err.Error())
		}
	}
	if err := e.settings.validate(); err != nil {
		e.problems = append(e.problems, err.Error())
		e.settings = DefaultSettings
		e.settings.SnapshotDir = snapshots
	}

	e.bindings, err = safeCall(func() ([]Binding, error) {
		bs := def.bindings(e.cfg)
		if err := def.checkBindings(bs); err != nil {
			return nil, err
		}
		if !slices.Equal(prefixes(bs), prefixes(def.zero)) {
			return nil, errors.New("Bind changed the column prefixes with the config")
		}
		return bs, nil
	})
	if err != nil {
		e.problems = append(e.problems, "bindings: "+err.Error())
		e.bindings = def.zero
	}
	return e, nil
}

func prefixes(bs []Binding) []string {
	out := make([]string, len(bs))
	for i, b := range bs {
		out[i] = b.Prefix
	}
	slices.Sort(out)
	return out
}

// loadFields fills the Config from the config: mapping and from the secret
// environment variables.
func (e *entryConfig) loadFields(name string, node *yaml.Node, env func(string) string) error {
	var fields []pair
	if node != nil {
		var err error
		if fields, err = pairs(node, "config"); err != nil {
			return err
		}
	}
	byName := map[string]configField{}
	for _, f := range e.def.config {
		byName[f.name] = f
	}
	set := map[string]bool{}
	cfg := e.cfg.Elem()
	for _, p := range fields {
		f, ok := byName[p.key]
		if !ok {
			return fmt.Errorf("unknown config key %q", p.key)
		}
		if f.secret {
			return fmt.Errorf("config key %q is a secret: set %s, never YAML", p.key, secretEnv(name, p.key))
		}
		if isNull(p.val) {
			continue
		}
		v := cfg.Field(f.index)
		if f.typ.Kind() == reflect.Slice {
			list, err := stringList(p.val)
			if err != nil {
				e.problems = append(e.problems, "config "+p.key+": "+err.Error())
				continue
			}
			if len(list) > 0 {
				v.Set(reflect.ValueOf(list).Convert(f.typ))
				set[p.key] = true
			}
			continue
		}
		if p.val.Kind != yaml.ScalarNode {
			e.problems = append(e.problems, "config "+p.key+": must be a single value")
			continue
		}
		if p.val.Value == "" {
			continue
		}
		if err := setValue(v, p.val.Value); err != nil {
			e.problems = append(e.problems, "config "+p.key+": "+err.Error())
			continue
		}
		set[p.key] = true
	}
	for _, f := range e.def.config {
		if f.secret {
			if v := env(secretEnv(name, f.name)); v != "" {
				cfg.Field(f.index).SetString(v)
				e.secrets = append(e.secrets, v)
				set[f.name] = true
			}
		}
		if f.required && !set[f.name] {
			from := "config " + f.name
			if f.secret {
				from = "env " + secretEnv(name, f.name)
			}
			e.problems = append(e.problems, "missing required "+from)
		}
	}
	return nil
}

// stringList accepts a YAML list or one comma-separated value (from ${VAR}).
func stringList(n *yaml.Node) ([]string, error) {
	var out []string
	switch n.Kind {
	case yaml.ScalarNode:
		for _, s := range strings.Split(n.Value, ",") {
			if s = strings.TrimSpace(s); s != "" {
				out = append(out, s)
			}
		}
	case yaml.SequenceNode:
		for _, c := range n.Content {
			c = deref(c)
			if c.Kind != yaml.ScalarNode {
				return nil, errors.New("must be a list of text")
			}
			if c.Value != "" {
				out = append(out, c.Value)
			}
		}
	default:
		return nil, errors.New("must be a list of text")
	}
	return out, nil
}
