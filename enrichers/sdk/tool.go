package sdk

// The surface for tools: the sanzu-enrich CLI, sdktest, the generator and
// remote.Serve. It runs the same key reading and table building as the Runtime,
// with direct source calls instead of the cache.

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"
	"unsafe"

	"gopkg.in/yaml.v3"
)

// KeyInfo describes one key field.
type KeyInfo struct {
	Name string   `json:"name"`
	Type string   `json:"type"`
	Norm []string `json:"norm,omitempty"`
}

// OutputInfo describes one output field.
type OutputInfo struct {
	Name   string `json:"name"`
	Type   string `json:"type"`
	CHType string `json:"ch_type"`
}

// ConfigInfo describes one config field. Env is the variable the generated YAML
// reads it from; for a secret it is the only way to set it.
type ConfigInfo struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Env      string `json:"env"`
	Required bool   `json:"required,omitempty"`
	Secret   bool   `json:"secret,omitempty"`
}

// Info describes an enricher.
type Info struct {
	Name     string
	Doc      string
	Type     string // "" for compiled-in, else the YAML type (e.g. "remote")
	Keys     []KeyInfo
	Outputs  []OutputInfo
	Config   []ConfigInfo
	Bindings []Binding
	Columns  []Column
	Defaults Settings // SDK defaults with the enricher's own applied
}

func (d *definition) info(bindings []Binding) Info {
	in := Info{Name: d.name, Doc: d.doc, Type: d.typ, Bindings: bindings, Columns: d.columns(bindings),
		Defaults: mergeSettings(DefaultSettings, d.defaults)}
	for _, k := range d.keys {
		in.Keys = append(in.Keys, KeyInfo{k.name, kindNames[k.kind], k.norms})
	}
	for _, o := range d.outs {
		in.Outputs = append(in.Outputs, OutputInfo{o.name, kindNames[o.kind], o.chType()})
	}
	for _, c := range d.config {
		typ := c.typ.String()
		switch {
		case c.secret:
			typ = "secret"
		case c.typ == reflect.TypeFor[time.Duration]():
			typ = "duration"
		case c.typ.Kind() == reflect.Slice:
			typ = "[]string"
		default:
			typ = c.typ.Kind().String()
		}
		in.Config = append(in.Config, ConfigInfo{Name: c.name, Type: typ, Env: secretEnv(d.name, c.name), Required: c.required, Secret: c.secret})
	}
	return in
}

// Describe lists every compiled-in enricher and every enricher declared by type
// in dir (which may be ""), sorted by name. A configuration error in dir is
// returned.
func Describe(dir string, env func(string) string) ([]Info, error) {
	var out []Info
	for _, n := range registered() {
		d := lookupDef(n)
		out = append(out, d.info(d.zero))
	}
	if dir != "" {
		entries, err := loadConfig(dir, env)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			if e.def.typ != "" {
				out = append(out, e.def.info(e.bindings))
			}
		}
	}
	slices.SortFunc(out, func(a, b Info) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// Check lints dir. err is a configuration error (NewRuntime would fail);
// problems are reasons for which an enabled enricher would run degraded.
func Check(dir string, env func(string) string) (problems []string, err error) {
	entries, err := loadConfig(dir, env)
	if err != nil {
		return nil, err
	}
	if _, err := dependencyOrder(entries); err != nil {
		return nil, err
	}
	for n, e := range entries {
		if e.enabled && len(e.problems) > 0 {
			problems = append(problems, n+": "+strings.Join(e.problems, "; "))
		}
	}
	slices.Sort(problems)
	return problems, nil
}

// Verdict statuses.
const (
	StatusHit         = "hit"
	StatusNotFound    = "not_found"
	StatusUnavailable = "unavailable"
	StatusSkipped     = "skipped"
)

// Verdict is what the runtime would conclude for one binding or key.
type Verdict struct {
	Prefix string         `json:"prefix,omitempty"`
	Key    map[string]any `json:"key,omitempty"` // normalized
	Status string         `json:"status"`
	Reason string         `json:"reason,omitempty"`
	Flag   string         `json:"flag,omitempty"` // appended to enrich_missing
	Values map[string]any `json:"values,omitempty"`
	Error  string         `json:"error,omitempty"`
}

type toolbox interface {
	capabilities() (lookup, list, prefixes bool)
	toolKey(fields map[string]any) (map[string]any, error)
	toolLookup(ctx context.Context, fields map[string]any) (map[string]any, error)
	toolList(ctx context.Context, emit func(key, values map[string]any, status string)) error
	toolResolve(ctx context.Context, row Row, b *boundBinding) Verdict
	toolReset()
}

// ToolOptions configure OpenTool.
type ToolOptions struct {
	Dir    string              // connect/enrichers; "" = no files
	Env    func(string) string // nil = os.Getenv
	Config map[string]any      // replaces the file's config: (compiled-in enrichers)
	Logger Logger
}

// Tool is one enricher built for inspection, whether or not it is enabled. It
// is not safe for concurrent use, except Lookup.
type Tool struct {
	r     runner
	entry *entryConfig
}

// OpenTool builds the named enricher from its configuration.
func OpenTool(name string, opts ToolOptions) (*Tool, error) {
	if opts.Env == nil {
		opts.Env = os.Getenv
	}
	if opts.Logger == nil {
		opts.Logger = nopLogger{}
	}
	var e *entryConfig
	if opts.Config == nil && opts.Dir != "" {
		entries, err := loadConfig(opts.Dir, opts.Env)
		if err != nil {
			return nil, err
		}
		e = entries[name]
	}
	if e == nil {
		if lookupDef(name) == nil {
			return nil, fmt.Errorf("unknown enricher %q (registered: %s)", name, strings.Join(registered(), ", "))
		}
		var node yaml.Node
		if err := node.Encode(map[string]any{"enabled": true, "config": opts.Config}); err != nil {
			return nil, err
		}
		var err error
		if e, err = loadEntry(name, &node, opts.Env); err != nil {
			return nil, err
		}
	}
	in := e.instance(opts.Logger, newMetricSet(nil), time.Now)
	return &Tool{r: e.def.create(in, e.cfg), entry: e}, nil
}

// Info describes the enricher with the bindings of this configuration.
func (t *Tool) Info() Info { return t.entry.def.info(t.entry.bindings) }

// Settings are the effective settings.
func (t *Tool) Settings() Settings { return t.r.base().settings }

// Problem is why the enricher would run degraded, or nil.
func (t *Tool) Problem() error {
	if d := t.r.base().degraded; d != "" {
		return errors.New(redactingLogger{secrets: t.entry.secrets}.clean("%s", []any{d}))
	}
	return nil
}

// Capabilities reports what the source implements.
func (t *Tool) Capabilities() (lookup, list, prefixes bool) { return t.r.capabilities() }

// Key normalizes key fields (field name -> value).
func (t *Tool) Key(fields map[string]any) (map[string]any, error) { return t.r.toolKey(fields) }

// Lookup calls the source's Lookup once with the normalized key. The values are
// keyed by output field name. The error is the source's own.
func (t *Tool) Lookup(ctx context.Context, fields map[string]any) (map[string]any, error) {
	if err := t.Problem(); err != nil {
		return nil, err
	}
	return t.r.toolLookup(ctx, fields)
}

// List runs the source's list and reports every entry of the table the runtime
// would build. status is "hit", or "unavailable" for an ambiguous or unwritable
// entry. For a PrefixLister the key is {"prefix": ...}.
func (t *Tool) List(ctx context.Context, emit func(key, values map[string]any, status string)) error {
	if err := t.Problem(); err != nil {
		return err
	}
	return t.r.toolList(ctx, emit)
}

// Resolve concludes for one key, as the runtime would with a warm table.
func (t *Tool) Resolve(ctx context.Context, fields map[string]any) Verdict {
	b := &boundBinding{}
	for _, k := range t.entry.def.keys {
		b.keys = append(b.keys, boundKey{col: k.name})
	}
	return t.r.toolResolve(ctx, fields, b)
}

// Explain concludes for each binding of a row.
func (t *Tool) Explain(ctx context.Context, row Row) []Verdict {
	var out []Verdict
	for i := range t.r.base().bound {
		out = append(out, t.ResolveBinding(ctx, i, row))
	}
	return out
}

// ResolveBinding concludes for the i-th binding of Info().Bindings.
func (t *Tool) ResolveBinding(ctx context.Context, i int, row Row) Verdict {
	b := &t.r.base().bound[i]
	v := t.r.toolResolve(ctx, row, b)
	v.Prefix = b.prefix
	return v
}

// Reload discards the listed table that Resolve and Explain built.
func (t *Tool) Reload() { t.r.toolReset() }

// Close closes the source.
func (t *Tool) Close() { t.r.stop() }

func (e *enricher[K]) capabilities() (bool, bool, bool) {
	return e.src.lookup != nil, e.src.list != nil, e.src.prefixes != nil
}

func (e *enricher[K]) fieldKey(fields map[string]any) (k K, err error) {
	b := &boundBinding{}
	for _, f := range e.def.keys {
		b.keys = append(b.keys, boundKey{col: f.name})
		if _, ok := fields[f.name]; !ok {
			return k, fmt.Errorf("missing key field %q", f.name)
		}
	}
	if len(fields) != len(e.def.keys) {
		return k, fmt.Errorf("unknown key field (fields: %d expected)", len(e.def.keys))
	}
	if s := e.extract(fields, b, unsafe.Pointer(&k)); s != keyOK {
		return k, fmt.Errorf("the key is empty, unspecified or invalid: no flow would be looked up with it")
	}
	return k, nil
}

func (e *enricher[K]) toolKey(fields map[string]any) (map[string]any, error) {
	k, err := e.fieldKey(fields)
	if err != nil {
		return nil, err
	}
	return keyValues(unsafe.Pointer(&k), e.def.keys), nil
}

func (e *enricher[K]) named(vals []any) map[string]any {
	m := make(map[string]any, len(vals))
	for i, o := range e.def.outs {
		m[o.name] = vals[i]
	}
	return m
}

func (e *enricher[K]) toolLookup(ctx context.Context, fields map[string]any) (map[string]any, error) {
	if e.src.lookup == nil {
		return nil, errors.New("the source has no Lookup")
	}
	k, err := e.fieldKey(fields)
	if err != nil {
		return nil, err
	}
	vals, err := e.call(ctx, k)
	if err != nil {
		return nil, err
	}
	return e.named(vals), nil
}

func (e *enricher[K]) toolList(ctx context.Context, emit func(key, values map[string]any, status string)) error {
	if !e.listed {
		return errors.New("the source cannot be listed")
	}
	t, _, err := e.buildTable(ctx)
	if err != nil {
		return err
	}
	one := func(key map[string]any, idx uint32) {
		if idx == idxAmbiguous || idx == idxInvalid {
			emit(key, nil, StatusUnavailable)
			return
		}
		emit(key, e.named(t.at(idx)), StatusHit)
	}
	for k, idx := range t.keys {
		one(keyValues(unsafe.Pointer(&k), e.def.keys), idx)
	}
	for p, idx := range t.pfx {
		one(map[string]any{"prefix": p.String()}, idx)
	}
	return nil
}

func (e *enricher[K]) toolReset() { e.tbl.Store(nil) }

func (e *enricher[K]) toolResolve(ctx context.Context, row Row, b *boundBinding) (v Verdict) {
	defer func() {
		if r := recover(); r != nil {
			v = Verdict{Status: StatusUnavailable, Reason: reasonNames[rError], Flag: e.flagUn, Error: e.log.(redactingLogger).clean("panic: %v", []any{r})}
		}
	}()
	unavailable := func(why reason, err error) Verdict {
		v.Status, v.Reason, v.Flag = StatusUnavailable, reasonNames[why], e.flagUn
		if err != nil {
			v.Error = e.log.(redactingLogger).clean("%v", []any{err})
		}
		return v
	}
	hit := func(vals []any) Verdict {
		v.Status, v.Values = StatusHit, e.named(vals)
		return v
	}
	var k K
	notFound := func() Verdict {
		v.Status, v.Flag = StatusNotFound, e.flagNF
		if e.expected(k) {
			v.Flag = ""
		}
		return v
	}
	status := e.extract(row, b, unsafe.Pointer(&k))
	switch status {
	case keySkip:
		v.Status = StatusSkipped
		return v
	case keyDependency:
		return unavailable(rDependency, nil)
	case keyBad:
		return unavailable(rError, errors.New("a key column holds an unusable value"))
	}
	v.Key = keyValues(unsafe.Pointer(&k), e.def.keys)
	if e.degraded != "" {
		return unavailable(rDegraded, errors.New(e.degraded))
	}
	if e.listed {
		t := e.tbl.Load()
		if t == nil {
			var err error
			if t, _, err = e.buildTable(ctx); err != nil {
				return unavailable(rIncomplete, err)
			}
			e.tbl.Store(t)
		}
		var idx uint32
		var ok bool
		if e.src.prefixes != nil {
			var ip netip.Addr = (*IP)(unsafe.Add(unsafe.Pointer(&k), e.def.keys[0].offset)).Addr
			idx, ok = t.lpm(ip)
		} else {
			idx, ok = t.keys[k]
		}
		switch {
		case ok && idx == idxAmbiguous:
			return unavailable(rAmbiguous, nil)
		case ok && idx == idxInvalid:
			return unavailable(rError, nil)
		case ok:
			return hit(t.at(idx))
		case !e.usesCache():
			return notFound()
		}
	}
	if !e.lim.wait(ctx, e.clock) {
		return unavailable(rError, ctx.Err())
	}
	vals, err := e.call(ctx, k)
	switch {
	case err == nil:
		return hit(vals)
	case errors.Is(err, ErrNotFound):
		return notFound()
	case errors.Is(err, ErrAmbiguous):
		return unavailable(rAmbiguous, err)
	}
	return unavailable(rError, err)
}

// Codec converts an enricher's Key and Out to and from maps keyed by field name
// (used by remote.Serve).
type Codec[K comparable, O any] struct {
	keys []keyField
	outs []outField
}

// NewCodec validates K and O as Register does.
func NewCodec[K comparable, O any]() (*Codec[K, O], error) {
	keys, err := parseKeyFields(reflect.TypeFor[K]())
	if err != nil {
		return nil, fmt.Errorf("Key: %w", err)
	}
	outs, err := parseOutFields(reflect.TypeFor[O]())
	if err != nil {
		return nil, fmt.Errorf("Out: %w", err)
	}
	return &Codec[K, O]{keys, outs}, nil
}

// DecodeKey builds a normalized K.
func (c *Codec[K, O]) DecodeKey(m map[string]any) (k K, err error) {
	vals := make([]any, len(c.keys))
	for i, f := range c.keys {
		v, ok := m[f.name]
		if !ok {
			return k, fmt.Errorf("missing key field %q", f.name)
		}
		vals[i] = v
	}
	if err := setDynamicKey(unsafe.Pointer(&k), c.keys, vals); err != nil {
		return k, err
	}
	if !normalizeKey(unsafe.Pointer(&k), c.keys) {
		return k, errors.New("empty or unspecified key")
	}
	return k, nil
}

// EncodeKey renders a key; ok is false for a key no flow can match.
func (c *Codec[K, O]) EncodeKey(k K) (m map[string]any, ok bool) {
	ok = normalizeKey(unsafe.Pointer(&k), c.keys)
	return keyValues(unsafe.Pointer(&k), c.keys), ok
}

// EncodeOut renders an Out.
func (c *Codec[K, O]) EncodeOut(o O) (map[string]any, error) {
	vals, err := encodeOut(unsafe.Pointer(&o), c.outs)
	if err != nil {
		return nil, err
	}
	m := make(map[string]any, len(vals))
	for i, f := range c.outs {
		m[f.name] = vals[i]
	}
	return m, nil
}

// KeyStrings renders a Key as field name -> text, e.g. for query parameters.
func KeyStrings[K comparable](k K) map[string]string {
	keys, err := parseKeyFields(reflect.TypeFor[K]())
	if err != nil {
		panic("sdk.KeyStrings: " + err.Error())
	}
	out := map[string]string{}
	for n, v := range keyValues(unsafe.Pointer(&k), keys) {
		out[n] = fmt.Sprint(v)
	}
	return out
}
