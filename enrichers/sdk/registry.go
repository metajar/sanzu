package sdk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unsafe"
)

var (
	regMu    sync.RWMutex
	registry = map[string]*definition{}
)

// definition is a registered (or YAML-declared) enricher, independent of its
// configuration.
type definition struct {
	name, doc, typ string
	keys           []keyField
	outs           []outField
	config         []configField
	defaults       Settings
	zero           []Binding // bindings for the zero config
	fingerprint    string    // YAML-declared configuration, for the snapshot hash

	newConfig func() reflect.Value          // pointer to a zero Config
	bindings  func(reflect.Value) []Binding // bindings for a config
	create    func(*instance, reflect.Value) runner
}

type configField struct {
	name     string
	index    int
	typ      reflect.Type
	secret   bool
	required bool
}

var (
	nameRe   = regexp.MustCompile(`^[a-z][a-z0-9]*(_[a-z0-9]+)*$`)
	columnRe = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

	// Names already used as flags by the core processors.
	reservedNames = []string{"exporter", "interface", "geoip", "prefix", "sampling"}

	// coreProducers says which core processor fills a row column, so that an
	// empty key can be told apart from one that processor already flagged.
	coreProducers = func() map[string]string {
		m := map[string]string{
			"exporter_name": "exporter", "exporter_site": "exporter", "exporter_role": "exporter",
			"src_country": "geoip", "dst_country": "geoip", "src_as": "geoip", "dst_as": "geoip",
		}
		for _, side := range []string{"in", "out"} {
			for _, f := range []string{"name", "description", "boundary", "speed"} {
				m[side+"_if_"+f] = "interface"
			}
		}
		for _, side := range []string{"src", "dst"} {
			for _, f := range []string{"name", "site", "role", "tenant"} {
				m[side+"_net_"+f] = "prefix"
			}
		}
		return m
	}()
)

// CoreColumns are the columns of sanzu.flows that the core pipeline owns
// (clickhouse/migrations/0001_flows.sql). No enricher may write them.
var CoreColumns = strings.Fields(`
	time_received time_flow_start time_flow_end sampling_rate flow_type
	exporter_address exporter_name exporter_site exporter_role
	in_if_index out_if_index in_if_name in_if_description in_if_boundary
	out_if_name out_if_description out_if_boundary in_if_speed out_if_speed
	src_addr dst_addr src_port dst_port src_as dst_as src_country dst_country
	src_net_name src_net_site src_net_role src_net_tenant
	dst_net_name dst_net_site dst_net_role dst_net_tenant
	ip_version proto tcp_flags ip_tos forwarding_status bytes packets enrich_missing`)

func register[C any, K comparable, O any](d Def[C, K, O]) {
	fail := func(format string, args ...any) {
		panic(fmt.Sprintf("sdk.Register(%q): ", d.Name) + fmt.Sprintf(format, args...))
	}
	if err := checkName(d.Name); err != nil {
		fail("%v", err)
	}
	if d.New == nil {
		fail("New is nil")
	}
	def := &definition{name: d.Name, doc: d.Doc, defaults: d.Defaults}

	var err error
	if def.config, err = parseConfigFields(reflect.TypeFor[C]()); err != nil {
		fail("Config: %v", err)
	}
	if def.keys, err = parseKeyFields(reflect.TypeFor[K]()); err != nil {
		fail("Key: %v", err)
	}
	if def.outs, err = parseOutFields(reflect.TypeFor[O]()); err != nil {
		fail("Out: %v", err)
	}

	def.newConfig = func() reflect.Value { return reflect.ValueOf(new(C)) }
	def.bindings = func(cfg reflect.Value) []Binding {
		if d.Bind != nil {
			return d.Bind(*cfg.Interface().(*C))
		}
		return d.Bindings
	}
	def.zero = def.bindings(def.newConfig())
	if err := def.checkBindings(def.zero); err != nil {
		fail("%v", err)
	}
	def.create = func(in *instance, cfg reflect.Value) runner {
		var src source[K]
		if in.degraded == "" {
			v, err := safeCall(func() (any, error) { return d.New(*cfg.Interface().(*C)) })
			if err == nil {
				src, err = adapt[K, O](v, def)
			}
			if err != nil {
				in.degrade(err.Error())
			}
		}
		return newEnricher(in, src)
	}

	regMu.Lock()
	defer regMu.Unlock()
	if _, dup := registry[d.Name]; dup {
		fail("duplicate enricher name")
	}
	taken := map[string]string{}
	for _, other := range registry {
		for _, c := range other.columns(other.zero) {
			taken[c.Name] = other.name
		}
	}
	for _, c := range def.columns(def.zero) {
		if owner, ok := taken[c.Name]; ok {
			fail("column %s is already written by %q", c.Name, owner)
		}
	}
	registry[d.Name] = def
}

func checkName(name string) error {
	if !nameRe.MatchString(name) {
		return fmt.Errorf("name must be lower_snake_case")
	}
	if slices.Contains(reservedNames, name) {
		return fmt.Errorf("name %q is a core processor flag", name)
	}
	return nil
}

// checkBindings validates bindings against the key fields and output columns.
func (d *definition) checkBindings(bs []Binding) error {
	if len(bs) == 0 {
		return errors.New("no bindings")
	}
	seen := map[string]bool{}
	for _, b := range bs {
		if len(b.Key) != len(d.keys) {
			return fmt.Errorf("binding %q must map exactly the %d key field(s)", b.Prefix, len(d.keys))
		}
		for _, f := range d.keys {
			col, ok := b.Key[f.name]
			if !ok {
				return fmt.Errorf("binding %q maps no column to key field %q", b.Prefix, f.name)
			}
			if !columnRe.MatchString(col) {
				return fmt.Errorf("binding %q: %q is not a column name", b.Prefix, col)
			}
		}
		for _, o := range d.outs {
			col := b.Prefix + o.name
			switch {
			case !columnRe.MatchString(col):
				return fmt.Errorf("%q is not a column name", col)
			case slices.Contains(CoreColumns, col):
				return fmt.Errorf("column %s belongs to the core pipeline", col)
			case seen[col]:
				return fmt.Errorf("column %s is written twice", col)
			}
			seen[col] = true
		}
	}
	return nil
}

func (d *definition) columns(bs []Binding) []Column {
	var cols []Column
	for _, b := range bs {
		for _, o := range d.outs {
			doc := o.doc
			if doc == "" {
				doc = d.doc + " (" + o.name + ")"
			}
			cols = append(cols, Column{Name: b.Prefix + o.name, CHType: o.chType(), Rollup: o.rollup, Enricher: d.name, Doc: doc})
		}
	}
	return cols
}

func parseConfigFields(t reflect.Type) ([]configField, error) {
	if t.Kind() != reflect.Struct {
		return nil, errors.New("must be a struct")
	}
	var out []configField
	seen := map[string]bool{}
	for i := range t.NumField() {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		name, opts, ok := parseTag(f)
		if name == "-" {
			continue
		}
		if !ok || !nameRe.MatchString(name) || seen[name] {
			return nil, fmt.Errorf("field %s needs a unique lower_snake sanzu tag (or \"-\")", f.Name)
		}
		seen[name] = true
		cf := configField{name: name, index: i, typ: f.Type, secret: f.Type == reflect.TypeFor[Secret]()}
		for _, o := range opts {
			if o != "required" {
				return nil, fmt.Errorf("field %s: unknown option %q", f.Name, o)
			}
			cf.required = true
		}
		switch f.Type.Kind() {
		case reflect.String, reflect.Bool, reflect.Int, reflect.Int64, reflect.Uint64, reflect.Float64:
		case reflect.Slice:
			if f.Type.Elem() != reflect.TypeFor[string]() {
				return nil, fmt.Errorf("field %s: unsupported type %s", f.Name, f.Type)
			}
		default:
			return nil, fmt.Errorf("field %s: unsupported type %s", f.Name, f.Type)
		}
		out = append(out, cf)
	}
	return out, nil
}

func parseKeyFields(t reflect.Type) ([]keyField, error) {
	if t.Kind() != reflect.Struct || t.NumField() == 0 {
		return nil, errors.New("must be a struct with at least one field")
	}
	var out []keyField
	seen := map[string]bool{}
	for i := range t.NumField() {
		f := t.Field(i)
		name, opts, ok := parseTag(f)
		// Every field must take part: a field the row cannot fill would make
		// listed keys and row keys differ.
		if !f.IsExported() || !ok || !nameRe.MatchString(name) || seen[name] {
			return nil, fmt.Errorf("field %s must be exported with a unique lower_snake sanzu tag", f.Name)
		}
		seen[name] = true
		kf := keyField{name: name, offset: f.Offset}
		switch {
		case f.Type == reflect.TypeFor[IP]():
			kf.kind = kIP
		case f.Type.Kind() == reflect.String:
			kf.kind = kString
		case f.Type.Kind() == reflect.Uint64:
			kf.kind = kUint
		default:
			return nil, fmt.Errorf("field %s: unsupported type %s (string, sdk.IP or uint64)", f.Name, f.Type)
		}
		for _, o := range opts {
			n, ok := strings.CutPrefix(o, "norm=")
			fn := normalizers[n]
			if !ok || fn == nil || kf.kind != kString {
				return nil, fmt.Errorf("field %s: bad option %q", f.Name, o)
			}
			kf.norms = append(kf.norms, n)
			kf.fns = append(kf.fns, fn)
			if kf.memo == nil {
				kf.memo = &normMemo{}
			}
		}
		out = append(out, kf)
	}
	return out, nil
}

func parseOutFields(t reflect.Type) ([]outField, error) {
	if t.Kind() != reflect.Struct {
		return nil, errors.New("must be a struct")
	}
	var out []outField
	seen := map[string]bool{}
	for i := range t.NumField() {
		f := t.Field(i)
		name, opts, ok := parseTag(f)
		if name == "-" {
			continue
		}
		if !f.IsExported() || !ok || !nameRe.MatchString(name) || seen[name] {
			return nil, fmt.Errorf("field %s must be exported with a unique lower_snake sanzu tag (or \"-\")", f.Name)
		}
		seen[name] = true
		of := outField{name: name, offset: f.Offset, doc: f.Tag.Get("doc")}
		switch {
		case f.Type.Kind() == reflect.String:
			of.kind = kString
		case f.Type.Kind() == reflect.Uint64:
			of.kind = kUint
		case f.Type.Kind() == reflect.Int64 && f.Type != reflect.TypeFor[time.Duration]():
			of.kind = kInt
		case f.Type.Kind() == reflect.Float64:
			of.kind = kFloat
		case f.Type.Kind() == reflect.Bool:
			of.kind = kBool
		case f.Type.Kind() == reflect.Slice && f.Type.Elem() == reflect.TypeFor[string]():
			of.kind = kStrings
		default:
			return nil, fmt.Errorf("field %s: unsupported type %s", f.Name, f.Type)
		}
		for _, o := range opts {
			switch {
			case o == "highcard" && of.kind == kString:
				if of.rollup {
					return nil, fmt.Errorf("field %s: options highcard and rollup exclude each other", f.Name)
				}
				of.highcard = true
			case o == "rollup":
				// A rollup key must be small and stable: no free text, floats or arrays.
				if of.kind == kStrings || of.kind == kFloat || of.highcard {
					return nil, fmt.Errorf("field %s: option rollup needs a bounded, stable value (not highcard, float64 or []string)", f.Name)
				}
				of.rollup = true
			default:
				return nil, fmt.Errorf("field %s: bad option %q", f.Name, o)
			}
		}
		out = append(out, of)
	}
	if len(out) == 0 {
		return nil, errors.New("no output fields")
	}
	return out, nil
}

// source is the typed, engine-internal view of what Def.New returned.
type source[K comparable] struct {
	lookup   func(context.Context, K) ([]any, error)
	list     func(context.Context, func(K, []any, error)) error
	prefixes func(context.Context, func(netip.Prefix, []any, error)) error
	flagMiss func(K) bool // nil: every authoritative miss is flagged
	close    func() error
}

// adapt finds the capabilities of v. A method with a capability's name but the
// wrong signature is an error: silently ignoring a mistyped List would turn a
// listed enricher into a lookup-only one.
func adapt[K comparable, O any](v any, def *definition) (source[K], error) {
	var s source[K]
	if v == nil {
		return s, errors.New("New returned no source")
	}
	outs := def.outs
	encode := func(o O) ([]any, error) { return encodeOut(unsafe.Pointer(&o), outs) }
	if l, ok := v.(Looker[K, O]); ok {
		s.lookup = func(ctx context.Context, k K) ([]any, error) {
			o, err := l.Lookup(ctx, k)
			if err != nil {
				return nil, err
			}
			return encode(o)
		}
	}
	if l, ok := v.(Lister[K, O]); ok {
		s.list = func(ctx context.Context, emit func(K, []any, error)) error {
			return l.List(ctx, func(k K, o O) {
				vals, err := encode(o)
				emit(k, vals, err)
			})
		}
	}
	if l, ok := v.(PrefixLister[O]); ok {
		if len(def.keys) != 1 || def.keys[0].kind != kIP {
			return s, errors.New("a PrefixLister needs a Key with exactly one sdk.IP field")
		}
		s.prefixes = func(ctx context.Context, emit func(netip.Prefix, []any, error)) error {
			return l.ListPrefixes(ctx, func(p netip.Prefix, o O) {
				vals, err := encode(o)
				emit(p, vals, err)
			})
		}
	}
	if f, ok := v.(MissFlagger[K]); ok {
		s.flagMiss = f.FlagMiss
	}
	t := reflect.TypeOf(v)
	for name, found := range map[string]bool{"Lookup": s.lookup != nil, "List": s.list != nil, "ListPrefixes": s.prefixes != nil, "FlagMiss": s.flagMiss != nil} {
		if _, has := t.MethodByName(name); has && !found {
			return source[K]{}, fmt.Errorf("%s has a %s method with the wrong signature for this Key and Out", t, name)
		}
	}
	if s.lookup == nil && s.list == nil && s.prefixes == nil {
		return s, fmt.Errorf("%s implements none of Looker, Lister, PrefixLister", t)
	}
	if c, ok := v.(io.Closer); ok {
		s.close = c.Close
	}
	return s, nil
}

// safeCall runs developer code, turning a panic into an error.
func safeCall[T any](f func() (T, error)) (v T, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = panicError{r}
		}
	}()
	return f()
}

type panicError struct{ v any }

func (p panicError) Error() string { return fmt.Sprintf("panic: %v", p.v) }

func registered() []string {
	regMu.RLock()
	defer regMu.RUnlock()
	names := make([]string, 0, len(registry))
	for n := range registry {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

func lookupDef(name string) *definition {
	regMu.RLock()
	defer regMu.RUnlock()
	return registry[name]
}

func allColumns() []Column {
	var cols []Column
	for _, n := range registered() {
		d := lookupDef(n)
		cols = append(cols, d.columns(d.zero)...)
	}
	return cols
}
