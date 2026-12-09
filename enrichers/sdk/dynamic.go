package sdk

// Enricher types declared entirely in YAML (`type: <t>`), such as the built-in
// "remote" type in enrichers/remote.

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"unsafe"

	"gopkg.in/yaml.v3"
)

// MaxDynamicKeys is the largest number of key fields of a YAML-declared enricher.
const MaxDynamicKeys = 4

// DynamicKey is one key field of a YAML-declared enricher.
type DynamicKey struct {
	Name string
	Type string // "ip", "string" or "uint64"
	Norm []string
}

// DynamicOutput is one output field of a YAML-declared enricher.
type DynamicOutput struct {
	Name string
	Type string // "string", "highcard", "uint64", "int64", "float64", "bool", "[]string"
}

// DynamicSource is a source with untyped keys and values, both in declaration
// order. Key values are IP, string or uint64. A nil function is a missing
// capability. Errors follow ErrNotFound / ErrAmbiguous.
type DynamicSource struct {
	Lookup func(ctx context.Context, key []any) ([]any, error)
	List   func(ctx context.Context, emit func(key, values []any)) error
	Close  func() error
}

// DynamicDef is what a TypeFactory makes of one YAML entry.
type DynamicDef struct {
	Doc      string
	Keys     []DynamicKey
	Outputs  []DynamicOutput
	Bindings []Binding
	Secrets  []string // secret names, each read from SANZU_ENRICH_<NAME>_<SECRET>
	Defaults Settings
	// Fingerprint identifies the source (e.g. its URL): a snapshot written under
	// another fingerprint is ignored.
	Fingerprint string
	// New builds the source. An error degrades the enricher.
	New func(secret func(name string) Secret) (DynamicSource, error)
}

// TypeFactory builds a DynamicDef from the entry's mapping node, from which the
// SDK has removed type, enabled and the settings, and in which it has expanded
// ${VAR}. An error is a configuration error (NewRuntime fails).
type TypeFactory func(name string, node *yaml.Node) (DynamicDef, error)

var typeRegistry = map[string]TypeFactory{}

// RegisterType adds a YAML enricher type. Call it from init().
func RegisterType(typ string, f TypeFactory) {
	regMu.Lock()
	defer regMu.Unlock()
	if _, dup := typeRegistry[typ]; dup {
		panic("sdk.RegisterType: duplicate type " + typ)
	}
	typeRegistry[typ] = f
}

// dynPart holds one dynamic key field; only the member of its type is used.
type dynPart struct {
	IP IP
	S  string
	U  uint64
}

type dyn1 struct{ P [1]dynPart }
type dyn2 struct{ P [2]dynPart }
type dyn4 struct{ P [MaxDynamicKeys]dynPart }

var outTypes = map[string]outField{
	"string":   {kind: kString},
	"highcard": {kind: kString, highcard: true},
	"uint64":   {kind: kUint},
	"int64":    {kind: kInt},
	"float64":  {kind: kFloat},
	"bool":     {kind: kBool},
	"[]string": {kind: kStrings},
}

func dynamicDefinition(name, typ string, dd DynamicDef, secrets map[string]Secret) (*definition, error) {
	if err := checkName(name); err != nil {
		return nil, err
	}
	def := &definition{name: name, typ: typ, doc: dd.Doc, defaults: dd.Defaults, zero: dd.Bindings, fingerprint: dd.Fingerprint}
	if len(dd.Keys) == 0 || len(dd.Keys) > MaxDynamicKeys {
		return nil, fmt.Errorf("need 1 to %d key fields", MaxDynamicKeys)
	}
	if len(dd.Outputs) == 0 {
		return nil, fmt.Errorf("no outputs")
	}
	var part dynPart
	for i, k := range dd.Keys {
		f := keyField{name: k.Name, norms: k.Norm, offset: uintptr(i) * unsafe.Sizeof(part)}
		switch k.Type {
		case "ip":
			f.kind, f.offset = kIP, f.offset+unsafe.Offsetof(part.IP)
		case "string":
			f.kind, f.offset = kString, f.offset+unsafe.Offsetof(part.S)
		case "uint64":
			f.kind, f.offset = kUint, f.offset+unsafe.Offsetof(part.U)
		default:
			return nil, fmt.Errorf("key %s: type %q is not ip, string or uint64", k.Name, k.Type)
		}
		for _, n := range k.Norm {
			fn := normalizers[n]
			if fn == nil || f.kind != kString {
				return nil, fmt.Errorf("key %s: bad norm %q", k.Name, n)
			}
			f.fns = append(f.fns, fn)
			if f.memo == nil {
				f.memo = &normMemo{}
			}
		}
		if !nameRe.MatchString(k.Name) || slices.ContainsFunc(def.keys, func(o keyField) bool { return o.name == k.Name }) {
			return nil, fmt.Errorf("key name %q must be unique lower_snake", k.Name)
		}
		def.keys = append(def.keys, f)
	}
	for _, o := range dd.Outputs {
		f, ok := outTypes[o.Type]
		if !ok {
			return nil, fmt.Errorf("output %s: unknown type %q", o.Name, o.Type)
		}
		f.name = o.Name
		if !nameRe.MatchString(o.Name) || slices.ContainsFunc(def.outs, func(x outField) bool { return x.name == o.Name }) {
			return nil, fmt.Errorf("output name %q must be unique lower_snake", o.Name)
		}
		def.outs = append(def.outs, f)
	}
	if err := def.checkBindings(def.zero); err != nil {
		return nil, err
	}
	for _, s := range dd.Secrets {
		def.config = append(def.config, configField{name: s, typ: reflect.TypeFor[Secret](), secret: true, index: -1})
	}
	def.newConfig = func() reflect.Value { return reflect.ValueOf(&struct{}{}) }
	def.bindings = func(reflect.Value) []Binding { return dd.Bindings }

	newSource := func() (DynamicSource, error) {
		return dd.New(func(n string) Secret { return secrets[n] })
	}
	switch {
	case len(def.keys) == 1:
		def.create = createDynamic[dyn1](def, newSource)
	case len(def.keys) == 2:
		def.create = createDynamic[dyn2](def, newSource)
	default:
		def.create = createDynamic[dyn4](def, newSource)
	}
	return def, nil
}

func createDynamic[K comparable](def *definition, newSource func() (DynamicSource, error)) func(*instance, reflect.Value) runner {
	return func(in *instance, _ reflect.Value) runner {
		var src source[K]
		if in.degraded == "" {
			ds, err := safeCall(newSource)
			if err == nil && ds.Lookup == nil && ds.List == nil {
				err = fmt.Errorf("source can neither look up nor list")
			}
			if err != nil {
				in.degrade(err.Error())
			} else {
				src = adaptDynamic[K](def, ds)
			}
		}
		return newEnricher(in, src)
	}
}

func adaptDynamic[K comparable](def *definition, ds DynamicSource) source[K] {
	s := source[K]{close: ds.Close}
	values := func(in []any) ([]any, error) {
		if len(in) != len(def.outs) {
			return nil, fmt.Errorf("sdk: source returned %d values, want %d", len(in), len(def.outs))
		}
		out := make([]any, len(in))
		for i, v := range in {
			var err error
			if out[i], err = coerce(def.outs[i].kind, v); err != nil {
				return nil, fmt.Errorf("output %s: %w", def.outs[i].name, err)
			}
		}
		return out, nil
	}
	if ds.Lookup != nil {
		s.lookup = func(ctx context.Context, k K) ([]any, error) {
			p := unsafe.Pointer(&k)
			args := make([]any, len(def.keys))
			for i, f := range def.keys {
				switch q := unsafe.Add(p, f.offset); f.kind {
				case kIP:
					args[i] = *(*IP)(q)
				case kString:
					args[i] = *(*string)(q)
				case kUint:
					args[i] = *(*uint64)(q)
				}
			}
			v, err := ds.Lookup(ctx, args)
			if err != nil {
				return nil, err
			}
			return values(v)
		}
	}
	if ds.List != nil {
		s.list = func(ctx context.Context, emit func(K, []any, error)) error {
			return ds.List(ctx, func(key, vals []any) {
				var k K
				err := setDynamicKey(unsafe.Pointer(&k), def.keys, key)
				var out []any
				if err == nil {
					out, err = values(vals)
				}
				emit(k, out, err)
			})
		}
	}
	return s
}

func setDynamicKey(p unsafe.Pointer, keys []keyField, vals []any) error {
	if len(vals) != len(keys) {
		return fmt.Errorf("sdk: key has %d values, want %d", len(vals), len(keys))
	}
	for i, f := range keys {
		q := unsafe.Add(p, f.offset)
		switch f.kind {
		case kIP:
			switch v := vals[i].(type) {
			case IP:
				*(*IP)(q) = v
			case string:
				ip, err := parseIP(v)
				if err != nil {
					return err
				}
				*(*IP)(q) = ip
			default:
				return fmt.Errorf("sdk: key %s: %T is not an IP", f.name, v)
			}
		case kString:
			v, ok := vals[i].(string)
			if !ok {
				return fmt.Errorf("sdk: key %s: %T is not a string", f.name, vals[i])
			}
			*(*string)(q) = strings.Clone(v)
		case kUint:
			v, ok := toUint(vals[i])
			if !ok {
				return fmt.Errorf("sdk: key %s: %v is not an unsigned integer", f.name, vals[i])
			}
			*(*uint64)(q) = v
		}
	}
	return nil
}
