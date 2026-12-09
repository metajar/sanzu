package sdk

// Typed field descriptions and the conversion between an author's Key/Out structs
// and the SDK's internal form. Offsets are computed once at registration, so no
// reflection happens per flow.

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unsafe"
)

type kind uint8

const (
	kString kind = iota
	kIP
	kUint
	kInt
	kFloat
	kBool
	kStrings
)

var kindNames = [...]string{"string", "ip", "uint64", "int64", "float64", "bool", "[]string"}

type keyField struct {
	name   string
	kind   kind // kString, kIP or kUint
	norms  []string
	fns    []func(string) string
	memo   *normMemo // set with fns, for row keys
	offset uintptr
}

type outField struct {
	name     string
	kind     kind
	highcard bool
	rollup   bool // the column is also a key of flows_1m/5m/1h
	doc      string
	offset   uintptr
}

func (f outField) chType() string {
	switch f.kind {
	case kString:
		if f.highcard {
			return "String"
		}
		return "LowCardinality(String)"
	case kUint:
		return "UInt64"
	case kInt:
		return "Int64"
	case kFloat:
		return "Float64"
	case kBool:
		return "Bool"
	default:
		return "Array(LowCardinality(String))"
	}
}

// Shared, immutable boxed defaults: writing a default never allocates.
var zeroValues = [...]any{kString: "", kIP: "", kUint: uint64(0), kInt: int64(0), kFloat: float64(0), kBool: false, kStrings: []any{}} // the array has no capacity

func defaultsFor(outs []outField) []any {
	v := make([]any, len(outs))
	for i, f := range outs {
		v[i] = zeroValues[f.kind]
	}
	return v
}

// encodeOut reads an author's Out struct (at p) into boxed column values.
func encodeOut(p unsafe.Pointer, outs []outField) ([]any, error) {
	vals := make([]any, len(outs))
	for i := range outs {
		f := &outs[i]
		q := unsafe.Add(p, f.offset)
		switch f.kind {
		case kString:
			if s := *(*string)(q); s != "" {
				vals[i] = s
			}
		case kUint:
			if n := *(*uint64)(q); n != 0 {
				vals[i] = n
			}
		case kInt:
			if n := *(*int64)(q); n != 0 {
				vals[i] = n
			}
		case kFloat:
			n := *(*float64)(q)
			if math.IsNaN(n) || math.IsInf(n, 0) {
				return nil, fmt.Errorf("sdk: output %s is %v, which no row can carry", f.name, n)
			}
			if n != 0 {
				vals[i] = n
			}
		case kBool:
			if *(*bool)(q) {
				vals[i] = true
			}
		case kStrings:
			if ss := *(*[]string)(q); len(ss) > 0 {
				a := make([]any, len(ss))
				for j, s := range ss {
					a[j] = s
				}
				vals[i] = a
			}
		}
		if vals[i] == nil {
			vals[i] = zeroValues[f.kind]
		}
	}
	return vals, nil
}

// coerce turns a loosely typed value (JSON from a remote source or a snapshot)
// into the column's boxed form. nil is the default; a wrong type is an error.
func coerce(k kind, v any) (any, error) {
	if v == nil {
		return zeroValues[k], nil
	}
	bad := func() (any, error) { return nil, fmt.Errorf("sdk: value of type %T is not a %s", v, kindNames[k]) }
	switch k {
	case kString:
		if s, ok := v.(string); ok {
			return s, nil
		}
	case kUint:
		if n, ok := toUint(v); ok {
			return n, nil
		}
	case kInt:
		switch n := v.(type) {
		case int64:
			return n, nil
		case int:
			return int64(n), nil
		case json.Number:
			if i, err := strconv.ParseInt(string(n), 10, 64); err == nil {
				return i, nil
			}
		case float64:
			if n == math.Trunc(n) && n >= -(1<<63) && n < 1<<63 {
				return int64(n), nil
			}
		}
	case kFloat:
		switch n := v.(type) {
		case float64:
			if !math.IsNaN(n) && !math.IsInf(n, 0) {
				return n, nil
			}
		case int:
			return float64(n), nil
		case json.Number:
			if f, err := n.Float64(); err == nil && !math.IsInf(f, 0) {
				return f, nil
			}
		}
	case kBool:
		if b, ok := v.(bool); ok {
			return b, nil
		}
	case kStrings:
		switch a := v.(type) {
		case []string:
			out := make([]any, len(a))
			for i, s := range a {
				out[i] = s
			}
			return out, nil
		case []any:
			for _, e := range a {
				if _, ok := e.(string); !ok {
					return bad()
				}
			}
			return slices.Clone(a), nil
		}
	}
	return bad()
}

// toUint accepts any non-negative integral number, and a decimal string.
func toUint(v any) (uint64, bool) {
	switch n := v.(type) {
	case uint64:
		return n, true
	case int64:
		return uint64(n), n >= 0
	case int:
		return uint64(n), n >= 0
	case float64:
		if n >= 0 && n < 1<<64 && n == math.Trunc(n) {
			return uint64(n), true
		}
	case json.Number:
		if u, err := strconv.ParseUint(string(n), 10, 64); err == nil {
			return u, true
		}
		if f, err := n.Float64(); err == nil && f >= 0 && f < 1<<53 && f == math.Trunc(f) {
			return uint64(f), true
		}
	case uint32:
		return uint64(n), true
	case int32:
		return uint64(n), n >= 0
	case uint:
		return uint64(n), true
	case uint16:
		return uint64(n), true
	case int16:
		return uint64(n), n >= 0
	case uint8:
		return uint64(n), true
	case int8:
		return uint64(n), n >= 0
	case float32:
		return toUint(float64(n))
	case string:
		u, err := strconv.ParseUint(n, 10, 64)
		return u, err == nil
	}
	return 0, false
}

func equalValues(a, b []any) bool {
	return slices.EqualFunc(a, b, func(x, y any) bool {
		if xs, ok := x.([]any); ok {
			ys, ok := y.([]any)
			return ok && slices.Equal(xs, ys)
		}
		return x == y
	})
}

// normalizeKey applies the key normal form to a key built outside extract (a
// listed or decoded key). It reports false for a key no row can ever match.
func normalizeKey(p unsafe.Pointer, keys []keyField) bool {
	ok := true
	for i := range keys {
		f := &keys[i]
		q := unsafe.Add(p, f.offset)
		switch f.kind {
		case kString:
			s := (*string)(q)
			for _, fn := range f.fns {
				*s = fn(*s)
			}
			ok = ok && *s != ""
		case kIP:
			a := (*IP)(q)
			a.Addr = normalizeAddr(a.Addr)
			ok = ok && a.IsValid()
		case kUint:
			ok = ok && *(*uint64)(q) != 0 // a row's 0 is never looked up
		}
	}
	return ok
}

// keyValues renders a key as field name -> value (IP and string as string,
// uint64 as uint64).
func keyValues(p unsafe.Pointer, keys []keyField) map[string]any {
	m := make(map[string]any, len(keys))
	for i := range keys {
		f := &keys[i]
		q := unsafe.Add(p, f.offset)
		switch f.kind {
		case kString:
			m[f.name] = *(*string)(q)
		case kIP:
			if a := (*IP)(q); a.IsValid() {
				m[f.name] = a.String()
			} else {
				m[f.name] = ""
			}
		case kUint:
			m[f.name] = *(*uint64)(q)
		}
	}
	return m
}

func keyText(p unsafe.Pointer, keys []keyField) string {
	var b strings.Builder
	m := keyValues(p, keys)
	for i, f := range keys {
		if i > 0 {
			b.WriteByte(' ')
		}
		fmt.Fprintf(&b, "%s=%v", f.name, m[f.name])
	}
	return b.String()
}

// parseTag splits `sanzu:"name,opt,k=v"`.
func parseTag(f reflect.StructField) (name string, opts []string, ok bool) {
	tag, ok := f.Tag.Lookup("sanzu")
	if !ok {
		return "", nil, false
	}
	parts := strings.Split(tag, ",")
	return parts[0], parts[1:], true
}
