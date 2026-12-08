package sdk

// The listed table: immutable once built, swapped atomically, read without
// locks. Values live in one arena (width slots per entry) so that an entry costs
// its key, an index and its boxed values; low-cardinality strings are shared.

import (
	"net/netip"
	"slices"
	"sync"
	"unsafe"
)

const (
	idxAmbiguous = ^uint32(0)     // the key matched several different objects
	idxInvalid   = ^uint32(0) - 1 // the source's value cannot be written
)

type table[K comparable] struct {
	keys    map[K]uint32
	pfx     map[netip.Prefix]uint32
	bits4   []int // prefix lengths present, longest first
	bits6   []int
	arena   []any
	width   int
	fetched int64 // unix nanos at which the list that built it started
	bytes   int64
}

func (t *table[K]) at(idx uint32) []any {
	i := int(idx) * t.width
	return t.arena[i : i+t.width : i+t.width]
}

func (t *table[K]) size() int { return len(t.keys) + len(t.pfx) }

// lpm is the longest-prefix match.
func (t *table[K]) lpm(a netip.Addr) (uint32, bool) {
	bits := t.bits6
	if a.Is4() {
		bits = t.bits4
	}
	for _, b := range bits {
		p, err := a.Prefix(b)
		if err != nil {
			continue
		}
		if idx, ok := t.pfx[p]; ok {
			return idx, true
		}
	}
	return 0, false
}

// missingIn counts the entries of t that newer no longer has.
func (t *table[K]) missingIn(newer *table[K]) int {
	n := 0
	for k := range t.keys {
		if _, ok := newer.keys[k]; !ok {
			n++
		}
	}
	for p := range t.pfx {
		if _, ok := newer.pfx[p]; !ok {
			n++
		}
	}
	return n
}

// interner shares the boxed form of repeated strings.
type interner struct {
	mu  sync.Mutex
	m   map[string]any
	max int
}

const internedCost = 48 // map slot and box header of one distinct string

// box returns the shared boxed form of s and the bytes it newly costs.
func (in *interner) box(s string) (any, int64) {
	if s == "" {
		return zeroValues[kString], 0
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	if v, ok := in.m[s]; ok {
		return v, 0
	}
	var v any = s
	if len(in.m) >= in.max {
		return v, 16 + roundUp(len(s))
	}
	if in.m == nil {
		in.m = map[string]any{}
	}
	in.m[s] = v
	return v, internedCost + roundUp(len(s))
}

func roundUp(n int) int64 { return int64(n+7) &^ 7 }

// compact interns what it can in vals (in place) and returns the heap bytes the
// entry's values cost, slots included.
func compact(vals []any, outs []outField, in *interner) int64 {
	size := int64(len(vals)) * 16
	for i := range outs {
		switch v := vals[i].(type) {
		case string:
			if v == "" {
				continue
			}
			if outs[i].highcard {
				size += 16 + roundUp(len(v))
				continue
			}
			b, cost := in.box(v)
			vals[i] = b
			size += cost
		case []any:
			if len(v) == 0 {
				continue
			}
			size += 24 + int64(len(v))*16
			for j, e := range v {
				s, _ := e.(string)
				b, cost := in.box(s)
				v[j] = b
				size += cost
			}
		case uint64, int64, float64:
			if v != zeroValues[outs[i].kind] {
				size += 8
			}
		}
	}
	return size
}

func keyBytes(p unsafe.Pointer, keys []keyField) int64 {
	var n int64
	for i := range keys {
		if keys[i].kind == kString {
			n += roundUp(len(*(*string)(unsafe.Add(p, keys[i].offset))))
		}
	}
	return n
}

// mapSlot estimates the cost of one map slot of the given payload, allowing for
// the load factor of Go maps.
func mapSlot(payload uintptr) int64 { return int64(payload) * 3 / 2 }

type builder[K comparable] struct {
	t       *table[K]
	def     *definition
	strings interner
	max     int64
	over    bool
}

func newBuilder[K comparable](def *definition, max int64) *builder[K] {
	return &builder[K]{
		t:       &table[K]{keys: map[K]uint32{}, pfx: map[netip.Prefix]uint32{}, width: len(def.outs)},
		def:     def,
		strings: interner{max: 1 << 20},
		max:     max,
	}
}

// add records vals for k. Two different values for one key (also after
// normalization) make it ambiguous: the SDK never picks one. A nil vals marks a
// value that cannot be written.
func (b *builder[K]) add(k K, vals []any) {
	var zero K
	size := mapSlot(unsafe.Sizeof(zero)+4) + keyBytes(unsafe.Pointer(&k), b.def.keys)
	put(b, b.t.keys, k, vals, size)
}

func (b *builder[K]) addPrefix(p netip.Prefix, vals []any) {
	put(b, b.t.pfx, p, vals, mapSlot(unsafe.Sizeof(p)+4))
}

func put[K, M comparable](b *builder[K], m map[M]uint32, key M, vals []any, size int64) {
	if b.over {
		return
	}
	old, dup := m[key]
	switch {
	case dup && (old == idxAmbiguous || old == idxInvalid):
		return
	case dup:
		if vals == nil || !equalValues(b.t.at(old), vals) {
			m[key] = idxAmbiguous
		}
		return
	case vals == nil:
		m[key] = idxInvalid
	default:
		size += compact(vals, b.def.outs, &b.strings)
		m[key] = uint32(len(b.t.arena) / b.t.width)
		b.t.arena = append(b.t.arena, vals...)
	}
	b.t.bytes += size
	if b.t.bytes > b.max {
		b.over = true
	}
}

func (b *builder[K]) finish(fetched int64) *table[K] {
	t := b.t
	t.fetched = fetched
	var seen4 [33]bool
	var seen6 [129]bool
	for p := range t.pfx {
		if p.Addr().Is4() {
			seen4[p.Bits()] = true
		} else {
			seen6[p.Bits()] = true
		}
	}
	for i := len(seen4) - 1; i >= 0; i-- {
		if seen4[i] {
			t.bits4 = append(t.bits4, i)
		}
	}
	for i := len(seen6) - 1; i >= 0; i-- {
		if seen6[i] {
			t.bits6 = append(t.bits6, i)
		}
	}
	t.arena = slices.Clip(t.arena)
	return t
}
