package sdk

// The untyped part of a running enricher: configuration, binding plan, row key
// reading, output and flag writing.

import (
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unsafe"
)

type instance struct {
	def      *definition
	name     string
	labels   []string // {name}, never modified
	settings Settings
	bindings []Binding
	bound    []boundBinding
	defaults []any
	log      Logger
	m        *metricSet
	clock    func() time.Time

	degraded      string // why, "" if healthy; fixed once built
	schemaMissing atomic.Bool

	flagNF, flagUn, flagStale string
	boxNF, boxUn, boxStale    any

	configHash string // part of the snapshot schema hash
}

func newInstance(def *definition, settings Settings, bindings []Binding, log Logger, m *metricSet, clock func() time.Time) *instance {
	in := &instance{
		def: def, name: def.name, labels: []string{def.name}, settings: settings, bindings: bindings,
		defaults: defaultsFor(def.outs), log: log, m: m, clock: clock,
		flagNF: def.name, flagUn: def.name + FlagSuffixUnavailable, flagStale: def.name + FlagSuffixStale,
	}
	in.boxNF, in.boxUn, in.boxStale = in.flagNF, in.flagUn, in.flagStale
	for _, b := range bindings {
		bb := boundBinding{prefix: b.Prefix}
		for _, f := range def.keys {
			bb.keys = append(bb.keys, newBoundKey(b.Key[f.name]))
		}
		for _, o := range def.outs {
			bb.cols = append(bb.cols, b.Prefix+o.name)
		}
		in.bound = append(in.bound, bb)
	}
	return in
}

func (in *instance) degrade(why string) {
	if in.degraded == "" {
		in.degraded = why
	}
}

// guard keeps a panic (the SDK's own, a logger's or a metrics adapter's) from
// ending the process or a background loop.
func (in *instance) guard(what string, f func()) {
	defer func() {
		if r := recover(); r != nil {
			in.log.Errorf("enricher %s: recovered from a panic while %s: %v", in.name, what, r)
		}
	}()
	f()
}

func (in *instance) now() int64 { return in.clock().UnixNano() }

type boundBinding struct {
	prefix string
	keys   []boundKey
	cols   []string
}

type boundKey struct {
	col        string
	ifindex    bool   // the text "0" also means "not reported"
	producer   string // flag of the processor that fills col
	producerUn string
	sibling    string // ifindex column whose 0 explains an empty col

	// Set when col is another enricher's output: that enricher and binding.
	upstream  *instance
	upBinding int
}

func newBoundKey(col string) boundKey {
	k := boundKey{col: col, ifindex: strings.HasSuffix(col, "if_index")}
	k.setProducer(coreProducers[col])
	for _, side := range []string{"in", "out"} {
		for _, f := range []string{"name", "description", "boundary"} {
			if col == side+"_if_"+f {
				k.sibling = side + "_if_index"
			}
		}
	}
	return k
}

func (k *boundKey) setProducer(p string) {
	if p != "" {
		k.producer, k.producerUn = p, p+FlagSuffixUnavailable
	}
}

type keyStatus uint8

const (
	keyOK         keyStatus = iota
	keySkip                 // not reported by definition: no lookup, no flag
	keyDependency           // empty although it should not be
	keyBad                  // the row value cannot be a key
)

// extract builds the key of binding b from row into the K struct at p. It must
// stay a direct call: p points into the caller's stack.
func (in *instance) extract(row Row, b *boundBinding, p unsafe.Pointer) keyStatus {
	status := keyOK
	keys := in.def.keys
	for i := range keys {
		f := &keys[i]
		c := &b.keys[i]
		q := unsafe.Add(p, f.offset)
		v := row[c.col]
		empty := false
		switch f.kind {
		case kIP:
			switch s := v.(type) {
			case string:
				ip, err := parseIP(s)
				if err != nil {
					status = max(status, keyBad)
					continue
				}
				if !ip.IsValid() {
					return keySkip
				}
				*(*IP)(q) = ip
			case nil:
				empty = true
			default:
				status = max(status, keyBad)
			}
		case kString:
			s, ok := v.(string)
			if !ok && v != nil {
				n, isNum := numberText(v)
				if !isNum {
					status = max(status, keyBad)
					continue
				}
				if n == "0" {
					return keySkip
				}
				s = n
			}
			if c.ifindex && s == "0" {
				return keySkip
			}
			if f.memo != nil {
				s = f.memo.apply(s, f.fns)
			}
			*(*string)(q) = s
			empty = s == ""
		case kUint:
			if v == nil || v == "" {
				empty = true
				break
			}
			n, ok := toUint(v)
			if !ok {
				status = max(status, keyBad)
				continue
			}
			if n == 0 {
				return keySkip
			}
			*(*uint64)(q) = n
		}
		if empty {
			if c.notReported(row, v) {
				return keySkip
			}
			status = max(status, keyDependency)
		}
	}
	return status
}

// notReported decides about an empty key (design 5.4). An empty string in a
// column no processor fills is the flow not reporting it. A column that is
// absent, or that a processor should have filled, is a failed dependency unless
// that processor's silence is explained.
func (c *boundKey) notReported(row Row, v any) bool {
	if v != nil && c.producer == "" {
		return true
	}
	return c.explainsEmpty(row)
}

// explainsEmpty reports that col is legitimately empty for this row: the
// processor that fills it already flagged the flow, or had nothing to look up.
func (c *boundKey) explainsEmpty(row Row) bool {
	if c.producer != "" && hasFlag(row, c.producer, c.producerUn) {
		return true
	}
	if c.sibling != "" {
		if n, ok := toUint(row[c.sibling]); ok && n == 0 {
			return true
		}
	}
	if c.upstream == nil {
		return false
	}
	// The upstream enricher flags nothing when it skips: apply its skip rules.
	keys := c.upstream.bound[c.upBinding].keys
	for i := range keys {
		k := &keys[i]
		v := row[k.col]
		// A numeric 0 is not reported; a text "0" only in a numeric field.
		if _, text := v.(string); !text || k.ifindex || c.upstream.def.keys[i].kind == kUint {
			if n, ok := toUint(v); ok && n == 0 {
				return true
			}
		}
		if c.upstream.def.keys[i].kind == kIP {
			if s, ok := v.(string); ok {
				if ip, err := parseIP(s); err == nil && !ip.IsValid() {
					return true
				}
				continue
			}
		}
		if (v == nil || v == "") && k.notReported(row, v) {
			return true
		}
	}
	return false
}

// numberText formats an integral row value for a string key field (e.g. an
// ifindex matched against a source's text field).
func numberText(v any) (string, bool) {
	if n, ok := v.(int64); ok && n < 0 {
		return strconv.FormatInt(n, 10), true
	}
	if _, isText := v.(string); isText {
		return "", false
	}
	n, ok := toUint(v)
	if !ok {
		return "", false
	}
	return strconv.FormatUint(n, 10), true
}

// hasFlag reports whether enrich_missing holds a or b.
func hasFlag(row Row, a, b string) bool {
	switch l := row["enrich_missing"].(type) {
	case []any:
		for _, e := range l {
			if s, ok := e.(string); ok && (s == a || s == b) {
				return true
			}
		}
	case []string:
		for _, s := range l {
			if s == a || s == b {
				return true
			}
		}
	}
	return false
}

// write stores one entry's values in the binding's columns. Non-empty arrays are
// copied: a later processor may edit the row in place, never the cached value.
// (An empty one has no element or capacity to edit.) Scalars are immutable, so
// their boxed form is shared and writing them does not allocate.
func (in *instance) write(row Row, b *boundBinding, vals []any) {
	for i, col := range b.cols {
		v := vals[i]
		if in.def.outs[i].kind == kStrings {
			if a := v.([]any); len(a) > 0 {
				c := make([]any, len(a))
				copy(c, a)
				v = c
			}
		}
		row[col] = v
	}
}

// flag appends one of the enricher's three flags to enrich_missing, at most once
// per flow, and counts the flow the first time.
func (in *instance) flag(row Row, flag string, boxed any, why reason, st *batchStats) {
	var list []any
	switch l := row["enrich_missing"].(type) {
	case []any:
		list = l
	case []string:
		for _, s := range l {
			list = append(list, s)
		}
	}
	flagged := false
	for _, e := range list {
		s, ok := e.(string)
		if !ok {
			continue
		}
		if s == flag {
			return
		}
		flagged = flagged || s == in.flagNF || s == in.flagUn || s == in.flagStale
	}
	// Always a new backing array: the old one may be shared between messages.
	out := make([]any, len(list), len(list)+1)
	copy(out, list)
	row["enrich_missing"] = append(out, boxed)
	if !flagged {
		st.misses++
	}
	switch flag {
	case in.flagUn:
		st.unavailable[why]++
	case in.flagStale:
		st.stale++
	}
}

func (in *instance) flagNotFound(row Row, st *batchStats) {
	in.flag(row, in.flagNF, in.boxNF, rNone, st)
}
func (in *instance) flagStaleValue(row Row, st *batchStats) {
	in.flag(row, in.flagStale, in.boxStale, rNone, st)
}
func (in *instance) flagUnavailable(row Row, why reason, st *batchStats) {
	in.flag(row, in.flagUn, in.boxUn, why, st)
}

func (in *instance) listedStaleAfter() time.Duration {
	if in.settings.StaleAfter > 0 {
		return in.settings.StaleAfter
	}
	return 2 * in.settings.SyncInterval
}

func (in *instance) lookupStaleAfter() time.Duration {
	if in.settings.StaleAfter > 0 {
		return in.settings.StaleAfter
	}
	return in.settings.TTL
}
