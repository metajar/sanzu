package golden

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"

	"google.golang.org/protobuf/encoding/protowire"
)

// keepVar switches sanzu_protobuf_check's drop_large_unknown_fields off (connect/processors/flow.yaml:
// on by default), as it was before.
var keepVar = map[string]string{"SANZU_PROTOBUF_DROP_LARGE_UNKNOWN": "false"}

// unknownField encodes an unknown field numbered num, of wire type typ.
func unknownField(num protowire.Number, typ protowire.Type) []byte {
	b := protowire.AppendTag(nil, num, typ)
	switch typ {
	case protowire.VarintType:
		return protowire.AppendVarint(b, 7)
	case protowire.Fixed32Type:
		return protowire.AppendFixed32(b, 7)
	case protowire.Fixed64Type:
		return protowire.AppendFixed64(b, 7)
	case protowire.BytesType:
		return protowire.AppendBytes(b, []byte("xy"))
	default: // a group holding one varint field
		b = protowire.AppendVarint(protowire.AppendTag(b, 3, protowire.VarintType), 1)
		return protowire.AppendTag(b, num, protowire.EndGroupType)
	}
}

// largeFieldRecords: a golden record, then the same record with one more unknown field
// (numbered 2^18 and more, and 1000 as a control): in the FlowMessage before and after its
// fields, at the envelope's level after the FlowMessage, and as the inner field of an unknown
// group. Every one is valid protobuf, and decodes as the first.
func largeFieldRecords(t testing.TB) (ins []rawIn, names []string) {
	g := goldenRaw(t)[5].raw
	l, n := protowire.ConsumeVarint(g)
	msg := g[n : n+int(l)]
	add := func(name string, raw []byte) {
		ins = append(ins, rawIn{raw: raw, part: 0, off: int64(7), key: "k"})
		names = append(names, name)
	}
	record := func(m []byte) []byte { return append(protowire.AppendVarint(nil, uint64(len(m))), m...) }
	add("base", g)
	wts := []protowire.Type{protowire.VarintType, protowire.Fixed32Type, protowire.Fixed64Type, protowire.BytesType, protowire.StartGroupType}
	for _, num := range []protowire.Number{1000, 1 << 18, 1<<22 - 1, 1 << 22, 1<<25 - 1, 1 << 25, protowire.MaxValidNumber} {
		for _, wt := range wts {
			u := unknownField(num, wt)
			add(fmt.Sprintf("flow_end/%d/wt%d", num, wt), record(append(append([]byte(nil), msg...), u...)))
			add(fmt.Sprintf("flow_start/%d/wt%d", num, wt), record(append(append([]byte(nil), u...), msg...)))
		}
		// envelope level: after the length-prefixed FlowMessage
		add(fmt.Sprintf("envelope/%d", num), append(append([]byte(nil), g...), unknownField(num, protowire.VarintType)...))
		// inside an unknown group (number 1000)
		grp := protowire.AppendTag(nil, 1000, protowire.StartGroupType)
		grp = append(grp, unknownField(num, protowire.VarintType)...)
		grp = protowire.AppendTag(grp, 1000, protowire.EndGroupType)
		add(fmt.Sprintf("in_group/%d", num), record(append(append([]byte(nil), msg...), grp...)))
	}
	return ins, names
}

// testLargeUnknownFields (TestDifferential): records with an unknown field numbered 2^22 or
// more are rejected by hyperpb (the protobuf processor on amd64/arm64) though they are valid.
// With drop_large_unknown_fields off (as before) both forms error them alike; with it on (the
// default), both decode every one as the record without that field.
func testLargeUnknownFields(t *testing.T) {
	root, _ := copyRoot(t)
	ins, names := largeFieldRecords(t)
	for _, setting := range []string{"off", "on"} {
		t.Run(setting, func(t *testing.T) {
			var extra map[string]string
			if setting == "off" {
				extra = keepVar
			}
			outs, m := compareFormsVars(t, root, extra, ins, 20)
			want := map[string]int{}
			for _, name := range names {
				f := strings.Split(name, "/")
				if num, _ := strconv.Atoi(f[min(1, len(f)-1)]); setting == "on" && num >= 1<<18 {
					want["large_field_number"]++
				}
			}
			if got := byReason(m, "sanzu_protobuf_reencoded_total"); !maps.Equal(got, want) {
				t.Errorf("sanzu_protobuf_reencoded_total %v, want %v", got, want)
			}
			var rejected []string
			for i, o := range outs {
				if o.Errored {
					rejected = append(rejected, names[i])
					if setting == "on" || !strings.Contains(o.Err, "hyperpb") {
						t.Errorf("%s: errored: %s", names[i], o.Err)
					}
					continue
				}
				if !bytes.Equal(o.Body, outs[0].Body) {
					t.Errorf("%s: decoded differently from the record without the field:\n  %s\n  %s", names[i], o.Body, outs[0].Body)
				}
			}
			if setting == "off" {
				t.Logf("operator %s: %d of %d records rejected: %v", protobufOp, len(rejected), len(ins), rejected)
			}
		})
	}
}

// padVarint encodes v as a varint of exactly k bytes, non-minimal when k is more than
// protowire.SizeVarint(v) (redundant 0x80 groups, then a final 0x00).
func padVarint(v uint64, k int) []byte {
	k = max(k, protowire.SizeVarint(v))
	b := make([]byte, k)
	for i := range b {
		b[i] = byte(v & 0x7f)
		v >>= 7
		if i < k-1 {
			b[i] |= 0x80
		}
	}
	return b
}

// wireField is one field of an encoded message: v is its value as encoded (for a
// length-delimited field, its content without the length).
type wireField struct {
	num protowire.Number
	typ protowire.Type
	v   []byte
}

func splitFields(t testing.TB, b []byte) []wireField {
	var fs []wireField
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			t.Fatal(protowire.ParseError(n))
		}
		b = b[n:]
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			t.Fatal(protowire.ParseError(m))
		}
		v := b[:m]
		if typ == protowire.BytesType {
			v, _ = protowire.ConsumeBytes(v)
		}
		fs = append(fs, wireField{num, typ, v})
		b = b[m:]
	}
	return fs
}

// encode writes f with its tag in tagK bytes and its varint value or length in valK bytes
// (0, or less than needed: minimal).
func (f wireField) encode(tagK, valK int) []byte {
	b := padVarint(protowire.EncodeTag(f.num, f.typ), tagK)
	switch f.typ {
	case protowire.VarintType:
		v, _ := protowire.ConsumeVarint(f.v)
		return append(b, padVarint(v, valK)...)
	case protowire.BytesType:
		return append(append(b, padVarint(uint64(len(f.v)), valK)...), f.v...)
	}
	return append(b, f.v...)
}

// overlongRecords: a golden record, then the same record with non-minimal (overlong) tags,
// lengths or values of 2 to 10 bytes: on its FlowMessage's known fields (first, last, all), on
// an unknown field (number 2) before or after them, on the length of a known and of an unknown
// bytes field, on the record's own length prefix (FlowEnvelope.flow's length), on fields of
// FlowEnvelope after the FlowMessage, on an unknown group and the field inside it, and on an
// unknown field numbered 2^22. Every one is valid protobuf (the official runtime accepts it) and
// decodes as the first. Every one but value/* has an overlong tag or length, so
// sanzu_protobuf_check re-encodes it.
func overlongRecords(t testing.TB) (ins []rawIn, names []string) {
	g := goldenRaw(t)[5].raw
	l, n := protowire.ConsumeVarint(g)
	msg := g[n : n+int(l)]
	fs := splitFields(t, msg)
	add := func(name string, raw []byte) {
		ins = append(ins, rawIn{raw: raw, part: 0, off: int64(7), key: "k"})
		names = append(names, name)
	}
	record := func(m []byte) []byte { return append(protowire.AppendVarint(nil, uint64(len(m))), m...) }
	// build re-encodes msg with field i's tag and value in tagK(i) and valK(i) bytes.
	build := func(tagK, valK func(i int, f wireField) int) []byte {
		var m []byte
		for i, f := range fs {
			m = append(m, f.encode(tagK(i, f), valK(i, f))...)
		}
		return m
	}
	none := func(int, wireField) int { return 0 }
	firstOf := func(typ protowire.Type) int {
		for i, f := range fs {
			if f.typ == typ {
				return i
			}
		}
		t.Fatalf("golden record 5 has no field of wire type %d", typ)
		return -1
	}
	bytesField, varintField := firstOf(protowire.BytesType), firstOf(protowire.VarintType)
	if protowire.SizeTag(fs[0].num) > 1 || len(fs[bytesField].v) > 127 {
		t.Fatal("golden record 5: expected a first field with a 1-byte tag and a short bytes field")
	}
	if m := build(none, none); !bytes.Equal(m, msg) {
		t.Fatalf("golden record 5 is not minimally encoded:\n  %x\n  %x", m, msg)
	}
	add("base", g)
	unknown := func(num protowire.Number, typ protowire.Type, k int) []byte {
		v := []byte{7}
		if typ == protowire.BytesType {
			v = []byte("xy")
		}
		return wireField{num, typ, v}.encode(k, 0)
	}
	for k := 2; k <= 10; k++ {
		at := func(j int) func(i int, f wireField) int {
			return func(i int, f wireField) int {
				if i == j || j < 0 {
					return k
				}
				return 0
			}
		}
		add(fmt.Sprintf("tag/first/%d", k), record(build(at(0), none)))
		if k > protowire.SizeTag(fs[len(fs)-1].num) {
			add(fmt.Sprintf("tag/last/%d", k), record(build(at(len(fs)-1), none)))
		}
		add(fmt.Sprintf("tag/all/%d", k), record(build(at(-1), none)))
		add(fmt.Sprintf("tag/unknown_first/%d", k), record(append(unknown(2, protowire.VarintType, k), msg...)))
		add(fmt.Sprintf("tag/unknown_last/%d", k), record(append(append([]byte(nil), msg...), unknown(2, protowire.VarintType, k)...)))
		if k > protowire.SizeTag(1<<22) { // overlong (a 4-byte tag is testLargeUnknownFields's)
			add(fmt.Sprintf("tag/unknown_large/%d", k), record(append(append([]byte(nil), msg...), unknown(1<<22, protowire.VarintType, k)...)))
		}
		add(fmt.Sprintf("len/known/%d", k), record(build(none, at(bytesField))))
		add(fmt.Sprintf("len/unknown/%d", k), record(append(append([]byte(nil), msg...), wireField{201, protowire.BytesType, []byte("xy")}.encode(0, k)...)))
		add(fmt.Sprintf("value/%d", k), record(build(none, at(varintField))))
		add(fmt.Sprintf("envelope/len/%d", k), append(padVarint(uint64(len(msg)), k), msg...))
		// FlowEnvelope.flow again, empty (merged into the first: no change), with an overlong tag
		add(fmt.Sprintf("envelope/flow_tag/%d", k), append(append(append([]byte(nil), g...), padVarint(protowire.EncodeTag(1, protowire.BytesType), k)...), 0))
		add(fmt.Sprintf("envelope/unknown/%d", k), append(append([]byte(nil), g...), unknown(2, protowire.VarintType, k)...))
		grp := append(padVarint(protowire.EncodeTag(1000, protowire.StartGroupType), k), unknown(3, protowire.VarintType, k)...)
		grp = append(grp, padVarint(protowire.EncodeTag(1000, protowire.EndGroupType), k)...)
		add(fmt.Sprintf("group/%d", k), record(append(append([]byte(nil), msg...), grp...)))
	}
	return ins, names
}

// testOverlong (TestDifferential): valid records with non-minimal tags, lengths or values
// (overlongRecords) decode, in both forms and whatever drop_large_unknown_fields is set to, as
// the record without them: none goes to the DLQ. Also with the to_json operator (Bento's).
func testOverlong(t *testing.T) {
	root, _ := copyRoot(t)
	ins, names := overlongRecords(t)
	for _, c := range []struct{ op, setting string }{{"decode", "off"}, {"decode", "on"}, {"to_json", "on"}} {
		setting := c.setting
		t.Run(c.op+"/"+setting, func(t *testing.T) {
			protobufOp = c.op
			defer func() { protobufOp = "decode" }()
			var extra map[string]string
			if setting == "off" {
				extra = keepVar
			}
			outs, m := compareFormsVars(t, root, extra, ins, 20)
			want := map[string]int{}
			for _, name := range names[1:] {
				if !strings.HasPrefix(name, "value/") {
					want["overlong_varint"]++
				}
			}
			if got := byReason(m, "sanzu_protobuf_reencoded_total"); !maps.Equal(got, want) {
				t.Errorf("sanzu_protobuf_reencoded_total %v, want %v", got, want)
			}
			var rejected []string
			for i, o := range outs {
				switch {
				case o.Errored:
					rejected = append(rejected, names[i])
					t.Errorf("%s (%x): errored: %s", names[i], ins[i].raw, o.Err)
				case !bytes.Equal(o.Body, outs[0].Body):
					t.Errorf("%s: decoded differently from the record without the change:\n  %s\n  %s", names[i], o.Body, outs[0].Body)
				}
			}
			if len(rejected) > 0 {
				t.Logf("operator %s, drop_large_unknown_fields %s: %d of %d records errored: %v", protobufOp, setting, len(rejected), len(ins), rejected)
			}
		})
	}
}

// newDecodeOnly builds decode_prepare and Connect's protobuf processor (operator op) of
// flow_bloblang, with sanzu_protobuf_check (drop_large_unknown_fields on) between them if check:
// decode returns the decoded message, or the error. It shows what the check changes in what
// the protobuf processor (hyperpb) makes of a record on its own.
func newDecodeOnly(t testing.TB, root, op string, check bool) (decode func(raw []byte) (out, error)) {
	proto := filepath.Join(root, "proto")
	steps := "  - mapping: 'root = \"\\n\" + content().string()'\n"
	if check {
		steps += fmt.Sprintf("  - sanzu_protobuf_check: {message: sanzu.FlowEnvelope, import_paths: [%q], drop_large_unknown_fields: true}\n", proto)
	}
	steps += fmt.Sprintf("  - protobuf: {operator: %s, message: sanzu.FlowEnvelope, import_paths: [%q]}\n", op, proto)
	sb := service.NewStreamBuilder()
	if err := sb.SetYAML("input:\n  inproc: golden_unused\noutput:\n  drop: {}\npipeline:\n  processors:\n" + steps); err != nil {
		t.Fatal(err)
	}
	if err := sb.SetLoggerYAML(`level: NONE`); err != nil {
		t.Fatal(err)
	}
	send, err := sb.AddBatchProducerFunc()
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var got []out
	if err := sb.AddBatchConsumerFunc(func(_ context.Context, b service.MessageBatch) error {
		mu.Lock()
		defer mu.Unlock()
		for _, m := range b {
			body, err := m.AsBytes()
			if err != nil {
				return err
			}
			o := out{Body: append([]byte(nil), body...)}
			if e := m.GetError(); e != nil {
				o.Errored, o.Err = true, e.Error()
			}
			got = append(got, o)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	stream, err := sb.Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- stream.Run(ctx) }()
	t.Cleanup(func() {
		defer cancel()
		if err := stream.StopWithin(time.Minute); err != nil {
			t.Errorf("stop: %v", err)
		}
		<-errc
	})
	return func(raw []byte) (out, error) {
		mu.Lock()
		got = got[:0]
		mu.Unlock()
		if err := send(ctx, service.MessageBatch{service.NewMessage(append([]byte(nil), raw...))}); err != nil {
			return out{}, err
		}
		mu.Lock()
		defer mu.Unlock()
		if len(got) != 1 {
			return out{}, fmt.Errorf("%d outputs", len(got))
		}
		return got[0], nil
	}
}

// TestCheckChangesNoDecoding: on records the protobuf processor decodes without
// sanzu_protobuf_check (golden, generated, overlongRecords, largeFieldRecords, and values the
// official runtime and hyperpb could read differently), the check changes nothing it decodes,
// with either operator. (FuzzFlow checks the same on its records.)
func TestCheckChangesNoDecoding(t *testing.T) {
	root, _ := copyRoot(t)
	var raws [][]byte
	for _, in := range goldenRaw(t) {
		raws = append(raws, in.raw)
	}
	for _, in := range genInputs(t, 11, 300) {
		raws = append(raws, in.raw)
	}
	ol, _ := overlongRecords(t)
	lf, _ := largeFieldRecords(t)
	for _, in := range append(ol, lf...) {
		raws = append(raws, in.raw)
	}
	// Values the two runtimes could read differently, each with and without an overlong tag
	// (which makes the check re-encode the record): a uint32 field (in_if, 10) and an enum (type,
	// 1) beyond 32 bits or negative, a field twice, packed and unpacked repeated fields.
	g := goldenRaw(t)[5].raw
	l, n := protowire.ConsumeVarint(g)
	msg := g[n : n+int(l)]
	vf := func(num protowire.Number, v uint64) []byte {
		return protowire.AppendVarint(protowire.AppendTag(nil, num, protowire.VarintType), v)
	}
	packed := func(num protowire.Number, vs ...uint64) []byte {
		var p []byte
		for _, v := range vs {
			p = protowire.AppendVarint(p, v)
		}
		return protowire.AppendBytes(protowire.AppendTag(nil, num, protowire.BytesType), p)
	}
	for _, extra := range [][]byte{
		vf(10, 1<<40), vf(10, 1<<32+5), vf(10, math.MaxUint64), vf(1, 1<<40), vf(1, math.MaxUint64), vf(1, 1<<31), vf(1, 99),
		vf(3, 1), append(vf(3, 1), vf(3, 2)...), vf(9, 0),
		append(vf(101, 1<<33), vf(101, 4)...), packed(101, 1<<33, 4), packed(103, 1, 1<<40, 7), packed(104),
		protowire.AppendBytes(protowire.AppendTag(nil, 6, protowire.BytesType), nil),
	} {
		for _, over := range [][]byte{nil, {0x90, 0x80, 0x00, 1}} { // field 2 with a 3-byte tag
			m := append(append(append([]byte(nil), msg...), extra...), over...)
			raws = append(raws, append(protowire.AppendVarint(nil, uint64(len(m))), m...))
		}
	}
	for _, op := range []string{"decode", "to_json"} {
		t.Run(op, func(t *testing.T) {
			alone, checked := newDecodeOnly(t, root, op, false), newDecodeOnly(t, root, op, true)
			decoded := 0
			for _, raw := range raws {
				a, err := alone(raw)
				if err != nil {
					t.Fatal(err)
				}
				c, err := checked(raw)
				if err != nil {
					t.Fatal(err)
				}
				if a.Errored {
					continue
				}
				decoded++
				if c.Errored || !bytes.Equal(a.Body, c.Body) {
					t.Errorf("record %x: the check changes the decoding:\n  alone   %s\n  checked %v %q %s", raw, a.Body, c.Errored, c.Err, c.Body)
				}
			}
			t.Logf("%d of %d records decode without the check", decoded, len(raws))
		})
	}
}
