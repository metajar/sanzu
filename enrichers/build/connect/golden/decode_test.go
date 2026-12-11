package golden

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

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
			outs, _ := compareFormsVars(t, root, extra, ins, 20)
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
