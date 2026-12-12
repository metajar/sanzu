package flow

import (
	"bytes"
	"fmt"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/dynamicpb"
)

// pad encodes v as a varint of k bytes (non-minimal when k is more than it needs).
func pad(v uint64, k int) []byte {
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

// TestScan: which valid FlowEnvelope encodings sanzu_protobuf_check re-encodes (a field
// numbered 2^18 or more; a non-minimal tag or length where hyperpb reads), and that the
// re-encoding is canonical and keeps the known fields only.
func TestScan(t *testing.T) {
	md, err := messageDescriptor([]string{"../../../../connect/proto"}, "sanzu.FlowEnvelope")
	if err != nil {
		t.Fatal(err)
	}
	c := &check{md: md}
	// FlowMessage: sampling_rate (3) and src_addr (6, bytes)
	flowWith := func(tagK, lenK int) []byte {
		b := append(pad(protowire.EncodeTag(3, protowire.VarintType), tagK), 9)
		b = append(b, pad(protowire.EncodeTag(6, protowire.BytesType), tagK)...)
		return append(append(b, pad(4, lenK)...), 10, 0, 0, 1)
	}
	flow := flowWith(1, 1)
	envK := func(tagK, lenK int, flow []byte, after ...byte) []byte {
		b := append(pad(protowire.EncodeTag(1, protowire.BytesType), tagK), pad(uint64(len(flow)), lenK)...)
		return append(append(b, flow...), after...)
	}
	env := func(flow []byte, after ...byte) []byte { return envK(1, 1, flow, after...) }
	cat := func(bs ...[]byte) []byte { return bytes.Join(bs, nil) }
	varintK := func(num protowire.Number, k int) []byte {
		return append(pad(protowire.EncodeTag(num, protowire.VarintType), k), 1)
	}
	varint := func(num protowire.Number) []byte { return varintK(num, 1) }
	groupK := func(num protowire.Number, startK, endK int, inner []byte) []byte {
		return cat(pad(protowire.EncodeTag(num, protowire.StartGroupType), startK), inner, pad(protowire.EncodeTag(num, protowire.EndGroupType), endK))
	}
	group := func(num protowire.Number, inner []byte) []byte { return groupK(num, 1, 1, inner) }
	opaqueK := func(num protowire.Number, tagK, lenK int, inner []byte) []byte {
		return cat(pad(protowire.EncodeTag(num, protowire.BytesType), tagK), pad(uint64(len(inner)), lenK), inner)
	}
	opaque := func(num protowire.Number, inner []byte) []byte { return opaqueK(num, 1, 1, inner) }
	type tc struct {
		name            string
		b               []byte
		large, overlong bool
	}
	// The overlong cases use the unknown field 2 of FlowMessage (a 1-byte tag; 1000's takes 2).
	cases := []tc{
		{"canonical", env(flow), false, false},
		{"envelope 2^18-1", env(flow, varint(largeField-1)...), false, false},
		{"envelope 2^18", env(flow, varint(largeField)...), true, false},
		{"flow 2^18", env(cat(flow, varint(largeField))), true, false},
		{"flow max", env(cat(varint(protowire.MaxValidNumber), flow)), true, false},
		{"group in flow", env(cat(flow, group(1000, varint(largeField)))), true, false},
		{"group number", env(flow, group(largeField, varint(3))...), true, false},
		{"group in group", env(cat(flow, group(1000, group(1001, varint(largeField))))), true, false},
		{"unknown bytes field (opaque)", env(flow, opaque(1000, varint(largeField))...), false, false},
		{"unknown bytes field in flow (opaque)", env(cat(flow, opaque(1000, varintK(5, 10)))), false, false},
		{"2^22, 4-byte tag (minimal)", env(cat(flow, varint(1<<22))), true, false},
	}
	for k := 2; k <= 10; k++ {
		cases = append(cases,
			tc{fmt.Sprintf("envelope tag %d", k), envK(k, 1, flow), false, true},
			tc{fmt.Sprintf("envelope length %d", k), envK(1, k, flow), false, true},
			tc{fmt.Sprintf("envelope unknown tag %d", k), env(flow, varintK(2, k)...), false, true},
			tc{fmt.Sprintf("flow tags %d", k), env(flowWith(k, 1)), false, true},
			tc{fmt.Sprintf("flow length %d", k), env(flowWith(1, k)), false, true},
			tc{fmt.Sprintf("flow unknown tag %d", k), env(cat(flow, varintK(2, k))), false, true},
			tc{fmt.Sprintf("flow unknown bytes tag %d", k), env(cat(flow, opaqueK(2, k, 1, []byte("xy")))), false, true},
			tc{fmt.Sprintf("flow unknown bytes length %d", k), env(cat(flow, opaqueK(2, 1, k, []byte("xy")))), false, true},
			tc{fmt.Sprintf("group start tag %d", k), env(cat(flow, groupK(2, k, 1, varint(3)))), false, true},
			tc{fmt.Sprintf("group end tag %d", k), env(cat(flow, groupK(2, 1, k, varint(3)))), false, true},
			tc{fmt.Sprintf("in group tag %d", k), env(cat(flow, group(1000, varintK(3, k)))), false, true},
		)
	}
	for k := 5; k <= 10; k++ {
		cases = append(cases, tc{fmt.Sprintf("2^22 tag %d", k), env(cat(flow, varintK(1<<22, k))), true, k > 4})
	}
	md2 := dynamicpb.NewMessage(md)
	for _, tc := range cases {
		if err := proto.Unmarshal(tc.b, md2); err != nil {
			t.Fatalf("%s: not valid protobuf (%v): %x", tc.name, err, tc.b)
		}
		if e := scan(tc.b, md); e.large != tc.large || e.overlong != tc.overlong {
			t.Errorf("%s: scan = %+v, want large %v overlong %v", tc.name, e, tc.large, tc.overlong)
		}
		nb, err := c.withoutUnknown(tc.b)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !bytes.Equal(nb, env(flow)) {
			t.Errorf("%s: re-encoded %x, want %x", tc.name, nb, env(flow))
		}
		if e := scan(nb, md); e.large || e.overlong {
			t.Errorf("%s: the re-encoding is not canonical: %+v", tc.name, e)
		}
	}
}
