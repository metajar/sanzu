package flow

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

// TestHasLargeField: which valid FlowEnvelope encodings drop_large_unknown_fields re-encodes,
// and that the re-encoding keeps the known fields only.
func TestHasLargeField(t *testing.T) {
	md, err := messageDescriptor([]string{"../../../../connect/proto"}, "sanzu.FlowEnvelope")
	if err != nil {
		t.Fatal(err)
	}
	c := &check{md: md}
	flow := protowire.AppendVarint(protowire.AppendTag(nil, 3, protowire.VarintType), 9) // FlowMessage sampling_rate
	env := func(flow []byte, after ...byte) []byte {
		return append(protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), flow), after...)
	}
	varint := func(num protowire.Number) []byte {
		return protowire.AppendVarint(protowire.AppendTag(nil, num, protowire.VarintType), 1)
	}
	group := func(num protowire.Number, inner []byte) []byte {
		return protowire.AppendTag(append(protowire.AppendTag(nil, num, protowire.StartGroupType), inner...), num, protowire.EndGroupType)
	}
	opaque := func(num protowire.Number, inner []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, num, protowire.BytesType), inner)
	}
	cases := []struct {
		name string
		b    []byte
		want bool
	}{
		{"canonical", env(flow), false},
		{"envelope 2^18-1", env(flow, varint(largeField-1)...), false},
		{"envelope 2^18", env(flow, varint(largeField)...), true},
		{"flow 2^18", env(append(append([]byte(nil), flow...), varint(largeField)...)), true},
		{"flow max", env(append(varint(protowire.MaxValidNumber), flow...)), true},
		{"group in flow", env(append(append([]byte(nil), flow...), group(1000, varint(largeField))...)), true},
		{"group number", env(flow, group(largeField, varint(3))...), true},
		{"unknown bytes field (opaque)", env(flow, opaque(1000, varint(largeField))...), false},
	}
	for _, tc := range cases {
		if got := hasLargeField(tc.b, md); got != tc.want {
			t.Errorf("%s: hasLargeField = %v, want %v", tc.name, got, tc.want)
		}
		nb, err := c.withoutUnknown(tc.b)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !bytes.Equal(nb, env(flow)) {
			t.Errorf("%s: re-encoded %x, want %x", tc.name, nb, env(flow))
		}
	}
}
