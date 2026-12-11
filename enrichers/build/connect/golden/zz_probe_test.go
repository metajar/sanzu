package golden

import (
	"bytes"
	"strings"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"
	"google.golang.org/protobuf/encoding/protowire"
)

type pf struct {
	num protowire.Number
	typ protowire.Type
	raw []byte // value bytes (after the tag)
}

func fields(b []byte) []pf {
	var fs []pf
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		b = b[n:]
		m := protowire.ConsumeFieldValue(num, typ, b)
		fs = append(fs, pf{num, typ, b[:m]})
		b = b[m:]
	}
	return fs
}

func overlong(v uint64, extra int) []byte {
	b := protowire.AppendVarint(nil, v)
	if extra == 0 {
		return b
	}
	b[len(b)-1] |= 0x80
	for i := 1; i < extra; i++ {
		b = append(b, 0x80)
	}
	return append(b, 0x00)
}

func TestZZProbe(t *testing.T) {
	g := goldenRaw(t)[5].raw
	l, n := protowire.ConsumeVarint(g)
	msg := g[n : n+int(l)]
	fs := fields(msg)
	enc := func(fs []pf, tagExtra map[int]int) []byte {
		var b []byte
		for i, f := range fs {
			b = append(b, overlong(protowire.EncodeTag(f.num, f.typ), tagExtra[i])...)
			b = append(b, f.raw...)
		}
		return b
	}
	unk := func(num protowire.Number, typ protowire.Type) []byte {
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
		case protowire.StartGroupType:
			b = append(b, protowire.AppendTag(nil, 1, protowire.VarintType)...)
			b = append(b, 1)
			return protowire.AppendTag(b, num, protowire.EndGroupType)
		}
		return b
	}
	cases := map[string][]byte{"base": msg}
	for _, num := range []protowire.Number{1000, 1 << 18, 1 << 21, 1<<25 - 1, 1 << 25, 1<<29 - 1} {
		for _, typ := range []protowire.Type{protowire.VarintType, protowire.Fixed32Type, protowire.Fixed64Type, protowire.BytesType, protowire.StartGroupType} {
			u := unk(num, typ)
			cases["unk_end_"+itoa(int(num))+"_wt"+itoa(int(typ))] = append(append([]byte(nil), msg...), u...)
			cases["unk_start_"+itoa(int(num))+"_wt"+itoa(int(typ))] = append(append([]byte(nil), u...), msg...)
		}
	}
	for i := range fs {
		for _, e := range []int{1, 4} {
			cases["tag_overlong_f"+itoa(int(fs[i].num))+"_+"+itoa(e)] = enc(fs, map[int]int{i: e})
		}
		if fs[i].typ == protowire.VarintType {
			v, _ := protowire.ConsumeVarint(fs[i].raw)
			c := append([]pf(nil), fs...)
			c[i].raw = overlong(v, 3)
			cases["val_overlong_f"+itoa(int(fs[i].num))] = enc(c, nil)
		}
		if fs[i].typ == protowire.BytesType {
			v, k := protowire.ConsumeVarint(fs[i].raw)
			c := append([]pf(nil), fs...)
			c[i].raw = append(overlong(v, 2), fs[i].raw[k:]...)
			cases["len_overlong_f"+itoa(int(fs[i].num))] = enc(c, nil)
		}
	}
	rev := append([]pf(nil), fs...)
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	cases["reversed"] = enc(rev, nil)
	cases["dup_all"] = append(append([]byte(nil), msg...), msg...)
	root, _ := copyRoot(t)
	var ref []byte
	for _, mode := range modes {
		for name, m := range cases {
			rec := append(protowire.AppendVarint(nil, uint64(len(m))), m...)
			var outs []out
			send, stop, _ := newPipelineAt(t, "1", mode, root, func(o out) { outs = append(outs, o) })
			send(service.MessageBatch{rawIn{raw: rec, part: 0, off: int64(1), key: "k"}.message()})
			stop()
			o := outs[0]
			if name == "base" {
				ref = o.Body
			}
			status := "ok"
			switch {
			case o.Errored && strings.Contains(o.Err, "hyperpb"):
				status = "HYPERPB-REJECTS " + o.Err[strings.Index(o.Err, "hyperpb"):]
			case o.Errored:
				status = "official rejects: " + o.Err
			case ref != nil && !bytes.Equal(o.Body, ref) && name != "dup_all" && name != "reversed":
				status = "DECODED DIFFERENTLY"
			}
			if status != "ok" {
				t.Logf("%-8s %-28s %s", mode, name, status)
			}
		}
	}
}

func itoa(i int) string {
	return strings.TrimSpace(strings.Replace(string(rune('0'))+"", "0", "", 1)) + fmtI(i)
}
func fmtI(i int) string {
	if i == 0 {
		return "0"
	}
	s := ""
	for ; i > 0; i /= 10 {
		s = string(rune('0'+i%10)) + s
	}
	return s
}
