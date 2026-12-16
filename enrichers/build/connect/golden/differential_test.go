package golden

// The differential test: the same records through both forms of the hot path
// (CONNECT_PIPELINE=bloblang, the reference, and =native, sanzu_flow) must give the same bytes,
// errored flag, error text, metadata (DLQ bytes and sanzu_raw included) and enrich metric calls.
// Records: generated ones covering every FlowMessage field goflow2 fills (NetFlow v5/v9, IPFIX,
// sFlow), unknown enum values, IPv4/IPv6/bad address lengths, missing fields, zero and max values,
// encodings goflow2 does not write, odd metadata; plus the golden input. Scenarios: the fleet
// data; each data file missing or corrupt (degraded), repaired or removed while running; data in
// unusual shapes; GEOIP_DB_EPOCH
// forms; an enabled enricher and a broken enricher directory (enrich_plugins).
//
// Data reload: neither form reloads a data file it has read: the Bloblang path reads its files
// when Connect builds each enrich_*_core resource, at its first use. A core that fails to build
// (file missing or corrupt) is built again at every use until it succeeds, so a repaired file is
// picked up while running; sanzu_flow does the same when the file changes ("degraded/repaired").

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"
	"google.golang.org/protobuf/encoding/protowire"
)

// rawIn is one flows-raw record with its metadata as the input would set it.
type rawIn struct {
	raw       []byte
	part, off any // nil = absent
	key       string
	preErr    bool // already errored when it reaches the pipeline
}

func (in rawIn) message() *service.Message {
	m := service.NewMessage(append([]byte(nil), in.raw...))
	if in.part != nil {
		m.MetaSetMut("kafka_partition", in.part)
	}
	if in.off != nil {
		m.MetaSetMut("kafka_offset", in.off)
	}
	m.MetaSetMut("kafka_key", in.key)
	m.MetaSetMut("kafka_topic", topic)
	if in.preErr {
		m.SetError(errors.New("failed upstream"))
	}
	return m
}

// runRaw runs ins through one form, batches of `batch`, with the /connect tree at root.
func runRaw(t *testing.T, mode, root string, ins []rawIn, batch int) ([]out, map[string]seriesRec) {
	t.Helper()
	return runRawVars(t, mode, root, nil, ins, batch)
}

func runRawVars(t *testing.T, mode, root string, extra map[string]string, ins []rawIn, batch int) ([]out, map[string]seriesRec) {
	t.Helper()
	var got []out
	send, stop, m := newPipelineVars(t, "1", mode, root, extra, func(o out) { got = append(got, o) })
	for next := 0; next < len(ins); {
		end := min(next+batch, len(ins))
		mb := make(service.MessageBatch, 0, end-next)
		for _, in := range ins[next:end] {
			mb = append(mb, in.message())
		}
		if err := send(mb); err != nil {
			t.Fatal(err)
		}
		next = end
	}
	stop()
	if len(got) != len(ins) {
		t.Fatalf("%s: %d records in, %d out", mode, len(ins), len(got))
	}
	return got, m.snapshot()
}

// compareForms runs ins through both forms and reports every difference; it returns the native
// form's fallbacks by reason.
func compareForms(t *testing.T, root string, ins []rawIn, batch int) map[string]int {
	t.Helper()
	_, gotM := compareFormsVars(t, root, nil, ins, batch)
	fb := fallbacks(gotM)
	return fb
}

// compareFormsVars is compareForms with more config variables; it returns the outputs and the
// native form's metrics.
func compareFormsVars(t *testing.T, root string, extra map[string]string, ins []rawIn, batch int) ([]out, map[string]seriesRec) {
	t.Helper()
	ref, refM := runRawVars(t, "bloblang", root, extra, ins, batch)
	got, gotM := runRawVars(t, "native", root, extra, ins, batch)
	bad := 0
	for i := range ins {
		r, g := ref[i], got[i]
		if bytes.Equal(r.Body, g.Body) && r.Errored == g.Errored && r.Err == g.Err && r.Meta == g.Meta {
			continue
		}
		if bad++; bad <= 5 {
			t.Errorf("record %d (%s) differs:\n  bloblang errored=%v %q meta=%q\n    %s\n  native   errored=%v %q meta=%q\n    %s",
				i, hex.EncodeToString(ins[i].raw), r.Errored, r.Err, r.Meta, r.Body, g.Errored, g.Err, g.Meta, g.Body)
		}
	}
	if bad > 0 {
		t.Errorf("%d of %d records differ between the two forms", bad, len(ins))
	}
	if d := diffMetrics(refM, gotM, 5); len(d) > 0 {
		t.Errorf("enrich metrics differ:\n  %s", strings.Join(d, "\n  "))
	}
	return ref, gotM
}

// compareMidRun runs ins through both forms, calls between() (a data file change), runs ins
// again, and compares outputs and metrics.
func compareMidRun(t *testing.T, root string, ins []rawIn, between func()) {
	t.Helper()
	var mu sync.Mutex
	outs := map[string][]out{}
	type pipe struct {
		send func(service.MessageBatch) error
		stop func()
		m    *capture
	}
	pipes := map[string]pipe{}
	for _, mode := range modes {
		mode := mode
		send, stop, m := newPipelineAt(t, "1", mode, root, func(o out) { mu.Lock(); outs[mode] = append(outs[mode], o); mu.Unlock() })
		pipes[mode] = pipe{send, stop, m}
	}
	feed := func() {
		for _, mode := range modes {
			for next := 0; next < len(ins); next += 50 {
				mb := service.MessageBatch{}
				for _, in := range ins[next:min(next+50, len(ins))] {
					mb = append(mb, in.message())
				}
				if err := pipes[mode].send(mb); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	feed()
	between()
	feed()
	for _, mode := range modes {
		pipes[mode].stop()
	}
	ref, got := outs["bloblang"], outs["native"]
	if len(ref) != 2*len(ins) || len(got) != 2*len(ins) {
		t.Fatalf("%d records in, %d / %d out", 2*len(ins), len(ref), len(got))
	}
	bad := 0
	for i := range ref {
		r, g := ref[i], got[i]
		if bytes.Equal(r.Body, g.Body) && r.Errored == g.Errored && r.Err == g.Err && r.Meta == g.Meta {
			continue
		}
		if bad++; bad <= 3 {
			t.Errorf("output %d (run %d) differs:\n  bloblang %q %s\n  native   %q %s", i, i/len(ins)+1, r.Err, r.Body, g.Err, g.Body)
		}
	}
	if d := diffMetrics(pipes["bloblang"].m.snapshot(), pipes["native"].m.snapshot(), 5); len(d) > 0 {
		t.Errorf("enrich metrics differ:\n  %s", strings.Join(d, "\n  "))
	}
}

// --- record generation ---------------------------------------------------------------------

type pools struct {
	exporters [][]byte            // sampler addresses with fleet data
	ifaces    map[string][]uint64 // exporter (hex) -> if indexes with data
	addrs     [][]byte            // src/dst addresses of the golden input (own, private, public)
}

func addrOfText(s string) []byte {
	if v4, ok := strings.CutPrefix(s, "::ffff:"); ok {
		var b [4]byte
		if n, _ := fmt.Sscanf(v4, "%d.%d.%d.%d", &b[0], &b[1], &b[2], &b[3]); n == 4 {
			return b[:]
		}
	}
	h, err := hex.DecodeString(strings.ReplaceAll(s, ":", ""))
	if err != nil || len(h) != 16 {
		return nil
	}
	return h
}

func loadPools(t testing.TB) *pools {
	p := &pools{ifaces: map[string][]uint64{}}
	b, err := os.ReadFile("testdata/fleet/gen/interfaces.blobl")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, m := range regexp.MustCompile(`"([0-9a-f:.]+)/(\d+)":`).FindAllStringSubmatch(string(b), -1) {
		a := addrOfText(m[1])
		if a == nil {
			continue
		}
		var idx uint64
		fmt.Sscan(m[2], &idx)
		k := hex.EncodeToString(a)
		p.ifaces[k] = append(p.ifaces[k], idx)
		if !seen[k] {
			seen[k] = true
			p.exporters = append(p.exporters, a)
		}
	}
	sort.Slice(p.exporters, func(i, j int) bool { return bytes.Compare(p.exporters[i], p.exporters[j]) < 0 })
	for _, in := range readInputs(t) {
		raw := in.raw
		_, n := protowire.ConsumeVarint(raw)
		if n <= 0 {
			continue
		}
		for b := raw[n:]; len(b) > 0; {
			num, typ, n := protowire.ConsumeTag(b)
			if n < 0 {
				break
			}
			b = b[n:]
			n = protowire.ConsumeFieldValue(num, typ, b)
			if n < 0 {
				break
			}
			if (num == 6 || num == 7) && typ == protowire.BytesType {
				v, _ := protowire.ConsumeBytes(b)
				if len(v) == 4 || len(v) == 16 {
					p.addrs = append(p.addrs, append([]byte(nil), v...))
				}
			}
			b = b[n:]
		}
	}
	if len(p.exporters) < 10 || len(p.addrs) < 100 {
		t.Fatalf("pools too small: %d exporters, %d addresses", len(p.exporters), len(p.addrs))
	}
	return p
}

type pbField struct {
	num protowire.Number
	typ protowire.Type
	v   uint64 // varint / fixed value
	b   []byte // bytes value
}

func (f pbField) append(dst []byte) []byte {
	dst = protowire.AppendTag(dst, f.num, f.typ)
	switch f.typ {
	case protowire.VarintType:
		return protowire.AppendVarint(dst, f.v)
	case protowire.Fixed32Type:
		return protowire.AppendFixed32(dst, uint32(f.v))
	case protowire.Fixed64Type:
		return protowire.AppendFixed64(dst, f.v)
	}
	return protowire.AppendBytes(dst, f.b)
}

func pick[T any](r *rand.Rand, xs ...T) T { return xs[r.Intn(len(xs))] }

func randAddr(r *rand.Rand, p *pools) []byte {
	switch r.Intn(20) {
	case 0:
		return nil
	case 1: // special-purpose and edge ranges
		return pick(r, []byte{10, 1, 2, 3}, []byte{172, 31, 9, 9}, []byte{192, 168, 1, 1}, []byte{100, 64, 1, 9},
			[]byte{169, 254, 1, 1}, []byte{192, 0, 0, 7}, []byte{192, 0, 2, 1}, []byte{198, 18, 0, 1}, []byte{127, 0, 0, 1},
			[]byte{0, 0, 0, 0}, []byte{224, 0, 0, 1}, []byte{255, 255, 255, 255}, []byte{100, 128, 0, 1}, []byte{172, 32, 0, 1},
			addrOfText("fe80:0000:0000:0000:0000:0000:0000:0001"), addrOfText("febf:0000:0000:0000:0000:0000:0000:0001"),
			addrOfText("fec0:0000:0000:0000:0000:0000:0000:0001"), addrOfText("fd99:0000:0000:0000:0000:0000:0000:0001"),
			addrOfText("ff02:0000:0000:0000:0000:0000:0000:0001"), make([]byte, 16), addrOfText("0000:0000:0000:0000:0000:0000:0000:0001"),
			addrOfText("0000:0000:0000:0000:0000:ffff:0a01:0203"), addrOfText("0000:0000:0000:0000:0000:ffff:0808:0808"),
			addrOfText("2a00:1450:0000:0000:0000:0000:0000:0005"), addrOfText("0064:ff9b:0000:0000:0000:0000:0808:0808"))
	case 2: // random v4
		b := make([]byte, 4)
		r.Read(b)
		return b
	case 3: // random v6
		b := make([]byte, 16)
		r.Read(b)
		return b
	case 4: // the 16-byte form of a v4 address of the pool
		if a := p.addrs[r.Intn(len(p.addrs))]; len(a) == 4 {
			return append([]byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff}, a...)
		}
	}
	return p.addrs[r.Intn(len(p.addrs))]
}

func randU64(r *rand.Rand) uint64 {
	switch r.Intn(8) {
	case 0:
		return 0
	case 1:
		return math.MaxUint64
	case 2:
		return uint64(r.Intn(1000))
	case 3:
		return 1 << uint(r.Intn(64))
	}
	return r.Uint64() >> uint(r.Intn(64))
}

func randU32(r *rand.Rand) uint64 { return randU64(r) & math.MaxUint32 }

func randTime(r *rand.Rand) uint64 {
	const t0 = 1765000000 * 1000000000
	switch r.Intn(16) {
	case 0:
		return 0
	case 1:
		return pick[uint64](r, 999999999, 1000000000, 1999999999, math.MaxInt64, math.MaxInt64+1, math.MaxUint64,
			1<<62, 9223372036000000000, 9223372036854775000, 4294967296000000000, 4294967297999999999)
	case 2: // large times, where the float division of `secs` may round (k > 2^32 seconds)
		return uint64(r.Int63n(math.MaxInt64-1<<62)) + 1<<62
	case 3:
		return uint64(r.Int63())
	}
	return t0 + uint64(r.Int63n(1<<40))
}

// genFlow builds one FlowMessage (connect/proto/flow.proto) with goflow2-like content.
func genFlow(r *rand.Rand, p *pools) []pbField {
	var fs []pbField
	vi := func(num protowire.Number, v uint64) {
		if v != 0 || r.Intn(20) == 0 { // proto3 omits zero values; an explicit zero now and then
			fs = append(fs, pbField{num: num, typ: protowire.VarintType, v: v})
		}
	}
	by := func(num protowire.Number, b []byte) {
		if len(b) > 0 || r.Intn(20) == 0 {
			fs = append(fs, pbField{num: num, typ: protowire.BytesType, b: b})
		}
	}
	// type: the five names, unknown numbers now and then (negative = a 10-byte varint)
	typ := uint64(pick(r, 1, 2, 3, 4, 4, 4, 0))
	if r.Intn(25) == 0 {
		typ = pick[uint64](r, 5, 7, 99, math.MaxInt32, 1<<32+4, math.MaxUint64)
	}
	vi(1, typ)
	vi(110, randTime(r))
	vi(111, randTime(r))
	vi(112, randTime(r))
	vi(4, randU32(r))
	vi(3, pick(r, 0, 0, 1000, 1, 512, 4096, randU64(r)))
	exp := p.exporters[r.Intn(len(p.exporters))]
	if r.Intn(8) == 0 {
		exp = randAddr(r, p)
	}
	if r.Intn(200) == 0 {
		exp = make([]byte, pick(r, 1, 2, 5, 7, 15, 17, 20))
	}
	by(11, exp)
	src, dst := randAddr(r, p), randAddr(r, p)
	if r.Intn(150) == 0 {
		src = bytes.Repeat([]byte{1}, pick(r, 1, 3, 5, 7, 8, 12, 15, 17, 32))
	}
	if r.Intn(150) == 0 {
		dst = bytes.Repeat([]byte{3}, pick(r, 1, 3, 5, 7, 8, 12, 15, 17, 32))
	}
	by(6, src)
	by(7, dst)
	ifs := p.ifaces[hex.EncodeToString(exp)]
	ifIdx := func() uint64 {
		switch {
		case r.Intn(5) == 0:
			return 0
		case len(ifs) > 0 && r.Intn(4) > 0:
			return ifs[r.Intn(len(ifs))]
		case r.Intn(10) == 0:
			return math.MaxUint32
		}
		return uint64(r.Intn(1 << 20))
	}
	vi(18, ifIdx())
	vi(19, ifIdx())
	vi(9, randU64(r))
	vi(10, randU64(r))
	etype := uint64(pick(r, 2048, 2048, 34525, 0, 2054, 33024))
	vi(30, etype)
	small := func(max uint64) uint64 {
		if r.Intn(100) == 0 { // out of range for normalize's cast: a decode-stage error
			return max + 1 + uint64(r.Intn(1000))
		}
		return uint64(r.Int63n(int64(max) + 1))
	}
	vi(20, small(255))
	vi(21, small(65535))
	vi(22, small(65535))
	vi(23, small(255))
	vi(24, small(255))
	vi(26, small(65535))
	vi(27, randU64(r))
	vi(28, randU64(r))
	for _, n := range []protowire.Number{33, 34, 29, 25, 38, 31, 32, 37, 35, 36, 13, 16, 17, 70, 71, 106} {
		if r.Intn(3) == 0 {
			vi(n, randU32(r))
		}
	}
	as := func() uint64 {
		if r.Intn(2) == 0 {
			return 0
		}
		return pick(r, randU32(r), 64512, 4294967295, 15169)
	}
	vi(14, as())
	vi(15, as())
	if r.Intn(3) == 0 {
		by(12, randAddr(r, p))
	}
	if r.Intn(4) == 0 {
		by(100, randAddr(r, p))
	}
	// repeated fields: packed (proto3 default) or one field per element
	rep := func(num protowire.Number, n int, gen func() uint64) {
		if n == 0 {
			return
		}
		if r.Intn(3) > 0 {
			var b []byte
			for i := 0; i < n; i++ {
				b = protowire.AppendVarint(b, gen())
			}
			fs = append(fs, pbField{num: num, typ: protowire.BytesType, b: b})
			return
		}
		for i := 0; i < n; i++ {
			fs = append(fs, pbField{num: num, typ: protowire.VarintType, v: gen()})
		}
	}
	rep(101, r.Intn(3), func() uint64 { return randU32(r) })
	rep(102, r.Intn(4), func() uint64 { return randU32(r) })
	rep(80, r.Intn(3), func() uint64 { return uint64(r.Intn(256)) })
	rep(81, r.Intn(3), func() uint64 { return uint64(r.Intn(1 << 20)) })
	rep(103, r.Intn(5), func() uint64 { return uint64(pick(r, 0, 1, 2, 3, 4, 7, 99, 100)) })
	rep(104, r.Intn(4), func() uint64 { return uint64(r.Intn(1500)) })
	for i := r.Intn(3); i > 0; i-- {
		fs = append(fs, pbField{num: 82, typ: protowire.BytesType, b: randAddr(r, p)})
	}
	for i := r.Intn(3); i > 0; i-- {
		fs = append(fs, pbField{num: 105, typ: protowire.BytesType, b: randAddr(r, p)})
	}
	if r.Intn(2) == 0 { // goflow2 writes fields in number order; anything else is valid too
		sort.SliceStable(fs, func(i, j int) bool { return fs[i].num < fs[j].num })
	} else {
		r.Shuffle(len(fs), func(i, j int) { fs[i], fs[j] = fs[j], fs[i] })
	}
	return fs
}

func encodeFields(fs []pbField) []byte {
	var b []byte
	for _, f := range fs {
		b = f.append(b)
	}
	return b
}

func record(msg []byte) []byte { return append(protowire.AppendVarint(nil, uint64(len(msg))), msg...) }

// mangle applies an encoding goflow2 does not write (each still valid or invalid protobuf).
func mangle(r *rand.Rand, fs []pbField, msg []byte) []byte {
	switch r.Intn(14) {
	case 0: // unknown fields of every wire type
		for i := r.Intn(4) + 1; i > 0; i-- {
			// around the tag-length limits (2^4, 2^11, 2^18, 2^22, 2^25 field numbers)
			num := protowire.Number(pick(r, 2, 5, 8, 15, 16, 200, 1000, 2047, 2048, 50000, 262143, 262144,
				4194303, 4194304, 33554431, 33554432, 536870911))
			switch r.Intn(4) {
			case 0:
				msg = pbField{num: num, typ: protowire.VarintType, v: r.Uint64()}.append(msg)
			case 1:
				msg = pbField{num: num, typ: protowire.Fixed32Type, v: r.Uint64()}.append(msg)
			case 2:
				msg = pbField{num: num, typ: protowire.Fixed64Type, v: r.Uint64()}.append(msg)
			default:
				msg = pbField{num: num, typ: protowire.BytesType, b: []byte("x")}.append(msg)
			}
		}
		return record(msg)
	case 1: // a singular field twice (the last one wins in protobuf)
		if len(fs) > 0 {
			f := fs[r.Intn(len(fs))]
			if f.typ == protowire.VarintType {
				f.v = randU64(r)
			}
			return record(f.append(msg))
		}
	case 2: // a non-minimal varint (length prefix or a value)
		if r.Intn(2) == 0 {
			return append([]byte{byte(len(msg)) | 0x80, 0x80, 0}, msg...)[:0:0]
		}
		return record(append(protowire.AppendTag(msg, 9, protowire.VarintType), 0x81, 0x80, 0x00))
	case 3: // bytes after the FlowMessage
		return append(record(msg), pick(r, []byte{0x0a, 0x00}, []byte{0x12, 0x01, 0x05}, []byte{0x08}, []byte{0x0a, 0x02, 0x08, 0x02}, []byte{0x18, 0x01})...)
	case 4: // length prefix too short / too long
		rec := record(msg)
		if r.Intn(2) == 0 && len(msg) > 0 {
			return append(protowire.AppendVarint(nil, uint64(len(msg)-1)), msg...)
		}
		return rec[:len(rec)-1]
	case 5: // a known field with another wire type
		num := protowire.Number(pick(r, 1, 3, 6, 9, 11, 21, 110, 101))
		return record(pbField{num: num, typ: pick(r, protowire.Fixed32Type, protowire.Fixed64Type, protowire.BytesType, protowire.VarintType)}.append(msg))
	case 6: // groups and invalid wire types
		return record(append(msg, pick(r, []byte{0x0b, 0x0c}, []byte{0x0b}, []byte{0x0e, 0x01}, []byte{0x0f}, []byte{0x00, 0x01}, []byte{0x84, 0x01})...))
	case 7: // truncated in the middle
		if len(msg) > 2 {
			return record(msg[:r.Intn(len(msg)-1)+1])
		}
	case 8: // a FlowEnvelope-level field after the record (another `flow`, merged)
		extra := encodeFields([]pbField{{num: 9, typ: protowire.VarintType, v: 7}})
		return append(record(msg), append([]byte{0x0a}, protowire.AppendBytes(nil, extra)...)...)
	case 9: // random bytes
		b := make([]byte, r.Intn(40))
		r.Read(b)
		return b
	case 10: // a packed field with a broken element
		return record(append(protowire.AppendTag(msg, 101, protowire.BytesType), 2, 0x80, 0x80))
	}
	return record(msg)
}

func meta(r *rand.Rand, i int) (part, off any) {
	part, off = i%6, int64(1000+i)
	switch r.Intn(60) {
	case 0:
		part = nil
	case 1:
		off = nil
	case 2:
		part, off = "3", "0x10" // strings parse as Bloblang .int64() does
	case 3:
		off = "not a number" // normalize fails
	case 4:
		part = int64(2)
	case 5:
		off = uint64(7) // a type the native path hands over
	case 6:
		part = 1.0
	}
	return
}

// genInputs: n generated records (a few mangled), then fixed edge cases.
func genInputs(t testing.TB, seed int64, n int) []rawIn {
	r := rand.New(rand.NewSource(seed))
	p := loadPools(t)
	var ins []rawIn
	for i := 0; i < n; i++ {
		fs := genFlow(r, p)
		msg := encodeFields(fs)
		raw := record(msg)
		if r.Intn(12) == 0 {
			raw = mangle(r, fs, msg)
		}
		part, off := meta(r, i)
		ins = append(ins, rawIn{raw: raw, part: part, off: off, key: "k", preErr: r.Intn(500) == 0})
	}
	// fixed edge cases
	e := p.exporters[0]
	ifs := p.ifaces[hex.EncodeToString(e)]
	base := func() []pbField {
		return []pbField{
			{num: 1, typ: protowire.VarintType, v: 4}, {num: 110, typ: protowire.VarintType, v: 1765000000123456789},
			{num: 11, typ: protowire.BytesType, b: e}, {num: 6, typ: protowire.BytesType, b: []byte{10, 1, 2, 3}},
			{num: 7, typ: protowire.BytesType, b: []byte{8, 8, 8, 8}}, {num: 18, typ: protowire.VarintType, v: ifs[0]},
			{num: 19, typ: protowire.VarintType, v: ifs[len(ifs)-1]}, {num: 30, typ: protowire.VarintType, v: 2048},
			{num: 9, typ: protowire.VarintType, v: 1500}, {num: 10, typ: protowire.VarintType, v: 3},
		}
	}
	with := func(over ...pbField) []byte {
		fs := base()
		for _, o := range over {
			replaced := false
			for i := range fs {
				if fs[i].num == o.num {
					fs[i], replaced = o, true
				}
			}
			if !replaced {
				fs = append(fs, o)
			}
		}
		return record(encodeFields(fs))
	}
	v := func(num protowire.Number, x uint64) pbField {
		return pbField{num: num, typ: protowire.VarintType, v: x}
	}
	b := func(num protowire.Number, x []byte) pbField { return pbField{num: num, typ: protowire.BytesType, b: x} }
	edge := [][]byte{
		{0x00}, {}, {0x01}, {0x01, 0x00}, {0x02, 0x08, 0x00}, {0x80, 0x00}, {0x0a},
		with(), with(v(1, 0)), with(v(1, 5)), with(v(1, 255)), with(v(1, math.MaxInt32)),
		with(v(3, 0)), with(v(3, math.MaxUint64)), with(v(9, math.MaxUint64), v(10, math.MaxUint64)),
		with(v(110, math.MaxInt64)), with(v(110, math.MaxInt64+1)), with(v(111, 9223372036854775807)),
		with(v(112, 4294967297999999999)), with(v(110, 0), v(111, 0), v(112, 0)),
		with(v(21, 65535), v(22, 65536)), with(v(20, 255)), with(v(20, 256)), with(v(26, 65536)), with(v(23, 256)), with(v(24, 256)),
		with(v(14, math.MaxUint32), v(15, 0)), with(v(18, 0), v(19, 0)), with(v(18, math.MaxUint32)),
		with(b(11, nil)), with(b(11, []byte{1, 2, 3})), with(b(6, nil), b(7, nil)), with(b(6, make([]byte, 16)), b(7, []byte{0, 0, 0, 0})),
		with(v(30, 34525), b(6, addrOfText("fd10:0001:0001:0000:0000:0000:0000:0007")), b(7, addrOfText("2a00:1450:0000:0000:0000:0000:0000:0005"))),
		with(v(30, 0)), with(v(30, 2054)),
	}
	for i, raw := range edge {
		for _, m := range []struct{ part, off any }{{i % 6, int64(9000 + i)}, {nil, nil}} {
			ins = append(ins, rawIn{raw: raw, part: m.part, off: m.off, key: "edge"})
		}
	}
	return ins
}

func goldenRaw(t testing.TB) []rawIn {
	var ins []rawIn
	for _, in := range readInputs(t) {
		ins = append(ins, rawIn{raw: in.raw, part: in.Partition, off: in.Offset, key: in.Key})
	}
	return ins
}

// --- scenarios -----------------------------------------------------------------------------

// copyRoot makes a /connect tree whose data/gen is a writable copy of the fleet data.
// ownProcessors replaces root/processors (a link to the checkout's connect/processors) with a
// copy, for a test that edits or deletes processor files.
func ownProcessors(t testing.TB, root string) {
	t.Helper()
	dir := filepath.Join(root, "processors")
	src, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	es, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dir); err != nil { // the link only
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, e := range es {
		b, err := os.ReadFile(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, e.Name()), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func copyRoot(t testing.TB) (root, gen string) {
	root = connectRoot(t, repoRoot(t))
	gen = t.TempDir()
	src, err := filepath.Abs("testdata/fleet/gen")
	if err != nil {
		t.Fatal(err)
	}
	es, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range es {
		b, err := os.ReadFile(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(gen, e.Name()), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	link := filepath.Join(root, "data", "gen")
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(gen, link); err != nil {
		t.Fatal(err)
	}
	return root, gen
}

func edit(t *testing.T, path string, fn func(string) string) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	s := fn(string(b))
	if s == string(b) {
		t.Fatalf("%s: edit changed nothing", path)
	}
	if err := os.WriteFile(path, []byte(s), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestDifferential(t *testing.T) {
	gen := genInputs(t, 7, 12000)
	all := append(goldenRaw(t), gen...)

	t.Run("fleet", func(t *testing.T) {
		root, _ := copyRoot(t)
		fb := compareForms(t, root, all, 500)
		total := 0
		for _, n := range fb {
			total += n
		}
		t.Logf("%d records, native handed %d to flow_bloblang: %v", len(all), total, fb)
		if fb["data_file"] > 0 || fb["data"] > 0 {
			t.Errorf("unexpected fallbacks %v", fb)
		}
	})

	// Bento has no `decode` operator: its Bloblang path runs protobuf to_json and normalize reads
	// that form (field names, uint64 as strings, bytes as base64, enum names or numbers). The
	// native form must match it too (the same operator in Connect; the Bento twin is this code).
	t.Run("to_json", func(t *testing.T) {
		protobufOp = "to_json"
		defer func() { protobufOp = "decode" }()
		root, _ := copyRoot(t)
		fb := compareForms(t, root, all, 500)
		t.Logf("native fallbacks: %v", fb)
	})

	t.Run("batch_of_1", func(t *testing.T) {
		root, _ := copyRoot(t)
		compareForms(t, root, gen[:1500], 1)
	})

	// Every data file of the four enrich_* resources missing or corrupt: its enrich_*_core cannot
	// be built, and the resource's guard flags and counts every flow (never errored). The native
	// form does the same itself (no flow handed over for it). Connect builds the failed core again
	// on every use (5-300 ms a flow), so these compare few records, in parallel.
	pre := rawIn{raw: all[3].raw, part: 0, off: int64(5), key: "k", preErr: true}
	many := append(append(append([]rawIn(nil), all[:200]...), gen[len(gen)-100:]...), pre)
	few := append(append(append([]rawIn(nil), all[:10]...), gen[len(gen)-10:]...), pre)
	dataFiles := []string{"exporters.blobl", "exporters_meta.blobl", "interfaces.blobl", "interfaces_meta.blobl",
		"geoip.mmdb", "geoip.blobl", "prefixes.mmdb", "prefixes.blobl"}
	breakFile := func(t *testing.T, p, how string) {
		t.Helper()
		if how == "missing" {
			if err := os.Remove(p); err != nil {
				t.Fatal(err)
			}
		} else if err := os.WriteFile(p, []byte("not a data file\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("degraded", func(t *testing.T) {
		noLint = true                        // as Connect runs (--chilled): a broken data file is not a start-up error
		t.Cleanup(func() { noLint = false }) // after the parallel subtests (a defer runs before them)
		for _, f := range dataFiles {
			for _, how := range []string{"missing", "corrupt"} {
				t.Run(how+"/"+f, func(t *testing.T) {
					t.Parallel()
					root, gen := copyRoot(t)
					breakFile(t, filepath.Join(gen, f), how)
					if fb := compareForms(t, root, few, 100); fb["data_file"] > 0 {
						t.Errorf("native handed the flows over: %v", fb)
					}
				})
			}
			// Repaired while Connect runs: Connect builds the core at the next flow, sanzu_flow
			// when it sees the file change; both enrich again from then on.
			t.Run("repaired/"+f, func(t *testing.T) {
				t.Parallel()
				root, gen := copyRoot(t)
				p := filepath.Join(gen, f)
				good, err := os.ReadFile(p)
				if err != nil {
					t.Fatal(err)
				}
				breakFile(t, p, "corrupt")
				compareMidRun(t, root, few, func() {
					if err := os.WriteFile(p, good, 0o644); err != nil {
						t.Fatal(err)
					}
				})
			})
			// A healthy file removed after start: both keep the data they read (no reload).
			t.Run("removed_after_start/"+f, func(t *testing.T) {
				t.Parallel()
				root, gen := copyRoot(t)
				p := filepath.Join(gen, f)
				compareMidRun(t, root, many[:60], func() { breakFile(t, p, "missing") })
			})
		}
	})
	// A processor removed (N1, docs/enrichment.md "Remove"): its file and its `resource:` lines
	// deleted. Both forms leave its columns as normalize wrote them, flag nothing for it and
	// count nothing; the other processors are unchanged.
	for _, name := range []string{"exporter", "interface", "geoip", "prefix", "plugins"} {
		t.Run("removed/"+name, func(t *testing.T) {
			root, _ := copyRoot(t)
			ownProcessors(t, root) // processors/ is a link to the checkout: never edit through it
			file := name
			if name == "plugins" {
				file = "enrich_plugins"
			}
			if err := os.Remove(filepath.Join(root, "processors", file+".yaml")); err != nil {
				t.Fatal(err)
			}
			edit(t, filepath.Join(root, "processors", "flow.yaml"), func(s string) string {
				out := regexp.MustCompile(`(?m)^[ \t]*- resource: enrich_`+name+`[ \t]*\n`).ReplaceAllString(s, "")
				if out == s {
					t.Fatalf("flow.yaml has no resource: enrich_%s line", name)
				}
				if name == "plugins" { // an empty list must be written out (flow.yaml says so)
					out = strings.Replace(out, "      plugins:\n", "      plugins: []\n", 1)
				}
				return out
			})
			ins := append(append([]rawIn(nil), all[:400]...), gen[len(gen)-200:]...)
			if fb := compareForms(t, root, ins, 100); fb["data_file"] > 0 {
				t.Errorf("native handed the flows over: %v", fb)
			}
			outs, _ := runRaw(t, "native", root, ins, 100)
			for _, o := range outs {
				if bytes.Contains(o.Body, []byte(`"`+name+`"`)) {
					t.Fatalf("a row still names %s: %s", name, o.Body)
				}
			}
		})
	}

	// Without the Bloblang form's cost: with the slowest broken file, the native form costs about as
	// much as with healthy data. The regression this catches: the native form handing a broken file's
	// flows to the Bloblang form (which builds the core again for every flow: docs/enrichment.md, 5-300
	// ms of CPU per flow), or building the core again per flow or per batch. The flows are ones the
	// native form models (none handed over: a handed-over flow pays that Bloblang cost by design, about
	// 60 ms with this file missing, so it is checked to be none), in many small batches.
	// A busy host inflates wall time, and CPU time too (shared cores), for both runs alike: the bound
	// holds for the process's CPU time and for the wall time, each side's best of 3 runs, the two
	// sides interleaved, so a load that comes and goes reaches both.
	t.Run("degraded_speed/prefixes.mmdb", func(t *testing.T) {
		noLint = true
		defer func() { noLint = false }()
		healthyRoot, _ := copyRoot(t)
		brokenRoot, gen := copyRoot(t)
		breakFile(t, filepath.Join(gen, "prefixes.mmdb"), "missing")
		var ins []rawIn
		for len(ins) < 900 {
			ins = append(ins, all[:100]...)
		}
		type cost struct{ wall, cpu time.Duration }
		run := func(root string) cost {
			c0, t0 := processCPU(t), time.Now()
			_, m := runRaw(t, "native", root, ins, 10)
			c := cost{time.Since(t0), processCPU(t) - c0}
			if fb := fallbacks(m); len(fb) > 0 {
				t.Fatalf("native form: flows handed to the Bloblang form: %v (the input must be flows it models)", fb)
			}
			return c
		}
		const rounds = 3
		var healthy, broken cost
		for r := 0; r < rounds; r++ {
			h, b := run(healthyRoot), run(brokenRoot)
			t.Logf("round %d: healthy %v wall, %v CPU; prefixes.mmdb missing %v wall, %v CPU", r, h.wall, h.cpu, b.wall, b.cpu)
			if r == 0 || h.wall < healthy.wall {
				healthy.wall = h.wall
			}
			if r == 0 || h.cpu < healthy.cpu {
				healthy.cpu = h.cpu
			}
			if r == 0 || b.wall < broken.wall {
				broken.wall = b.wall
			}
			if r == 0 || b.cpu < broken.cpu {
				broken.cpu = b.cpu
			}
		}
		if broken.cpu > 2*healthy.cpu+time.Second {
			t.Errorf("native form: %v of CPU for %d flows with prefixes.mmdb missing, %v with healthy data (best of %d)", broken.cpu, len(ins), healthy.cpu, rounds)
		}
		if broken.wall > 2*healthy.wall+time.Second {
			t.Errorf("native form: %v for %d flows with prefixes.mmdb missing, %v with healthy data (best of %d)", broken.wall, len(ins), healthy.wall, rounds)
		}
	})

	// Data in shapes the generated files do not have: the native path must either read them as
	// the Bloblang path does or hand the flows over.
	shapes := []struct {
		name, file string
		fn         func(string) string
	}{
		{"exporter_value_3_fields", "exporters.blobl", func(s string) string { return strings.Replace(s, `|edge|1000"`, `|edge"`, 1) }},
		{"exporter_value_5_fields", "exporters.blobl", func(s string) string { return strings.Replace(s, `|edge|1000"`, `|edge|1000|e"`, 1) }},
		{"exporter_rate_text", "exporters.blobl", func(s string) string { return strings.ReplaceAll(s, `|edge|1000"`, `|edge|abc"`) }},
		{"exporter_rate_forms", "exporters.blobl", func(s string) string {
			return strings.ReplaceAll(strings.ReplaceAll(strings.ReplaceAll(s, `|edge|1000"`, `|edge|0x10"`), `|access|4000"`, `|access|-5"`), `|border|3000"`, `|border|0"`)
		}},
		{"exporter_value_number", "exporters.blobl", func(s string) string {
			return regexp.MustCompile(`"rtr-000\|site-00\|edge\|1000"`).ReplaceAllString(s, `1000`)
		}},
		{"exporter_names_escapes", "exporters.blobl", func(s string) string {
			return strings.ReplaceAll(s, `"rtr-000|site-00|edge|1000"`, `"rtr<&>\"\\ é \t|site \u0001|edge|1000"`)
		}},
		{"exporter_names_control", "exporters.blobl", func(s string) string {
			// every byte JSON escapes or may: 0x00-0x1f, 0x7f, U+2028/9, invalid UTF-8, 4-byte UTF-8
			var b strings.Builder
			for c := 0; c < 0x20; c++ {
				fmt.Fprintf(&b, `\u%04x`, c)
			}
			b.WriteString(`\u007f\u2028\u2029\xff\xc3 \U0001f600`)
			return strings.ReplaceAll(s, `"rtr-000|site-00|edge|1000"`, `"rtr`+b.String()+`|s\u001fite|edge|1000"`)
		}},
		{"exporter_epoch_float", "exporters_meta.blobl", func(s string) string { return strings.Replace(s, `"epoch": 1764892800`, `"epoch": 1764892800.5`, 1) }},
		{"exporter_epoch_future", "exporters_meta.blobl", func(s string) string { return strings.Replace(s, `"epoch": 1764892800`, `"epoch": 4102444800`, 1) }},
		{"exporter_epoch_missing", "exporters_meta.blobl", func(s string) string { return strings.Replace(s, `"epoch": 1764892800, `, ``, 1) }},
		{"interface_speed_empty", "interfaces.blobl", func(s string) string { return strings.Replace(s, `|100000000000|internal"`, `||internal"`, 1) }},
		{"interface_speed_forms", "interfaces.blobl", func(s string) string {
			return strings.ReplaceAll(strings.ReplaceAll(s, `|100000000000|internal"`, `|0x10|internal"`), `|1000000000|`, `|1_000|`)
		}},
		{"interface_value_5_fields", "interfaces.blobl", func(s string) string { return strings.Replace(s, `|internal"`, `|internal|e"`, 1) }},
		{"geoip_class_changed", "geoip.blobl", func(s string) string { return strings.Replace(s, `"fc": "s"`, `"fc": "g"`, 1) }},
		{"geoip_class_layout", "geoip.blobl", func(s string) string { return strings.Replace(s, `this.slice(0, 2)`, `this.slice(0, 3)`, 1) }},
		{"prefix_external_changed", "prefixes.blobl", func(s string) string { return strings.Replace(s, `":8.8": true`, `":8.8": false`, 1) }},
	}
	shapeIns := append(append([]rawIn(nil), all[:1500]...), gen[len(gen)-80:]...)
	for _, sh := range shapes {
		t.Run("data/"+sh.name, func(t *testing.T) {
			noLint = true
			defer func() { noLint = false }()
			root, gen := copyRoot(t)
			edit(t, filepath.Join(gen, sh.file), sh.fn)
			fb := compareForms(t, root, shapeIns, 250)
			t.Logf("native fallbacks: %v", fb)
			if strings.HasPrefix(sh.name, "exporter_names") {
				// the names must reach the rows natively (not a core that failed to parse them)
				outs, _ := runRaw(t, "native", root, shapeIns, 250)
				n := 0
				for _, o := range outs {
					if bytes.Contains(o.Body, []byte(`"exporter_name":"rtr`)) {
						n++
					}
				}
				if n == 0 || fb["data_file"] > 0 {
					t.Errorf("%d rows carry the edited exporter name, fallbacks %v", n, fb)
				}
			}
		})
	}

	// GEOIP_DB_EPOCH (the geoip age gauge): unset, a number, a float, text (falls back to the
	// meta epoch), a future time (negative age: not set).
	for _, ep := range []string{"1700000000", "1.7e9", "abc", "4102444800"} {
		t.Run("geoip_epoch/"+ep, func(t *testing.T) {
			t.Setenv("GEOIP_DB_EPOCH", ep)
			root, _ := copyRoot(t)
			compareForms(t, root, all[:1200], 300)
		})
	}

	// enrich_plugins: an enabled enricher fills its columns on the native rows (the row is parsed
	// and serialized again), and a broken enricher directory flags every flow, in both forms.
	// A broken enricher file (bad key, bad YAML): the core fails to build, so
	// engine.PassThroughKey is never set, sanzu_flow runs its plugins and the guard flags
	// enrichers:unavailable (and counts) on every row, as in the Bloblang form. No directory at
	// all is no enricher: pass-through, nothing flagged, in both forms.
	brokenDirs := map[string]func(t *testing.T, root string){
		"bad_key": func(t *testing.T, root string) {},
		"bad_yaml": func(t *testing.T, root string) {
			writeFile(t, filepath.Join(root, "enrichers", "customer.yaml"), "customer: [\n")
		},
		"no_dir": func(t *testing.T, root string) {
			if err := os.RemoveAll(filepath.Join(root, "enrichers")); err != nil {
				t.Fatal(err)
			}
		},
	}
	for _, name := range []string{"bad_key", "bad_yaml", "no_dir"} {
		t.Run("plugins/broken_dir/"+name, func(t *testing.T) {
			noLint = true
			defer func() { noLint = false }()
			root := pluginRoot(t, "customer:\n  enabled: true\n  bogus_key: 1\n")
			brokenDirs[name](t, root)
			compareForms(t, root, all[:800], 200)
			// a missing directory is no enrichers (pass-through), not a broken one
			flagged := name != "no_dir"
			outs, _ := runRaw(t, "native", root, all[:800], 200)
			for _, o := range outs {
				if !o.Errored && bytes.Contains(o.Body, []byte(`"enrichers:unavailable"`)) != flagged {
					t.Fatalf("flagged enrichers:unavailable = %v, want %v: %s", !flagged, flagged, o.Body)
				}
			}
		})
	}
	t.Run("plugins/customer", func(t *testing.T) { testCustomerEnricher(t, all[:1500]) })
	t.Run("decode/large_unknown_fields", testLargeUnknownFields)
	t.Run("decode/overlong", testOverlong)

	// No enabled enricher (the shipped setting): the core returns every batch untouched, and
	// sanzu_flow skips the plugins once the core has built (engine.PassThroughKey), with the same
	// output. A counter in the guard's success path shows how often the plugins ran.
	t.Run("plugins/pass_through", func(t *testing.T) {
		root, _ := copyRoot(t)
		ownProcessors(t, root)
		edit(t, filepath.Join(root, "processors", "enrich_plugins.yaml"), func(s string) string {
			out := strings.Replace(s, "              - resource: enrich_plugins_core\n",
				"              - resource: enrich_plugins_core\n              - metric: { type: counter, name: sanzu_flow_test_plugin_runs_total }\n", 1)
			if out == s {
				t.Fatal("enrich_plugins.yaml: the core's resource line not found")
			}
			return out
		})
		ins := all[:1200]
		compareForms(t, root, ins, 100)
		runs := func(mode string) int {
			_, m := runRaw(t, mode, root, ins, 100)
			return int(m["sanzu_flow_test_plugin_runs_total{label=,path=root.processor_resources.processors.0.switch.0.processors.1}"].Sum)
		}
		ref, got := runs("bloblang"), runs("native")
		if ref < len(ins)-20 { // every unerrored record
			t.Fatalf("the test counter saw %d plugin runs in the Bloblang form, want about %d", ref, len(ins))
		}
		if got > 100 { // at most the first batch, before the core was built
			t.Errorf("native form ran the plugins on %d records, want at most the first batch (100)", got)
		}
		t.Logf("plugin runs: bloblang %d, native %d", ref, got)
	})
}

func writeFile(t *testing.T, path, s string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(s), 0o644); err != nil {
		t.Fatal(err)
	}
}

// processCPU: the CPU time (user and system) this test process has used.
func processCPU(t *testing.T) time.Duration {
	t.Helper()
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		t.Fatal(err)
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}
