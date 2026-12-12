package flow_test

// The Bento side of the differential test (enrichers/build/connect/golden is the full one): the
// golden input and byte-mutated copies of it through Bento's two forms of the hot path,
// CONNECT_PIPELINE=bloblang (protobuf to_json, the operator Bento has) and =native, with the
// fleet data; bytes, errored flag, error text and metadata must be equal.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/metajar/sanzu/enrichers/sdk"
	"math/rand"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/warpstreamlabs/bento/public/service"

	_ "github.com/warpstreamlabs/bento/public/components/io"
	_ "github.com/warpstreamlabs/bento/public/components/maxmind"
	_ "github.com/warpstreamlabs/bento/public/components/pure"
	_ "github.com/warpstreamlabs/bento/public/components/pure/extended"

	_ "github.com/metajar/sanzu/enrichers/build/bento/engine"
	_ "github.com/metajar/sanzu/enrichers/build/bento/flow"
	_ "github.com/metajar/sanzu/enrichers/customer"
	_ "github.com/metajar/sanzu/enrichers/netbox"
)

const repo = "../../../.."

type input struct {
	Hex       string `json:"hex"`
	Partition *int   `json:"partition"`
	Offset    *int64 `json:"offset"`
	Key       string `json:"key"`
	raw       []byte
}

func readInputs(t *testing.T) []input {
	f, err := os.Open(filepath.Join(repo, "enrichers/build/connect/golden/testdata/flows-raw.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var ins []input
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		var in input
		if err := json.Unmarshal(sc.Bytes(), &in); err != nil {
			t.Fatal(err)
		}
		if in.raw, err = hex.DecodeString(in.Hex); err != nil {
			t.Fatal(err)
		}
		ins = append(ins, in)
	}
	if len(ins) < 2000 {
		t.Fatalf("%d inputs", len(ins))
	}
	return ins
}

// mutate: a random byte changed, removed or inserted, or the record cut short.
func mutate(r *rand.Rand, raw []byte) []byte {
	b := append([]byte(nil), raw...)
	if len(b) < 2 {
		return b
	}
	i := 1 + r.Intn(len(b)-1)
	switch r.Intn(5) {
	case 0:
		b[i] = byte(r.Intn(256))
	case 1:
		b[i] ^= 1 << uint(r.Intn(8))
	case 2:
		b = append(b[:i], b[i+1:]...)
	case 3:
		b = append(b[:i], append([]byte{byte(r.Intn(256))}, b[i:]...)...)
	default:
		b = b[:i]
	}
	return b
}

type out struct {
	body []byte
	err  string
	meta string
}

func pipelineSection(t *testing.T) string {
	b, err := os.ReadFile(filepath.Join(repo, "connect/pipeline.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var sec []string
	in := false
	for _, l := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(l, "pipeline:") {
			in = true
		} else if in && l != "" && l[0] != ' ' && l[0] != '#' {
			break
		}
		if in {
			sec = append(sec, l)
		}
	}
	if len(sec) < 3 {
		t.Fatal("no pipeline: section in connect/pipeline.yaml")
	}
	return strings.Join(sec, "\n")
}

func runBento(t *testing.T, mode, root string, msgs []service.MessageBatch) []out {
	t.Setenv("CONNECT_PIPELINE", mode)
	t.Setenv("SANZU_PROTOBUF_OPERATOR", "to_json")
	t.Setenv("CONNECT_THREADS", "1")
	for _, e := range []string{"SANZU_ENRICH_CUSTOMER_ENABLED", "SANZU_ENRICH_NETBOX_DEVICE_ENABLED", "SANZU_ENRICH_NETBOX_INTERFACE_ENABLED"} {
		t.Setenv(e, "false")
	}
	rewrite := func(s string) string { return strings.ReplaceAll(s, "/connect/", root+"/") }
	sb := service.NewStreamBuilder()
	if err := sb.SetYAML("input:\n  inproc: bento_unused\noutput:\n  drop: {}\n" + rewrite(pipelineSection(t))); err != nil {
		t.Fatal(err)
	}
	if err := sb.SetLoggerYAML(`level: NONE`); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(root, "processors", "*.yaml"))
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if err := sb.AddResourcesYAML(rewrite(string(b))); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
	}
	send, err := sb.AddBatchProducerFunc()
	if err != nil {
		t.Fatal(err)
	}
	var outs []out
	if err := sb.AddBatchConsumerFunc(func(_ context.Context, b service.MessageBatch) error {
		for _, m := range b {
			body, err := m.AsBytes()
			if err != nil {
				return err
			}
			o := out{body: append([]byte(nil), body...)}
			if e := m.GetError(); e != nil {
				o.err = e.Error()
			}
			var meta []string
			_ = m.MetaWalkMut(func(k string, v any) error {
				if b, ok := v.([]byte); ok {
					v = hex.EncodeToString(b)
				}
				meta = append(meta, fmt.Sprintf("%s=%T:%v", k, v, v))
				return nil
			})
			sort.Strings(meta)
			o.meta = strings.Join(meta, "\n")
			outs = append(outs, o)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	stream, err := sb.Build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	errc := make(chan error, 1)
	go func() { errc <- stream.Run(ctx) }()
	for _, mb := range msgs {
		var c service.MessageBatch
		for _, m := range mb {
			c = append(c, m.Copy())
		}
		if err := send(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	if err := stream.StopWithin(2 * time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	return outs
}

// enricherName is the top-level key of a connect/enrichers file (its enricher's name).
func enricherName(b []byte) string {
	for _, l := range strings.Split(string(b), "\n") {
		if l == "" || l[0] == '#' || l[0] == ' ' {
			continue
		}
		return strings.TrimSuffix(strings.TrimSpace(l), ":")
	}
	return ""
}

func TestBentoForms(t *testing.T) {
	ins := readInputs(t)
	r := rand.New(rand.NewSource(3))
	var raws [][]byte
	var metas []input
	for _, in := range ins {
		raws, metas = append(raws, in.raw), append(metas, in)
	}
	for _, in := range ins {
		for k := 0; k < 3; k++ {
			raws, metas = append(raws, mutate(r, in.raw)), append(metas, in)
		}
	}
	var msgs []service.MessageBatch
	for i := 0; i < len(raws); i += 500 {
		var mb service.MessageBatch
		for j := i; j < min(i+500, len(raws)); j++ {
			m := service.NewMessage(raws[j])
			if p := metas[j].Partition; p != nil {
				m.MetaSetMut("kafka_partition", *p)
			}
			if o := metas[j].Offset; o != nil {
				m.MetaSetMut("kafka_offset", *o)
			}
			m.MetaSetMut("kafka_key", metas[j].Key)
			m.MetaSetMut("kafka_topic", "flows-raw")
			mb = append(mb, m)
		}
		msgs = append(msgs, mb)
	}

	root := t.TempDir()
	for _, d := range []string{"proto", "processors"} {
		abs, _ := filepath.Abs(filepath.Join(repo, "connect", d))
		if err := os.Symlink(abs, filepath.Join(root, d)); err != nil {
			t.Fatal(err)
		}
	}
	// connect/enrichers, less the enrichers this test binary does not register
	// (tests/enrichers_newcomer.sh scaffolds a new one into the checkout)
	known := map[string]bool{}
	for _, n := range sdk.Registered() {
		known[n] = true
	}
	src, _ := filepath.Abs(filepath.Join(repo, "connect", "enrichers"))
	es, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "enrichers"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, e := range es {
		b, err := os.ReadFile(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(e.Name(), ".yaml") && !known[enricherName(b)] {
			continue
		}
		if err := os.WriteFile(filepath.Join(root, "enrichers", e.Name()), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	gen, _ := filepath.Abs(filepath.Join(repo, "enrichers/build/connect/golden/testdata/fleet/gen"))
	if err := os.MkdirAll(filepath.Join(root, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(gen, filepath.Join(root, "data", "gen")); err != nil {
		t.Fatal(err)
	}

	ref := runBento(t, "bloblang", root, msgs)
	got := runBento(t, "native", root, msgs)
	if len(ref) != len(raws) || len(got) != len(raws) {
		t.Fatalf("%d in, %d / %d out", len(raws), len(ref), len(got))
	}
	bad, rows := 0, 0
	for i := range raws {
		if ref[i].err == "" {
			rows++
		}
		if bytes.Equal(ref[i].body, got[i].body) && ref[i].err == got[i].err && ref[i].meta == got[i].meta {
			continue
		}
		if bad++; bad <= 5 {
			t.Errorf("record %d (%x) differs:\n  bloblang %q %q\n    %s\n  native   %q %q\n    %s",
				i, raws[i], ref[i].err, ref[i].meta, ref[i].body, got[i].err, got[i].meta, got[i].body)
		}
	}
	if bad > 0 {
		t.Errorf("%d of %d records differ", bad, len(raws))
	}
	if rows < 3000 {
		t.Errorf("only %d rows (want the golden ones and many mutated ones)", rows)
	}
	t.Logf("%d records (%d rows) equal in Bento's two forms", len(raws), rows)

	// enrich_prefix removed (its file and `resource:` line): sanzu_flow finds no such resource
	// (hasResource, through Bento's manager) and leaves prefix out, as the Bloblang form does.
	t.Run("removed_prefix", func(t *testing.T) {
		rm := t.TempDir()
		for _, d := range []string{"proto", "enrichers", "data"} {
			target, _ := os.Readlink(filepath.Join(root, d))
			if target == "" {
				target = filepath.Join(root, d)
			}
			if err := os.Symlink(target, filepath.Join(rm, d)); err != nil {
				t.Fatal(err)
			}
		}
		src, _ := filepath.Abs(filepath.Join(repo, "connect", "processors"))
		if err := os.Mkdir(filepath.Join(rm, "processors"), 0o755); err != nil {
			t.Fatal(err)
		}
		es, _ := os.ReadDir(src)
		for _, e := range es {
			if e.Name() == "prefix.yaml" {
				continue
			}
			b, err := os.ReadFile(filepath.Join(src, e.Name()))
			if err != nil {
				t.Fatal(err)
			}
			if e.Name() == "flow.yaml" {
				b = regexp.MustCompile(`(?m)^[ \t]*- resource: enrich_prefix[ \t]*\n`).ReplaceAll(b, nil)
			}
			if err := os.WriteFile(filepath.Join(rm, "processors", e.Name()), b, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		ref := runBento(t, "bloblang", rm, msgs[:1])
		got := runBento(t, "native", rm, msgs[:1])
		for i := range ref {
			if !bytes.Equal(ref[i].body, got[i].body) || ref[i].err != got[i].err {
				t.Fatalf("record %d differs:\n  bloblang %s\n  native   %s", i, ref[i].body, got[i].body)
			}
			if bytes.Contains(got[i].body, []byte(`"prefix"`)) {
				t.Fatalf("record %d still flagged prefix: %s", i, got[i].body)
			}
		}
	})
}
