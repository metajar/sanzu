package remote_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metajar/sanzu/enrichers/remote"
	"github.com/metajar/sanzu/enrichers/sdk"
	"github.com/metajar/sanzu/enrichers/sdk/sdktest"
)

type key struct {
	Device sdk.IP `sanzu:"device"`
	Port   string `sanzu:"port,norm=ifname"`
}

type out struct {
	Team  string   `sanzu:"team"`
	Speed uint64   `sanzu:"speed"`
	Up    bool     `sanzu:"up"`
	Tags  []string `sanzu:"tags"`
}

type source struct {
	fail  atomic.Bool
	n     int // List emits n filler entries first
	calls atomic.Int64
}

var good = out{Team: "core", Speed: 100, Up: true, Tags: []string{"a"}}

func (s *source) Lookup(ctx context.Context, k key) (out, error) {
	s.calls.Add(1)
	if err := ctx.Err(); err != nil {
		return out{}, err
	}
	switch {
	case k.Port == "gigabitethernet9":
		return out{}, sdk.ErrAmbiguous
	case k.Port == "gigabitethernet8" || s.fail.Load():
		return out{}, errors.New("database password=hunter2 rejected")
	case k.Device.String() == "192.0.2.1" && k.Port == "gigabitethernet1":
		return good, nil
	}
	return out{}, sdk.ErrNotFound
}

func (s *source) List(ctx context.Context, emit func(key, out)) error {
	dev, _ := sdk.ParseIP("192.0.2.1")
	for i := range s.n {
		d, _ := sdk.ParseIP("10.0.0.1")
		emit(key{d, "Gi" + strings.Repeat("1", i%7+1)}, good)
	}
	if s.fail.Load() {
		return errors.New("lost the database")
	}
	emit(key{dev, "Gi1"}, good)
	emit(key{dev, "Gi9"}, out{Team: "a"})
	emit(key{dev, "Gi9"}, out{Team: "b"})
	return ctx.Err()
}

func serve(t *testing.T, s any, wrap func(http.Handler) http.Handler) string {
	t.Helper()
	h, err := remote.Handler[key, out](s)
	if err != nil {
		t.Fatal(err)
	}
	if wrap != nil {
		h = wrap(h)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv.URL
}

func config(t *testing.T, url, extra string) string {
	t.Helper()
	dir := t.TempDir()
	yaml := `
rt:
  type: remote
  enabled: true
  url: ` + url + `
  keys:
    device: exporter_address
    port: {column: in_if_name, norm: ifname}
  outputs: {team: string, speed: uint64, up: bool, tags: "[]string"}
` + extra
	if err := os.WriteFile(filepath.Join(dir, "rt.yaml"), []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

const fast = "  wait_budget: 30s\n  wait_allowance: 1h\n  source_rps: 1000\n"

func run(t *testing.T, dir string, env map[string]string) (func(port string) sdk.Row, *sdktest.Logger) {
	t.Helper()
	log := &sdktest.Logger{}
	rt, err := sdk.NewRuntime(sdk.RuntimeOptions{Dir: dir, Logger: log, Env: func(k string) string { return env[k] }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rt.Close(context.Background()) })
	return func(port string) sdk.Row {
		r := sdktest.Row("exporter_address", "::ffff:192.0.2.1", "in_if_name", port)
		rt.ProcessBatch(context.Background(), []sdk.Row{r})
		return r
	}, log
}

// syncFailed waits for the first list to have been given up on. How long that
// takes is up to the machine, never to preload_wait.
func syncFailed(t *testing.T, log *sdktest.Logger) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); !log.Contains("sync failed"); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("no failed sync: %v", log.Lines())
		}
	}
}

func expect(t *testing.T, r sdk.Row, team, flags string) {
	t.Helper()
	if r["rt_team"] != team || strings.Join(sdktest.Flags(r), " ") != flags {
		t.Errorf("team %#v flags %v, want %q %q", r["rt_team"], sdktest.Flags(r), team, flags)
	}
}

func fixtures(dir string, env map[string]string) sdktest.Fixtures {
	k := func(port string) map[string]any { return map[string]any{"device": "192.0.2.1", "port": port} }
	return sdktest.Fixtures{
		Dir: dir, Env: env,
		Found:     []sdktest.Case{{Key: k("GigabitEthernet1"), Want: map[string]any{"team": "core", "speed": uint64(100), "up": true, "tags": []string{"a"}}}},
		NotFound:  []map[string]any{k("Gi2")},
		Ambiguous: []map[string]any{k("Gi9")},
	}
}

func TestLookupMode(t *testing.T) {
	var auth atomic.Value
	url := serve(t, &source{}, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			auth.Store(r.Header.Get("Authorization"))
			h.ServeHTTP(w, r)
		})
	})
	env := map[string]string{"SANZU_ENRICH_RT_TOKEN": "tok"}
	dir := config(t, url, fast)
	process, _ := run(t, dir, env)
	r := process("Gi1")
	expect(t, r, "core", "")
	if r["rt_speed"] != uint64(100) || r["rt_up"] != true {
		t.Errorf("types: %#v %#v", r["rt_speed"], r["rt_up"])
	}
	expect(t, process("Gi2"), "", "rt")
	expect(t, process("Gi9"), "", "rt:unavailable")
	expect(t, process("Gi8"), "", "rt:unavailable")
	if auth.Load() != "Bearer tok" {
		t.Errorf("Authorization %q", auth.Load())
	}
	fx := fixtures(dir, env)
	fx.Unavailable = []map[string]any{{"device": "192.0.2.1", "port": "Gi8"}}
	sdktest.Conformance(t, "rt", fx)
}

func TestListMode(t *testing.T) {
	s := &source{}
	dir := config(t, serve(t, s, nil), "  list: true\n")
	process, _ := run(t, dir, nil)
	expect(t, process("Gi1"), "core", "")
	expect(t, process("Gi2"), "", "rt")
	expect(t, process("Gi9"), "", "rt:unavailable") // duplicate entries
	sdktest.Conformance(t, "rt", fixtures(dir, nil))
}

// A list the server cannot finish must never be applied.
func TestCutListNotApplied(t *testing.T) {
	for what, n := range map[string]int{"before any entry": 0, "after a flushed part": 3000} {
		t.Run(what, func(t *testing.T) {
			s := &source{n: n}
			s.fail.Store(true)
			process, log := run(t, config(t, serve(t, s, nil), "  list: true\n  preload_wait: 1ms\n"), nil)
			syncFailed(t, log)
			expect(t, process("Gi1"), "", "rt:unavailable")
		})
	}
}

func TestBadResponses(t *testing.T) {
	for what, body := range map[string]string{
		"no found":       `{"results":[{}]}`,
		"count mismatch": `{"results":[]}`,
		"unknown output": `{"results":[{"found":true,"values":{"teem":"x"}}]}`,
		"wrong type":     `{"results":[{"found":true,"values":{"speed":"fast"}}]}`,
		"no values":      `{"results":[{"found":true}]}`,
		"not JSON":       `<html>`,
		"":               "",
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if body == "" {
				http.Error(w, "nope", http.StatusNotFound) // a wrong URL is not "not found"
				return
			}
			io.WriteString(w, body)
		}))
		process, _ := run(t, config(t, srv.URL, fast), nil)
		r := process("Gi1")
		if got := strings.Join(sdktest.Flags(r), " "); got != "rt:unavailable" {
			t.Errorf("%q: flags %q", what, got)
		}
		srv.Close()
	}
	for what, body := range map[string]string{
		"missing key field": `{"key":{"device":"192.0.2.1"},"values":{}}`,
		"bad value type":    `{"key":{"device":"192.0.2.1","port":"Gi1"},"values":{"up":"yes"}}`,
		"bad address":       `{"key":{"device":"x","port":"Gi1"},"values":{}}`,
		"error line":        `{"key":{"device":"192.0.2.1","port":"Gi1"},"values":{}}` + "\n" + `{"error":"gave up"}`,
		"cut line":          `{"key":{"device":"192.0.2.1","port":"Gi1"},"val`,
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, body) }))
		process, log := run(t, config(t, srv.URL, "  list: true\n  preload_wait: 1ms\n"), nil)
		syncFailed(t, log)
		if got := strings.Join(sdktest.Flags(process("Gi1")), " "); got != "rt:unavailable" {
			t.Errorf("list %q: flags %q", what, got)
		}
		srv.Close()
	}
}

func TestServerHidesErrorDetail(t *testing.T) {
	url := serve(t, &source{}, nil)
	resp, err := http.Post(url+"/lookup", "application/json", strings.NewReader(`{"keys":[{"device":"192.0.2.1","port":"Gi8"},{"device":"::"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	if strings.Contains(string(body), "hunter2") || !strings.Contains(string(body), "lookup failed") || !strings.Contains(string(body), "bad key") {
		t.Errorf("%s", body)
	}
}

func TestDescribeAndConfigErrors(t *testing.T) {
	dir := config(t, "http://x.invalid", "  bindings:\n    - {prefix: a_, keys: {device: src_addr, port: in_if_name}}\n    - {prefix: b_, keys: {device: dst_addr, port: out_if_name}}\n")
	infos, err := sdk.Describe(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	var cols []string
	for _, i := range infos {
		for _, c := range i.Columns {
			cols = append(cols, c.Name+" "+c.CHType)
		}
	}
	want := "a_team LowCardinality(String),a_speed UInt64,a_up Bool,a_tags Array(LowCardinality(String)),b_team LowCardinality(String),b_speed UInt64,b_up Bool,b_tags Array(LowCardinality(String))"
	if strings.Join(cols, ",") != want {
		t.Errorf("columns %v", cols)
	}
	for what, extra := range map[string]string{
		"token in YAML": "  token: abc\n",
		"unknown key":   "  lists: true\n",
		"bad list":      "  list: sometimes\n",
		"config block":  "  config: {}\n",
		"core column":   "  prefix: exporter_\n  outputs2: {}\n",
	} {
		if _, err := sdk.NewRuntime(sdk.RuntimeOptions{Dir: config(t, "http://x.invalid", extra)}); err == nil {
			t.Errorf("%s: accepted", what)
		}
	}
	// A bad URL is a runtime condition: degraded, not an error.
	process, log := run(t, config(t, "${UNSET:}", ""), nil)
	expect(t, process("Gi1"), "", "rt:unavailable")
	if !log.Contains("url must be") {
		t.Error(log.Lines())
	}
	start := time.Now()
	process("Gi1")
	if time.Since(start) > 10*time.Second {
		t.Error("a degraded enricher waited")
	}
}
