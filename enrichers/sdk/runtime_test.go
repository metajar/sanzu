package sdk_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metajar/sanzu/enrichers/sdk"
	"github.com/metajar/sanzu/enrichers/sdk/sdktest"
)

type ifKey struct {
	Device sdk.IP `sanzu:"device"`
	Name   string `sanzu:"interface,norm=ifname"`
}

type ifSource struct{ seen *atomic.Value }

func (s ifSource) Lookup(_ context.Context, k ifKey) (dupOut, error) {
	s.seen.Store(k)
	return dupOut{k.Name}, nil
}

func TestSkipRules(t *testing.T) {
	var seen atomic.Value
	registerDef(t, sdk.Def[struct{}, ifKey, dupOut]{
		Name: "t", Bindings: []sdk.Binding{{Prefix: "t_", Key: map[string]string{"device": "exporter_address", "interface": "in_if_name"}}},
		New: func(struct{}) (any, error) { return ifSource{&seen}, nil },
	})
	h := start(t, quiet)

	for _, c := range []struct {
		what  string
		row   sdk.Row
		flags string
	}{
		{"zero IP", sdktest.Row("exporter_address", "::", "in_if_name", "Gi0/1"), ""},
		{"empty IP", sdktest.Row("exporter_address", "", "in_if_name", "Gi0/1"), ""},
		{"mapped zero IPv4", sdktest.Row("exporter_address", "::ffff:0.0.0.0", "in_if_name", "Gi0/1"), ""},
		{"ifindex 0 explains the empty name", sdktest.Row("exporter_address", "192.0.2.1", "in_if_name", "", "in_if_index", float64(0)), ""},
		{"producer already flagged", sdktest.Row("exporter_address", "192.0.2.1", "in_if_name", "", "in_if_index", 7, "enrich_missing", []any{"interface"}), "interface"},
		{"empty key, nothing explains it", sdktest.Row("exporter_address", "192.0.2.1", "in_if_name", "", "in_if_index", 7), "t:unavailable"},
		{"column absent", sdktest.Row("exporter_address", "192.0.2.1"), "t:unavailable"},
		{"unusable address", sdktest.Row("exporter_address", "not-an-ip", "in_if_name", "Gi0/1"), "t:unavailable"},
		{"resolved", sdktest.Row("exporter_address", "::ffff:192.0.2.1", "in_if_name", "Gi0/1"), ""},
	} {
		h.process(c.row)
		if got := strings.Join(sdktest.Flags(c.row), " "); got != c.flags {
			t.Errorf("%s: flags %q, want %q", c.what, got, c.flags)
		}
		if _, ok := c.row["t_id"]; !ok {
			t.Errorf("%s: default not written", c.what)
		}
	}
	if k := seen.Load().(ifKey); k.Name != "gigabitethernet0/1" || k.Device.String() != "192.0.2.1" {
		t.Errorf("key not normalized: %+v", k)
	}
	if h.metric("skipped_total") != 5 || h.metric("unavailable_total", "dependency") != 2 || h.metric("lookups_total") != 4 {
		t.Errorf("skipped %v dependency %v lookups %v", h.metric("skipped_total"), h.metric("unavailable_total", "dependency"), h.metric("lookups_total"))
	}
}

type indexKey struct {
	Index uint64 `sanzu:"index"`
}

type indexText struct {
	Index string `sanzu:"index"`
}

type indexSource struct{}

func (indexSource) Lookup(_ context.Context, k indexKey) (dupOut, error) {
	return dupOut{fmt.Sprint(k.Index)}, nil
}

type indexTextSource struct{}

func (indexTextSource) Lookup(_ context.Context, k indexText) (indexText, error) { return k, nil }

// Row numbers arrive as any Go numeric kind or json.Number.
func TestNumericKeys(t *testing.T) {
	registerDef(t, sdk.Def[struct{}, indexKey, dupOut]{
		Name: "t", Bindings: []sdk.Binding{{Prefix: "t_", Key: map[string]string{"index": "in_if_index"}}},
		New: func(struct{}) (any, error) { return indexSource{}, nil },
	})
	registerDef(t, sdk.Def[struct{}, indexText, indexText]{
		Name: "u", Bindings: []sdk.Binding{{Prefix: "u_", Key: map[string]string{"index": "out_if_index"}}},
		New: func(struct{}) (any, error) { return indexTextSource{}, nil },
	})
	h := startFiles(t, map[string]string{"a.yaml": "t: {enabled: true, wait_budget: 30s, wait_allowance: 1h, source_rps: 1000}\nu: {enabled: true, wait_budget: 30s, wait_allowance: 1h, source_rps: 1000}\n"}, sdk.RuntimeOptions{})
	for _, v := range []any{7, int8(7), int16(7), int32(7), int64(7), uint(7), uint8(7), uint16(7), uint32(7), uint64(7), float32(7), float64(7), json.Number("7"), "7"} {
		r := sdktest.Row("in_if_index", v, "out_if_index", v)
		h.process(r)
		if r["t_id"] != "7" || r["u_index"] != "7" || len(sdktest.Flags(r)) != 0 {
			t.Errorf("%T: %v %v %v", v, r["t_id"], r["u_index"], sdktest.Flags(r))
		}
	}
	for _, v := range []any{0, float64(0), json.Number("0"), "0"} {
		r := sdktest.Row("in_if_index", v, "out_if_index", v)
		h.process(r)
		if len(sdktest.Flags(r)) != 0 || r["t_id"] != "" {
			t.Errorf("ifindex 0 (%T) must be skipped: %v", v, sdktest.Flags(r))
		}
	}
	for _, v := range []any{-1, 1.5, true} {
		r := sdktest.Row("in_if_index", v, "out_if_index", 1)
		h.process(r)
		if strings.Join(sdktest.Flags(r), " ") != "t:unavailable" {
			t.Errorf("%v: %v", v, sdktest.Flags(r))
		}
	}
}

func TestFlagAppendedOnceAndOutputsNotShared(t *testing.T) {
	f := newFake("192.0.2.1")
	register(t, lister{f})
	h := start(t, "")
	shared := make([]any, 1, 8)
	shared[0] = "geoip"
	a := sdktest.Row("src_addr", "198.51.100.1", "dst_addr", "198.51.100.2", "enrich_missing", shared)
	b := sdktest.Row("src_addr", "192.0.2.1", "dst_addr", "192.0.2.1", "enrich_missing", shared)
	h.process(a, b)
	h.process(a) // a replayed row is not flagged twice
	if got := strings.Join(sdktest.Flags(a), " "); got != "geoip t" {
		t.Errorf("a: %q", got)
	}
	if got := strings.Join(sdktest.Flags(b), " "); got != "geoip" {
		t.Errorf("b: %q (a shared slice was appended in place)", got)
	}
	// Editing a row's array must not edit the table.
	b["t_src_tags"].([]any)[0] = "edited"
	if b["t_dst_tags"].([]any)[0] != "a" {
		t.Fatal("two columns share one array")
	}
	if c := h.one("192.0.2.1"); c["t_src_tags"].([]any)[0] != "a" {
		t.Fatal("the cached array was edited through a row")
	}
	if h.metric("misses_total") != 1 {
		t.Errorf("misses counts flows: %v", h.metric("misses_total"))
	}
	data, err := json.Marshal(h.one("198.51.100.9"))
	if err != nil || !strings.Contains(string(data), `"t_src_tags":[]`) {
		t.Errorf("default array must be [] not null: %s %v", data, err)
	}
}

type chainKey struct {
	Site string `sanzu:"site"`
}

type chainSource struct{}

func (chainSource) Lookup(_ context.Context, k chainKey) (dupOut, error) {
	return dupOut{"owner of " + k.Site}, nil
}

func chain(t *testing.T, name, prefix, column string) {
	registerDef(t, sdk.Def[struct{}, chainKey, dupOut]{
		Name: name, Bindings: []sdk.Binding{{Prefix: prefix, Key: map[string]string{"site": column}}},
		New: func(struct{}) (any, error) { return chainSource{}, nil },
	})
}

func TestTopologicalOrder(t *testing.T) {
	f := newFake("192.0.2.1")
	register(t, lister{f})
	chain(t, "a_second", "a_", "z_id") // sorts first but depends on z_first
	chain(t, "z_first", "z_", "t_src_site")
	cfg := "t: {enabled: true}\n"
	for _, n := range []string{"a_second", "z_first"} {
		cfg += n + ": {enabled: true, wait_budget: 30s, wait_allowance: 1h}\n"
	}
	h := startFiles(t, map[string]string{"all.yaml": cfg}, sdk.RuntimeOptions{})
	r := h.one("192.0.2.1")
	if r["a_id"] != "owner of owner of site-192.0.2.1" || len(sdktest.Flags(r)) != 0 {
		t.Fatalf("%v %v", r["a_id"], sdktest.Flags(r))
	}
	// Upstream flagged: downstream stays quiet instead of adding noise.
	r = h.one("198.51.100.1")
	if got := strings.Join(sdktest.Flags(r), " "); got != "t" {
		t.Errorf("flags %q, want only the upstream's", got)
	}
	var cols []string
	for _, c := range h.rt.Columns() {
		cols = append(cols, c.Name)
	}
	if len(cols) != 10 || cols[0] != "t_src_site" {
		t.Errorf("columns %v", cols)
	}
}

func TestDependencyCycleIsAnError(t *testing.T) {
	chain(t, "a_one", "a_", "b_id")
	chain(t, "b_two", "b_", "a_id")
	dir := writeDir(t, map[string]string{"x.yaml": "a_one: {enabled: true}\nb_two: {enabled: true}\n"})
	if _, err := sdk.NewRuntime(sdk.RuntimeOptions{Dir: dir}); err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("err = %v", err)
	}
}

type typedCfg struct {
	URL     string        `sanzu:"url,required"`
	Token   sdk.Secret    `sanzu:"token,required"`
	Flag    bool          `sanzu:"flag"`
	N       int           `sanzu:"n"`
	N64     int64         `sanzu:"n64"`
	U       uint64        `sanzu:"u"`
	F       float64       `sanzu:"f"`
	Wait    time.Duration `sanzu:"wait"`
	List    []string      `sanzu:"list"`
	FromEnv []string      `sanzu:"from_env"`
}

func registerTyped(t *testing.T, got *typedCfg, newErr error) {
	registerDef(t, sdk.Def[typedCfg, tkey, dupOut]{
		Name: "t", Bindings: testBindings[:1],
		New: func(c typedCfg) (any, error) {
			if got != nil {
				*got = c
			}
			if newErr != nil {
				return nil, newErr
			}
			return prefixes{}, nil
		},
	})
}

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestConfigValuesAndEnvExpansion(t *testing.T) {
	var got typedCfg
	registerTyped(t, &got, nil)
	h := startFiles(t, map[string]string{"t.yaml": `
t:
  enabled: ${ON:false}
  config:
    url: ${URL:http://default}/api
    flag: true
    n: ${N:-3}
    n64: 4
    u: 5
    f: 1.5
    wait: 250ms
    list: [a, "${B:b}", '$${literal}']
    from_env: ${NAMES}
  sync_interval: ${SYNC:1h}
  preload_wait: 1s
`}, sdk.RuntimeOptions{Env: env(map[string]string{"ON": "true", "URL": "http://h: #x", "NAMES": "x, y", "SANZU_ENRICH_T_TOKEN": "s3cret"})})
	h.one("10.0.0.1")
	want := "{URL:http://h: #x/api Token:[redacted] Flag:true N:-3 N64:4 U:5 F:1.5 Wait:250ms List:[a b ${literal}] FromEnv:[x y]}"
	if s := fmt.Sprintf("%+v", got); s != want {
		t.Errorf("config\n got %s\nwant %s", s, want)
	}
	if got.Token.Reveal() != "s3cret" {
		t.Error("secret not read from env")
	}
}

func TestSecretsNotInYAMLAndRedacted(t *testing.T) {
	var got typedCfg
	registerTyped(t, &got, errors.New("GET http://x?token=s3cret-value: 401"))
	for _, yaml := range []string{"t: {config: {token: abc}}", "t: {enabled: false, config: {token: ''}}"} {
		dir := writeDir(t, map[string]string{"t.yaml": yaml})
		if _, err := sdk.NewRuntime(sdk.RuntimeOptions{Dir: dir}); err == nil || !strings.Contains(err.Error(), "SANZU_ENRICH_T_TOKEN") || strings.Contains(err.Error(), "abc") {
			t.Errorf("%s: err = %v", yaml, err)
		}
	}
	h := startFiles(t, map[string]string{"t.yaml": "t: {enabled: true, config: {url: http://x}}"},
		sdk.RuntimeOptions{Env: env(map[string]string{"SANZU_ENRICH_T_TOKEN": "s3cret-value"})})
	h.one("10.0.0.1")
	for _, line := range h.log.Lines() {
		if strings.Contains(line, "s3cret") {
			t.Errorf("secret in log: %s", line)
		}
	}
	if !h.log.Contains("token=[redacted]") {
		t.Error(h.log.Lines())
	}
	for _, s := range []string{fmt.Sprint(got), fmt.Sprintf("%+v", got), fmt.Sprintf("%#v", got), fmt.Sprintf("%q %s", got.Token, got.Token)} {
		if strings.Contains(s, "s3cret") {
			t.Errorf("secret printed: %s", s)
		}
	}
	if data, _ := json.Marshal(got); strings.Contains(string(data), "s3cret") {
		t.Errorf("secret marshaled: %s", data)
	}
}

type wrongList struct{}

func (wrongList) Lookup(context.Context, tkey) (tout, error)     { return tout{}, nil }
func (wrongList) List(context.Context, func(tkey, dupOut)) error { return nil }

type nothing struct{}

func TestDegraded(t *testing.T) {
	cases := []struct {
		what, yaml string
		new        func(tcfg) (any, error)
		why        string
	}{
		{"New fails", "", func(tcfg) (any, error) { return nil, errors.New("bad URL") }, "bad URL"},
		{"New panics", "", func(tcfg) (any, error) { panic("nil map") }, "panic: nil map"},
		{"no capability", "", func(tcfg) (any, error) { return nothing{}, nil }, "implements none"},
		{"mistyped List", "", func(tcfg) (any, error) { return wrongList{}, nil }, "wrong signature"},
		{"nil source", "", func(tcfg) (any, error) { return nil, nil }, "no source"},
		{"wrong config type", "  config: {limit: lots}\n", nil, "config limit: not an integer"},
		{"wrong setting type", "  ttl: soon\n", nil, "ttl: not a duration"},
		{"invalid setting", "  source_rps: 0\n", nil, "source_rps"},
		{"bad enabled", "", nil, ""},
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			if c.new == nil {
				c.new = func(tcfg) (any, error) { return looker{newFake()}, nil }
			}
			registerDef(t, sdk.Def[tcfg, tkey, tout]{Name: "t", Bindings: testBindings, New: c.new})
			yaml := "t:\n  enabled: true\n" + c.yaml
			if c.what == "bad enabled" {
				yaml, c.why = "t:\n  enabled: maybe\n", "enabled: not a boolean"
			}
			h := startFiles(t, map[string]string{"t.yaml": yaml}, sdk.RuntimeOptions{})
			r := sdktest.Row("src_addr", "192.0.2.1", "dst_addr", "192.0.2.2")
			z := sdktest.Row("src_addr", "::", "dst_addr", "::")
			h.process(r, z)
			h.expect(r, "", "t:unavailable")
			h.expect(z, "") // would not have been looked up
			if r["t_dst_speed"] != uint64(0) {
				t.Errorf("defaults not written: %#v", r["t_dst_speed"])
			}
			if h.metric("unavailable_total", "degraded") != 1 || h.metric("errors_total") != 1 || !h.log.Contains(c.why) {
				t.Errorf("degraded %v errors %v log %v", h.metric("unavailable_total", "degraded"), h.metric("errors_total"), h.log.Lines())
			}
		})
	}
}

func TestMissingRequiredIsDegraded(t *testing.T) {
	registerTyped(t, nil, nil)
	h := startFiles(t, map[string]string{"t.yaml": "t: {enabled: true, config: {url: '${NOPE:}'}}"}, sdk.RuntimeOptions{Env: env(nil)})
	r := h.one("10.0.0.1")
	if strings.Join(sdktest.Flags(r), " ") != "t:unavailable" || !h.log.Contains("missing required config url") || !h.log.Contains("missing required env SANZU_ENRICH_T_TOKEN") {
		t.Errorf("%v %v", sdktest.Flags(r), h.log.Lines())
	}
}

func TestConfigErrors(t *testing.T) {
	register(t, looker{newFake()})
	for what, yaml := range map[string]string{
		"malformed":          "t: {enabled: true",
		"unknown enricher":   "nope: {enabled: false}",
		"unknown key":        "t: {enable: true}",
		"unknown config key": "t: {config: {uri: x}}",
		"config not a map":   "t: {config: [a]}",
		"entry not a map":    "t: true",
		"top not a map":      "- t",
		"duplicate key":      "t: {enabled: true}\nt: {enabled: false}",
		"unknown type":       "r: {type: ftp}",
		"two documents":      "t: {}\n---\nt: {}",
	} {
		dir := writeDir(t, map[string]string{"t.yaml": yaml})
		if _, err := sdk.NewRuntime(sdk.RuntimeOptions{Dir: dir}); err == nil {
			t.Errorf("%s: accepted", what)
		}
	}
	dir := writeDir(t, map[string]string{"a.yaml": "t: {}", "b.yaml": "t: {}"})
	if _, err := sdk.NewRuntime(sdk.RuntimeOptions{Dir: dir}); err == nil {
		t.Error("enricher configured in two files: accepted")
	}
	// Disabled, absent, empty: nothing runs.
	for _, files := range []map[string]string{{"t.yaml": "t: {}"}, {"t.yaml": "# nothing\n"}, {}} {
		h := startFiles(t, files, sdk.RuntimeOptions{})
		if r := h.one("10.0.0.1"); len(r) != 3 || len(h.rt.Columns()) != 0 {
			t.Errorf("disabled enricher touched the row: %v", r)
		}
	}
}

func TestRegisterPanics(t *testing.T) {
	register(t, looker{newFake()})
	type untagged struct{ A string }
	type badType struct {
		A int `sanzu:"a"`
	}
	type badNorm struct {
		A string `sanzu:"a,norm=upper"`
	}
	ok := func(tcfg) (any, error) { return nil, nil }
	b := func(prefix string) []sdk.Binding {
		return []sdk.Binding{{Prefix: prefix, Key: map[string]string{"a": "src_addr"}}}
	}
	hb := func(prefix string) []sdk.Binding {
		return []sdk.Binding{{Prefix: prefix, Key: map[string]string{"host": "src_addr"}}}
	}
	for what, f := range map[string]func(){
		"bad name":       func() { sdk.Register(sdk.Def[tcfg, tkey, tout]{Name: "Bad", Bindings: hb("x_"), New: ok}) },
		"core flag name": func() { sdk.Register(sdk.Def[tcfg, tkey, tout]{Name: "geoip", Bindings: hb("x_"), New: ok}) },
		"duplicate":      func() { sdk.Register(sdk.Def[tcfg, tkey, tout]{Name: "t", Bindings: hb("x_"), New: ok}) },
		"no New":         func() { sdk.Register(sdk.Def[tcfg, tkey, tout]{Name: "x", Bindings: hb("x_")}) },
		"no bindings":    func() { sdk.Register(sdk.Def[tcfg, tkey, tout]{Name: "x", New: ok}) },
		"unmapped key":   func() { sdk.Register(sdk.Def[tcfg, tkey, tout]{Name: "x", Bindings: b("x_"), New: ok}) },
		"taken column":   func() { sdk.Register(sdk.Def[tcfg, tkey, tout]{Name: "x", Bindings: hb("t_src_"), New: ok}) },
		"core column":    func() { sdk.Register(sdk.Def[tcfg, tkey, tout]{Name: "x", Bindings: hb("exporter_"), New: ok}) },
		"untagged key":   func() { sdk.Register(sdk.Def[tcfg, untagged, tout]{Name: "x", Bindings: b("x_"), New: ok}) },
		"key type":       func() { sdk.Register(sdk.Def[tcfg, badType, tout]{Name: "x", Bindings: b("x_"), New: ok}) },
		"norm":           func() { sdk.Register(sdk.Def[tcfg, badNorm, tout]{Name: "x", Bindings: b("x_"), New: ok}) },
		"out type":       func() { sdk.Register(sdk.Def[tcfg, tkey, badType]{Name: "x", Bindings: hb("x_"), New: ok}) },
		"config type": func() {
			sdk.Register(sdk.Def[untagged, tkey, tout]{Name: "x", Bindings: hb("x_"), New: func(untagged) (any, error) { return nil, nil }})
		},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: no panic", what)
					sdk.Unregister("x")
				}
			}()
			f()
		}()
	}
}

type colCfg struct {
	ByIndex bool `sanzu:"by_index"`
}

func TestColumnsAndBind(t *testing.T) {
	type out struct {
		A string   `sanzu:"a" doc:"the a"`
		B string   `sanzu:"b,highcard"`
		C uint64   `sanzu:"c"`
		D int64    `sanzu:"d"`
		E float64  `sanzu:"e"`
		F bool     `sanzu:"f"`
		G []string `sanzu:"g"`
	}
	registerDef(t, sdk.Def[colCfg, indexText, out]{
		Name: "t",
		Bind: func(c colCfg) []sdk.Binding {
			col := "in_if_name"
			if c.ByIndex {
				col = "in_if_index"
			}
			return []sdk.Binding{{Prefix: "t_", Key: map[string]string{"index": col}}}
		},
		New: func(colCfg) (any, error) { return nil, errors.New("unused") },
	})
	var got []string
	for _, c := range sdk.AllColumns() {
		got = append(got, c.Name+" "+c.CHType)
	}
	want := "t_a LowCardinality(String),t_b String,t_c UInt64,t_d Int64,t_e Float64,t_f Bool,t_g Array(LowCardinality(String))"
	if strings.Join(got, ",") != want {
		t.Errorf("%v", got)
	}
	if sdk.AllColumns()[0].Doc != "the a" || strings.Join(sdk.Registered(), ",") != "t" {
		t.Error("doc or Registered")
	}
}

type fakeCH struct {
	columns atomic.Value // string: the columns of flows
	local   atomic.Value // string: of flows_local; unset = the same
	down    atomic.Bool
	calls   atomic.Int64
}

func (c *fakeCH) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c.calls.Add(1)
	body, _ := io.ReadAll(r.Body)
	if c.down.Load() {
		http.Error(w, "starting up", http.StatusServiceUnavailable)
		return
	}
	if r.Header.Get("X-ClickHouse-User") != "ingest" || r.Header.Get("X-ClickHouse-Key") != "pw" ||
		r.URL.Query().Get("param_db") != "sanzu" || r.URL.Query().Get("param_tbl") != "flows" ||
		r.URL.Query().Get("param_local") != "flows_local" || !strings.Contains(string(body), "system.columns") {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	local, ok := c.local.Load().(string)
	if !ok {
		local = c.columns.Load().(string)
	}
	for table, cols := range map[string]string{"flows": c.columns.Load().(string), "flows_local": local} {
		for _, name := range strings.Fields(cols) {
			fmt.Fprintf(w, "%s\t%s\n", table, name)
		}
	}
}

func TestClickHouseColumnCheck(t *testing.T) {
	complete := "src_addr\nt_src_site\nt_src_role\nt_src_speed\nt_src_tags\nt_dst_site\nt_dst_role\nt_dst_speed\nt_dst_tags\n"
	ch := &fakeCH{}
	srv := httptest.NewServer(ch)
	defer srv.Close()
	opts := func() sdk.RuntimeOptions {
		return sdk.RuntimeOptions{ClickHouse: &sdk.ClickHouse{URL: srv.URL, User: "ingest", Password: "pw", Database: "sanzu", Table: "flows"}}
	}
	register(t, lister{newFake("192.0.2.1")})
	yaml := map[string]string{"t.yaml": "t: {enabled: true}"}

	ch.columns.Store(complete)
	h := startFiles(t, yaml, opts())
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1")

	ch.columns.Store(strings.Replace(complete, "t_dst_tags\n", "", 1))
	h = startFiles(t, yaml, opts())
	r := h.one("192.0.2.1")
	if _, wrote := r["t_src_site"]; wrote || strings.Join(sdktest.Flags(r), " ") != "t:unavailable" {
		t.Errorf("missing column: row %v", r)
	}
	if h.metric("unavailable_total", "schema") != 1 || !h.log.Contains("lacks column(s) t_dst_tags") {
		t.Error(h.log.Lines())
	}

	// Either table lacking a column degrades, and so does one that lacks it while
	// the other cannot be read.
	partial := strings.Replace(complete, "t_src_role\n", "", 1)
	for name, c := range map[string]struct{ flows, local, where string }{
		"only on flows_local": {complete, partial, "on sanzu.flows_local."},
		"only on flows":       {partial, complete, "on sanzu.flows."},
		"on both":             {partial, partial, "on sanzu.flows and sanzu.flows_local."},
		"local unreadable":    {partial, "", "on sanzu.flows."},
	} {
		ch.columns.Store(c.flows)
		ch.local.Store(c.local)
		h = startFiles(t, yaml, opts())
		r = h.one("192.0.2.1")
		if _, wrote := r["t_src_site"]; wrote || strings.Join(sdktest.Flags(r), " ") != "t:unavailable" {
			t.Errorf("%s: row %v", name, r)
		}
		if !h.log.Contains("lacks column(s) t_src_role " + c.where) {
			t.Errorf("%s: %v", name, h.log.Lines())
		}
	}
	ch.columns.Store(strings.Replace(complete, "t_dst_tags\n", "", 1))
	ch.local = atomic.Value{}

	// A ClickHouse that is down never degrades; the check is retried.
	ch.down.Store(true)
	h = startFiles(t, yaml, opts())
	at := time.Now()
	h.expect(h.one("192.0.2.1"), "site-192.0.2.1")
	if time.Since(at) > 8*time.Second {
		t.Error("the first batch waited for a down ClickHouse")
	}
	ch.down.Store(false)
	eventually(t, "the retried check", func() bool { return len(sdktest.Flags(h.one("192.0.2.1"))) == 1 })
}

func TestNilAndOddRows(t *testing.T) {
	register(t, lister{newFake("192.0.2.1")})
	h := start(t, "")
	r := sdk.Row{"src_addr": "198.51.100.1", "enrich_missing": []string{"geoip"}}
	odd := sdk.Row{"src_addr": "198.51.100.1", "enrich_missing": 5}
	h.process(nil, r, odd, sdk.Row{})
	if strings.Join(sdktest.Flags(r), " ") != "geoip t t:unavailable" {
		t.Errorf("%v", sdktest.Flags(r)) // dst_addr absent: dependency
	}
	if len(sdktest.Flags(odd)) != 2 {
		t.Errorf("%v", sdktest.Flags(odd))
	}
}

func TestRowPanicContained(t *testing.T) {
	register(t, lister{newFake("192.0.2.1")})
	h := start(t, "")
	// A metrics adapter that panics must take down neither a batch, a background
	// goroutine nor the process.
	m := panicMetrics{}
	dir := writeDir(t, map[string]string{"t.yaml": "t: {enabled: true, preload_wait: 100ms}"})
	rt, err := sdk.NewRuntime(sdk.RuntimeOptions{Dir: dir, Metrics: m, Now: h.clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close(context.Background())
	rt.ProcessBatch(context.Background(), []sdk.Row{sdktest.Row("src_addr", "192.0.2.1")})
}

type panicMetrics struct{}

func (panicMetrics) Counter(string, ...string) func(int64, ...string) {
	return func(d int64, _ ...string) {
		if d != 0 {
			panic("metrics")
		}
	}
}
func (panicMetrics) Gauge(string, ...string) func(float64, ...string) {
	return func(float64, ...string) {}
}
func (panicMetrics) Timer(string, ...string) func(time.Duration, ...string) {
	return func(time.Duration, ...string) {}
}

func TestRollupOption(t *testing.T) {
	type out struct {
		Site  string `sanzu:"site,rollup"`
		Desc  string `sanzu:"desc,highcard"`
		N     uint64 `sanzu:"n,rollup"`
		Plain string `sanzu:"plain"`
	}
	registerDef(t, sdk.Def[colCfg, indexText, out]{
		Name:     "t",
		Bindings: []sdk.Binding{{Prefix: "t_", Key: map[string]string{"index": "in_if_name"}}},
		New:      func(colCfg) (any, error) { return nil, errors.New("unused") },
	})
	var got []string
	for _, c := range sdk.AllColumns() {
		got = append(got, fmt.Sprintf("%s:%t", c.Name, c.Rollup))
	}
	if want := "t_site:true,t_desc:false,t_n:true,t_plain:false"; strings.Join(got, ",") != want {
		t.Errorf("got %v, want %s", got, want)
	}
}

func TestRollupOptionRefusesUnboundedTypes(t *testing.T) {
	type tags struct {
		A []string `sanzu:"a,rollup"`
	}
	type floats struct {
		A float64 `sanzu:"a,rollup"`
	}
	type highcard struct {
		A string `sanzu:"a,rollup,highcard"`
	}
	type highcard2 struct {
		A string `sanzu:"a,highcard,rollup"`
	}
	check := func(what string, f func()) {
		t.Helper()
		defer sdk.Unregister("x")
		defer func() {
			r := recover()
			if r == nil || !strings.Contains(fmt.Sprint(r), "rollup") && !strings.Contains(fmt.Sprint(r), "highcard") {
				t.Errorf("%s: panic %v", what, r)
			}
		}()
		f()
	}
	b := []sdk.Binding{{Prefix: "x_", Key: map[string]string{"index": "in_if_name"}}}
	n := func(colCfg) (any, error) { return nil, nil }
	check("[]string", func() { sdk.Register(sdk.Def[colCfg, indexText, tags]{Name: "x", Bindings: b, New: n}) })
	check("float64", func() { sdk.Register(sdk.Def[colCfg, indexText, floats]{Name: "x", Bindings: b, New: n}) })
	check("highcard", func() { sdk.Register(sdk.Def[colCfg, indexText, highcard]{Name: "x", Bindings: b, New: n}) })
	check("highcard first", func() { sdk.Register(sdk.Def[colCfg, indexText, highcard2]{Name: "x", Bindings: b, New: n}) })
}
