package engine

// The same tests as in enrichers/build/bento/engine (only the import differs).

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/metajar/sanzu/enrichers/sdk"
)

// fakeRuntime writes one column and one flag on every row it is given.
type fakeRuntime struct {
	columns []sdk.Column
	batches []int
	closed  bool
}

func (f *fakeRuntime) ProcessBatch(_ context.Context, rows []sdk.Row) {
	f.batches = append(f.batches, len(rows))
	for _, r := range rows {
		r["fake_col"] = "x"
		missing, _ := r["enrich_missing"].([]any)
		r["enrich_missing"] = append(missing, "fake:unavailable")
	}
}
func (f *fakeRuntime) Columns() []sdk.Column       { return f.columns }
func (f *fakeRuntime) Close(context.Context) error { f.closed = true; return nil }

var oneColumn = []sdk.Column{{Name: "fake_col", CHType: "String", Enricher: "fake"}}

func build(t *testing.T, yaml string, rt *fakeRuntime, err error) (service.BatchProcessor, sdk.RuntimeOptions, error) {
	t.Helper()
	var got sdk.RuntimeOptions
	old := newRuntime
	newRuntime = func(o sdk.RuntimeOptions) (sdk.Runtime, error) {
		got = o
		if err != nil {
			return nil, err
		}
		return rt, nil
	}
	t.Cleanup(func() { newRuntime = old })
	conf, perr := spec().ParseYAML(yaml, nil)
	if perr != nil {
		t.Fatal(perr)
	}
	p, berr := newProcessor(conf, service.MockResources())
	return p, got, berr
}

func TestRowsAreEnrichedAndOtherMessagesLeftAlone(t *testing.T) {
	rt := &fakeRuntime{columns: oneColumn}
	p, _, err := build(t, "{}", rt, nil)
	if err != nil {
		t.Fatal(err)
	}
	batch := service.MessageBatch{
		service.NewMessage([]byte(`{"bytes":18446744073709551615,"enrich_missing":["geoip"]}`)),
		service.NewMessage([]byte(`not json`)),
		service.NewMessage([]byte(`[1,2]`)),
	}
	out, err := p.ProcessBatch(context.Background(), batch)
	if err != nil || len(out) != 1 || len(out[0]) != 3 {
		t.Fatalf("out=%v err=%v", out, err)
	}
	want := []string{
		// a 64-bit counter must survive the round trip exactly
		`{"bytes":18446744073709551615,"enrich_missing":["geoip","fake:unavailable"],"fake_col":"x"}`,
		`not json`,
		`[1,2]`,
	}
	for i, m := range out[0] {
		b, err := m.AsBytes()
		if err != nil {
			t.Fatal(err)
		}
		if string(b) != want[i] {
			t.Errorf("message %d: got %s want %s", i, b, want[i])
		}
		if m.GetError() != nil {
			t.Errorf("message %d is errored: %v", i, m.GetError())
		}
	}
	if !slices.Equal(rt.batches, []int{1}) {
		t.Errorf("runtime saw batches %v, want one batch of 1 row", rt.batches)
	}
	if err := p.Close(context.Background()); err != nil || !rt.closed {
		t.Errorf("Close: err=%v closed=%v", err, rt.closed)
	}
}

func TestNoEnabledEnricherDoesNotTouchTheBatch(t *testing.T) {
	rt := &fakeRuntime{}
	p, _, err := build(t, "{}", rt, nil)
	if err != nil {
		t.Fatal(err)
	}
	msg := service.NewMessage([]byte(`{ "a": 1 }`))
	out, err := p.ProcessBatch(context.Background(), service.MessageBatch{msg})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := out[0][0].AsBytes()
	if string(b) != `{ "a": 1 }` || len(rt.batches) != 0 {
		t.Errorf("message %s, runtime batches %v", b, rt.batches)
	}
}

func TestConfig(t *testing.T) {
	t.Setenv("CLICKHOUSE_URL", "")
	t.Setenv("CLICKHOUSE_USER", "")
	t.Setenv("CLICKHOUSE_PASSWORD", "pw")
	_, o, err := build(t, "{}", &fakeRuntime{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := sdk.ClickHouse{URL: "http://clickhouse-01:8123", User: "sanzu_ingest", Password: "pw", Database: "sanzu", Table: "flows"}
	if o.Dir != "/connect/enrichers" || o.ClickHouse == nil || *o.ClickHouse != want {
		t.Errorf("defaults: dir=%q clickhouse=%+v", o.Dir, o.ClickHouse)
	}
	if o.Logger == nil || o.Metrics == nil || o.Env == nil {
		t.Error("logger, metrics and env must be set")
	}

	t.Setenv("CLICKHOUSE_URL", "https://ch:8443")
	t.Setenv("CLICKHOUSE_USER", "u")
	_, o, _ = build(t, "dir: /x", &fakeRuntime{}, nil)
	if o.Dir != "/x" || o.ClickHouse.URL != "https://ch:8443" || o.ClickHouse.User != "u" {
		t.Errorf("env: dir=%q clickhouse=%+v", o.Dir, o.ClickHouse)
	}

	_, o, _ = build(t, "clickhouse_check: false", &fakeRuntime{}, nil)
	if o.ClickHouse != nil {
		t.Errorf("clickhouse_check false: got %+v", o.ClickHouse)
	}
}

func TestRuntimeErrorFailsTheConstructor(t *testing.T) {
	boom := errors.New("unknown enricher")
	if _, _, err := build(t, "{}", nil, boom); !errors.Is(err, boom) {
		t.Errorf("err=%v", err)
	}
}

// PassThroughKey: set when a processor has built (true: no enabled column, false: columns, which
// win over any pass-through one), absent when none built.
func TestPassThroughKey(t *testing.T) {
	res := service.MockResources()
	key := func() any {
		v, ok := res.GetGeneric(PassThroughKey{})
		if !ok {
			return "absent"
		}
		return v
	}
	old := newRuntime
	t.Cleanup(func() { newRuntime = old })
	conf, err := spec().ParseYAML("{}", nil)
	if err != nil {
		t.Fatal(err)
	}
	newFrom := func(rt sdk.Runtime, err error) {
		newRuntime = func(sdk.RuntimeOptions) (sdk.Runtime, error) { return rt, err }
		_, _ = newProcessor(conf, res)
	}
	newFrom(nil, errors.New("broken enrichers dir"))
	if k := key(); k != "absent" {
		t.Fatalf("after a failed build: %v", k)
	}
	newFrom(&fakeRuntime{}, nil)
	if k := key(); k != true {
		t.Fatalf("after a pass-through build: %v", k)
	}
	newFrom(&fakeRuntime{columns: []sdk.Column{{Name: "x"}}}, nil)
	if k := key(); k != false {
		t.Fatalf("after a build with columns: %v", k)
	}
	newFrom(&fakeRuntime{}, nil)
	if k := key(); k != false {
		t.Fatalf("a later pass-through build overrode columns: %v", k)
	}
}
