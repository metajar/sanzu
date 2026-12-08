package sdk_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/metajar/sanzu/enrichers/sdk"
	"github.com/metajar/sanzu/enrichers/sdk/sdktest"
)

// private expects absence for addresses outside 10/8.
type private struct{}

func (private) FlagMiss(k tkey) bool { return k.Host.IsPrivate() }

type privateLister struct {
	lister
	private
}

type privateLooker struct {
	looker
	private
}

func TestMissFlagger(t *testing.T) {
	for name, source := range map[string]func(*fake) any{
		"listed": func(f *fake) any { return privateLister{lister: lister{f}} },
		"lookup": func(f *fake) any { return privateLooker{looker: looker{f}} },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake("10.0.0.1")
			register(t, source(f))
			h := start(t, quiet)
			h.expect(h.one("10.0.0.1"), "site-10.0.0.1")
			h.expect(h.one("10.0.0.2"), "", "t")
			h.expect(h.one("192.0.2.9"), "")
			h.expect(h.one("192.0.2.9"), "") // from memory too
			if got := h.metric("misses_total"); got != 1 {
				t.Errorf("misses_total = %v, want 1", got)
			}
			tool, err := sdk.OpenTool("t", sdk.ToolOptions{Dir: h.dir})
			if err != nil {
				t.Fatal(err)
			}
			defer tool.Close()
			v := tool.Resolve(context.Background(), map[string]any{"host": "192.0.2.9"})
			if v.Status != sdk.StatusNotFound || v.Flag != "" {
				t.Errorf("tool: %+v", v)
			}
		})
	}
}

// An expected absence is still flagged when it could not be determined.
func TestMissFlaggerNeverHidesUnavailable(t *testing.T) {
	f := newFake()
	f.err = errors.New("500")
	register(t, privateLooker{looker: looker{f}})
	h := start(t, quiet)
	h.expect(h.one("192.0.2.9"), "", "t:unavailable")
}

func TestSmallTableMayShrink(t *testing.T) {
	all := hosts(20)
	f := newFake(all...)
	register(t, lister{f})
	h := start(t, "")
	h.one(all[0])
	drop := func(n int) {
		f.set(func() {
			f.data = newFake(all[n:]...).data
		})
	}
	drop(11)
	if got := sdk.SyncNow(h.rt, "t"); got != "rejected" {
		t.Fatalf("11 of 20 removed: %s", got)
	}
	drop(10) // half the table, but no more than max_delete_floor entries
	if got := sdk.SyncNow(h.rt, "t"); got != "accepted" {
		t.Fatalf("10 of 20 removed: %s", got)
	}
	drop(20)
	if got := sdk.SyncNow(h.rt, "t"); got != "rejected" {
		t.Fatalf("empty list under the floor: %s", got)
	}
}

type numKey struct {
	ID string `sanzu:"id"`
}

type numOut struct {
	Got string `sanzu:"got"`
}

type echo struct{}

func (echo) Lookup(_ context.Context, k numKey) (numOut, error) { return numOut{k.ID}, nil }

type portKey struct {
	Port uint64 `sanzu:"port"`
}

type portEcho struct{}

func (portEcho) Lookup(context.Context, portKey) (numOut, error) { return numOut{"x"}, nil }

// A numeric column bound to a string key field arrives as plain decimal.
func TestNumericColumnAsString(t *testing.T) {
	registerDef(t, sdk.Def[struct{}, numKey, numOut]{
		Name: "t", Bindings: []sdk.Binding{{Prefix: "t_", Key: map[string]string{"id": "vlan_id"}}},
		New: func(struct{}) (any, error) { return echo{}, nil },
	})
	h := start(t, quiet)
	for _, c := range []struct {
		in   any
		want string
		flag []string
	}{
		{uint32(4294967295), "4294967295", nil},
		{float64(4294967295), "4294967295", nil},
		{json.Number("3"), "3", nil},
		{int64(12345678), "12345678", nil},
		{0, "", nil}, {float64(0), "", nil}, {json.Number("0"), "", nil}, {"", "", nil},
		{nil, "", []string{"t:unavailable"}}, // the column is not there at all
		{1.5, "", []string{"t:unavailable"}},
	} {
		r := sdktest.Row("vlan_id", c.in)
		h.process(r)
		if r["t_got"] != c.want || !slices.Equal(sdktest.Flags(r), c.flag) {
			t.Errorf("%T(%v): got %v flags %v, want %q %v", c.in, c.in, r["t_got"], sdktest.Flags(r), c.want, c.flag)
		}
	}
}

func TestZeroUintKeySkipped(t *testing.T) {
	registerDef(t, sdk.Def[struct{}, portKey, numOut]{
		Name: "t", Bindings: []sdk.Binding{{Prefix: "t_", Key: map[string]string{"port": "dst_port"}}},
		New: func(struct{}) (any, error) { return portEcho{}, nil },
	})
	h := start(t, quiet)
	for _, v := range []any{0, "0", json.Number("0")} {
		r := sdktest.Row("dst_port", v)
		h.process(r)
		if r["t_got"] != "" || len(sdktest.Flags(r)) != 0 {
			t.Errorf("%T(%v): got %v flags %v", v, v, r["t_got"], sdktest.Flags(r))
		}
	}
}
