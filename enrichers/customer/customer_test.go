package customer

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/metajar/sanzu/enrichers/sdk"
	"github.com/metajar/sanzu/enrichers/sdk/sdktest"
)

const header = "prefix,customer_id,customer_name\n"

func list(t *testing.T, cfg Config) (map[string]Out, error) {
	t.Helper()
	s, err := newSource(cfg)
	if err != nil {
		return nil, err
	}
	got := map[string]Out{}
	err = s.ListPrefixes(context.Background(), func(p netip.Prefix, o Out) { got[p.String()] = o })
	return got, err
}

func file(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "customers.csv")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestFile(t *testing.T) {
	got, err := list(t, Config{Source: file(t, "# comment\n"+header+
		"10.0.0.0/8,C-1,Wide\n"+
		"10.1.0.0/16,C-2,\"Narrow, Inc\"\n"+
		"10.1.0.0/16,C-2,\"Narrow, Inc\"\n"+ // the same line twice is harmless
		"# comment\n"+
		"2001:0db8:0000::/48, C-3 , Six\n"+
		"::ffff:192.0.2.0/120,C-4,Mapped\n")})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Out{
		"10.0.0.0/8":    {"C-1", "Wide"},
		"10.1.0.0/16":   {"C-2", "Narrow, Inc"},
		"2001:db8::/48": {"C-3", "Six"},
		"192.0.2.0/24":  {"C-4", "Mapped"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%v", got)
	}
}

func TestByteOrderMark(t *testing.T) {
	got, err := list(t, Config{Source: file(t, "\uFEFF"+header+"10.0.0.0/8,C-1,A\n")})
	if err != nil || len(got) != 1 {
		t.Fatalf("%v %v", got, err)
	}
}

// A bad source is refused as a whole.
func TestBadSource(t *testing.T) {
	for what, content := range map[string]string{
		"empty":                     "",
		"no header":                 "10.0.0.0/8,C-1,A\n",
		"error page":                "<html>error</html>\n",
		"not a prefix":              header + "10.0.0.1,C-1,A\n",
		"host bits":                 header + "10.0.0.1/8,C-1,A\n",
		"missing field":             header + "10.0.0.0/8,C-1\n",
		"extra field":               header + "10.0.0.0/8,C-1,A,B\n",
		"empty id":                  header + "10.0.0.0/8,,A\n",
		"empty name":                header + "10.0.0.0/8,C-1,\n",
		"two customers, one prefix": header + "10.0.0.0/8,C-1,A\n10.0.0.0/8,C-2,B\n",
		"two names, one prefix":     header + "10.0.0.0/8,C-1,A\n10.0.0.0/8,C-1,B\n",
		"good line then bad line":   header + "10.0.0.0/8,C-1,A\nnonsense,C-2,B\n",
	} {
		got, err := list(t, Config{Source: file(t, content)})
		if err == nil || len(got) != 0 {
			t.Errorf("%s: emitted %d prefixes, error %v", what, len(got), err)
		}
	}
	if _, err := list(t, Config{Source: filepath.Join(t.TempDir(), "missing.csv")}); err == nil {
		t.Error("missing file accepted")
	}
	if _, err := list(t, Config{}); err == nil {
		t.Error("empty source accepted")
	}
}

func TestHTTP(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer s3cret" {
			http.Error(w, "no", http.StatusForbidden)
			return
		}
		w.Write([]byte(header + "10.0.0.0/8,C-1,A\n"))
	}))
	defer srv.Close()
	got, err := list(t, Config{Source: srv.URL, Token: "Bearer s3cret"})
	if err != nil || got["10.0.0.0/8"] != (Out{"C-1", "A"}) {
		t.Fatalf("%v %v", got, err)
	}
	if _, err := list(t, Config{Source: srv.URL}); err == nil {
		t.Error("HTTP 403 accepted")
	}
}

// Only unmatched addresses inside own_ranges are a gap worth flagging.
func TestFlagMiss(t *testing.T) {
	s, err := newSource(Config{Source: "x", OwnRanges: []string{"10.0.0.0/8", "2001:db8:1::/48"}})
	if err != nil {
		t.Fatal(err)
	}
	for addr, want := range map[string]bool{
		"::ffff:10.9.9.9":   true,
		"2001:db8:1::5":     true,
		"::ffff:8.8.8.8":    false,
		"::ffff:172.16.0.1": false,
		"2001:db8:2::5":     false,
	} {
		a, err := sdk.ParseIP(addr)
		if err != nil {
			t.Fatal(err)
		}
		if got := s.FlagMiss(Key{a}); got != want {
			t.Errorf("%s: flag %v, want %v", addr, got, want)
		}
	}
	if _, err := newSource(Config{Source: "x", OwnRanges: []string{"10.0.0.1/8"}}); err == nil {
		t.Error("bad own_ranges accepted")
	}
}

// The demo file must stay loadable.
func TestDemoFile(t *testing.T) {
	got, err := list(t, Config{Source: "../../connect/data/customers.csv"})
	if err != nil || len(got) < 5 {
		t.Fatalf("%d prefixes, %v", len(got), err)
	}
}

func TestConformance(t *testing.T) {
	key := func(addr string) map[string]any { return map[string]any{"addr": addr} }
	// 10.0.1.200 is in 10.0.1.0/24 and in the more specific 10.0.1.128/25.
	sdktest.Conformance(t, "customer", sdktest.Fixtures{
		Config: map[string]any{"source": "../../connect/data/customers.csv"},
		Found: []sdktest.Case{
			{Key: key("::ffff:10.0.1.200"), Want: map[string]any{"id": "C-1003", "name": "Globex Analytics"}},
			{Key: key("::ffff:10.0.1.5"), Want: map[string]any{"id": "C-1002", "name": "Globex"}},
			{Key: key("2001:0db8:0001:0000:0000:0000:0000:0010"), Want: map[string]any{"id": "C-1002"}},
		},
		NotFound: []map[string]any{key("::ffff:8.8.8.8"), key("2001:db8:2::1")},
	})
}
