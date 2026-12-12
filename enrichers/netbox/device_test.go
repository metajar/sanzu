package netbox

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/metajar/sanzu/enrichers/netbox/netboxtest"
	"github.com/metajar/sanzu/enrichers/sdk"
	"github.com/metajar/sanzu/enrichers/sdk/sdktest"
)

const testToken = "0123456789abcdef"

// double starts a NetBox test double and returns it with its URL.
func double(t testing.TB, opts netboxtest.Options) (*netboxtest.Server, string) {
	t.Helper()
	if opts.Token == "" {
		opts.Token = testToken
	}
	nb := netboxtest.New(opts)
	srv := httptest.NewServer(nb)
	t.Cleanup(srv.Close)
	return nb, srv.URL
}

func ip(t testing.TB, s string) sdk.IP {
	t.Helper()
	a, err := sdk.ParseIP(s)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func devices(t testing.TB, url string) *deviceSource {
	t.Helper()
	s, err := newDeviceSource(DeviceConfig{URL: url, Token: testToken})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// collect runs List and returns how often each key was emitted and its value.
func collect[K comparable, O any](t testing.TB, list func(context.Context, func(K, O)) error) (map[K]O, map[K]int) {
	t.Helper()
	out, n := map[K]O{}, map[K]int{}
	if err := list(context.Background(), func(k K, o O) { out[k] = o; n[k]++ }); err != nil {
		t.Fatal(err)
	}
	return out, n
}

func TestDeviceListAndLookup(t *testing.T) {
	_, url := double(t, netboxtest.Options{Demo: true})
	s := devices(t, url)
	listed, _ := collect(t, s.List)
	if len(listed) != 10 {
		t.Fatalf("listed %d keys, want 10", len(listed))
	}
	want := DeviceOut{Name: "edge-2", Site: "north", Role: "edge", Tenant: "sanzu-demo", Platform: "junos"}
	// The forms a row and NetBox use for one address are one key.
	for _, form := range []string{"192.0.2.1", "::ffff:192.0.2.1", "192.0.2.1/32"} {
		if got := listed[DeviceKey{ip(t, form)}]; got != want {
			t.Errorf("%s: %+v", form, got)
		}
	}
	if got := listed[DeviceKey{ip(t, "2001:0db8:0000:0000:0000:0000:0000:0001")}]; got.Name != "core-1" {
		t.Errorf("expanded IPv6: %+v", got)
	}
	for k, o := range listed {
		got, err := s.Lookup(context.Background(), k)
		if err != nil || got != o {
			t.Errorf("Lookup(%s) = %+v, %v; List had %+v", k.Device, got, err, o)
		}
	}
}

func TestDeviceWithoutOptionalAttributes(t *testing.T) {
	nb, url := double(t, netboxtest.Options{})
	nb.AddDevice(netboxtest.Device{IP4: "192.0.2.9/24"})
	listed, _ := collect(t, devices(t, url).List)
	if got, ok := listed[DeviceKey{ip(t, "192.0.2.9")}]; !ok || got != (DeviceOut{}) {
		t.Fatalf("listed %+v %v", got, ok)
	}
}

func TestPagination(t *testing.T) {
	nb, url := double(t, netboxtest.Options{Devices: 2500})
	listed, _ := collect(t, devices(t, url).List)
	if len(listed) != 2500 || nb.Calls()["devices"] != 3 {
		t.Fatalf("%d keys in %d requests, want 2500 in 3", len(listed), nb.Calls()["devices"])
	}
}

func TestAuthorizationHeader(t *testing.T) {
	for token, want := range map[string]string{
		"0123456789abcdef": "Token 0123456789abcdef",
		"nbt_key.secret":   "Bearer nbt_key.secret",
	} {
		var got string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got = r.Header.Get("Authorization")
			w.Write([]byte(`{"count":0,"next":null,"results":[]}`))
		}))
		s, err := newDeviceSource(DeviceConfig{URL: srv.URL + "/", Token: sdk.Secret(token)})
		if err != nil {
			t.Fatal(err)
		}
		collect(t, s.List)
		srv.Close()
		if got != want {
			t.Errorf("header %q, want %q", got, want)
		}
	}
}

func TestBadConfig(t *testing.T) {
	for _, c := range []DeviceConfig{{URL: "", Token: "x"}, {URL: "netbox.example.com", Token: "x"}, {URL: "http://netbox"}} {
		if _, err := newDeviceSource(c); err == nil {
			t.Errorf("%q accepted", c.URL)
		}
	}
}

// Two devices with one primary address: never pick one of them.
func TestDeviceAmbiguous(t *testing.T) {
	nb, url := double(t, netboxtest.Options{Demo: true})
	nb.AddDevice(netboxtest.Device{Name: "impostor", IP4: "192.0.2.1/24"})
	s := devices(t, url)
	_, n := collect(t, s.List)
	if got := n[DeviceKey{ip(t, "192.0.2.1")}]; got != 2 {
		t.Errorf("List emitted the shared address %d times, want 2 (the SDK marks it ambiguous)", got)
	}
	if got := n[DeviceKey{ip(t, "192.0.2.2")}]; got != 1 {
		t.Errorf("List emitted an unshared address %d times", got)
	}
	if _, err := s.Lookup(context.Background(), DeviceKey{ip(t, "192.0.2.1")}); !errors.Is(err, sdk.ErrAmbiguous) {
		t.Errorf("Lookup error %v, want ErrAmbiguous", err)
	}
}

// Only a real absence is ErrNotFound; every failure is "unavailable".
func TestDeviceErrors(t *testing.T) {
	nb, url := double(t, netboxtest.Options{Demo: true})
	s := devices(t, url)
	k := DeviceKey{ip(t, "192.0.2.1")}

	if _, err := s.Lookup(context.Background(), DeviceKey{ip(t, "203.0.113.1")}); !errors.Is(err, sdk.ErrNotFound) {
		t.Errorf("unknown address: %v, want ErrNotFound", err)
	}
	if n := nb.Calls()["devices"]; n != 0 {
		t.Errorf("an unknown address queried devices %d times", n)
	}

	unavailable := func(what string, s *deviceSource, ctx context.Context) {
		t.Helper()
		_, err := s.Lookup(ctx, k)
		listErr := s.List(ctx, func(DeviceKey, DeviceOut) {})
		for _, e := range []error{err, listErr} {
			if e == nil || errors.Is(e, sdk.ErrNotFound) || errors.Is(e, sdk.ErrAmbiguous) {
				t.Errorf("%s: %v, want an ordinary error", what, e)
			}
		}
	}
	for _, status := range []int{404, 403, 500} {
		nb.Apply(netboxtest.Mutation{Status: &status})
		unavailable(http.StatusText(status), s, context.Background())
	}
	ok := 0
	nb.Apply(netboxtest.Mutation{Status: &ok})
	unavailable("wrong token", &deviceSource{&client{base: s.c.base, token: "wrong", http: s.c.http}}, context.Background())
	unavailable("wrong path", devices(t, url+"/netbox"), context.Background())

	slow := 5000
	nb.Apply(netboxtest.Mutation{LatencyMS: &slow})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	unavailable("timeout", s, ctx)
	if time.Since(start) > 2*time.Second {
		t.Error("the context deadline was not honoured")
	}
}

// A 200 that is not a NetBox list (e.g. url points at something else) must not
// read as "NetBox has nothing".
func TestNotAListResponse(t *testing.T) {
	for _, body := range []string{`{}`, `<html>login</html>`, `{"count":0}`, `{"results":[]}`} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte(body)) }))
		err := devices(t, srv.URL).List(context.Background(), func(DeviceKey, DeviceOut) {})
		_, lookupErr := devices(t, srv.URL).Lookup(context.Background(), DeviceKey{ip(t, "192.0.2.1")})
		srv.Close()
		if err == nil || lookupErr == nil || errors.Is(lookupErr, sdk.ErrNotFound) {
			t.Errorf("%s: list %v, lookup %v", body, err, lookupErr)
		}
	}
}

// pages serves a hand-made listing: one body per offset.
func pages(t *testing.T, bodies map[string]string) *deviceSource {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(bodies[r.URL.Query().Get("offset")]))
	}))
	t.Cleanup(srv.Close)
	return devices(t, srv.URL)
}

func TestIncompleteListing(t *testing.T) {
	// A link to another host: only its query is used, so the token stays home.
	next := `"https://elsewhere.invalid/api/dcim/devices/?` + url.Values{"offset": {"1"}}.Encode() + `"`
	one := `{"id":1,"primary_ip4":{"address":"192.0.2.1/32"}}`
	two := `{"id":2,"primary_ip4":{"address":"192.0.2.2/32"}}`

	// An object inserted between two pages shows up twice: emitted once, no error.
	_, n := collect(t, pages(t, map[string]string{
		"":  `{"count":2,"next":` + next + `,"results":[` + one + `]}`,
		"1": `{"count":3,"next":null,"results":[` + one + `,` + two + `,{"id":3}]}`,
	}).List)
	if len(n) != 2 || n[DeviceKey{ip(t, "192.0.2.1")}] != 1 {
		t.Errorf("duplicate across pages: %v", n)
	}

	for what, bodies := range map[string]map[string]string{
		"deleted while listing": {
			"":  `{"count":3,"next":` + next + `,"results":[` + one + `]}`,
			"1": `{"count":2,"next":null,"results":[` + two + `]}`,
		},
		"short": {"": `{"count":5,"next":null,"results":[` + one + `]}`},
		"loops": {"": `{"count":2,"next":` + next + `,"results":[` + one + `]}`, "1": `{"count":2,"next":` + next + `,"results":[` + one + `]}`},
	} {
		err := pages(t, bodies).List(context.Background(), func(DeviceKey, DeviceOut) {})
		if err == nil || !strings.HasPrefix(err.Error(), "netbox:") {
			t.Errorf("%s: %v", what, err)
		}
	}

	nb, base := double(t, netboxtest.Options{Devices: 20})
	cut := 15
	nb.Apply(netboxtest.Mutation{Truncate: &cut})
	if err := devices(t, base).List(context.Background(), func(DeviceKey, DeviceOut) {}); err == nil {
		t.Error("truncated listing accepted")
	}
}

// failing is the double, except that looking up the address 203.0.113.50 answers
// HTTP 500 and 203.0.113.51 never answers in time.
func failing(t testing.TB, nb *netboxtest.Server) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("address") {
		case "203.0.113.50":
			http.Error(w, "boom", http.StatusInternalServerError)
		case "203.0.113.51":
			<-r.Context().Done()
		default:
			nb.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestDeviceConformance(t *testing.T) {
	nb := netboxtest.New(netboxtest.Options{Demo: true})
	for _, name := range []string{"twin-a", "twin-b"} {
		nb.AddDevice(netboxtest.Device{Name: name, IP4: "203.0.113.1/32"})
	}
	key := func(address string) map[string]any { return map[string]any{"device": address} }
	sdktest.Conformance(t, "netbox_device", sdktest.Fixtures{
		Config: map[string]any{"url": failing(t, nb)},
		Env:    map[string]string{"SANZU_ENRICH_NETBOX_DEVICE_TOKEN": testToken},
		Found: []sdktest.Case{
			{Key: key("::ffff:192.0.2.1"), Want: map[string]any{"name": "edge-2", "site": "north", "role": "edge", "tenant": "sanzu-demo", "platform": "junos"}},
			{Key: key("2001:0db8:0000:0000:0000:0000:0000:0001"), Want: map[string]any{"name": "core-1"}},
		},
		NotFound:    []map[string]any{key("203.0.113.9"), key("2001:db8::dead")},
		Ambiguous:   []map[string]any{key("203.0.113.1")},
		Unavailable: []map[string]any{key("203.0.113.50"), key("203.0.113.51")},
		Timeout:     time.Second,
	})
}
