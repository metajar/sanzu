// The enrichers inside the SDK runtime, against the NetBox double with a fake
// clock: what NetBox is asked, and what the flows get.
package netbox

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/metajar/sanzu/enrichers/netbox/netboxtest"
	"github.com/metajar/sanzu/enrichers/sdk"
	"github.com/metajar/sanzu/enrichers/sdk/sdktest"
)

type harness struct {
	t       testing.TB
	rt      sdk.Runtime
	clock   *sdktest.Clock
	metrics *sdktest.Metrics
	log     *sdktest.Logger
}

// start runs a runtime configured by yaml. The clock only moves when a test says so.
func start(t testing.TB, clock *sdktest.Clock, yaml string) *harness {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "enrichers.yaml"), []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, clock: clock, metrics: &sdktest.Metrics{}, log: &sdktest.Logger{}}
	var err error
	h.rt, err = sdk.NewRuntime(sdk.RuntimeOptions{
		Dir: dir, Env: tokens,
		Logger: h.log, Metrics: h.metrics, Now: clock.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.rt.Close(context.Background()) })
	return h
}

// tokens is the environment of the runtime: the two tokens and nothing else.
func tokens(name string) string {
	if strings.HasSuffix(name, "_TOKEN") {
		return testToken
	}
	return ""
}

// listedYAML enables a listed enricher. The SDK jitters sync_interval by 10 %,
// so with 9m every 10 minute step of the clock brings exactly one new sync.
func listedYAML(name, url, extra string) string {
	return fmt.Sprintf("%s:\n  enabled: true\n  sync_interval: 9m\n  config: {url: %q%s}\n", name, url, extra)
}

const byIndex = ", ifindex_field: " + netboxtest.IfIndexField

func (h *harness) eventually(what string, ok func() bool) {
	h.t.Helper()
	for deadline := time.Now().Add(2 * time.Minute); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			h.t.Fatalf("timed out waiting for %s; log: %v", what, h.log.Lines())
		}
	}
}

func (h *harness) metric(name, enricher string) float64 {
	return h.metrics.Get("sanzu_enrich_"+name, enricher)
}

// synced waits until the n-th sync is complete: the list, then the one Lookup
// the SDK makes to check that List and Lookup agree.
func (h *harness) synced(enricher string, n int) {
	h.t.Helper()
	h.eventually(fmt.Sprintf("sync %d of %s", n, enricher), func() bool {
		return h.metric("source_latency_seconds", enricher) >= float64(2*n)
	})
	time.Sleep(200 * time.Millisecond) // let the SDK schedule the next one
}

// flow is a row as the pipeline hands it over.
func flow(exporter string, in, out any) sdk.Row {
	return sdktest.Row("exporter_address", exporter, "in_if_index", in, "out_if_index", out)
}

func (h *harness) enrich(r sdk.Row) sdk.Row {
	r["enrich_missing"] = []any{}
	h.rt.ProcessBatch(context.Background(), []sdk.Row{r})
	return r
}

func (h *harness) expect(r sdk.Row, flags []string, columns map[string]any) {
	h.t.Helper()
	h.enrich(r)
	if got := sdktest.Flags(r); !slices.Equal(got, flags) {
		h.t.Errorf("flags %v, want %v (row %v)", got, flags, r)
	}
	for col, want := range columns {
		if fmt.Sprint(r[col]) != fmt.Sprint(want) {
			h.t.Errorf("%s = %v, want %v", col, r[col], want)
		}
	}
}

// ---------------------------------------------------------------------------
// The cache proof: NetBox load does not depend on the flow rate.

// demoFlows covers all 16 demo interfaces.
func demoFlows() []sdk.Row {
	return []sdk.Row{
		flow("::ffff:192.168.1.1", 3, 7),
		flow("2001:0db8:0000:0000:0000:0000:0000:0001", json.Number("1"), float64(4294967295)),
		flow("::ffff:192.0.2.1", 1, 2),
		flow("::ffff:192.0.2.2", 1, 2),
		flow("::ffff:192.0.2.3", 1, 2),
		flow("::ffff:192.0.2.4", 1, 2),
		flow("::ffff:10.255.0.1", 10, 20),
		flow("2001:0db8:ffff:0000:0000:0000:0000:0010", 5, 6),
	}
}

// Keys NetBox does not have: an unknown exporter, and an interface of a device
// that has none.
func unknownFlows() []sdk.Row {
	return []sdk.Row{flow("::ffff:203.0.113.9", 1, 0), flow("::ffff:10.255.0.2", 1, 0)}
}

// send enriches n flows, cycling through the rows, in batches of up to 1000.
func (h *harness) send(rows []sdk.Row, n int) {
	batch := make([]sdk.Row, 0, 1000)
	for sent := 0; sent < n; sent += len(batch) {
		batch = batch[:0]
		for i := 0; i < min(1000, n-sent); i++ {
			r := rows[(sent+i)%len(rows)]
			if i < len(rows) { // a row appears many times in one batch; reset it once
				r["enrich_missing"] = []any{}
			}
			batch = append(batch, r)
		}
		h.rt.ProcessBatch(context.Background(), batch)
	}
}

// highRate is a million flows a minute; the race detector makes the same loop
// too slow, so it uses a tenth.
func highRate() int {
	if raceEnabled {
		return 100_000
	}
	return 1_000_000
}

func TestCacheProofListed(t *testing.T) {
	const minutes, step = 60, 10
	// 25 generated devices with 100 interfaces make the listing span 3 pages.
	const listPages = 1 + 3 // devices, interfaces
	const samplePages = 3   // the agreement Lookup: ip-addresses, devices, interfaces

	run := func(perMinute int) map[string]int {
		nb, url := double(t, netboxtest.Options{Demo: true, Devices: 25, InterfacesPerDevice: 100})
		h := start(t, sdktest.NewClock(), listedYAML("netbox_interface", url, byIndex))
		rows := append(demoFlows(), unknownFlows()...)
		syncs := 0
		for minute := 0; minute < minutes; minute += step {
			h.send(rows, perMinute*step)
			h.synced("netbox_interface", 1+syncs)
			h.clock.Advance(step * time.Minute)
			syncs++
		}
		h.synced("netbox_interface", 1+syncs)

		calls := nb.Calls()
		total := nb.TotalCalls()
		t.Logf("listed, %d flows/min for %d min (%d flows): %d syncs after the first load, NetBox requests %d %v",
			perMinute, minutes, perMinute*minutes, syncs, total, calls)
		if want := (listPages + samplePages) * (1 + syncs); total != want || calls["ip-addresses"] != 1+syncs {
			t.Errorf("requests = %d (%v), want (%d list pages + %d for the sample) x (1 + %d syncs) = %d",
				total, calls, listPages, samplePages, syncs, want)
		}
		// And the flows were enriched from memory.
		h.expect(rows[2], nil, map[string]any{"in_if_nb_description": "peering-ix", "out_if_nb_description": "office-lan"})
		h.expect(rows[len(rows)-1], []string{"netbox_interface"}, map[string]any{"in_if_nb_name": ""})
		return calls
	}
	low, high := run(100), run(highRate())
	if fmt.Sprint(low) != fmt.Sprint(high) {
		t.Errorf("NetBox requests depend on the flow rate: %v at 100/min, %v at %d/min", low, high, highRate())
	}
}

// perAddress counts the ip-addresses requests per address: one per Lookup.
type perAddress struct {
	next http.Handler
	mu   sync.Mutex
	n    map[string]int
}

func (p *perAddress) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if a := r.URL.Query().Get("address"); a != "" {
		p.mu.Lock()
		p.n[a]++
		p.mu.Unlock()
	}
	p.next.ServeHTTP(w, r)
}

// quiet waits until no Lookup is running or about to start.
func (h *harness) quiet(enricher string) {
	h.t.Helper()
	last, since := -1.0, time.Now()
	h.eventually("lookups to finish", func() bool {
		started, done := h.metric("source_requests_total", enricher), h.metric("source_latency_seconds", enricher)
		if started != done || done != last {
			last, since = done, time.Now()
			return false
		}
		return time.Since(since) > 150*time.Millisecond
	})
}

func TestCacheProofLookup(t *testing.T) {
	const minutes, ttl, negativeTTL = 60, 15, 1
	const knownKeys = 16
	// Hot keys are refreshed at 80 % of ttl, i.e. every 12 minutes.
	const callsPerKnownKey = (minutes-1)/(ttl*4/5) + 1

	run := func(perMinute int) int {
		nb := netboxtest.New(netboxtest.Options{Demo: true})
		count := &perAddress{next: nb, n: map[string]int{}}
		srv := httptest.NewServer(count)
		t.Cleanup(srv.Close)
		h := start(t, sdktest.NewClock(), fmt.Sprintf(`
netbox_interface:
  enabled: true
  ttl: %dm
  negative_ttl: %dm
  wait_budget: 1m        # the test wants every flow answered, and a stopped
  wait_allowance: 1h     # clock refills neither the allowance
  source_rps: 1000000    # nor the rate limit
  config: {url: %q, mode: lookup%s}
`, ttl, negativeTTL, srv.URL, byIndex))
		rows := append(demoFlows(), unknownFlows()...)
		for range minutes {
			h.send(rows, perMinute)
			h.quiet("netbox_interface")
			h.clock.Advance(time.Minute)
		}

		lookups := int(h.metric("source_requests_total", "netbox_interface"))
		unknown := count.n["203.0.113.9"] + count.n["10.255.0.2"]
		known := lookups - unknown
		t.Logf("lookup, %d flows/min for %d min (%d flows): %d Lookups (%d for %d known keys, %d for 2 unknown keys), %d NetBox requests %v",
			perMinute, minutes, perMinute*minutes, lookups, known, knownKeys, unknown, nb.TotalCalls(), nb.Calls())
		if bound := knownKeys * (minutes/ttl + 1); known > bound || known != knownKeys*callsPerKnownKey {
			t.Errorf("known keys: %d Lookups, want %d (bound: keys x (minutes/ttl + 1) = %d)", known, knownKeys*callsPerKnownKey, bound)
		}
		if bound := 2 * minutes / negativeTTL; unknown > bound {
			t.Errorf("unknown keys: %d Lookups, bound %d", unknown, bound)
		}
		total := nb.TotalCalls() // before the flow below, which starts a refresh
		h.expect(rows[2], nil, map[string]any{"in_if_nb_description": "peering-ix"})
		return total
	}
	if low, high := run(100), run(highRate()); low != high {
		t.Errorf("NetBox requests depend on the flow rate: %d at 100/min, %d at %d/min", low, high, highRate())
	}
}

// ---------------------------------------------------------------------------
// What flows get when NetBox changes or fails.

// demoInterfaceOf finds a device's interface by ifIndex.
func demoInterfaceOf(t *testing.T, nb *netboxtest.Server, device string, ifIndex uint32) netboxtest.Interface {
	t.Helper()
	for _, d := range nb.Devices() {
		for _, i := range nb.Interfaces() {
			if d.Name == device && i.DeviceID == d.ID && i.IfIndex == ifIndex {
				return i
			}
		}
	}
	t.Fatalf("no interface %d on %s", ifIndex, device)
	return netboxtest.Interface{}
}

func TestChangeAndDeletionReachFlows(t *testing.T) {
	nb, url := double(t, netboxtest.Options{Demo: true})
	h := start(t, sdktest.NewClock(), listedYAML("netbox_device", url, "")+listedYAML("netbox_interface", url, byIndex))
	row := func() sdk.Row { return flow("::ffff:192.0.2.1", 1, 2) }
	before := map[string]any{"exporter_nb_site": "north", "in_if_nb_description": "peering-ix", "out_if_nb_description": "office-lan"}
	h.expect(row(), nil, before)
	h.synced("netbox_device", 1)
	h.synced("netbox_interface", 1)

	in := demoInterfaceOf(t, nb, "edge-2", 1)
	in.Description = "moved to ix-2"
	var device netboxtest.Device
	for _, d := range nb.Devices() {
		if d.Name == "edge-2" {
			device = d
		}
	}
	device.Site = "south"
	for _, m := range []netboxtest.Mutation{
		{SetInterface: &in}, {SetDevice: &device},
		{DeleteInterface: demoInterfaceOf(t, nb, "edge-2", 2).ID},
	} {
		if err := nb.Apply(m); err != nil {
			t.Fatal(err)
		}
	}
	h.expect(row(), nil, before) // still the cached table

	h.clock.Advance(10 * time.Minute) // past sync_interval
	h.synced("netbox_device", 2)
	h.synced("netbox_interface", 2)
	h.expect(row(), []string{"netbox_interface"}, map[string]any{ // the deleted one is "not in NetBox"
		"exporter_nb_site": "south", "in_if_nb_description": "moved to ix-2",
		"out_if_nb_name": "", "out_if_nb_description": "", "out_if_nb_speed": 0,
	})
}

func TestIncompleteListingKeepsOldValues(t *testing.T) {
	half, off := 50, -1
	for what, fault := range map[string]netboxtest.Mutation{
		"cut short (count says there are more)": {Truncate: &half, Visible: &off},
		"shrunk (token lost rights)":            {Visible: &half},
	} {
		t.Run(what, func(t *testing.T) {
			// 5 devices x 20 interfaces; the fault hides interfaces 51-100.
			nb, url := double(t, netboxtest.Options{Devices: 5, InterfacesPerDevice: 20})
			h := start(t, sdktest.NewClock(), listedYAML("netbox_interface", url, byIndex))
			last := flow("::ffff:"+netboxtest.GeneratedIP(5), 20, 0)
			want := map[string]any{"in_if_nb_description": "port 20 of gen-00005"}
			h.expect(last, nil, want)
			h.synced("netbox_interface", 1)

			if err := nb.Apply(fault); err != nil {
				t.Fatal(err)
			}
			h.clock.Advance(10 * time.Minute)
			h.eventually("the listing to be refused", func() bool { return h.metric("sync_rejected_total", "netbox_interface") >= 1 })
			h.expect(last, nil, want)
		})
	}
}

func TestNetBoxDownAtStart(t *testing.T) {
	down, up := 500, 0
	row := func() sdk.Row { return flow("::ffff:192.0.2.1", 1, 0) }
	values := map[string]any{"in_if_nb_description": "peering-ix"}

	t.Run("without a snapshot", func(t *testing.T) {
		nb, url := double(t, netboxtest.Options{Demo: true})
		nb.Apply(netboxtest.Mutation{Status: &down})
		h := start(t, sdktest.NewClock(), listedYAML("netbox_interface", url, byIndex)+"  preload_wait: 200ms\n")
		h.expect(row(), []string{"netbox_interface:unavailable"}, map[string]any{"in_if_nb_name": ""})

		nb.Apply(netboxtest.Mutation{Status: &up})
		h.eventually("NetBox to be listed once it is back", func() bool {
			h.clock.Advance(time.Minute) // past the retry backoff
			return h.metric("source_latency_seconds", "netbox_interface") >= 2 && len(sdktest.Flags(h.enrich(row()))) == 0
		})
		h.expect(row(), nil, values)
	})

	t.Run("with a snapshot", func(t *testing.T) {
		nb, url := double(t, netboxtest.Options{Demo: true})
		yaml := listedYAML("netbox_interface", url, byIndex) + fmt.Sprintf("  snapshot_dir: %q\n", t.TempDir())
		clock := sdktest.NewClock()
		first := start(t, clock, yaml)
		first.expect(row(), nil, values)
		first.synced("netbox_interface", 1)
		first.rt.Close(context.Background())

		nb.Apply(netboxtest.Mutation{Status: &down})
		h := start(t, clock, yaml)
		h.expect(row(), nil, values)
		clock.Advance(19 * time.Minute) // stale_after is 2 x 9m
		h.expect(row(), []string{"netbox_interface:stale"}, values)
	})
}

// Two devices with one primary address: flows are marked as a gap, and neither
// device's values are written.
func TestAmbiguousInFlows(t *testing.T) {
	for _, mode := range []string{"list", "lookup"} {
		t.Run(mode, func(t *testing.T) {
			nb, url := double(t, netboxtest.Options{Demo: true})
			twin := nb.AddDevice(netboxtest.Device{Name: "impostor", IP4: "192.0.2.1/32"})
			nb.AddInterface(netboxtest.Interface{DeviceID: twin, Name: "eth0", IfIndex: 1, Description: "not this"})
			h := start(t, sdktest.NewClock(), listedYAML("netbox_device", url, "")+
				listedYAML("netbox_interface", url, byIndex+", mode: "+mode)+"  wait_budget: 1m\n  wait_allowance: 1h\n")
			h.expect(flow("::ffff:192.0.2.1", 1, 0),
				[]string{"netbox_device:unavailable", "netbox_interface:unavailable"},
				map[string]any{"exporter_nb_name": "", "in_if_nb_name": "", "in_if_nb_description": ""})
			for _, e := range []string{"netbox_device", "netbox_interface"} {
				if n := h.metrics.Get("sanzu_enrich_unavailable_total", e, "ambiguous"); n != 1 {
					t.Errorf("%s: unavailable for reason ambiguous %v times, want 1", e, n)
				}
			}
		})
	}
}

// Matching by name, through the interface processor's columns.
func TestByNameInFlows(t *testing.T) {
	nb, url := double(t, netboxtest.Options{Demo: true})
	d := nb.AddDevice(netboxtest.Device{IP4: "198.51.100.1/32"})
	nb.AddInterface(netboxtest.Interface{DeviceID: d, Name: "GigabitEthernet0/0/1", Description: "long name in NetBox"})
	h := start(t, sdktest.NewClock(), listedYAML("netbox_interface", url, ""))
	row := func(inIndex int, inName string) sdk.Row {
		return sdktest.Row("exporter_address", "::ffff:198.51.100.1",
			"in_if_index", inIndex, "in_if_name", inName, "out_if_index", 0, "out_if_name", "")
	}
	h.expect(row(5, "Gi0/0/1"), nil, map[string]any{"in_if_nb_description": "long name in NetBox"})
	h.expect(row(0, ""), nil, map[string]any{"in_if_nb_name": ""})                                      // no input interface
	h.expect(row(5, ""), []string{"netbox_interface:unavailable"}, map[string]any{"in_if_nb_name": ""}) // name missing: a gap
}

// ---------------------------------------------------------------------------
// Size: 100,000 interfaces.

func TestList100k(t *testing.T) {
	if testing.Short() {
		t.Skip("lists 100,000 interfaces")
	}
	heap := func() uint64 {
		goruntime.GC()
		goruntime.GC()
		var m goruntime.MemStats
		goruntime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	for _, field := range []string{byIndex, ""} {
		nb, url := double(t, netboxtest.Options{Devices: 1000, InterfacesPerDevice: 100})
		before := heap()
		began := time.Now()
		h := start(t, sdktest.NewClock(), listedYAML("netbox_interface", url, field)+"  preload_wait: 5m\n")
		r := flow("::ffff:"+netboxtest.GeneratedIP(1000), 100, 0)
		r["in_if_name"], r["out_if_name"] = "Gi0/0/100", ""
		h.enrich(r) // waits for the first list
		took := time.Since(began)
		if r["in_if_nb_description"] != "port 100 of gen-01000" || len(sdktest.Flags(r)) != 0 {
			t.Fatalf("row %v; log %v", r, h.log.Lines())
		}
		h.synced("netbox_interface", 1)
		h.eventually("the size gauges", func() bool { return h.metric("entries", "netbox_interface") > 0 })
		entries, size := h.metric("entries", "netbox_interface"), h.metric("bytes", "netbox_interface")
		used := float64(heap()) - float64(before)
		t.Logf("100k interfaces%s: listed in %s (%d requests; race detector %v); %.0f entries, SDK estimate %.1f MiB = %.0f B/entry; heap grew %.1f MiB = %.0f B/entry",
			field, took.Round(10*time.Millisecond), nb.TotalCalls(), raceEnabled, entries,
			size/(1<<20), size/entries, used/(1<<20), used/entries)
		if entries != 100_000 {
			t.Errorf("%.0f entries", entries)
		}
		h.rt.Close(context.Background())
	}
}
