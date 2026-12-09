package netboxtest

import (
	"encoding/csv"
	"net/netip"
	"os"
	"strconv"
	"testing"
)

// The demo data must describe the same exporters and interfaces as the CSV files
// the Docker stack uses, or the demo flows would not be enriched.
func TestDemoMatchesCSV(t *testing.T) {
	s := New(Options{Demo: true})
	ids := map[netip.Addr]int64{}
	names := map[int64]Device{}
	for _, d := range s.Devices() {
		names[d.ID] = d
		for _, cidr := range []string{d.IP4, d.IP6} {
			if cidr != "" {
				ids[netip.MustParsePrefix(cidr).Addr()] = d.ID
			}
		}
	}

	exporters := readCSV(t, "../../../connect/data/exporters.csv")
	for _, r := range exporters {
		d, ok := names[ids[netip.MustParseAddr(r[0])]]
		if !ok || d.Name != r[1] || d.Site != r[2] || d.Role != r[3] {
			t.Errorf("exporter %v: double has %+v", r, d)
		}
	}
	if len(names) != len(exporters) {
		t.Errorf("devices: double %d, exporters.csv %d", len(names), len(exporters))
	}

	interfaces := readCSV(t, "../../../connect/data/interfaces.csv")
	for _, r := range interfaces {
		device := ids[netip.MustParseAddr(r[0])]
		ifIndex, _ := strconv.ParseUint(r[1], 10, 32)
		speed, _ := strconv.ParseUint(r[4], 10, 64)
		found := false
		for _, i := range s.Interfaces() {
			if i.DeviceID == device && uint64(i.IfIndex) == ifIndex {
				found = i.Name == r[2] && i.Description == r[3] && i.SpeedKbps*1000 == speed
			}
		}
		if !found {
			t.Errorf("interface %v is missing or differs in the double", r)
		}
	}
	if n := len(s.Interfaces()); n != len(interfaces) {
		t.Errorf("interfaces: double %d, interfaces.csv %d", n, len(interfaces))
	}
}

// readCSV returns the data rows: comments and the header line are skipped.
func readCSV(t *testing.T, path string) [][]string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r := csv.NewReader(f)
	r.Comment = '#'
	rows, err := r.ReadAll()
	if err != nil || len(rows) < 2 {
		t.Fatalf("%s: %v", path, err)
	}
	return rows[1:]
}
