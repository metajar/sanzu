package netbox

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"

	"github.com/metajar/sanzu/enrichers/sdk"
)

// TestRealNetBox runs against the NetBox that tests/netbox_real.sh starts and
// seeds. Without it, it is skipped.
func TestRealNetBox(t *testing.T) {
	url, token := os.Getenv("NETBOX_REAL_URL"), sdk.Secret(os.Getenv("NETBOX_REAL_TOKEN"))
	if url == "" {
		t.Skip("run tests/netbox_real.sh")
	}
	ctx := context.Background()

	dev, err := newDeviceSource(DeviceConfig{URL: url, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	listed, n := collect(t, dev.List)
	want := map[DeviceKey]DeviceOut{
		{ip(t, "192.0.2.1")}:   {Name: "edge-a", Site: "north", Role: "edge", Tenant: "blue", Platform: "junos"},
		{ip(t, "2001:db8::2")}: {Name: "edge-b", Site: "north", Role: "edge"},
	}
	if !reflect.DeepEqual(listed, want) || len(n) != 2 {
		t.Fatalf("devices: %+v", listed)
	}
	for k, o := range want {
		if got, err := dev.Lookup(ctx, k); err != nil || got != o {
			t.Errorf("device Lookup(%s) = %+v, %v", k.Device, got, err)
		}
	}
	if _, err := dev.Lookup(ctx, DeviceKey{ip(t, "203.0.113.9")}); !errors.Is(err, sdk.ErrNotFound) {
		t.Errorf("unknown device: %v", err)
	}

	first := InterfaceOut{
		Name: "GigabitEthernet0/0/1", Description: "transit of edge-a", Speed: 1_000_000_000,
		Type: "1000base-t", Tags: []string{"external", "uplink"},
	}
	// by name: three interfaces per device; by ifIndex: one has none.
	for field, c := range map[string]struct {
		keys    int
		present string
	}{"": {6, "Gi0/0/1"}, "snmp_index": {4, "1"}} {
		s := interfaces(t, url, field)
		s.c.token = token
		got, _ := collect(t, s.List)
		got = normalized(got)
		if len(got) != c.keys || !reflect.DeepEqual(got[ifKey(t, "192.0.2.1", c.present)], first) {
			t.Errorf("ifindex_field %q: %d keys, %+v", field, len(got), got[ifKey(t, "192.0.2.1", c.present)])
		}
		for k, o := range got {
			if l, err := s.Lookup(ctx, k); err != nil || !reflect.DeepEqual(l, o) {
				t.Errorf("Lookup(%s %q) = %+v, %v; List had %+v", k.Device, k.Interface, l, err, o)
			}
		}
		if _, err := s.Lookup(ctx, ifKey(t, "192.0.2.1", "99")); !errors.Is(err, sdk.ErrNotFound) {
			t.Errorf("ifindex_field %q, unknown interface: %v", field, err)
		}
	}
	s := interfaces(t, url, "no_such_field")
	s.c.token = token
	if _, err := s.Lookup(ctx, ifKey(t, "192.0.2.1", "1")); err == nil || errors.Is(err, sdk.ErrNotFound) {
		t.Errorf("unknown custom field: %v", err)
	}
}
