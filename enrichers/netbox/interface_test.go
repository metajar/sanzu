package netbox

import (
	"cmp"
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/metajar/sanzu/enrichers/netbox/netboxtest"
	"github.com/metajar/sanzu/enrichers/sdk"
	"github.com/metajar/sanzu/enrichers/sdk/sdktest"
)

func interfaces(t testing.TB, url, ifIndexField string) *interfaceList {
	t.Helper()
	s, err := newInterfaceSource(InterfaceConfig{URL: url, Token: testToken, IfIndexField: ifIndexField})
	if err != nil {
		t.Fatal(err)
	}
	return s.(*interfaceList)
}

// ifKey is the key as the SDK hands it to Lookup: with a normalized name.
func ifKey(t testing.TB, device, iface string) InterfaceKey {
	return InterfaceKey{Device: ip(t, device), Interface: sdk.NormalizeIfName(iface)}
}

// normalized re-keys a listing as the SDK does with what List emits.
func normalized(listed map[InterfaceKey]InterfaceOut) map[InterfaceKey]InterfaceOut {
	m := map[InterfaceKey]InterfaceOut{}
	for k, o := range listed {
		k.Interface = sdk.NormalizeIfName(k.Interface)
		m[k] = o
	}
	return m
}

func TestInterfaceListAndLookup(t *testing.T) {
	_, url := double(t, netboxtest.Options{Demo: true})
	want := InterfaceOut{
		Name: "ge-0/0/0", Description: "peering-ix", Type: "1000base-t",
		Speed: 1_000_000_000, // NetBox says 1000000 kbit/s
		Tags:  []string{"external"},
	}
	for field, iface := range map[string]string{"": "ge-0/0/0", netboxtest.IfIndexField: "1"} {
		s := interfaces(t, url, field)
		listed, _ := collect(t, s.List)
		listed = normalized(listed)
		if len(listed) != 16 {
			t.Fatalf("ifindex_field %q: %d keys, want 16", field, len(listed))
		}
		if got := listed[ifKey(t, "::ffff:192.0.2.1", iface)]; !reflect.DeepEqual(got, want) {
			t.Errorf("ifindex_field %q: %+v", field, got)
		}
		for k, o := range listed {
			got, err := s.Lookup(context.Background(), k)
			if err != nil || !reflect.DeepEqual(got, o) {
				t.Errorf("Lookup(%s %s) = %+v, %v; List had %+v", k.Device, k.Interface, got, err, o)
			}
		}
	}
	// The largest ifIndex, and an interface without a speed.
	got, err := interfaces(t, url, netboxtest.IfIndexField).Lookup(context.Background(), ifKey(t, "2001:db8::1", "4294967295"))
	if err != nil || got.Name != "lo0" || got.Speed != 0 || got.Tags != nil {
		t.Errorf("lo0: %+v, %v", got, err)
	}
}

func TestTagsSorted(t *testing.T) {
	o := toInterfaceOut(apiInterface{Tags: []ref{{Slug: "uplink"}, {Slug: "core"}}})
	if !reflect.DeepEqual(o.Tags, []string{"core", "uplink"}) {
		t.Fatalf("%v", o.Tags)
	}
}

// The row may say Gi0/0/1 where NetBox says GigabitEthernet0/0/1, or the reverse.
func TestInterfaceNameForms(t *testing.T) {
	nb, url := double(t, netboxtest.Options{})
	d := nb.AddDevice(netboxtest.Device{IP4: "192.0.2.1/32"})
	nb.AddInterface(netboxtest.Interface{DeviceID: d, Name: "GigabitEthernet0/0/1", Description: "long"})
	nb.AddInterface(netboxtest.Interface{DeviceID: d, Name: "Te1/1", Description: "short"})
	s := interfaces(t, url, "")
	listed, _ := collect(t, s.List)
	listed = normalized(listed)
	for row, want := range map[string]string{
		"Gi0/0/1": "long", "GigabitEthernet0/0/1": "long",
		"TenGigabitEthernet1/1": "short", "Te1/1": "short",
	} {
		got, err := s.Lookup(context.Background(), ifKey(t, "192.0.2.1", row))
		if err != nil || got.Description != want || listed[ifKey(t, "192.0.2.1", row)].Description != want {
			t.Errorf("%s: lookup %+v %v, list %+v", row, got, err, listed[ifKey(t, "192.0.2.1", row)])
		}
	}
}

func TestInterfaceAmbiguous(t *testing.T) {
	nb, url := double(t, netboxtest.Options{Demo: true})
	s := interfaces(t, url, netboxtest.IfIndexField)
	ctx := context.Background()

	// Two interfaces of one device with the same ifIndex.
	devices := nb.Devices()
	nb.AddInterface(netboxtest.Interface{DeviceID: devices[2].ID, Name: "ge-0/0/9", IfIndex: 1}) // 192.0.2.1
	// Two devices with the same primary address: even an interface that only one
	// of them has cannot be attributed.
	other := nb.AddDevice(netboxtest.Device{Name: "impostor", IP4: "192.0.2.2/32"})
	nb.AddInterface(netboxtest.Interface{DeviceID: other, Name: "eth9", IfIndex: 9})

	_, n := collect(t, s.List)
	for _, c := range []struct{ device, iface string }{{"192.0.2.1", "1"}, {"192.0.2.2", "1"}, {"192.0.2.2", "9"}} {
		k := ifKey(t, c.device, c.iface)
		if n[k] < 2 {
			t.Errorf("List emitted %v %d times, want twice or more", c, n[k])
		}
		if _, err := s.Lookup(ctx, k); !errors.Is(err, sdk.ErrAmbiguous) {
			t.Errorf("Lookup %v: %v, want ErrAmbiguous", c, err)
		}
	}
	if n[ifKey(t, "192.0.2.1", "2")] != 1 {
		t.Error("an unambiguous interface was emitted twice")
	}
	if _, err := s.Lookup(ctx, ifKey(t, "192.0.2.2", "77")); !errors.Is(err, sdk.ErrNotFound) {
		t.Errorf("no such interface on a shared address: %v, want ErrNotFound", err)
	}
}

// A text custom field is filtered by substring; only the exact value counts.
func TestIfIndexSubstringFilter(t *testing.T) {
	nb, url := double(t, netboxtest.Options{LooseCustomFields: true})
	d := nb.AddDevice(netboxtest.Device{IP4: "192.0.2.1/32"})
	for _, n := range []uint32{10, 1, 11} {
		nb.AddInterface(netboxtest.Interface{DeviceID: d, Name: "if", IfIndex: n, SpeedKbps: uint64(n)})
	}
	got, err := interfaces(t, url, netboxtest.IfIndexField).Lookup(context.Background(), ifKey(t, "192.0.2.1", "1"))
	if err != nil || got.Speed != 1000 {
		t.Fatalf("%+v %v", got, err)
	}
}

// A mistyped ifindex_field must not look like "NetBox has no interfaces".
func TestUnknownCustomField(t *testing.T) {
	_, url := double(t, netboxtest.Options{Demo: true})
	s := interfaces(t, url, "snmp_idx")
	if err := s.List(context.Background(), func(InterfaceKey, InterfaceOut) {}); err == nil {
		t.Error("List accepted an unknown custom field")
	}
	_, err := s.Lookup(context.Background(), ifKey(t, "192.0.2.1", "1"))
	if err == nil || errors.Is(err, sdk.ErrNotFound) || errors.Is(err, sdk.ErrAmbiguous) {
		t.Errorf("Lookup: %v", err)
	}
}

func TestInterfaceErrors(t *testing.T) {
	nb, url := double(t, netboxtest.Options{Demo: true})
	s := interfaces(t, url, "")
	ctx := context.Background()
	for _, k := range []InterfaceKey{ifKey(t, "203.0.113.1", "ge-0/0/0"), ifKey(t, "192.0.2.1", "ge-9/9/9")} {
		if _, err := s.Lookup(ctx, k); !errors.Is(err, sdk.ErrNotFound) {
			t.Errorf("%v: %v, want ErrNotFound", k, err)
		}
	}
	for _, status := range []int{404, 403, 500} {
		nb.Apply(netboxtest.Mutation{Status: &status})
		_, err := s.Lookup(ctx, ifKey(t, "192.0.2.1", "ge-0/0/0"))
		listErr := s.List(ctx, func(InterfaceKey, InterfaceOut) {})
		if err == nil || errors.Is(err, sdk.ErrNotFound) || listErr == nil {
			t.Errorf("HTTP %d: lookup %v, list %v", status, err, listErr)
		}
	}
}

func TestInterfaceModeAndBindings(t *testing.T) {
	cfg := InterfaceConfig{URL: "http://netbox", Token: "t", Mode: "lookup"}
	s, err := newInterfaceSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, listed := s.(sdk.Lister[InterfaceKey, InterfaceOut]); listed {
		t.Error("mode lookup must not be a Lister")
	}
	cfg.Mode = "list"
	s, _ = newInterfaceSource(cfg)
	if _, listed := s.(sdk.Lister[InterfaceKey, InterfaceOut]); !listed {
		t.Error("mode list must be a Lister")
	}
	cfg.Mode = "poll"
	if _, err := newInterfaceSource(cfg); err == nil {
		t.Error("unknown mode accepted")
	}

	byName, byIndex := interfaceBindings(InterfaceConfig{}), interfaceBindings(InterfaceConfig{IfIndexField: "x"})
	if byName[0].Key["interface"] != "in_if_name" || byName[1].Key["interface"] != "out_if_name" ||
		byIndex[0].Key["interface"] != "in_if_index" || byIndex[1].Key["interface"] != "out_if_index" ||
		byName[0].Prefix != byIndex[0].Prefix || byName[1].Prefix != byIndex[1].Prefix {
		t.Errorf("bindings: %+v / %+v", byName, byIndex)
	}
}

// Conformance in every combination of mode and key kind.
func TestInterfaceConformance(t *testing.T) {
	nb := netboxtest.New(netboxtest.Options{Demo: true})
	d := nb.AddDevice(netboxtest.Device{IP4: "203.0.113.1/32"})
	for range 2 {
		nb.AddInterface(netboxtest.Interface{DeviceID: d, Name: "GigabitEthernet0/1", IfIndex: 4})
	}
	url := failing(t, nb)
	for _, mode := range []string{"list", "lookup"} {
		for _, by := range []struct{ field, known, unknown, twice string }{
			{"", "ge-0/0/0", "ge-9/9/9", "Gi0/1"},
			{netboxtest.IfIndexField, "1", "99", "4"},
		} {
			t.Run(mode+" by "+cmp.Or(by.field, "name"), func(t *testing.T) {
				key := func(device, iface string) map[string]any {
					return map[string]any{"device": device, "interface": iface}
				}
				sdktest.Conformance(t, "netbox_interface", sdktest.Fixtures{
					Config: map[string]any{"url": url, "mode": mode, "ifindex_field": by.field},
					Env:    map[string]string{"SANZU_ENRICH_NETBOX_INTERFACE_TOKEN": testToken},
					Found: []sdktest.Case{{
						Key: key("::ffff:192.0.2.1", by.known),
						Want: map[string]any{"name": "ge-0/0/0", "description": "peering-ix",
							"speed": uint64(1_000_000_000), "type": "1000base-t", "tags": []string{"external"}},
					}},
					NotFound:    []map[string]any{key("192.0.2.1", by.unknown), key("203.0.113.9", by.known)},
					Ambiguous:   []map[string]any{key("203.0.113.1", by.twice)},
					Unavailable: []map[string]any{key("203.0.113.50", by.known), key("203.0.113.51", by.known)},
					Timeout:     time.Second,
				})
			})
		}
	}
}
