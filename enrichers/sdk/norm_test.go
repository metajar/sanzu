package sdk_test

import (
	"testing"

	"github.com/metajar/sanzu/enrichers/sdk"
)

func TestNormalizers(t *testing.T) {
	for in, want := range map[string]string{
		"Gi0/0/1": "gigabitethernet0/0/1", "GigabitEthernet0/0/1": "gigabitethernet0/0/1",
		"GigabitEthernet 0/0/1": "gigabitethernet0/0/1", "gi0/0/1.100": "gigabitethernet0/0/1.100",
		"Te1/1": "tengigabitethernet1/1", "TenGigE0/0/0/1": "tengigabitethernet0/0/0/1",
		"Hu0/0/0/0": "hundredgigabitethernet0/0/0/0", "Eth1/1": "ethernet1/1", "Et1": "ethernet1",
		"Po10": "port-channel10", "Port-channel10": "port-channel10", "Lo0": "loopback0", "Vl100": "vlan100",
		"xe-0/0/0": "xe-0/0/0", "et-0/0/1": "et-0/0/1", "ge-0/0/0.0": "ge-0/0/0.0", "ae0": "ae0",
		"  Fa0/1 ": "fastethernet0/1", "Management1": "management1", "weird iface": "weird iface", "": "", "7": "7",
	} {
		if got := sdk.NormalizeIfName(in); got != want {
			t.Errorf("ifname(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{"sw1.example.net": "sw1", "SW1.Example.NET": "sw1", "sw1": "sw1", "192.0.2.1": "192.0.2.1", "2001:db8::1": "2001:db8::1", ".hidden": ".hidden"} {
		if got := sdk.NormalizeShortHost(in); got != want {
			t.Errorf("shorthost(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestParseIP(t *testing.T) {
	for in, want := range map[string]string{
		"::ffff:192.0.2.1": "192.0.2.1", "192.0.2.1": "192.0.2.1", "192.0.2.1/32": "192.0.2.1",
		"::ffff:192.0.2.1/128": "192.0.2.1", "2001:0db8:0000:0000:0000:0000:0000:0001": "2001:db8::1",
		"fe80::1%eth0": "fe80::1",
	} {
		got, err := sdk.ParseIP(in)
		if err != nil || got.String() != want {
			t.Errorf("ParseIP(%q) = %v %v, want %s", in, got, err, want)
		}
	}
	for _, in := range []string{"", "::", "0.0.0.0", "::ffff:0.0.0.0", "::/0"} {
		if got, err := sdk.ParseIP(in); err != nil || got != (sdk.IP{}) {
			t.Errorf("ParseIP(%q) = %v %v, want the zero IP", in, got, err)
		}
	}
	for _, in := range []string{"x", "192.0.2", "192.0.2.1/99"} {
		if _, err := sdk.ParseIP(in); err == nil {
			t.Errorf("ParseIP(%q): no error", in)
		}
	}
}

func FuzzNormalizersIdempotent(f *testing.F) {
	for _, s := range []string{"Gi0/0/1", "sw1.example.net", "Po 1", "x-1", "a .b", "İ0", " lo 0 "} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		for name, fn := range map[string]func(string) string{"ifname": sdk.NormalizeIfName, "shorthost": sdk.NormalizeShortHost, "lower": sdk.NormalizeLower} {
			once := fn(s)
			if twice := fn(once); twice != once {
				t.Errorf("%s is not idempotent: %q -> %q -> %q", name, s, once, twice)
			}
		}
	})
}
