package sdk

import (
	"fmt"
	"net/netip"
	"strings"
)

// normalizeAddr is the one address normal form used for row keys, listed keys and
// prefixes: IPv4-mapped IPv6 unmapped, zone dropped, unspecified = zero value
// ("not reported").
func normalizeAddr(a netip.Addr) netip.Addr {
	if !a.IsValid() {
		return netip.Addr{}
	}
	a = a.Unmap()
	if a.Zone() != "" {
		a = a.WithZone("")
	}
	if a.IsUnspecified() {
		return netip.Addr{}
	}
	return a
}

func parseIP(s string) (IP, error) {
	if s == "" {
		return IP{}, nil
	}
	if a, err := netip.ParseAddr(s); err == nil {
		return IP{normalizeAddr(a)}, nil
	}
	if strings.IndexByte(s, '/') >= 0 {
		if p, err := netip.ParsePrefix(s); err == nil {
			return IP{normalizeAddr(p.Addr())}, nil
		}
	}
	return IP{}, fmt.Errorf("sdk: %q is not an IP address", s)
}

// normalizePrefix masks a prefix and turns an IPv4-mapped one into its IPv4 form.
func normalizePrefix(p netip.Prefix) (netip.Prefix, bool) {
	if !p.IsValid() {
		return netip.Prefix{}, false
	}
	a, bits := p.Addr(), p.Bits()
	if a.Is4In6() && bits >= 96 {
		a, bits = a.Unmap(), bits-96
	}
	out, err := a.WithZone("").Prefix(bits)
	if err != nil {
		return netip.Prefix{}, false
	}
	return out, true
}
