package netboxtest

import "fmt"

// addDemo adds the exporters and interfaces of connect/data/exporters.csv and
// interfaces.csv (demo_test.go keeps them in step), so the Docker demo and the
// fixture flows are enriched.
func (s *Server) addDemo() {
	for _, e := range []struct {
		ip4, ip6, name, site, role string
		interfaces                 []Interface
	}{
		{ip4: "192.168.1.1/24", name: "edge-1", site: "central", role: "edge", interfaces: []Interface{
			demoInterface(3, "xe-0/0/1", "transit-a", 10_000_000, "external"),
			demoInterface(7, "xe-0/0/2", "core-1", 10_000_000, "internal"),
		}},
		{ip6: "2001:db8::1/128", name: "core-1", site: "central", role: "core", interfaces: []Interface{
			demoInterface(1, "et-0/0/0", "uplink edge-1, 100G", 100_000_000, "internal"),
			demoInterface(4294967295, "lo0", "loopback", 0, ""),
		}},
		{ip4: "192.0.2.1/32", name: "edge-2", site: "north", role: "edge", interfaces: []Interface{
			demoInterface(1, "ge-0/0/0", "peering-ix", 1_000_000, "external"),
			demoInterface(2, "ge-0/0/1", "office-lan", 1_000_000, "internal"),
		}},
		{ip4: "192.0.2.2/32", name: "edge-3", site: "south", role: "edge", interfaces: []Interface{
			demoInterface(1, "ge-0/0/0", "transit-b", 1_000_000, "external"),
			demoInterface(2, "ge-0/0/1", "branch-lan", 1_000_000, "internal"),
		}},
		{ip4: "192.0.2.3/32", name: "edge-4", site: "east", role: "edge", interfaces: []Interface{
			demoInterface(1, "ge-0/0/0", "transit-c", 1_000_000, "external"),
			demoInterface(2, "ge-0/0/1", "warehouse-lan", 1_000_000, "internal"),
		}},
		{ip4: "192.0.2.4/32", name: "edge-5", site: "west", role: "edge", interfaces: []Interface{
			demoInterface(1, "xe-0/0/0", "transit-d", 10_000_000, "external"),
			demoInterface(2, "xe-0/0/1", "campus-lan", 10_000_000, "internal"),
		}},
		{ip4: "10.255.0.1/32", name: "dist-1", site: "central", role: "distribution", interfaces: []Interface{
			demoInterface(10, "Port-channel10", "core uplink", 40_000_000, "internal"),
			demoInterface(20, "Vlan20", "users", 1_000_000, "internal"),
		}},
		{ip4: "10.255.0.2/32", name: "dist-2", site: "north", role: "distribution"},
		// the k3s lab's generator host (connect/data/exporters.csv)
		{ip4: "192.168.1.219/32", name: "lab-gen-host", site: "lab", role: "edge"},
		{ip6: "2001:db8:ffff::10/128", name: "dc-fw-1", site: "dc-east", role: "firewall", interfaces: []Interface{
			demoInterface(5, "ethernet1/1", "untrust", 10_000_000, "external"),
			demoInterface(6, "ethernet1/2", "trust", 10_000_000, "internal"),
		}},
	} {
		id := s.addDevice(Device{
			Name: e.name, Site: e.site, Role: e.role, Tenant: "sanzu-demo", Platform: "junos",
			IP4: e.ip4, IP6: e.ip6,
		})
		for _, i := range e.interfaces {
			i.DeviceID = id
			s.addInterface(i)
		}
	}
}

func demoInterface(ifIndex uint32, name, description string, speedKbps uint64, tag string) Interface {
	i := Interface{IfIndex: ifIndex, Name: name, Description: description, SpeedKbps: speedKbps, Type: "1000base-t"}
	switch {
	case speedKbps == 0:
		i.Type = "virtual"
	case speedKbps >= 100_000_000:
		i.Type = "100gbase-x-qsfp28"
	case speedKbps >= 10_000_000:
		i.Type = "10gbase-x-sfpp"
	}
	if tag != "" {
		i.Tags = []string{tag}
	}
	return i
}

// generate adds n devices in 10.128.0.0/9 with m interfaces each.
func (s *Server) generate(n, m int) {
	sites := []string{"north", "south", "east", "west", "central"}
	roles := []string{"edge", "core", "distribution", "access"}
	for d := 1; d <= n; d++ {
		name := fmt.Sprintf("gen-%05d", d)
		id := s.addDevice(Device{
			Name: name,
			Site: sites[s.rng.IntN(len(sites))], Role: roles[s.rng.IntN(len(roles))],
			Tenant: "sanzu-demo", Platform: "junos",
			IP4: GeneratedIP(d) + "/32",
		})
		for j := 1; j <= m; j++ {
			s.addInterface(Interface{
				DeviceID: id, IfIndex: uint32(j),
				Name:        fmt.Sprintf("GigabitEthernet0/0/%d", j),
				Description: fmt.Sprintf("port %d of %s", j, name),
				Type:        "1000base-t", SpeedKbps: 1_000_000,
				Tags: []string{"generated"},
			})
		}
	}
}

// GeneratedIP is the primary address of the d-th generated device (from 1).
func GeneratedIP(d int) string {
	return fmt.Sprintf("10.%d.%d.%d", 128+d>>16, d>>8&255, d&255)
}
