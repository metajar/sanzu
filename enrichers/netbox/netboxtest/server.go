// Package netboxtest is a NetBox test double: the three list endpoints the
// enrichers use, with their filters, pagination and fields=, deterministic data,
// a call counter and knobs for failures. Use it with httptest.NewServer in
// tests, or run netbox/cmd/netbox-double for the Docker demo.
//
// Like NetBox, it ignores query parameters it does not know.
//
// Besides the API it serves, without authentication:
//
//	GET  /_calls   {"devices": 3, "interfaces": 3, "ip-addresses": 0}
//	POST /_mutate  a Mutation as JSON
package netboxtest

import (
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// IfIndexField is the interface custom field that holds the SNMP ifIndex.
const IfIndexField = "snmp_index"

// Device is one NetBox device. IP4 and IP6 are its primary addresses with a
// prefix length ("192.0.2.1/32"), or empty.
type Device struct {
	ID       int64  `json:"id"`
	Name     string `json:"name"`
	Site     string `json:"site"`
	Role     string `json:"role"`
	Tenant   string `json:"tenant"`
	Platform string `json:"platform"`
	IP4      string `json:"ip4"`
	IP6      string `json:"ip6"`
}

// Interface is one NetBox interface. IfIndex 0 and SpeedKbps 0 are served as null.
type Interface struct {
	ID          int64    `json:"id"`
	DeviceID    int64    `json:"device_id"`
	Name        string   `json:"name"`
	Description string   `json:"description"`
	Type        string   `json:"type"`
	SpeedKbps   uint64   `json:"speed_kbps"`
	Tags        []string `json:"tags"`
	IfIndex     uint32   `json:"if_index"`
}

// Options for New. The zero value is an empty NetBox that accepts any token.
type Options struct {
	Token               string // if set, the only token accepted
	Demo                bool   // the exporters and interfaces of connect/data/*.csv
	Devices             int    // generated devices, on top of the demo ones
	InterfacesPerDevice int    // interfaces of each generated device
	Latency             time.Duration
	FailRate            float64 // share of API requests answered with HTTP 500
	Seed                uint64
	LooseCustomFields   bool // cf_ filters match substrings, as for text fields
}

// Mutation changes the data or the behaviour. Unset fields change nothing.
type Mutation struct {
	LatencyMS *int `json:"latency_ms,omitempty"`
	// Status answers every API request with this HTTP status; 0 = normal.
	Status *int `json:"status,omitempty"`
	// Truncate cuts every list after n objects and drops the next link, while
	// count still reports all of them; -1 = off.
	Truncate *int `json:"truncate,omitempty"`
	// Visible hides all but the first n objects of every list, count included, as
	// a token that lost permissions would see it. 0 = empty lists; -1 = off.
	Visible *int `json:"visible,omitempty"`

	AddDevice       *Device    `json:"add_device,omitempty"` // an address in use makes it ambiguous
	SetDevice       *Device    `json:"set_device,omitempty"` // replaces the device with this ID
	AddInterface    *Interface `json:"add_interface,omitempty"`
	SetInterface    *Interface `json:"set_interface,omitempty"` // replaces the interface with this ID
	DeleteInterface int64      `json:"delete_interface,omitempty"`
}

// Server is the double. It is an http.Handler.
type Server struct {
	mu         sync.Mutex
	opts       Options
	devices    []Device    // by ID
	interfaces []Interface // by ID
	nextID     int64
	calls      map[string]int
	rng        *rand.Rand

	latency           time.Duration
	status            int
	truncate, visible int
}

// New builds a double with the data opts asks for.
func New(opts Options) *Server {
	s := &Server{
		opts:     opts,
		calls:    map[string]int{"devices": 0, "interfaces": 0, "ip-addresses": 0},
		rng:      rand.New(rand.NewPCG(opts.Seed, 1)),
		latency:  opts.Latency,
		truncate: -1,
		visible:  -1,
	}
	if opts.Demo {
		s.addDemo()
	}
	s.generate(opts.Devices, opts.InterfacesPerDevice)
	return s
}

// AddDevice adds a device and returns its ID.
func (s *Server) AddDevice(d Device) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addDevice(d)
}

// AddInterface adds an interface and returns its ID.
func (s *Server) AddInterface(i Interface) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addInterface(i)
}

// Devices returns a copy of the devices.
func (s *Server) Devices() []Device {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.devices)
}

// Interfaces returns a copy of the interfaces.
func (s *Server) Interfaces() []Interface {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.interfaces)
}

// Calls returns the API requests received per endpoint, failed ones included.
func (s *Server) Calls() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.calls)
}

// TotalCalls is the sum of Calls.
func (s *Server) TotalCalls() int {
	n := 0
	for _, c := range s.Calls() {
		n += c
	}
	return n
}

// Apply changes the data or behaviour.
func (s *Server) Apply(m Mutation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m.LatencyMS != nil {
		s.latency = time.Duration(*m.LatencyMS) * time.Millisecond
	}
	if m.Status != nil {
		s.status = *m.Status
	}
	if m.Truncate != nil {
		s.truncate = *m.Truncate
	}
	if m.Visible != nil {
		s.visible = *m.Visible
	}
	if m.AddDevice != nil {
		s.addDevice(*m.AddDevice)
	}
	if m.AddInterface != nil {
		s.addInterface(*m.AddInterface)
	}
	if d := m.SetDevice; d != nil {
		i := slices.IndexFunc(s.devices, func(x Device) bool { return x.ID == d.ID })
		if i < 0 {
			return fmt.Errorf("no device %d", d.ID)
		}
		s.devices[i] = *d
	}
	if f := m.SetInterface; f != nil {
		i := slices.IndexFunc(s.interfaces, func(x Interface) bool { return x.ID == f.ID })
		if i < 0 {
			return fmt.Errorf("no interface %d", f.ID)
		}
		s.interfaces[i] = *f
	}
	if m.DeleteInterface != 0 {
		before := len(s.interfaces)
		s.interfaces = slices.DeleteFunc(s.interfaces, func(x Interface) bool { return x.ID == m.DeleteInterface })
		if len(s.interfaces) == before {
			return fmt.Errorf("no interface %d", m.DeleteInterface)
		}
	}
	return nil
}

func (s *Server) addDevice(d Device) int64 {
	s.nextID++
	d.ID = s.nextID
	s.devices = append(s.devices, d)
	return d.ID
}

func (s *Server) addInterface(i Interface) int64 {
	s.nextID++
	i.ID = s.nextID
	s.interfaces = append(s.interfaces, i)
	return i.ID
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/_calls":
		writeJSON(w, s.Calls())
		return
	case r.URL.Path == "/_mutate" && r.Method == http.MethodPost:
		var m Mutation
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		err := dec.Decode(&m)
		if err == nil {
			err = s.Apply(m)
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
		}
		return
	}

	endpoint, ok := map[string]string{
		"/api/dcim/devices/":      "devices",
		"/api/dcim/interfaces/":   "interfaces",
		"/api/ipam/ip-addresses/": "ip-addresses",
	}[r.URL.Path]
	if !ok {
		http.NotFound(w, r)
		return
	}

	s.mu.Lock()
	s.calls[endpoint]++
	latency, status := s.latency, s.status
	if status == 0 && s.opts.FailRate > 0 && s.rng.Float64() < s.opts.FailRate {
		status = http.StatusInternalServerError
	}
	s.mu.Unlock()

	if latency > 0 {
		select {
		case <-time.After(latency):
		case <-r.Context().Done():
			return
		}
	}
	if status != 0 {
		http.Error(w, `{"detail": "netboxtest failure"}`, status)
		return
	}
	if !s.authorized(r.Header.Get("Authorization")) {
		http.Error(w, `{"detail": "Invalid token"}`, http.StatusForbidden)
		return
	}
	s.list(w, r, endpoint)
}

func (s *Server) authorized(header string) bool {
	scheme, token, _ := strings.Cut(header, " ")
	want := "Token"
	if strings.HasPrefix(token, "nbt_") {
		want = "Bearer"
	}
	return scheme == want && token != "" && (s.opts.Token == "" || token == s.opts.Token)
}

func (s *Server) list(w http.ResponseWriter, r *http.Request, endpoint string) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 {
		limit = 50
	}
	limit = min(limit, 1000)
	offset, _ := strconv.Atoi(q.Get("offset"))

	s.mu.Lock()
	var matches []func() map[string]any // rendered only for the page served
	switch endpoint {
	case "devices":
		for _, d := range s.devices {
			ip4ID, ip6ID := "", ""
			if d.IP4 != "" {
				ip4ID = strconv.FormatInt(d.ID*2, 10)
			}
			if d.IP6 != "" {
				ip6ID = strconv.FormatInt(d.ID*2+1, 10)
			}
			if wants(q["id"], strconv.FormatInt(d.ID, 10)) && wants(q["primary_ip4_id"], ip4ID) && wants(q["primary_ip6_id"], ip6ID) {
				matches = append(matches, func() map[string]any { return deviceJSON(d) })
			}
		}
	case "ip-addresses":
		// Each device has its own address objects, so a shared address appears
		// twice, like the same address in two VRFs.
		for _, d := range s.devices {
			for n, cidr := range []string{d.IP4, d.IP6} {
				if cidr != "" && matchesAddress(q["address"], cidr) {
					id := d.ID*2 + int64(n)
					matches = append(matches, func() map[string]any { return map[string]any{"id": id, "address": cidr} })
				}
			}
		}
	case "interfaces":
		for _, i := range s.interfaces {
			if wants(q["device_id"], strconv.FormatInt(i.DeviceID, 10)) && wants(q["name"], i.Name) && s.matchesIfIndex(q, i) {
				matches = append(matches, func() map[string]any { return interfaceJSON(i) })
			}
		}
	}
	truncate, visible := s.truncate, s.visible
	s.mu.Unlock()

	if visible >= 0 && visible < len(matches) {
		matches = matches[:visible]
	}
	count := len(matches)
	page := matches[min(offset, count):min(offset+limit, count)]
	var next any
	if offset+limit < count {
		u := *r.URL
		u.Scheme, u.Host = "http", r.Host
		nq := u.Query()
		nq.Set("limit", strconv.Itoa(limit))
		nq.Set("offset", strconv.Itoa(offset+limit))
		u.RawQuery = nq.Encode()
		next = u.String()
	}
	if truncate >= 0 {
		page = page[:min(len(page), max(truncate-offset, 0))]
		if offset+limit >= truncate {
			next = nil
		}
	}

	results := make([]map[string]any, 0, len(page))
	for _, render := range page {
		o := render()
		if fields := q.Get("fields"); fields != "" {
			keep := strings.Split(fields, ",")
			maps.DeleteFunc(o, func(k string, _ any) bool { return !slices.Contains(keep, k) })
		}
		results = append(results, o)
	}
	writeJSON(w, map[string]any{"count": count, "next": next, "previous": nil, "results": results})
}

// wants reports whether value passes a filter; no filter passes everything.
func wants(filter []string, value string) bool {
	return len(filter) == 0 || slices.Contains(filter, value)
}

// matchesAddress compares host addresses, as NetBox does for address=<ip>.
func matchesAddress(filter []string, cidr string) bool {
	if len(filter) == 0 {
		return true
	}
	have, err := netip.ParsePrefix(cidr)
	return err == nil && slices.ContainsFunc(filter, func(f string) bool {
		want, err := netip.ParseAddr(f)
		return err == nil && want == have.Addr()
	})
}

func (s *Server) matchesIfIndex(q map[string][]string, i Interface) bool {
	filter := q["cf_"+IfIndexField]
	if len(filter) == 0 {
		return true
	}
	have := strconv.FormatUint(uint64(i.IfIndex), 10)
	if s.opts.LooseCustomFields {
		return strings.Contains(have, filter[0])
	}
	return have == filter[0]
}

func nested(name string) any {
	if name == "" {
		return nil
	}
	return map[string]any{"name": name, "slug": strings.ToLower(name)}
}

func address(id int64, cidr string) any {
	if cidr == "" {
		return nil
	}
	return map[string]any{"id": id, "address": cidr}
}

func deviceJSON(d Device) map[string]any {
	var name any
	if d.Name != "" {
		name = d.Name
	}
	return map[string]any{
		"id": d.ID, "name": name,
		"site": nested(d.Site), "role": nested(d.Role), "tenant": nested(d.Tenant), "platform": nested(d.Platform),
		"primary_ip4": address(d.ID*2, d.IP4), "primary_ip6": address(d.ID*2+1, d.IP6),
		"config_context": map[string]any{},
	}
}

func interfaceJSON(i Interface) map[string]any {
	var speed, ifIndex any
	if i.SpeedKbps != 0 {
		speed = i.SpeedKbps
	}
	if i.IfIndex != 0 {
		ifIndex = i.IfIndex
	}
	tags := make([]any, 0, len(i.Tags))
	for _, t := range i.Tags {
		tags = append(tags, map[string]any{"name": t, "slug": t})
	}
	return map[string]any{
		"id": i.ID, "device": map[string]any{"id": i.DeviceID},
		"name": i.Name, "description": i.Description, "speed": speed,
		"type": map[string]any{"value": i.Type, "label": i.Type},
		"tags": tags, "custom_fields": map[string]any{IfIndexField: ifIndex},
		"enabled": true,
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
