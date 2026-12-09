// netbox_interface: NetBox interface attributes for the input and the output
// interface of a flow.
//
// Key: the device (exporter_address = its primary address, as in netbox_device)
// and the interface, matched in one of two ways:
//   - ifindex_field set: in_if_index / out_if_index = the value of that NetBox
//     interface custom field (e.g. snmp_index). Preferred: it needs no other
//     processor.
//   - ifindex_field empty: in_if_name / out_if_name (from the interface
//     processor) = the NetBox interface name. Vendor abbreviations match
//     (Gi0/0/1 = GigabitEthernet0/0/1).
//
// Columns: in_if_nb_* and out_if_nb_*: name, description, speed (bit/s; NetBox
// stores kbit/s), type (e.g. 1000base-t), tags (slugs, sorted). It never writes
// the in_if_* / out_if_* columns of the CSV processor.
//
// Source: /api/dcim/devices/ and /api/dcim/interfaces/, plus
// /api/ipam/ip-addresses/ in Lookup.
//
// Flags in enrich_missing:
//   - "netbox_interface": no device has this address, or it has no such
//     interface.
//   - "netbox_interface:unavailable": NetBox cannot be asked, the custom field
//     does not exist, or the key matches more than one interface or device.
//
// Config: url, ifindex_field, mode, and the token in
// SANZU_ENRICH_NETBOX_INTERFACE_TOKEN (read-only rights on dcim.device,
// dcim.interface and ipam.ipaddress).
//   - mode "list" (default): the SDK keeps every interface in memory and
//     re-lists them every sync_interval.
//   - mode "lookup": one query per key, cached for ttl. Copy this for a source
//     that cannot be listed. One lookup is three requests.
//
// Not covered: members of a virtual chassis have no primary address of their
// own, so their interfaces are not found.
package netbox

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/metajar/sanzu/enrichers/sdk"
)

type InterfaceConfig struct {
	URL          string     `sanzu:"url,required"`
	Token        sdk.Secret `sanzu:"token,required"`
	IfIndexField string     `sanzu:"ifindex_field"`
	Mode         string     `sanzu:"mode"`
}

type InterfaceKey struct {
	Device    sdk.IP `sanzu:"device"`
	Interface string `sanzu:"interface,norm=ifname"` // a name, or a decimal ifIndex
}

type InterfaceOut struct {
	Name        string   `sanzu:"name"`
	Description string   `sanzu:"description,highcard"`
	Speed       uint64   `sanzu:"speed"` // bit/s
	Type        string   `sanzu:"type,rollup"`
	Tags        []string `sanzu:"tags"`
}

func init() {
	sdk.Register(sdk.Def[InterfaceConfig, InterfaceKey, InterfaceOut]{
		Name: "netbox_interface",
		Doc:  "NetBox interface attributes by exporter address and ifIndex or interface name",
		Bind: interfaceBindings,
		New:  newInterfaceSource,
	})
}

func interfaceBindings(cfg InterfaceConfig) []sdk.Binding {
	suffix := "_if_name"
	if cfg.IfIndexField != "" {
		suffix = "_if_index"
	}
	var b []sdk.Binding
	for _, side := range []string{"in", "out"} {
		b = append(b, sdk.Binding{
			Prefix: side + "_if_nb_",
			Key:    map[string]string{"device": "exporter_address", "interface": side + suffix},
		})
	}
	return b
}

// interfaceLookup answers one key at a time: the source in mode "lookup".
type interfaceLookup struct {
	c            *client
	ifIndexField string
}

// interfaceList can also enumerate NetBox: the source in mode "list". Having a
// List method is what makes the SDK treat it as listed.
type interfaceList struct{ interfaceLookup }

var (
	_ sdk.Looker[InterfaceKey, InterfaceOut] = (*interfaceLookup)(nil)
	_ sdk.Looker[InterfaceKey, InterfaceOut] = (*interfaceList)(nil)
	_ sdk.Lister[InterfaceKey, InterfaceOut] = (*interfaceList)(nil)
)

func newInterfaceSource(cfg InterfaceConfig) (any, error) {
	c, err := newClient(cfg.URL, cfg.Token)
	if err != nil {
		return nil, err
	}
	lookup := interfaceLookup{c: c, ifIndexField: cfg.IfIndexField}
	switch cfg.Mode {
	case "", "list":
		return &interfaceList{lookup}, nil
	case "lookup":
		return &lookup, nil
	}
	return nil, fmt.Errorf("netbox: mode %q: want list or lookup", cfg.Mode)
}

type apiInterface struct {
	ID          int64  `json:"id"`
	Device      ref    `json:"device"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Speed       uint64 `json:"speed"` // kbit/s; null if unknown
	Type        struct {
		Value string `json:"value"`
	} `json:"type"`
	Tags         []ref                      `json:"tags"`
	CustomFields map[string]json.RawMessage `json:"custom_fields"`
}

const interfaceFields = "id,device,name,description,speed,type,tags,custom_fields"

func (i apiInterface) objectID() int64 { return i.ID }

// toInterfaceOut is the only mapping from NetBox to columns, so List and Lookup agree.
func toInterfaceOut(i apiInterface) InterfaceOut {
	o := InterfaceOut{
		Name:        i.Name,
		Description: i.Description,
		Speed:       i.Speed * 1000,
		Type:        i.Type.Value,
	}
	for _, t := range i.Tags {
		o.Tags = append(o.Tags, t.Slug)
	}
	slices.Sort(o.Tags)
	return o
}

// keyOf is the interface part of i's key: its name, or the ifIndex held in the
// custom field. "" means no flow can match it (no ifIndex recorded). A custom
// field that does not exist is an error, not an empty table.
func (s *interfaceLookup) keyOf(i apiInterface) (string, error) {
	if s.ifIndexField == "" {
		return i.Name, nil
	}
	raw, ok := i.CustomFields[s.ifIndexField]
	if !ok {
		return "", fmt.Errorf("netbox: interfaces have no custom field %q (ifindex_field)", s.ifIndexField)
	}
	// The field may be of type integer (3) or text ("3").
	n, err := strconv.ParseUint(strings.TrimSpace(strings.Trim(string(raw), `"`)), 10, 32)
	if err != nil || n == 0 {
		return "", nil
	}
	return strconv.FormatUint(n, 10), nil
}

// List emits one entry per interface and primary address of its device. A key
// emitted twice is recorded as ambiguous by the SDK.
func (s *interfaceList) List(ctx context.Context, emit func(InterfaceKey, InterfaceOut)) error {
	addresses := map[int64][]sdk.IP{} // device ID -> primary addresses
	devicesAt := map[sdk.IP]int{}     // primary address -> number of devices
	var bad error
	err := each(ctx, s.c, "api/dcim/devices", url.Values{"fields": {"id,primary_ip4,primary_ip6"}}, func(d apiDevice) {
		ips, err := d.primaryIPs()
		if err != nil {
			bad = err
		}
		addresses[d.ID] = ips
		for _, ip := range ips {
			devicesAt[ip]++
		}
	})
	if err != nil {
		return err
	}
	if bad != nil {
		return bad
	}

	err = each(ctx, s.c, "api/dcim/interfaces", url.Values{"fields": {interfaceFields}}, func(i apiInterface) {
		key, err := s.keyOf(i)
		if err != nil {
			bad = err
		}
		if key == "" {
			return
		}
		out := toInterfaceOut(i)
		for _, ip := range addresses[i.Device.ID] {
			k := InterfaceKey{Device: ip, Interface: key}
			emit(k, out)
			if devicesAt[ip] > 1 {
				emit(k, out) // we cannot tell which device sent the flow: ambiguous
			}
		}
	})
	if err != nil {
		return err
	}
	return bad
}

func (s *interfaceLookup) Lookup(ctx context.Context, k InterfaceKey) (InterfaceOut, error) {
	devices, err := devicesByPrimaryIP(ctx, s.c, k.Device)
	if err != nil {
		return InterfaceOut{}, err
	}
	if len(devices) == 0 {
		return InterfaceOut{}, sdk.ErrNotFound
	}
	query := url.Values{"fields": {interfaceFields}}
	for _, d := range devices {
		query.Add("device_id", strconv.FormatInt(d.ID, 10))
	}
	// By ifIndex NetBox can filter. By name it cannot: its name filter is exact,
	// and the row may spell the name differently, so read the device's
	// interfaces and compare normalized names.
	if s.ifIndexField != "" {
		query.Set("cf_"+s.ifIndexField, k.Interface)
	}
	var found []apiInterface
	var bad error
	want := sdk.NormalizeIfName(k.Interface)
	err = each(ctx, s.c, "api/dcim/interfaces", query, func(i apiInterface) {
		key, err := s.keyOf(i)
		if err != nil {
			bad = err
		}
		// Compare here even when NetBox filtered: a custom field filter can
		// match substrings, and an unknown filter is ignored.
		if key != "" && sdk.NormalizeIfName(key) == want {
			found = append(found, i)
		}
	})
	switch {
	case err != nil:
		return InterfaceOut{}, err
	case bad != nil:
		return InterfaceOut{}, bad
	case len(found) == 0:
		return InterfaceOut{}, sdk.ErrNotFound
	case len(found) > 1 || len(devices) > 1:
		return InterfaceOut{}, sdk.ErrAmbiguous
	}
	return toInterfaceOut(found[0]), nil
}
