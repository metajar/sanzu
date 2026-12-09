// netbox_device: NetBox device attributes, looked up by the exporter's address.
//
// Key: exporter_address = a device's primary IPv4 or primary IPv6 address (the
// prefix length is ignored).
//
// Columns: exporter_nb_name, exporter_nb_site, exporter_nb_role,
// exporter_nb_tenant, exporter_nb_platform (the NetBox names). It never writes
// the exporter_* columns of the CSV processor.
//
// Source: /api/dcim/devices/ (List), plus /api/ipam/ip-addresses/ (Lookup).
//
// Flags in enrich_missing:
//   - "netbox_device": no device has this primary address.
//   - "netbox_device:unavailable": NetBox cannot be asked, or two devices have
//     this primary address (e.g. in two VRFs): one is never picked.
//
// Config: url, and the token in SANZU_ENRICH_NETBOX_DEVICE_TOKEN (read-only
// rights on dcim.device and ipam.ipaddress are enough).
//
// Not covered: virtual machines, and addresses that are not a primary address
// (if exporters send flows from a loopback, make it the device's primary IP).
package netbox

import (
	"context"
	"net/url"
	"slices"
	"strconv"

	"github.com/metajar/sanzu/enrichers/sdk"
)

type DeviceConfig struct {
	URL   string     `sanzu:"url,required"`
	Token sdk.Secret `sanzu:"token,required"`
}

type DeviceKey struct {
	Device sdk.IP `sanzu:"device"`
}

type DeviceOut struct {
	Name     string `sanzu:"name"`
	Site     string `sanzu:"site,rollup"`
	Role     string `sanzu:"role,rollup"`
	Tenant   string `sanzu:"tenant,rollup"`
	Platform string `sanzu:"platform"`
}

func init() {
	sdk.Register(sdk.Def[DeviceConfig, DeviceKey, DeviceOut]{
		Name:     "netbox_device",
		Doc:      "NetBox device attributes by exporter address",
		Bindings: []sdk.Binding{{Prefix: "exporter_nb_", Key: map[string]string{"device": "exporter_address"}}},
		New:      func(c DeviceConfig) (any, error) { return newDeviceSource(c) },
	})
}

type deviceSource struct{ c *client }

// What this source can do. The SDK finds out from the methods; these lines make
// the compiler check their signatures.
var (
	_ sdk.Lister[DeviceKey, DeviceOut] = (*deviceSource)(nil)
	_ sdk.Looker[DeviceKey, DeviceOut] = (*deviceSource)(nil)
)

func newDeviceSource(cfg DeviceConfig) (*deviceSource, error) {
	c, err := newClient(cfg.URL, cfg.Token)
	if err != nil {
		return nil, err
	}
	return &deviceSource{c}, nil
}

type apiDevice struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"` // NetBox allows null
	Site       *ref   `json:"site"`
	Role       *ref   `json:"role"`
	Tenant     *ref   `json:"tenant"`
	Platform   *ref   `json:"platform"`
	PrimaryIP4 *ref   `json:"primary_ip4"`
	PrimaryIP6 *ref   `json:"primary_ip6"`
}

const deviceFields = "id,name,site,role,tenant,platform,primary_ip4,primary_ip6"

func (d apiDevice) objectID() int64 { return d.ID }

// primaryIPs returns the device's primary addresses (none, one or two).
func (d apiDevice) primaryIPs() ([]sdk.IP, error) {
	var ips []sdk.IP
	for _, r := range []*ref{d.PrimaryIP4, d.PrimaryIP6} {
		ip, err := r.ip()
		if err != nil {
			return nil, err
		}
		if ip.IsValid() && (len(ips) == 0 || ips[0] != ip) {
			ips = append(ips, ip)
		}
	}
	return ips, nil
}

// toDeviceOut is the only mapping from NetBox to columns, so List and Lookup agree.
func toDeviceOut(d apiDevice) DeviceOut {
	return DeviceOut{
		Name:     d.Name,
		Site:     d.Site.name(),
		Role:     d.Role.name(),
		Tenant:   d.Tenant.name(),
		Platform: d.Platform.name(),
	}
}

// List emits one entry per device and primary address. When two devices share an
// address the key is emitted twice, which the SDK records as ambiguous.
func (s *deviceSource) List(ctx context.Context, emit func(DeviceKey, DeviceOut)) error {
	var bad error
	err := each(ctx, s.c, "api/dcim/devices", url.Values{"fields": {deviceFields}}, func(d apiDevice) {
		ips, err := d.primaryIPs()
		if err != nil {
			bad = err
			return
		}
		for _, ip := range ips {
			emit(DeviceKey{Device: ip}, toDeviceOut(d))
		}
	})
	if err != nil {
		return err
	}
	return bad
}

func (s *deviceSource) Lookup(ctx context.Context, k DeviceKey) (DeviceOut, error) {
	devices, err := devicesByPrimaryIP(ctx, s.c, k.Device)
	switch {
	case err != nil:
		return DeviceOut{}, err
	case len(devices) == 0:
		return DeviceOut{}, sdk.ErrNotFound
	case len(devices) > 1:
		return DeviceOut{}, sdk.ErrAmbiguous
	}
	return toDeviceOut(devices[0]), nil
}

type apiAddress struct {
	ID int64 `json:"id"`
}

func (a apiAddress) objectID() int64 { return a.ID }

// devicesByPrimaryIP returns every device whose primary address is ip: first the
// IP address objects for ip (there is one per VRF or mask), then the devices
// that use one of them as primary address.
func devicesByPrimaryIP(ctx context.Context, c *client, ip sdk.IP) ([]apiDevice, error) {
	var ids []string
	err := each(ctx, c, "api/ipam/ip-addresses", url.Values{"address": {ip.String()}, "fields": {"id"}},
		func(a apiAddress) { ids = append(ids, strconv.FormatInt(a.ID, 10)) })
	if err != nil || len(ids) == 0 {
		return nil, err // never query devices with an empty filter: that returns all of them
	}
	filter := "primary_ip4_id"
	if ip.Is6() {
		filter = "primary_ip6_id"
	}
	var devices []apiDevice
	var bad error
	err = each(ctx, c, "api/dcim/devices", url.Values{filter: ids, "fields": {deviceFields}}, func(d apiDevice) {
		// NetBox ignores filters it does not know, so check the address here too.
		ips, err := d.primaryIPs()
		if err != nil {
			bad = err
		}
		if slices.Contains(ips, ip) {
			devices = append(devices, d)
		}
	})
	if err != nil {
		return nil, err
	}
	return devices, bad
}
