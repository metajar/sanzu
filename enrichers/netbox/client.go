// Package netbox holds the two NetBox reference enrichers, netbox_device
// (device.go) and netbox_interface (interface.go), and the small REST client
// they share (this file).
//
// NetBox 4.x REST API. A token starting "nbt_" (a v2 token) is sent as
// "Bearer", any other as "Token". Listings use limit=1000 and follow "next";
// fields= keeps the payloads small. Every request carries the caller's context,
// so the SDK's timeouts apply.
//
// Only an empty result means "not found". Every other failure (any HTTP status
// other than 200, including 404 and 403, a timeout, a response that is not a
// NetBox list) is an ordinary error, so the SDK treats NetBox as unavailable.
package netbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/metajar/sanzu/enrichers/sdk"
)

const pageSize = 1000

type client struct {
	base  *url.URL
	token sdk.Secret
	http  *http.Client
}

func newClient(rawURL string, token sdk.Secret) (*client, error) {
	u, err := url.Parse(strings.TrimRight(rawURL, "/"))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("netbox: url must be http(s)://host[:port][/path]")
	}
	if token.Reveal() == "" {
		return nil, errors.New("netbox: token is empty")
	}
	return &client{base: u, token: token, http: &http.Client{}}, nil
}

// object is anything NetBox returns in a list.
type object interface{ objectID() int64 }

// each calls fn once for every object of a list endpoint, over all pages.
//
// It returns an error when the listing may be incomplete, because a listed
// enricher takes "absent from the list" to mean "not in NetBox":
//   - the object count dropped between two pages (something was deleted, so
//     offset pagination may have skipped an object that still exists);
//   - fewer objects arrived than NetBox says there are.
//
// An object that shows up twice (something was inserted between two pages) is
// passed to fn once.
func each[T object](ctx context.Context, c *client, path string, query url.Values, fn func(T)) error {
	u := c.base.JoinPath(path, "/") // NetBox paths end in a slash
	query.Set("limit", strconv.Itoa(pageSize))
	u.RawQuery = query.Encode()

	seen := map[int64]bool{}
	total := 0
	for page := 0; ; page++ {
		var body struct {
			Count   *int    `json:"count"`
			Next    *string `json:"next"`
			Results *[]T    `json:"results"`
		}
		if err := c.get(ctx, u, &body); err != nil {
			return err
		}
		if body.Count == nil || body.Results == nil {
			return fmt.Errorf("netbox: %s: not a list response (is url the NetBox base URL?)", u.Path)
		}
		if page > 0 && *body.Count < total {
			return fmt.Errorf("netbox: %s: objects were deleted while listing", u.Path)
		}
		total = *body.Count
		added := 0
		for _, o := range *body.Results {
			if !seen[o.objectID()] {
				seen[o.objectID()] = true
				added++
				fn(o)
			}
		}
		if body.Next == nil {
			break
		}
		if added == 0 {
			return fmt.Errorf("netbox: %s: pagination does not advance", u.Path)
		}
		// Take only the query of "next": NetBox behind a proxy can advertise
		// another scheme or host, and the token must not follow it there.
		next, err := url.Parse(*body.Next)
		if err != nil {
			return fmt.Errorf("netbox: %s: bad next link: %w", u.Path, err)
		}
		u.RawQuery = next.RawQuery
	}
	if len(seen) < total {
		return fmt.Errorf("netbox: %s: got %d of %d objects", u.Path, len(seen), total)
	}
	return nil
}

func (c *client) get(ctx context.Context, u *url.URL, into any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return err
	}
	scheme := "Token "
	if strings.HasPrefix(c.token.Reveal(), "nbt_") {
		scheme = "Bearer "
	}
	req.Header.Set("Authorization", scheme+c.token.Reveal())
	req.Header.Set("Accept", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("netbox: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("netbox: %s: HTTP %d", u.Path, res.StatusCode)
	}
	if err := json.NewDecoder(res.Body).Decode(into); err != nil {
		return fmt.Errorf("netbox: %s: %w", u.Path, err)
	}
	// Read to EOF so the connection is reused for the next page.
	_, _ = io.Copy(io.Discard, res.Body)
	return nil
}

// ref is a nested NetBox object (site, role, device, tag, ...).
type ref struct {
	ID      int64  `json:"id"`
	Name    string `json:"name"`
	Slug    string `json:"slug"`
	Address string `json:"address"` // IP addresses only, e.g. "192.0.2.1/32"
}

func (r *ref) name() string {
	if r == nil {
		return ""
	}
	return r.Name
}

// ip returns the nested IP address without its prefix length; zero if unset.
func (r *ref) ip() (sdk.IP, error) {
	if r == nil {
		return sdk.IP{}, nil
	}
	ip, err := sdk.ParseIP(r.Address)
	if err != nil {
		return sdk.IP{}, fmt.Errorf("netbox: bad address %q: %w", r.Address, err)
	}
	return ip, nil
}
