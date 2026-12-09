// Package customer is the customer reference enricher: which of your customers
// owns the source and the destination address of a flow.
//
// Copy this one for a source keyed by IP prefixes. It only lists: the SDK builds
// a longest-prefix-match table from ListPrefixes and re-lists every
// sync_interval.
//
// Key: src_addr and dst_addr; the most specific customer prefix wins.
//
// Columns: src_customer_id, src_customer_name, dst_customer_id,
// dst_customer_name.
//
// Source: a CSV file, or an http(s):// URL returning the same CSV:
//
//	prefix,customer_id,customer_name
//	10.0.1.0/24,C-1002,Globex
//
// The header line is required, lines starting with '#' are comments, prefixes
// are CIDR without host bits. A bad line, or one prefix given to two customers,
// fails the whole list: nothing is applied and the previous table stays.
//
// Flags in enrich_missing: an address in no customer prefix is "not a customer",
// which is an answer, not a gap: the columns stay empty and nothing is flagged.
//   - "customer": only for an address in own_ranges (space you assign to
//     customers) that has no customer. Private and other special-purpose
//     addresses follow the same rule. The prefix processor, in contrast, always
//     flags unmatched private addresses: list the private ranges in own_ranges
//     to get that here. "::" (address not reported) is not looked up.
//   - "customer:unavailable": no list could be loaded yet.
//
// Config: source, own_ranges, and optionally SANZU_ENRICH_CUSTOMER_TOKEN, sent
// as the whole Authorization header (e.g. "Bearer abc").
//
// customer_id is your billing or CRM customer. src_net_tenant (from the prefix
// processor or an IPAM) is the tenant of your own prefixes, a network planning
// attribute. They answer different questions, so both are kept.
package customer

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"os"
	"slices"
	"strings"

	"github.com/metajar/sanzu/enrichers/sdk"
)

type Config struct {
	Source    string     `sanzu:"source,required"`
	Token     sdk.Secret `sanzu:"token"`
	OwnRanges []string   `sanzu:"own_ranges"`
}

type Key struct {
	Addr sdk.IP `sanzu:"addr"`
}

type Out struct {
	ID   string `sanzu:"id,rollup"`
	Name string `sanzu:"name"`
}

func init() {
	sdk.Register(sdk.Def[Config, Key, Out]{
		Name: "customer",
		Doc:  "Customer ID and name of the source and destination address, by longest prefix",
		Bindings: []sdk.Binding{
			{Prefix: "src_customer_", Key: map[string]string{"addr": "src_addr"}},
			{Prefix: "dst_customer_", Key: map[string]string{"addr": "dst_addr"}},
		},
		New: func(c Config) (any, error) { return newSource(c) },
	})
}

type source struct {
	from  string
	token sdk.Secret
	own   []netip.Prefix
}

// What this source can do. The SDK finds out from the methods; these lines make
// the compiler check their signatures.
var (
	_ sdk.PrefixLister[Out] = (*source)(nil)
	_ sdk.MissFlagger[Key]  = (*source)(nil)
)

func newSource(cfg Config) (*source, error) {
	if cfg.Source == "" {
		return nil, errors.New("customer: source is empty")
	}
	s := &source{from: cfg.Source, token: cfg.Token}
	for _, r := range cfg.OwnRanges {
		p, err := parsePrefix(r)
		if err != nil {
			return nil, fmt.Errorf("customer: own_ranges: %w", err)
		}
		s.own = append(s.own, p)
	}
	return s, nil
}

// FlagMiss tells the SDK whether an address with no customer is a gap to flag.
func (s *source) FlagMiss(k Key) bool {
	return slices.ContainsFunc(s.own, func(p netip.Prefix) bool { return p.Contains(k.Addr.Addr) })
}

// ListPrefixes reads and checks the whole source before emitting anything.
func (s *source) ListPrefixes(ctx context.Context, emit func(netip.Prefix, Out)) error {
	body, err := s.open(ctx)
	if err != nil {
		return err
	}
	defer body.Close()
	customers, err := parse(body)
	if err != nil {
		return err
	}
	for p, o := range customers {
		emit(p, o)
	}
	return nil
}

func (s *source) open(ctx context.Context) (io.ReadCloser, error) {
	if !strings.HasPrefix(s.from, "http://") && !strings.HasPrefix(s.from, "https://") {
		f, err := os.Open(s.from)
		if err != nil {
			return nil, fmt.Errorf("customer: %w", err)
		}
		return f, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.from, nil)
	if err != nil {
		return nil, errors.New("customer: bad source URL")
	}
	if t := s.token.Reveal(); t != "" {
		req.Header.Set("Authorization", t)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("customer: %w", err)
	}
	if res.StatusCode != http.StatusOK {
		res.Body.Close()
		return nil, fmt.Errorf("customer: source answered HTTP %d", res.StatusCode)
	}
	return res.Body, nil
}

func parse(body io.Reader) (map[netip.Prefix]Out, error) {
	r := csv.NewReader(body)
	r.Comment = '#'
	r.FieldsPerRecord = 3

	// Requiring the header also refuses an empty file and an error page.
	header, err := r.Read()
	if err != nil || strings.Join(header, ",") != "prefix,customer_id,customer_name" &&
		strings.Join(header, ",") != "\uFEFFprefix,customer_id,customer_name" {
		return nil, errors.New("customer: the first line must be prefix,customer_id,customer_name")
	}
	customers := map[netip.Prefix]Out{}
	for {
		rec, err := r.Read()
		if err == io.EOF {
			return customers, nil
		}
		if err != nil {
			return nil, fmt.Errorf("customer: %w", err)
		}
		line, _ := r.FieldPos(0)
		p, err := parsePrefix(rec[0])
		if err != nil {
			return nil, fmt.Errorf("customer: line %d: %w", line, err)
		}
		o := Out{ID: strings.TrimSpace(rec[1]), Name: strings.TrimSpace(rec[2])}
		if o.ID == "" || o.Name == "" {
			return nil, fmt.Errorf("customer: line %d: customer_id and customer_name must not be empty", line)
		}
		if other, ok := customers[p]; ok && other != o {
			return nil, fmt.Errorf("customer: line %d: %s is already assigned to %s", line, p, other.ID)
		}
		customers[p] = o
	}
}

// parsePrefix accepts a CIDR prefix. An IPv4-mapped one becomes IPv4, which is
// how the SDK hands addresses to the table.
func parsePrefix(s string) (netip.Prefix, error) {
	p, err := netip.ParsePrefix(strings.TrimSpace(s))
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("%q is not a CIDR prefix", s)
	}
	if p != p.Masked() {
		return netip.Prefix{}, fmt.Errorf("%q has host bits set (did you mean %s?)", s, p.Masked())
	}
	if p.Addr().Is4In6() && p.Bits() >= 96 {
		p = netip.PrefixFrom(p.Addr().Unmap(), p.Bits()-96)
	}
	return p, nil
}
