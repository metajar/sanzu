package sink

import (
	"bytes"
	"net/netip"
)

// ShardOf returns the 0-based shard of a record: the Distributed table's own
// mapping of its sharding key kafka_partition + kafka_offset (UInt64), i.e. the
// key modulo the total weight, walked through the cumulative shard weights of
// system.clusters. With weights of 1 that is key % shards, so consecutive
// offsets balance perfectly. Any other writer of the table (INSERT into the
// Distributed table) lands a row on the same shard. nil weights: one shard.
func ShardOf(partition int32, offset int64, weights []int) int {
	if len(weights) <= 1 {
		return 0
	}
	total := uint64(0)
	for _, w := range weights {
		total += uint64(w)
	}
	if total == 0 {
		return 0
	}
	slot := uint64(int64(partition)+offset) % total
	acc := uint64(0)
	for i, w := range weights {
		acc += uint64(w)
		if slot < acc {
			return i
		}
	}
	return len(weights) - 1
}

// UniformWeights is n shards of weight 1.
func UniformWeights(n int) []int {
	w := make([]int, n)
	for i := range w {
		w[i] = 1
	}
	return w
}

var exporterKey = []byte(`"exporter_address"`)

// ExporterOf reads exporter_address from a JSON row and returns it as the IPv6 literal ClickHouse
// stores (an IPv4 address in its ::ffff: form), or "" when the field is missing, not a plain
// string, or not an IP address: the caller then does not filter by exporter.
func ExporterOf(body []byte) string {
	i := bytes.Index(body, exporterKey)
	if i < 0 {
		return ""
	}
	rest := bytes.TrimLeft(body[i+len(exporterKey):], " \t")
	if len(rest) == 0 || rest[0] != ':' {
		return ""
	}
	rest = bytes.TrimLeft(rest[1:], " \t")
	if len(rest) == 0 || rest[0] != '"' {
		return ""
	}
	end := bytes.IndexByte(rest[1:], '"')
	if end < 0 || bytes.IndexByte(rest[1:1+end], '\\') >= 0 {
		return ""
	}
	return ipv6Literal(string(rest[1 : 1+end]))
}

// ipv6Literal: one spelling per address, "" for anything else.
func ipv6Literal(s string) string {
	a, err := netip.ParseAddr(s)
	if err != nil || a.Zone() != "" {
		return ""
	}
	return netip.AddrFrom16(a.As16()).String()
}
