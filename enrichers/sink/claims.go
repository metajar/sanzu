package sink

import (
	"fmt"
	"time"
)

// UnitToken returns the insert_deduplication_token of a claim at index n of its cell in generation gen:
// <topic>:<p>:d<YYYYMMDD>:g<gen>:u<n>:s<shard>of<S>; shard is 0-based here and 1-based in the token (as
// insert_shard_id). Its rows carry sanzu_unit = gen<<32 | n+1. Keeper keeps one INSERT per token, so two
// writers at the same index store one of their claims. The shard is in the token because a server logs the
// INSERTs it forwards to other shards too: system.query_log must tell each shard's INSERTs apart.
func UnitToken(topic string, partition int32, day int, gen uint32, n, shard, shards int) string {
	if shards < 1 {
		shards = 1
	}
	return fmt.Sprintf("%s:%d:d%d:g%d:u%d:s%dof%d", topic, partition, day, gen, n, shard+1, shards)
}

// Token returns the insert_deduplication_token of the first-offset format:
// <topic>:<p>:<o>:<t>:s<S>, plus :v<n> after a retry with a fresh token. Claims used it before the unit
// tokens (UnitToken); the heal still parses it.
func Token(topic string, partition int32, firstOffset, firstTime int64, shards, v int) string {
	if shards < 1 {
		shards = 1
	}
	t := fmt.Sprintf("%s:%d:%d:%d:s%d", topic, partition, firstOffset, firstTime, shards)
	if v > 0 {
		t += fmt.Sprintf(":v%d", v)
	}
	return t
}

// Day is toYYYYMMDD(time_received) in loc.
func Day(unix int64, loc *time.Location) int {
	t := time.Unix(unix, 0).In(loc)
	return t.Year()*10000 + int(t.Month())*100 + t.Day()
}

// item is a row with its place in the caller's blocks.
type item struct {
	row *Row
	blk int // index of the block in the group
	idx int // index in that block's Rows
}

// claim is a run of rows that one INSERT carries: one day, one shard.
type claim struct {
	partition int32
	day       int
	shard     int
	plain     bool // rows without provenance: no lookups, no token
	items     []*item
}

type cutOpts struct {
	loc          *time.Location
	maxRows      int
	shards       int
	weights      []int
	spanDays     bool // broken variant
	mixPartition bool // rows mode: rows of several partitions
}

// cutClaims cuts the items (offset order) into claims: the rows of one partition and one day (3.2),
// in offset order, capped at maxRows, each split by shard. Rows of one day need not be consecutive (a
// midnight with interleaved collector clocks alternates days at every record): a unit token names the
// claim's index in its cell, not a first offset, so one claim per cell replaces one per run.
func cutClaims(items []*item, o cutOpts) []*claim {
	type key struct {
		p   int32
		day int
	}
	var order []key
	runs := map[key][]*item{}
	var out []*claim
	for _, it := range items {
		if !it.row.HasProvenance() {
			continue
		}
		k := key{it.row.Partition, Day(it.row.Time, o.loc)}
		if o.spanDays {
			k.day = -1
		}
		if _, ok := runs[k]; !ok {
			order = append(order, k)
		}
		runs[k] = append(runs[k], it)
	}
	for _, k := range order {
		run := runs[k]
		day := k.day
		if day == -1 {
			day = Day(run[0].row.Time, o.loc) // broken variant: the first row's day
		}
		for len(run) > 0 {
			n := min(len(run), o.maxRows)
			out = append(out, splitShards(run[:n], k.p, day, o.shards, o.weights)...)
			run = run[n:]
		}
	}
	return out
}

func splitShards(run []*item, p int32, day, shards int, weights []int) []*claim {
	if len(weights) != shards {
		weights = UniformWeights(shards)
	}
	if shards <= 1 {
		return []*claim{{partition: p, day: day, items: run}}
	}
	by := make([][]*item, shards)
	for _, it := range run {
		s := ShardOf(it.row.Partition, it.row.Offset, weights)
		by[s] = append(by[s], it)
	}
	var out []*claim
	for s, its := range by {
		if len(its) > 0 {
			out = append(out, &claim{partition: p, day: day, shard: s, items: its})
		}
	}
	return out
}

// plainClaims groups rows without provenance into capped runs (no tokens), except rows with their
// own token (rows mode), which get one claim each.
func plainClaims(items []*item, maxRows int, rowTokens bool) []*claim {
	var out []*claim
	var cur []*item
	for _, it := range items {
		if it.row.HasProvenance() {
			continue
		}
		if rowTokens && it.row.Token != "" {
			// rows mode without provenance: the row's own token is all there is (no lookup), one
			// INSERT per row so that its token covers exactly that row
			out = append(out, &claim{plain: true, items: []*item{it}})
			continue
		}
		cur = append(cur, it)
		if len(cur) >= maxRows {
			out = append(out, &claim{plain: true, items: cur})
			cur = nil
		}
	}
	if len(cur) > 0 {
		out = append(out, &claim{plain: true, items: cur})
	}
	return out
}
