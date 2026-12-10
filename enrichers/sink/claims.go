package sink

import (
	"fmt"
	"time"
)

// Token returns the insert_deduplication_token of a claim:
// <topic>:<p>:<o>:<t>:s<S>, plus :v<n> after a retry with a fresh token.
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

// cutClaims cuts the items (offset order) into claims: maximal runs of one
// partition and one day (3.2), capped at maxRows, each split by shard.
func cutClaims(items []*item, o cutOpts) []*claim {
	var out []*claim
	var run []*item
	var runDay int
	var runPart int32
	flush := func() {
		if len(run) == 0 {
			return
		}
		out = append(out, splitShards(run, runPart, runDay, o.shards, o.weights)...)
		run = nil
	}
	for _, it := range items {
		if !it.row.HasProvenance() {
			continue
		}
		d := Day(it.row.Time, o.loc)
		if len(run) > 0 && ((d != runDay && !o.spanDays) || it.row.Partition != runPart || len(run) >= o.maxRows) {
			flush()
		}
		if len(run) == 0 {
			runDay, runPart = d, it.row.Partition
		}
		run = append(run, it)
	}
	flush()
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
