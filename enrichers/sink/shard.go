package sink

// ShardOf returns the 0-based shard of a record for s shards. It only has to be
// deterministic and uniform: every writer computes it the same way and passes
// it as insert_shard_id, so it need not equal the Distributed table's own
// sharding expression (cityHash64 over an integer takes a ClickHouse-internal
// path that is not worth reproducing; the lookups read every shard anyway).
func ShardOf(partition int32, offset int64, s int) int {
	if s <= 1 {
		return 0
	}
	x := uint64(uint16(partition))<<48 ^ uint64(offset)
	// splitmix64 finalizer
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	x ^= x >> 31
	return int(x % uint64(s))
}
