package sink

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
