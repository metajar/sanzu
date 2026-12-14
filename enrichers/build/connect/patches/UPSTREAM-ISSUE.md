<!-- DRAFT. Not filed. Filing it is the maintainer's decision. -->

# kafka_franz: a revoked partition gets a new tracker from the current fetch and its ack commits over the new owner

## Versions

- Verified in the source and reproduced: `github.com/redpanda-data/connect/v4` v4.121.0 (franz-go v1.22.2).
- `internal/impl/kafka/franz_reader_unordered.go` is identical in v4.123.0 (source comparison; not run).
- Older versions: not checked.

## Effect

After a rebalance the old owner commits an offset for a partition it has lost. If the new owner has already
committed further and the partition gets no new records, the group offset stays behind for good: permanent lag.
The old owner also keeps delivering records of the lost partition. By reasoning (not reproduced): records that
were in the closed tracker's batcher are dropped while the new tracker commits past them, so if the new owner
dies before its next commit, they can be skipped.

## Mechanism

1. The poll loop adds the records of a fetch one at a time; `addRecord` blocks on the pipeline under
   backpressure, holding `checkpointTracker.mut`.
2. A cooperative rebalance revokes partition p. `removeTopicPartitions` marks p's tracker revoked and deletes
   it. franz-go purges its buffered fetches, but not the fetch already returned to the loop.
3. The loop continues with that fetch. `addRecord` finds no tracker for p and creates one with `revoked=false`.
4. Its acks call `MarkCommitRecords`, which does not check ownership, so p re-enters franz-go's uncommitted map
   and the next autocommit commits it.
5. The new owner's marked head equals its last commit, so without new records it does not commit again.

The `revoked` flag only covers the tracker that exists at revoke time.

## Minimal reproduction

With `franz-go/pkg/kfake`:

1. One broker, one topic with 2 partitions, 5000 records in each.
2. A `kafka_franz` input (group `g`, `checkpoint_limit: 100000`, `commit_period: 100ms`,
   `batching: {count: 100, period: 100ms}`) feeding a consumer that takes 50 ms per batch.
3. After 3 batches a second member joins `g`, reads the partition it is given to the end and commits.
4. Produce 1000 more records to that partition; the second member reads and commits them (offset 6000).
5. Let the first input finish what it holds, then read the group's offsets.

Expected: 6000. Actual: 5000.

## Proposed fix

Count revocations in `checkpointTracker` and remember the count at each partition's latest revoke or loss. The
poll loop reads the count after `PollFetches` returns and passes it to `addRecord`, which drops a record whose
partition was revoked later. Dropping is safe: if the partition is assigned again, it is fetched from the
committed offset.

A revoke between `PollFetches` returning and the count being read is still missed (a very small window).
`kgo.BlockRebalanceOnPoll` would close it, at the price of rebalances waiting on a backpressured pipeline.

The other franz readers (`franz_reader_ordered.go`) create trackers in the same way and should be checked; we
have not tested them.

## Separate, related finding

`partitionTracker.loop` calls `batcher.UntilNext()` without `batcherLock` while `add` flushes the batcher under
it. `go test -race` reports this with the reproduction above.
