package sink

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

// The owner check. Two writers can meet at one unit index with different rows. The INSERT of one creates raw's part;
// the other one's fails. Sent again it would be dropped by raw, but every table that a view fills deduplicates for
// itself: one that the first writer's push has not reached yet takes the second one's rows, and those are stored again
// under the next unit. So before an INSERT is sent AGAIN the sink asks raw whose rows hold the unit. What is left is an
// attempt that was on its way, or sent on a lookup from before, when the other writer's part was committed: no question
// before a retry can exclude it. The first attempt is one of these. other_insert counts it (docs/delivery.md, case 2).

// unitLost: a committed part holds the unit of req with other rows than req's. An error: not known.
//
// Raw does not depend on the answer: whatever is sent carries the token, and Keeper keeps one INSERT per token. It
// decides about the rollups only.
//
//   - No answer (the query failed, no replica of the shard answered, the part changed between the two queries): the
//     caller waits and asks again, within the same identical_retry_timeout. A server that cannot answer this can hardly
//     take the INSERT, and one that has just come back is where the other writer's part shows up. If it never answers,
//     the retries end as they do for an INSERT that keeps failing: nothing is sent under a new unit before a lookup
//     that misses nothing (sendGaveUp).
//   - Some replicas are silent and the others do not show the unit: false, the INSERT is sent again. A replica can be
//     down for hours. The part that only it has is nearly always the one of this very INSERT, whose sender lost the
//     connection when the server went, and only sending it again within the deduplication window fills its rollups.
//     Waiting would leave them short each time, to prevent an excess in the rare case that it is another writer's.
//   - The part is on one replica and Keeper does not list it: false. It is not committed (the test of countUnits), the
//     token is still free.
//
// An offset names one record of the topic, so the offsets decide; time_received and exporter are not compared.
func (s *Sink) unitLost(ctx context.Context, ci claimInfo, req InsertRequest) (bool, error) {
	offs := make([]int64, len(req.Rows))
	for i, r := range req.Rows {
		offs[i] = r.Offset
	}
	slices.Sort(offs)
	offs = slices.Compact(offs)
	holders, answered, err := s.be.UnitRows(ctx, UnitQuery{Partition: ci.partition, Day: ci.day, Shard: ci.shard, Gen: req.Gen, Unit: req.Unit, Offsets: offs})
	if err != nil {
		return false, err
	}
	hosts := myHostsOf(s.topology(), ci.shard) // units are numbered per shard
	mine := func(replica string) bool { return len(hosts) == 0 || contains(hosts, replica) }
	if !slices.ContainsFunc(answered, mine) {
		return false, fmt.Errorf("sink: no replica of shard %d answered", ci.shard+1)
	}
	on := map[string][]string{} // parts with other rows -> the replicas that have them
	for _, h := range holders {
		if mine(h.Replica) && h.Rows > 0 && (h.Rows != len(offs) || h.Asked != h.Rows) {
			on[h.Part] = append(on[h.Part], h.Replica)
		}
	}
	var ask []string
	for part, reps := range on {
		if len(reps) >= 2 {
			return true, nil
		}
		ask = append(ask, part)
	}
	if len(ask) == 0 {
		return false, nil
	}
	slices.Sort(ask)
	states, _, err := s.be.PartStates(ctx, ci.day, ci.shard, ask)
	if err != nil {
		return false, err
	}
	seen := map[string]bool{}
	for _, st := range states {
		if !slices.Contains(on[st.Part], st.Replica) {
			continue
		}
		if st.InKeeper {
			return true, nil
		}
		seen[st.Part] = true
	}
	if len(seen) < len(ask) {
		return false, errors.New("sink: a part with other rows under the unit is gone from its replica (merged, or dropped), or the replica went silent")
	}
	return false, nil
}
