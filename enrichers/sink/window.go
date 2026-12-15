package sink

import (
	"context"
	"fmt"
	"time"
)

// The window-edge guard (design 3.3 "Raw and every rollup hold the same deduplication records", 3.5).
//
// A unit claim's INSERT under a token an earlier INSERT used is deduplicated, or not, by each table on
// its own: raw and every rollup keep their records by their own clocks (each table's newest record minus
// replicated_deduplication_window_seconds, its newest replicated_deduplication_window records, its own
// cleanup thread). Well inside every window all of them deduplicate it (a ghost: the claim climbs);
// well outside every window none of them does (the rows are stored everywhere). Near an edge one table
// can hold the record and another not: raw deduplicates and a rollup stores (the rollup counts the claim
// twice once it climbs), or raw stores and a rollup deduplicates (the rollup is short). Such a send only
// happens after rows were deleted (a ghost probe, a hole reused, a cell emptied and replayed). The guard
// reads when the token was used and holds the claim until that time is clear of every table's edge.
//
// Cost: the INSERTs a unit claim makes in steady state go to an index no INSERT used (the next one): it
// knows that from a cache of the highest index each partition used per shard and day, read from the
// server logs once and then incrementally every windowUsesTTL. Only an index at or below that reads the
// token's INSERTs and Keeper's records (WindowReads "token", "edges").

// windowSkew bounds the clock difference between the servers' query_log and Keeper's ctime.
const windowSkew = time.Minute

// windowUsesTTL: an INSERT by another process after the cache was read is unknown to it until the next
// read. Such a token is at most windowUsesTTL + windowSkew old when this process sends under it, which
// with the margin (an identical retry's span plus skew, about 11 min) stays inside the count window
// (250000 records: about 15.5 min up to 270 INSERTs/s per shard; the span guard watches it, span.go) and
// inside the time window (1 h).
const windowUsesTTL = 3 * time.Minute

// windowCleanupMax: the longest a table's cleanup thread waits between runs (ClickHouse backs off from
// 30 s to 300 s): a record set unchanged over this long has been through every table's cleanup.
const windowCleanupMax = 300 * time.Second

// agreeState: the first time the tables of a shard were seen to hold the same record set (count, oldest,
// newest), and that set.
type agreeState struct {
	since time.Time
	sig   string
}

type unitsUsed struct {
	readAt   time.Time // the last read (complete or not)
	complete bool      // a read answered by every replica of the shard has been merged
	max      map[int32]int
}

// windowGate returns a non-empty reason when the unit claim must not send under index idx yet.
func (s *Sink) windowGate(ctx context.Context, ci claimInfo, idx int, token string) (string, error) {
	wb, ok := s.be.(WindowBackend)
	if !ok {
		return "", nil
	}
	wm, _ := s.cfg.Metrics.(WindowMetrics)
	count := func(kind string) {
		if wm != nil {
			wm.WindowReads(kind, 1)
		}
	}
	topo := s.topology()
	var replicas []string
	if ci.shard < len(topo.Replicas) {
		replicas = topo.Replicas[ci.shard]
	}
	now := s.cfg.Now()
	key := [2]int{ci.day, ci.shard}
	s.wmu.Lock()
	if s.used == nil {
		s.used = map[[2]int]*unitsUsed{}
	}
	st := s.used[key]
	stale := st == nil || !st.complete || now.Sub(st.readAt) >= windowUsesTTL
	// the first read reaches back over the window and the margin (an older INSERT's record is gone from every
	// table while the shard takes INSERTs: the residual is a shard idle for longer); later reads are incremental
	since := now.Add(-s.windowSpan() - s.windowMargin())
	if st != nil && st.complete {
		since = st.readAt.Add(-windowSkew)
	}
	s.wmu.Unlock()
	if stale {
		// A refresh that fails or misses a replica keeps what earlier reads found (and merges what it got):
		// only INSERTs another process made since, logged only on the silent replica, stay unknown until it
		// answers (a residual: a deletion and a replay inside that outage, near a window's edge). Before any
		// complete read the claim holds (nothing is known about the cell's past INSERTs).
		s.refreshSpans(ctx, ci.shard) // the span guard's counters (span.go), on the same period
		s.refreshSpans(ctx, ci.shard) // the span guard's counters (span.go), on the same period
		count("units")
		mx, known, err := wb.UnitsUsed(ctx, s.cfg.Topic, ci.day, replicas, since)
		if err != nil && ctx.Err() != nil {
			return "", ctx.Err()
		}
		s.wmu.Lock()
		if st = s.used[key]; st == nil {
			st = &unitsUsed{max: map[int32]int{}}
			s.used[key] = st
		}
		if err == nil {
			for p, n := range mx {
				if m, ok := st.max[p]; !ok || n > m {
					st.max[p] = n
				}
			}
			st.complete = st.complete || known
		}
		st.readAt = now
		for k, u := range s.used { // shards and days no claim asked about for an hour
			if now.Sub(u.readAt) > time.Hour {
				delete(s.used, k)
			}
		}
		complete := st.complete
		s.wmu.Unlock()
		if err != nil || !known {
			count("units_partial")
			if s.cfg.Log != nil {
				s.cfg.Log.Warn("sink: the window-edge guard could not read every replica's INSERT log; it goes on with what earlier reads found",
					"day", ci.day, "shard", ci.shard, "complete_before", complete, "err", err)
			}
		}
		if !complete {
			if err != nil {
				return fmt.Sprintf("window_edge: reading which unit tokens INSERTs used (system.query_log) failed, and no read of this shard and day has been complete yet: %v", err), nil
			}
			return "window_edge: a replica of the shard did not answer the read of which unit tokens INSERTs used (system.query_log), and no read of this shard and day has been complete yet", nil
		}
	}
	s.wmu.Lock()
	m, ok := st.max[ci.partition]
	s.wmu.Unlock()
	if !ok || idx > m {
		return "", nil // no INSERT used this index: steady state
	}
	count("token")
	use, used, known, err := wb.TokenUse(ctx, token, ci.day, replicas)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return fmt.Sprintf("window_edge: reading the INSERTs under token %s (system.query_log) failed: %v", token, err), nil
	}
	if !known {
		return fmt.Sprintf("window_edge: a replica of the shard did not answer the read of the INSERTs under token %s (system.query_log)", token), nil
	}
	if !used {
		return "", nil // an index skipped by every writer (a hole above which another writer's unit sits)
	}
	count("edges")
	edges, err := wb.DedupEdges(ctx, ci.shard)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return fmt.Sprintf("window_edge: reading the deduplication records of the shard (Keeper) failed: %v", err), nil
	}
	if len(edges) == 0 {
		return "window_edge: the deduplication records of the shard (Keeper) could not be read", nil
	}
	ws, margin := s.windowSpan(), s.windowMargin()
	var heldFrom, goneBefore time.Time // held by every table from; gone from every table before
	edgeOf := make([]time.Time, len(edges))
	for i, e := range edges {
		h := e.Newest.Add(-ws)
		if e.Count == 0 {
			h = time.Unix(1<<40, 0) // a table holding nothing holds no record
		}
		if e.NthNewest.After(h) {
			h = e.NthNewest
		}
		edgeOf[i] = h
		if i == 0 || h.After(heldFrom) {
			heldFrom = h
		}
		if e.Count > 0 && (goneBefore.IsZero() || e.Oldest.Before(goneBefore)) {
			goneBefore = e.Oldest
		}
	}
	switch {
	case !use.First.Before(heldFrom.Add(margin)):
		s.agreeReset(ci.shard)
		return "", nil // well inside every window: every table deduplicates it
	case goneBefore.IsZero() || use.Last.Add(margin).Before(goneBefore):
		s.agreeReset(ci.shard)
		return "", nil // well outside every window: no table holds it
	}
	// Near an edge. If every table holds the same record set and has kept it through a whole cleanup period
	// with no new record, the sets are frozen: a table evicts relative to its own newest record (time) and
	// its record count, and neither moves without a new record. The token's record is then in every table
	// or in none, and the INSERT's deduplication checks (raw's, then each rollup's, all before raw's new
	// record can trigger an eviction) agree. This is how a shard with no other INSERTs (the edges never move)
	// gets out of the hold.
	if s.agreeHolds(ci.shard, edges, now) {
		count("agree")
		return "", nil
	}
	var detail string
	for i, e := range edges {
		if e.Count == 0 {
			detail += fmt.Sprintf(" %s: no records;", e.Table)
			continue
		}
		detail += fmt.Sprintf(" %s: %d records, oldest %s, newest %s, edge %s;", e.Table, e.Count, e.Oldest.UTC().Format(time.RFC3339),
			e.Newest.UTC().Format(time.RFC3339), edgeOf[i].UTC().Format(time.RFC3339))
	}
	return fmt.Sprintf("window_edge: token %s was used from %s to %s, near the edge of a deduplication window (held by every table from %s, gone from every table before %s, margin %s):%s it waits until no table holds it (the windows move with new INSERTs on the shard; without them, until every table has held the same records for 5 min)",
		token, use.First.UTC().Format(time.RFC3339), use.Last.UTC().Format(time.RFC3339), heldFrom.UTC().Format(time.RFC3339),
		goneBefore.UTC().Format(time.RFC3339), margin, detail), nil
}

// windowSent records an index this process sent under (its own INSERTs need no server-log read).
func (s *Sink) windowSent(ci claimInfo, idx int) {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	if st := s.used[[2]int{ci.day, ci.shard}]; st != nil {
		if m, ok := st.max[ci.partition]; !ok || idx > m {
			st.max[ci.partition] = idx
		}
	}
}

// windowSpan: replicated_deduplication_window_seconds as Check read it (1 h when unknown).
func (s *Sink) windowSpan() time.Duration {
	if ws := time.Duration(s.topology().DedupWindowSeconds) * time.Second; ws > 0 {
		return ws
	}
	return time.Hour
}

// windowMargin: an identical retry's span plus the clock skew between query_log and Keeper.
func (s *Sink) windowMargin() time.Duration { return s.cfg.IdenticalRetryTimeout + windowSkew }

// agreeHolds: every table holds the same record set (equal count, oldest and newest creation time), and has
// since at least windowCleanupMax ago with no change.
func (s *Sink) agreeHolds(shard int, edges []DedupEdge, now time.Time) bool {
	e0 := edges[0]
	for _, e := range edges[1:] {
		if e.Count != e0.Count || !e.Oldest.Equal(e0.Oldest) || !e.Newest.Equal(e0.Newest) {
			s.agreeReset(shard)
			return false
		}
	}
	sig := fmt.Sprintf("%d/%d/%d", e0.Count, e0.Oldest.UnixNano(), e0.Newest.UnixNano())
	s.wmu.Lock()
	defer s.wmu.Unlock()
	if s.agree == nil {
		s.agree = map[int]agreeState{}
	}
	a, ok := s.agree[shard]
	if !ok || a.sig != sig {
		s.agree[shard] = agreeState{since: now, sig: sig}
		return false
	}
	return now.Sub(a.since) >= windowCleanupMax
}

func (s *Sink) agreeReset(shard int) {
	s.wmu.Lock()
	delete(s.agree, shard)
	s.wmu.Unlock()
}
