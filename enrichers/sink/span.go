package sink

import (
	"context"
	"fmt"
	"time"
)

// The span guard (design 3.5 "The count window"). An identical re-send (a retry after an unknown outcome,
// a heal) relies on every table still holding the deduplication record of the INSERT it repeats, for up to
// identical_retry_timeout. Records go by age (replicated_deduplication_window_seconds, 1 h) and by count
// (the newest replicated_deduplication_window records are kept). Migration 0216 sets the count far above
// the rate the sink can produce, but other writers, more partitions or faster servers can still drive a
// table past it: then a record can go after a few minutes, and a re-send under it is stored again (raw
// twice, or a rollup twice). The guard estimates, per table, how long the count window keeps a record at
// the INSERT rate measured from Keeper's counters, and does not re-send when that is below spanMargin, or
// when a table is near its count window and its count edge (the window-th newest record) is younger:
// the re-send is counted instead (an identical retry gives up: the claim's rows are looked up and its
// rollups counted unverified if they are found stored; a heal counts "window_short"). Holding would not
// help: the record only gets older while the rate lasts.
//
// Cost: one read of a few Keeper node stats per shard every spanTTL while unit claims run, and one before an
// identical re-send.

// spanTTL: how often the counters are read while unit claims run.
const spanTTL = 3 * time.Minute

// windowCleanupMax: the longest a table's cleanup thread waits between runs (ClickHouse backs off from
// 30 s to 300 s).
const windowCleanupMax = 300 * time.Second

// windowSpan: replicated_deduplication_window_seconds as Check read it (1 h when unknown).
func (s *Sink) windowSpan() time.Duration {
	if ws := time.Duration(s.topology().DedupWindowSeconds) * time.Second; ws > 0 {
		return ws
	}
	return time.Hour
}

// spanRateMin: the rate is measured over at least this long (a burst read sooner after the last read is
// spread over spanRateMin: still seen, not overstated), and the baseline moves only that often.
const spanRateMin = 10 * time.Second

// spanStale: when the counters cannot be read before a re-send, an estimate up to this old stands in.
const spanStale = 15 * time.Minute

type spanState struct {
	at       time.Time        // the baseline: when created was read
	created  map[string]int64 // per table
	readAt   time.Time        // the last read (the estimate below)
	span     map[string]time.Duration
	min      time.Duration // the shortest span, of minTable
	minTable string
	window   int
	full     bool // a table holds 90 % of its count window or more: count eviction may have run
}

// spanMargin: an identical re-send's reach (identical_retry_timeout plus clock skew), plus windowCleanupMax
// for the rate's measurement: it is the average since the last read (up to spanTTL before) and may rise later.
func (s *Sink) spanMargin() time.Duration {
	return s.cfg.IdenticalRetryTimeout + clockSkew + windowCleanupMax
}

// readSpans returns the shard's span estimate, reading the counters unless the last read is younger than
// maxAge (0: always read).
func (s *Sink) readSpans(ctx context.Context, sb SpanBackend, shard int, maxAge time.Duration) (*spanState, error) {
	now := s.cfg.Now()
	s.wmu.Lock()
	prev := s.spans[shard]
	s.wmu.Unlock()
	if prev != nil && maxAge > 0 && now.Sub(prev.readAt) < maxAge {
		return prev, nil
	}
	if wm, ok := s.cfg.Metrics.(WindowMetrics); ok {
		wm.WindowReads("stats", 1)
	}
	stats, err := sb.DedupStats(ctx, shard)
	if err != nil {
		return nil, err
	}
	if len(stats) == 0 {
		return nil, fmt.Errorf("sink: no deduplication record counters were read for shard %d", shard+1)
	}
	ws := s.windowSpan()
	st := &spanState{at: now, created: map[string]int64{}, readAt: now, span: map[string]time.Duration{}}
	keepBase := prev != nil && now.Sub(prev.at) < spanRateMin
	if keepBase {
		st.at = prev.at
	}
	for i, d := range stats {
		st.created[d.Table] = d.Created
		if keepBase {
			st.created[d.Table] = prev.created[d.Table]
		}
		// The records held span at most the time window (plus a late cleanup): at least this rate on average.
		rate := float64(d.Records) / ws.Seconds()
		measured := false
		if prev != nil {
			if c, ok := prev.created[d.Table]; ok && d.Created >= c {
				measured = true
				dt := now.Sub(prev.at)
				if dt < spanRateMin {
					dt = spanRateMin
				}
				if r := float64(d.Created-c) / dt.Seconds(); r > rate {
					rate = r
				}
			}
		}
		sp := ws
		switch {
		case d.Window <= 0:
			sp = 0 // no count window known: nothing is known to stay
		case !measured && d.Records >= d.Window*9/10:
			sp = 0 // the count window binds and no rate is measured yet: its span is unknown
		case rate > 0:
			if c := time.Duration(float64(d.Window) / rate * float64(time.Second)); c < sp {
				sp = c
			}
		}
		st.span[d.Table] = sp
		if d.Window > 0 && d.Records >= d.Window*9/10 {
			st.full = true
		}
		if i == 0 || sp < st.min {
			st.min, st.minTable, st.window = sp, d.Table, d.Window
		}
	}
	s.wmu.Lock()
	if s.spans == nil {
		s.spans = map[int]*spanState{}
	}
	s.spans[shard] = st
	s.wmu.Unlock()
	if sm, ok := s.cfg.Metrics.(SpanMetrics); ok {
		for t, sp := range st.span {
			sm.DedupWindowSpan(shard+1, t, sp.Seconds())
		}
	}
	return st, nil
}

// refreshSpans: the periodic read. Errors only leave the last estimate in place.
func (s *Sink) refreshSpans(ctx context.Context, shard int) {
	sb, ok := s.be.(SpanBackend)
	if !ok {
		return
	}
	if _, err := s.readSpans(ctx, sb, shard, spanTTL); err != nil && ctx.Err() == nil && s.cfg.Log != nil {
		s.cfg.Log.Warn("sink: reading the deduplication record counters (Keeper) failed; the count window's span is not updated", "shard", shard, "err", err)
	}
}

// spanShort is checked before an identical re-send on the shard: a non-empty reason when some table's
// count window may evict the record the re-send relies on before the re-send is done. age: how old the record is
// already. A retry of an INSERT that this process has just sent passes 0: spanMargin holds its whole reach. A heal's
// record can be 10 minutes old and more, and has to last for the re-send's identical_retry_timeout on top.
func (s *Sink) spanShort(ctx context.Context, shard int, age time.Duration) string {
	sb, ok := s.be.(SpanBackend)
	if !ok {
		return ""
	}
	st, err := s.readSpans(ctx, sb, shard, 0)
	if err != nil {
		s.wmu.Lock()
		st = s.spans[shard]
		s.wmu.Unlock()
		if st == nil || s.cfg.Now().Sub(st.readAt) > spanStale {
			return fmt.Sprintf("reading the deduplication record counters (Keeper) failed and no estimate of the last %s exists: %v", spanStale, err)
		}
	}
	// without windowCleanupMax for the age: a heal that only this would push over the window is still sent
	m := max(s.spanMargin(), age+s.cfg.IdenticalRetryTimeout+clockSkew)
	// A burst that is over by now leaves a low rate but a young count edge: when count eviction may have run
	// (a table near its count window), the edge itself decides. Below that no record was evicted by count: a
	// record evicted by count leaves at least the window's number of newer records, all still held (younger).
	if st.full {
		wb, ok := s.be.(WindowBackend)
		if !ok {
			return fmt.Sprintf("a table of shard %d holds 90 %% of its count window or more and its records' ages cannot be read", shard+1)
		}
		if wm, ok := s.cfg.Metrics.(WindowMetrics); ok {
			wm.WindowReads("edges", 1)
		}
		edges, err := wb.DedupEdges(ctx, shard)
		if err != nil {
			return fmt.Sprintf("a table of shard %d holds 90 %% of its count window or more and reading its records (Keeper) failed: %v", shard+1, err)
		}
		now := s.cfg.Now()
		for _, e := range edges {
			if !e.NthNewest.IsZero() && now.Sub(e.NthNewest) < m {
				return fmt.Sprintf("%s's count edge (its %d-th newest deduplication record) is only %s old on shard %d, less than the %s a re-send needs: raise replicated_deduplication_window on raw and every rollup, or lower the INSERT rate",
					e.Table, st.window, now.Sub(e.NthNewest).Round(time.Second), shard+1, m)
			}
		}
	}
	if st.min < m {
		return fmt.Sprintf("%s keeps its newest %d deduplication records for about %s at the INSERT rate measured on shard %d, less than the %s a re-send needs: raise replicated_deduplication_window on raw and every rollup, or lower the INSERT rate",
			st.minTable, st.window, st.min.Round(time.Second), shard+1, m)
	}
	return ""
}
