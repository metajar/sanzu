package sink

import (
	"context"
	"fmt"
	"time"
)

// The INSERT history (rule R4): the highest unit index that INSERTs which finished used in each cell, read
// from system.query_log. A cell that shows fewer units than that has lost some (rows deleted, a partition
// dropped, a replica lost): the claim holds until an operator raises the generation, it never uses an index
// again.
//
// One scan serves every day and partition of a shard. It goes back from now, in slices, to the earliest time
// a claim needs; after that only new INSERTs are read, every historyTTL. Each slice is a query of its own, so
// a day with millions of INSERTs is read within the query timeout and a failed slice costs only itself.

const (
	// historyTTL: how old the newest end of the history may be before it is read again.
	historyTTL = 3 * time.Minute
	// historyOverlap: an incremental read starts this long before the last one ended. An INSERT is logged
	// under the time it started or ended (up to the INSERT timeout apart), and the log is flushed every 7.5 s.
	historyOverlap = 2 * time.Minute
	// historyDayMargin: a day's INSERTs can precede the day by as much as a collector's clock is ahead, and units
	// the history misses would be used again. As far back as historyAhead, or INSERTs found before the day started
	// would be forgotten as it nears. The first read after a start so reaches back up to 48 h.
	historyDayMargin = historyAhead
	// historyAhead: for a day that has not started yet (a collector's clock runs ahead) the day says nothing
	// about when its first rows were sent: look back this far.
	historyAhead = 24 * time.Hour
	// historyRedo: reads that missed a silent replica are repeated at most this often once it answers.
	historyRedo = 3 * time.Minute

	historySlice    = time.Hour // the first slice; then sized by what the last one cost
	historySliceMin = time.Minute
	historySliceMax = 24 * time.Hour
	// A slice that took longer than historySlow is followed by one half as long, one faster than historyFast
	// by one twice as long: far below the query timeout (10 s) also when the INSERT rate jumps between two.
	historySlow = 2 * time.Second
	historyFast = historySlow / 4
)

// clockSkew bounds the clock difference between this process, the servers' query_log and Keeper's ctime.
const clockSkew = time.Minute

type historyKey struct {
	day int
	p   int32
	gen uint32
}

// shardHistory is the history of one shard. busy is held during a read, so that the claims of many
// partitions waiting for the same slices read them once.
type shardHistory struct {
	busy chan struct{}
	// [from, to) has been read
	from, to time.Time
	slice    time.Duration
	next     map[historyKey]int // 1 + the highest index used
	// missedFrom: the start of the earliest slice a replica did not answer (zero: none), and the last retry
	missedFrom, redoAt time.Time
}

func (s *Sink) history(shard int) *shardHistory {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	if s.hist == nil {
		s.hist = map[int]*shardHistory{}
	}
	h := s.hist[shard]
	if h == nil {
		h = &shardHistory{busy: make(chan struct{}, 1), slice: historySlice, next: map[historyKey]int{}}
		s.hist[shard] = h
	}
	return h
}

// historyNext returns 1 + the highest index that a finished INSERT used in the claim's cell in generation gen
// (0: none), or why it cannot be known yet (the claim holds). A silent replica does not hold it: its log is
// read when it answers again (WARN, counted).
func (s *Sink) historyNext(ctx context.Context, ci claimInfo, gen uint32) (next int, why string, err error) {
	fb, ok := s.be.(FinishedBackend)
	if !ok {
		return 0, "", nil
	}
	h := s.history(ci.shard)
	select {
	case h.busy <- struct{}{}:
		defer func() { <-h.busy }()
	case <-ctx.Done():
		return 0, "", ctx.Err()
	}
	now := s.cfg.Now()
	if h.to.IsZero() {
		h.from, h.to = now, now
	}
	// back to the start of the day or of the generation, whichever is later
	need := s.dayStart(ci.day).Add(-historyDayMargin)
	if need.After(now) {
		need = now.Add(-historyAhead).Truncate(historyAhead) // the same for every claim of these 24 h
	}
	if g := time.Unix(int64(gen), 0).Add(-clockSkew); gen > 0 && g.After(need) {
		need = g
	}
	for need.Before(h.from) {
		s.setBlocked(ci.partition, ReasonUnitHistory)
		since := h.from.Add(-h.slice)
		if since.Before(need) {
			since = need
		}
		if err := s.readHistory(ctx, fb, ci.shard, h, since, h.from); err != nil {
			if ctx.Err() != nil {
				return 0, "", ctx.Err()
			}
			return 0, fmt.Sprintf("the INSERT history (system.query_log) could not be read back to %s, only to %s: %v",
				need.UTC().Format(time.RFC3339), h.from.UTC().Format(time.RFC3339), err), nil
		}
		h.from = since
		// A slice read is progress: the gauge restarts, so that the first read after a start (about 35 s for a
		// whole day at the highest INSERT rate, more when older days are replayed) never looks like a partition
		// that is stuck. One that fails does: its claim holds and the gauge counts on.
		s.clearBlocked(ci.partition)
	}
	if !h.missedFrom.IsZero() && !s.shardSilent(ci.shard) && now.Sub(h.redoAt) >= historyRedo {
		if h.missedFrom.Before(h.to) {
			h.to = h.missedFrom.Add(historyOverlap) // read from missedFrom on again
		}
		h.missedFrom, h.redoAt = time.Time{}, now
	}
	for now.Sub(h.to) >= historyTTL {
		until := h.to.Add(h.slice)
		if until.After(now) {
			until = now
		}
		if err := s.readHistory(ctx, fb, ci.shard, h, h.to.Add(-historyOverlap), until); err != nil {
			if ctx.Err() != nil {
				return 0, "", ctx.Err()
			}
			// what earlier reads found stays valid; only INSERTs of other processes since then are unknown
			s.cfg.Log.Warn("sink: reading new entries of the INSERT history (system.query_log) failed; the claims go on with what earlier reads found",
				"shard", ci.shard, "read_until", h.to, "err", err)
			break
		}
		h.to = until
	}
	return h.next[historyKey{ci.day, ci.partition, gen}], "", nil
}

// readHistory reads one slice into h and sizes the next one. The caller holds h.busy.
func (s *Sink) readHistory(ctx context.Context, fb FinishedBackend, shard int, h *shardHistory, since, until time.Time) error {
	topo := s.topology()
	s.historyRead("units")
	start := s.cfg.Now()
	units, known, err := fb.FinishedUnits(ctx, FinishedQuery{Topic: s.cfg.Topic, Shard: shard, Shards: topo.Shards, Replicas: myHostsOf(topo, shard), Since: since, Until: until})
	if err != nil {
		h.slice = max(h.slice/4, historySliceMin)
		return err
	}
	switch took := s.cfg.Now().Sub(start); {
	case took > historySlow:
		h.slice = max(h.slice/2, historySliceMin)
	case took < historyFast:
		h.slice = min(h.slice*2, historySliceMax)
	}
	for _, u := range units {
		k := historyKey{u.Day, u.Partition, u.Gen}
		h.next[k] = max(h.next[k], u.Index+1)
	}
	if !known {
		if h.missedFrom.IsZero() || since.Before(h.missedFrom) {
			h.missedFrom = since
		}
		h.redoAt = s.cfg.Now()
		s.historyRead("units_partial")
		s.cfg.Log.Warn("sink: a replica did not answer the read of the INSERT history (system.query_log); it is read again when the replica answers. Until then a unit that only it logged and that is missing from raw is not noticed",
			"shard", shard, "since", since, "until", until)
	}
	return nil
}

func (s *Sink) historyRead(kind string) {
	if wm, ok := s.cfg.Metrics.(WindowMetrics); ok {
		wm.WindowReads(kind, 1)
	}
}

// dayStart is the first moment of day (YYYYMMDD) in the server's time zone.
func (s *Sink) dayStart(day int) time.Time {
	return time.Date(day/10000, time.Month(day/100%100), day%100, 0, 0, 0, 0, s.loc.Load())
}
