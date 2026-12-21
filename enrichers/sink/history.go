package sink

import (
	"context"
	"fmt"
	"slices"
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
	// historyRedo: what silent servers missed is read again, once one of them answers, at most this often.
	historyRedo = 3 * time.Minute

	historySlice    = time.Hour // the first slice; then sized by what the last one cost
	historySliceMin = time.Minute
	historySliceMax = 24 * time.Hour
	// A slice that took longer than historySlow is followed by one half as long, one faster than historyFast
	// by one twice as long: far below the query timeout (10 s) also when the INSERT rate jumps between two.
	historySlow = 2 * time.Second
	historyFast = historySlow / 4
	// historyLong: a read that lasts longer, all its slices together, shows as a hold (historyProgress). A first
	// read of 48 h took 12.5 s for one shard, 15-16 s for two at once and 22-32 s for four, at 117 INSERTs per
	// second in all (40.4 million log rows, made up, one 26.8.55.16 server on a busy host with 16 cores).
	historyLong = 5 * time.Minute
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
	low      map[historyKey]int // the lowest index logged
	// shortSince: per cell, since when its low is above 0 (history_short.go); shortAt: the last time the starts of
	// the logs were read for it
	shortSince map[historyKey]time.Time
	shortAt    time.Time
	// missed: per server that did not answer a read, the start of the earliest slice it missed; back: those of
	// them that answered the newest read. redoAt: the last time such slices were read again.
	missed map[string]time.Time
	back   map[string]bool
	redoAt time.Time
	// spent: how long the slices of the read that is going on took so far; warned: it was logged as long
	spent  time.Duration
	warned bool
}

func (s *Sink) history(shard int) *shardHistory {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	if s.hist == nil {
		s.hist = map[int]*shardHistory{}
	}
	h := s.hist[shard]
	if h == nil {
		h = &shardHistory{busy: make(chan struct{}, 1), slice: historySlice, next: map[historyKey]int{},
			low: map[historyKey]int{}, shortSince: map[historyKey]time.Time{}, missed: map[string]time.Time{}, back: map[string]bool{}}
		s.hist[shard] = h
	}
	return h
}

// historyNext returns 1 + the highest index that a finished INSERT used in the claim's cell in generation gen
// (0: none), or why it cannot be known yet (the claim holds). A silent server, of this shard or another, does not
// hold it: its log is read when it answers again (WARN, counted).
func (s *Sink) historyNext(ctx context.Context, ci claimInfo, gen uint32, usable time.Time) (next int, why string, err error) {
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
	// Back to the start of the day, or to the moment the generation could first be used, whichever is later. Not to
	// the time its number stands for: that can lie in the future (a clock that ran ahead at a raise, or a raise above
	// such a number), and then nothing would be read.
	need := s.dayStart(ci.day).Add(-historyDayMargin)
	if need.After(now) {
		need = now.Add(-historyAhead).Truncate(historyAhead) // the same for every claim of these 24 h
	}
	if f := usable.Add(-clockSkew); gen > 0 && f.After(need) {
		need = f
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
		if need.Before(h.from) {
			s.historyProgress(ci, h, h.from.Sub(need), false)
		} else {
			s.historyDone(ci, h, false)
		}
	}
	if err := s.historyForward(ctx, fb, ci, h, now); err != nil {
		return 0, "", err
	}
	// The reads of new entries show which servers answer again: nothing is read again while they are silent.
	if len(h.back) > 0 && now.Sub(h.redoAt) >= historyRedo {
		for r := range h.back {
			if to := h.missed[r].Add(historyOverlap); to.Before(h.to) {
				h.to = to // read from there on again
			}
			delete(h.missed, r)
		}
		clear(h.back)
		h.redoAt = now
		if err := s.historyForward(ctx, fb, ci, h, now); err != nil {
			return 0, "", err
		}
	}
	k := historyKey{ci.day, ci.partition, gen}
	s.historyShort(ctx, h, ci.shard, k, need)
	return h.next[k], "", nil
}

// historyProgress: a slice was read and left is still to read. That is progress: the gauge restarts, so that a
// first read never looks like a partition that is stuck. (A slice that fails does: its claim holds and the gauge
// counts on.) But a server that answers every slice slowly can make the read last for hours: after historyLong the
// gauge counts on, and SanzuSinkPartitionBlocked fires. held: the gauge shows another hold of the claim, which this
// read is no progress of, and is left alone. The caller holds h.busy.
func (s *Sink) historyProgress(ci claimInfo, h *shardHistory, left time.Duration, held bool) {
	if h.spent < historyLong {
		if !held {
			s.clearBlocked(ci.partition)
		}
		return
	}
	if !h.warned {
		h.warned = true
		s.cfg.Log.Warn("sink: reading the INSERT history (system.query_log) takes long; the claims of the shard wait for it",
			"shard", ci.shard, "partition", ci.partition, "reading_for", h.spent.Round(time.Second), "still_to_read", left.Round(time.Second), "slice", h.slice)
	}
}

// historyDone: the claim no longer waits for the read.
func (s *Sink) historyDone(ci claimInfo, h *shardHistory, held bool) {
	h.spent, h.warned = 0, false
	if !held {
		s.clearBlocked(ci.partition)
	}
}

// historyForward reads the entries between the newest read and now, if that is historyTTL old. The caller holds
// h.busy. An error is ctx's: a read that fails is tried again by the next claim.
func (s *Sink) historyForward(ctx context.Context, fb FinishedBackend, ci claimInfo, h *shardHistory, now time.Time) error {
	if now.Sub(h.to) < historyTTL {
		return nil
	}
	shard := ci.shard
	held := s.isBlocked(ci.partition)
	for now.Sub(h.to) >= historyTTL {
		if !held {
			s.setBlocked(ci.partition, ReasonUnitHistory)
		}
		until := h.to.Add(h.slice)
		if until.After(now) {
			until = now
		}
		if err := s.readHistory(ctx, fb, shard, h, h.to.Add(-historyOverlap), until); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// what earlier reads found stays valid; only INSERTs of other processes since then are unknown
			s.cfg.Log.Warn("sink: reading new entries of the INSERT history (system.query_log) failed; the claims go on with what earlier reads found",
				"shard", shard, "read_until", h.to, "err", err)
			break
		}
		h.to = until
		if left := now.Sub(h.to); left >= historyTTL {
			s.historyProgress(ci, h, left, held)
		}
	}
	s.historyDone(ci, h, held)
	return nil
}

// readHistory reads one slice into h and sizes the next one. The caller holds h.busy.
func (s *Sink) readHistory(ctx context.Context, fb FinishedBackend, shard int, h *shardHistory, since, until time.Time) error {
	topo := s.topology()
	s.historyRead("units")
	start := s.cfg.Now()
	servers := slices.Concat(topo.Replicas...)
	units, silent, err := fb.FinishedUnits(ctx, FinishedQuery{Topic: s.cfg.Topic, Shard: shard, Shards: topo.Shards, Replicas: servers, Since: since, Until: until})
	took := s.cfg.Now().Sub(start)
	h.spent += took
	if err != nil {
		h.slice = max(h.slice/4, historySliceMin)
		return err
	}
	switch {
	case took > historySlow:
		h.slice = max(h.slice/2, historySliceMin)
	case took < historyFast:
		h.slice = min(h.slice*2, historySliceMax)
	}
	for _, u := range units {
		k := historyKey{u.Day, u.Partition, u.Gen}
		h.next[k] = max(h.next[k], u.Index+1)
		if n, ok := h.low[k]; !ok || u.Lowest < n {
			h.low[k] = u.Lowest
		}
	}
	for r := range h.missed {
		switch {
		case !slices.Contains(servers, r): // no longer in the cluster
			delete(h.missed, r)
			delete(h.back, r)
		case slices.Contains(silent, r):
			delete(h.back, r)
		default:
			h.back[r] = true
		}
	}
	if len(silent) > 0 {
		for _, r := range silent {
			if at, ok := h.missed[r]; !ok || since.Before(at) {
				h.missed[r] = since
			}
		}
		s.historyRead("units_partial")
		s.cfg.Log.Warn("sink: servers did not answer the read of the INSERT history (system.query_log); what they missed is read again when they answer. Until then a unit that only they logged and that is missing from raw is not noticed",
			"servers", silent, "shard", shard, "since", since, "until", until)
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
