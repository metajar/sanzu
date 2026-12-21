package sink

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// The shard layout: the number of shards and their weights. It decides which shard a row goes to (ShardOf), and the
// unit tokens carry the number of shards. Two writers with different layouts do not fence each other: they send the
// same rows to different shards, or under different tokens, and both are stored. So a process never takes over
// another layout. When it sees one it stops sending: what it sent before finishes, under the old tokens, and every
// other claim holds. Replicas are no part of the layout, they are taken over as they come.

const (
	// layoutRecheck: after a refresh that shows another layout the next one follows this soon. Only a second one in a
	// row, at least this much later, counts: while a server reloads its configuration system.clusters can be wrong for a moment. Until then (up
	// to TopologyRefresh + layoutRecheck after the change) the sink sends by the old layout.
	layoutRecheck = 10 * time.Second
	layoutLog     = 5 * time.Minute // the ERROR of a hold is repeated this often
)

// ReasonLayout: the cluster has another shard layout than the one this process cuts its claims by (layout.go).
const ReasonLayout = "layout"

// layoutSteps: the way out, in short. Lag is no condition: with Connect at 0 the collector goes on, so there always is
// some, and rows that are stored but not committed are found on whatever shard they are. Fewer shards: the rows of the
// removed one would be gone from every query, also from the sink's.
const layoutSteps = "To change the layout (more shards or other weights only, never fewer shards): scale Connect to 0 and wait until its pods are gone, " +
	"change it, wait until every server of the new layout has the tables, raise the generation (clickhouse/raise_generation.sh), start Connect, then check the rollups (clickhouse/verify_rollups.sh). " +
	"Lag is no condition. If the change was not intended, put the old layout back: Connect then goes on by itself. " +
	"The commands are in the operations runbook, \"Changing the shard layout\""

type layoutState struct {
	mu     sync.Mutex
	seen   []int     // the other layout that the last answer showed (nil: the own one)
	seenAt time.Time // since when
	backAt time.Time // while held: since when the answers show the own layout again (zero: they do not)
	again  time.Time // while held: the INSERT log is not read before (zero: the last check did not fail)
	logged time.Time

	hold atomic.Pointer[string] // why nothing new is sent (nil: it is)
}

// layoutOf: the weight of every shard. One shard gets every row, whatever its weight.
func layoutOf(t Topology) []int {
	switch {
	case t.Shards <= 1:
		return []int{1}
	case len(t.Weights) == 0:
		return UniformWeights(t.Shards)
	}
	return t.Weights
}

func layoutText(w []int) string {
	if len(w) == 1 {
		return "1 shard"
	}
	return fmt.Sprintf("%d shards with weights %s", len(w), strings.Trim(strings.ReplaceAll(fmt.Sprint(w), " ", ","), "[]"))
}

// layoutHold returns why no new INSERT may be sent ("": it may). An identical retry of one that was sent before is
// no new INSERT: it goes on.
func (s *Sink) layoutHold() string {
	if p := s.layout.hold.Load(); p != nil {
		return *p
	}
	return ""
}

// noteLayout compares the topology a refresh read with the one this process works by. It returns whether they have
// the same layout: only then may the sink take t over.
func (s *Sink) noteLayout(ctx context.Context, old, t Topology) bool {
	l := &s.layout
	l.mu.Lock()
	defer l.mu.Unlock()
	own, now, at := layoutOf(old), layoutOf(t), s.cfg.Now()
	if slices.Equal(own, now) {
		l.seen = nil
		if l.hold.Load() != nil {
			s.ownLayoutBack(ctx, t, at)
		}
		return true
	}
	l.backAt = time.Time{}
	first := !slices.Equal(l.seen, now)
	if first {
		l.seen, l.seenAt = slices.Clone(now), at
	}
	// claims refresh the topology too: answers within one moment are one
	if l.hold.Load() == nil && at.Sub(l.seenAt) < layoutRecheck {
		if !first {
			return false
		}
		s.cfg.Log.Info("sink: the cluster definition shows another shard layout; it is read again before it counts", "own", layoutText(own), "now", layoutText(now))
		return false
	}
	why := fmt.Sprintf("the cluster has %s, this process works with %s", layoutText(now), layoutText(own))
	l.hold.Store(&why)
	if l.logged.IsZero() || at.Sub(l.logged) >= layoutLog {
		l.logged = at
		s.cfg.Log.Error("sink: the shard layout of the cluster changed while Connect runs: nothing new is sent, rows could be stored twice. "+layoutSteps,
			"own", layoutText(own), "now", layoutText(now))
	}
	return false
}

// ownLayoutBack ends a hold once the own layout is back in two answers in a row and no INSERT of the current generation
// was sent under another one: what a restart would find. Here an unreadable log keeps the hold. The caller holds
// layout.mu.
func (s *Sink) ownLayoutBack(ctx context.Context, t Topology, at time.Time) {
	own := layoutOf(t)
	l := &s.layout
	if l.backAt.IsZero() {
		l.backAt = at
		return
	}
	if at.Sub(l.backAt) < layoutRecheck || at.Before(l.again) {
		return
	}
	sent, err := s.sentByAnother(ctx, t)
	why := ""
	switch {
	case err != nil:
		why = fmt.Sprintf("the cluster has this process's layout again (%s), but whether another process sent INSERTs under another one is not known: %v", layoutText(own), err)
	case sent != nil:
		why = fmt.Sprintf("the cluster has this process's layout again (%s), but the newest INSERT (%s) was sent for %s", layoutText(own), sent.At.UTC().Format(time.RFC3339), sent.text())
	default:
		l.backAt, l.again, l.logged = time.Time{}, time.Time{}, time.Time{}
		l.hold.Store(nil)
		s.cfg.Log.Warn("sink: the cluster has this process's shard layout again: the sink goes on", "layout", layoutText(own))
		return
	}
	l.again = s.cfg.Now().Add(max(s.cfg.TopologyRefresh, time.Minute)) // a hold can last hours; claims refresh too
	l.hold.Store(&why)
	if l.logged.IsZero() || at.Sub(l.logged) >= layoutLog {
		l.logged = at
		s.cfg.Log.Error("sink: nothing new is sent: "+why+". "+layoutSteps, "layout", layoutText(own))
	}
}

// topologyEvery: how long after a refresh the next one is due.
func (s *Sink) topologyEvery() time.Duration {
	s.layout.mu.Lock()
	defer s.layout.mu.Unlock()
	if held := s.layout.hold.Load() != nil; !held && s.layout.seen != nil || held && !s.layout.backAt.IsZero() && s.layout.again.IsZero() {
		return min(layoutRecheck, s.cfg.TopologyRefresh)
	}
	return s.cfg.TopologyRefresh
}
