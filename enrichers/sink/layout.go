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
	// layoutRecheck: after a refresh that shows another layout the next one follows this soon. Only the second in a
	// row counts: while a server reloads its configuration system.clusters can be wrong for a moment. Until then (up
	// to TopologyRefresh + layoutRecheck after the change) the sink sends by the old layout.
	layoutRecheck = 10 * time.Second
	layoutLog     = 5 * time.Minute // the ERROR of a hold is repeated this often
)

// ReasonLayout: the cluster has another shard layout than the one this process cuts its claims by (layout.go).
const ReasonLayout = "layout"

// layoutSteps: the way out. The lag cannot reach 0 under the new layout, where Connect holds or does not start.
const layoutSteps = "Scale Connect to 0. If its consumer group still has lag, put the old layout back, start Connect, let the lag reach 0 and scale to 0 again. " +
	"Then change the layout, raise the generation (clickhouse/raise_generation.sh) and start Connect"

type layoutState struct {
	mu     sync.Mutex
	seen   []int // the other layout that the last answer showed (nil: the own one)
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
func (s *Sink) noteLayout(_ context.Context, old, t Topology) bool {
	l := &s.layout
	l.mu.Lock()
	defer l.mu.Unlock()
	own, now := layoutOf(old), layoutOf(t)
	if slices.Equal(own, now) {
		l.seen = nil
		return true
	}
	again := slices.Equal(l.seen, now)
	l.seen = slices.Clone(now)
	if !again && l.hold.Load() == nil {
		s.cfg.Log.Info("sink: the cluster definition shows another shard layout; it is read again before it counts", "own", layoutText(own), "now", layoutText(now))
		return false
	}
	why := fmt.Sprintf("the cluster has %s, this process works with %s", layoutText(now), layoutText(own))
	l.hold.Store(&why)
	if at := s.cfg.Now(); l.logged.IsZero() || at.Sub(l.logged) >= layoutLog {
		l.logged = at
		s.cfg.Log.Error("sink: the shard layout of the cluster changed while Connect runs: nothing new is sent, rows could be stored twice. "+layoutSteps,
			"own", layoutText(own), "now", layoutText(now))
	}
	return false
}

// topologyEvery: how long after a refresh the next one is due.
func (s *Sink) topologyEvery() time.Duration {
	s.layout.mu.Lock()
	defer s.layout.mu.Unlock()
	if s.layout.seen != nil && s.layout.hold.Load() == nil {
		return min(layoutRecheck, s.cfg.TopologyRefresh)
	}
	return s.cfg.TopologyRefresh
}
