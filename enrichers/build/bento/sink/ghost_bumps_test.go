package sinkout

import (
	"testing"

	core "github.com/metajar/sanzu/enrichers/sink"
)

type ghostCount struct {
	core.NopMetrics
	n int
}

func (g *ghostCount) GhostBumps(n int) { g.n += n }

// The tee forwards ghost bumps (sanzu_sink_ghost_bumps_total) to each side that counts them.
func TestTeeForwardsGhostBumps(t *testing.T) {
	a, b := &ghostCount{}, &ghostCount{}
	tee{a, b}.GhostBumps(2)
	tee{a, core.NopMetrics{}}.GhostBumps(1)
	if a.n != 3 || b.n != 2 {
		t.Fatalf("ghost bumps a=%d b=%d, want 3 and 2", a.n, b.n)
	}
	var _ core.GhostMetrics = tee{}
	var _ core.GhostMetrics = (*metrics)(nil)
}
