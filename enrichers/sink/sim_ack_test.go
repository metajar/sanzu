package sink

import (
	"strings"
	"testing"
	"time"
)

// The older harness itself must be able to report an uncounted short rollup: a writer ends after the raw commit (its
// rollup pushes are lost), the next one finds the rows stored and finishes. With the heal off that is SHORT; with the heal
// it is right. It needs what the harness records of a finished Write (acked); without it the case was excused.
func TestOlderHarnessReportsAShortRollup(t *testing.T) {
	for _, noHeal := range []bool{true, false} {
		sc := randScenario(1)
		sc.writers, sc.partitions, sc.shards, sc.reassign, sc.maxReassign = 2, 1, 1, 0, 0
		sc.pStop, sc.maxStops, sc.zombieBlocks, sc.badRows, sc.decodeBad = 1, 1, 0, 0, 0
		sc.faults = faultCfg{rollups: 1}
		sc.variant = Variant{NoHeal: noHeal}
		h := newHarness(sc)
		v := h.run(20 * time.Second)
		short := false
		for _, x := range v {
			short = short || strings.Contains(x, "SHORT") && strings.Contains(x, "nobody counted it")
		}
		if noHeal && !short {
			t.Errorf("heal off: no SHORT reported: %v (classes %v)", v, h.classes)
		}
		if !noHeal && len(v) > 0 {
			t.Errorf("heal on: %v", v)
		}
	}
}
