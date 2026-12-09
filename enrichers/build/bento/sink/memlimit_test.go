package sinkout

import (
	"math"
	"testing"
)

func TestSoftLimit(t *testing.T) {
	for in, want := range map[string]int64{"536870912\n": 429496728, "max\n": 0, "9223372036854771712": 0, "": 0, "0": 0} {
		got, ok := softLimit(in)
		if want == 0 && ok || want != 0 && (!ok || got != want) {
			t.Errorf("softLimit(%q) = %d, %v; want %d", in, got, ok, want)
		}
	}
}

func TestAutoBudgetRows(t *testing.T) {
	for _, c := range []struct {
		limit int64
		want  int
	}{{math.MaxInt64, 100000}, {0, 100000}, {410 << 20, 57000}, {1 << 30 / 10 * 8, 114000}, {1 << 20, 2000}} {
		got := autoBudgetRows(c.limit)
		if got < c.want-2000 || got > c.want+2000 {
			t.Errorf("autoBudgetRows(%d) = %d, want about %d", c.limit, got, c.want)
		}
	}
}
