package sinkout

import "testing"

func TestSoftLimit(t *testing.T) {
	for in, want := range map[string]int64{"536870912\n": 429496728, "max\n": 0, "9223372036854771712": 0, "": 0, "0": 0} {
		got, ok := softLimit(in)
		if want == 0 && ok || want != 0 && (!ok || got != want) {
			t.Errorf("softLimit(%q) = %d, %v; want %d", in, got, ok, want)
		}
	}
}
