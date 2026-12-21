package sink

import (
	"fmt"
	"strings"
)

// Pushes that land after the rebuild of their rows' hour, split by what they do.

type latePush struct {
	j    int // rollup, 1..
	id   identity
	same bool // under the raw token the rebuild counted the row under
}

// latePushes classifies, at the end of a run, every push after a rebuild of a row that raw held at the rebuild.
// violations: what check() reported. A key starting with "b_above_raw_excused" is a double count that did not fail.
func (f *fakeCH) latePushes(violations []string) map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]int{}
	if f.truth.lateNotInRaw > 0 {
		out["a_not_in_raw_at_the_rebuild"] = f.truth.lateNotInRaw
	}
	for _, l := range f.truth.late {
		var holder *fpart
		copies := 0
		for _, p := range f.parts {
			if !p.inKeeper {
				continue
			}
			for _, r := range p.rows {
				if r.p == l.id.p && r.o == l.id.o && r.t == l.id.t {
					holder = p
					copies++
				}
			}
		}
		pre := "b_"
		if !l.same {
			pre = "a2_other_token_"
		}
		switch {
		case holder == nil:
			out["c_deleted_after_the_rebuild"]++
		case int(f.rollup[l.j-1][l.id]) <= copies:
			out[pre+"not_above_raw"]++
		default:
			want := fmt.Sprintf("ROLLUP%d row (%d,%d) ", l.j-1, l.id.p, l.id.o)
			reported := false
			for _, v := range violations {
				reported = reported || strings.HasPrefix(v, want)
			}
			if reported {
				out[pre+"above_raw_reported"]++
				continue
			}
			class, _ := f.rollupVerdict(l.j, l.id, holder, map[int]int{})
			out[pre+"above_raw_excused_"+class]++
		}
	}
	return out
}
