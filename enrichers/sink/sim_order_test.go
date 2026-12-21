package sink

import (
	"strings"
	"testing"
	"time"
)

// An acknowledgement excuses nothing and counts against the sink only if it came after the meeting in the order of
// events, also when both carry one virtual instant.
func TestAcknowledgementAndMeetingInOneInstant(t *testing.T) {
	for _, tc := range []struct {
		name     string
		ackFirst bool
		later    time.Duration // between the two events
		short    bool
	}{
		{"met, then acknowledged, one instant", false, 0, true},
		{"acknowledged, then met, one instant", true, 0, false},
		{"met, then acknowledged later", false, time.Second, true},
		{"acknowledged, then met later", true, time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := newVClock()
			f := newFake(clock, 1, 1, faultCfg{rollups: 1})
			id := identity{0, 7, 100}
			p := &fpart{id: 1, day: 20260101, token: "A", created: clock.Now(), inKeeper: true}
			own := bkey{p.shard, p.day, p.token}
			f.parts = []*fpart{p}
			f.truth.raw[own] = []identity{id}
			f.truth.failed[pushKey{1, own}] = true
			hit := PartHit{Part: f.partName(p), Replica: f.reps[0][0], Offset: id.o, Time: id.t, Age: time.Second, InKeeper: true}
			met := func() { f.met(2, p.day, id.p, []PartHit{hit}, clock.Now()) }
			ack := func() { f.ack(2, []Row{{Partition: id.p, Offset: id.o, Time: id.t}}) }
			first, second := met, ack
			if tc.ackFirst {
				first, second = ack, met
			}
			first()
			clock.Add(tc.later)
			second()
			f.mu.Lock()
			class, bad := f.shortVerdict(1, id, p, nil)
			f.mu.Unlock()
			if got := strings.HasPrefix(bad, "SHORT"); got != tc.short || !tc.short && class != "rollup_short_stale" {
				t.Errorf("class %q, violation %q, want SHORT %v", class, bad, tc.short)
			}
		})
	}
}
