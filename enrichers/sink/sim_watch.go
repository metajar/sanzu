package sink

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// The watch for a hold that nobody can see (panel C, C9).
//
// A hold is the sink choosing to wait: it sleeps (backoff, the visibility wait, a retry after a transient error).
// Every sleep of a process is added up here, and every progress of the process (a successful INSERT, an
// acknowledgement of rows, a raw commit of a row of a partition it writes, and rows resolved as already stored: a
// heal that waits for the log (HealLogWait, 8 s each) once per claim, one claim after the other, is progress) sets the sum back to 0. If a process has
// slept for more than unseenAfter without progress, counting only the sleeps that began while none of the partitions
// it is writing was marked blocked in its sink (the state the gauge sanzu_sink_partition_blocked_seconds is built from),
// and none is marked at the check, the seed fails: "UNSEEN HOLD". The end of a marked hold cannot fool it: its sleep
// is not in the sum.
//
// What is not a hold: time inside a call to the server (a slow INSERT is the server's work: the sink does not sleep),
// the pause between two claims and the wait for a query slot (seconds, and the process keeps making progress, which
// resets the sum), and a Write that queues behind another one of the same process (the sink sleeps in the claim in
// front, whose partition is marked). A partition that is marked blocked excuses the process: the alert for it fires.
const unseenAfter = 2 * time.Minute

// SimWatchedPast counts the processes whose sleeping sum passed the limit at a check, and SimWatchedBlocked those of
// them that had a partition marked blocked (a green sweep with 0 never reached the check).
var SimWatchedPast, SimWatchedBlocked atomic.Int64

// SimMarkedLong counts the holds of more than unseenAfter that were marked blocked all the way (they do not enter the
// sum of the watch): it shows that long holds occurred at all, and that the gauge saw them.
var SimMarkedLong atomic.Int64

// blockedState_: what the watch asks of a sink (the core's Sink has it; an adapter's wrapper may not).
type blockedState_ interface{ isBlocked(int32) bool }

type watchWrite struct {
	proc      int
	partition int32
	sink      blockedState_
}

type watchProc struct {
	slept    time.Duration // sleeping since the last progress
	marked   time.Duration // sleeping since the last progress while a partition was marked blocked
	markedC  bool
	reported bool
	counted  bool
}

type watch struct {
	mu     sync.Mutex
	writes map[int]*watchWrite
	next   int
	procs  map[int]*watchProc
	last   time.Time
	found  []string
}

func (w *watch) proc(id int) *watchProc {
	if w.procs == nil {
		w.procs = map[int]*watchProc{}
	}
	p := w.procs[id]
	if p == nil {
		p = &watchProc{}
		w.procs[id] = p
	}
	return p
}

func (f *fakeCH) watchBegin(proc int, partition int32, sk any) (end func()) {
	s, ok := sk.(blockedState_)
	if f.watch == nil || !ok {
		return func() {}
	}
	w := f.watch
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.writes == nil {
		w.writes = map[int]*watchWrite{}
	}
	w.next++
	id := w.next
	w.writes[id] = &watchWrite{proc: proc, partition: partition, sink: s}
	return func() {
		w.mu.Lock()
		delete(w.writes, id)
		w.mu.Unlock()
	}
}

// watchSleep wraps a process's sleep: what it sleeps is added to its sum.
func (f *fakeCH) watchSleep(proc int, inner func(context.Context, time.Duration) error) func(context.Context, time.Duration) error {
	return func(ctx context.Context, d time.Duration) error {
		if w := f.watch; w != nil {
			w.mu.Lock()
			inWrite, marked := false, false
			for _, x := range w.writes {
				if x.proc == proc { // only a sleep inside a Write is a hold (the sink's idle loops sleep too)
					inWrite = true
					marked = marked || x.sink.isBlocked(x.partition)
				}
			}
			if inWrite && !marked { // a sleep while a partition of the process is marked blocked is seen: not added
				w.proc(proc).slept += d
			} else if inWrite {
				p := w.proc(proc)
				p.marked += d
				if p.marked > unseenAfter && !p.markedC {
					p.markedC = true
					SimMarkedLong.Add(1)
				}
			}
			w.mu.Unlock()
		}
		return inner(ctx, d)
	}
}

// watchProc: the process made progress (inserted, or acknowledged rows).
func (f *fakeCH) watchProc(proc int) {
	if f.watch == nil {
		return
	}
	f.watch.mu.Lock()
	p := f.watch.proc(proc)
	p.slept, p.reported, p.counted, p.marked, p.markedC = 0, false, false, 0, false
	f.watch.mu.Unlock()
}

// watchTick: called from the fake's tick, without f.mu held; checks at most every 5 s of virtual time.
func (f *fakeCH) watchTick() {
	w := f.watch
	if w == nil {
		return
	}
	now := f.clock.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	if now.Sub(w.last) < 5*time.Second {
		return
	}
	w.last = now
	for id, p := range w.procs {
		idle := true
		for _, x := range w.writes {
			if x.proc == id {
				idle = false
			}
		}
		if idle {
			p.slept, p.reported, p.counted, p.marked, p.markedC = 0, false, false, 0, false // nothing is waiting for it
			continue
		}
		if p.slept <= unseenAfter {
			continue
		}
		blocked := false
		for _, x := range w.writes {
			if x.proc == id && x.sink.isBlocked(x.partition) {
				blocked = true
			}
		}
		if !p.counted {
			p.counted = true
			SimWatchedPast.Add(1)
			if blocked {
				SimWatchedBlocked.Add(1)
			}
		}
		if blocked || p.reported {
			continue
		}
		p.reported = true
		var parts []int32
		for _, x := range w.writes {
			if x.proc == id {
				parts = append(parts, x.partition)
			}
		}
		w.found = append(w.found, fmt.Sprintf("UNSEEN HOLD: process %d slept %s without progress (partitions in Write: %v) and none of them was marked blocked, at %s", id, p.slept.Round(time.Second), parts, now.Format("15:04:05")))
	}
}

// watchViolations: the holds that nobody could see.
func (f *fakeCH) watchViolations() []string {
	if f.watch == nil {
		return nil
	}
	f.watch.mu.Lock()
	defer f.watch.mu.Unlock()
	return append([]string(nil), f.watch.found...)
}
