package sink

// Partition handoff: a zombie old owner A and the new owner B write overlapping rows of one
// partition at the same time. Keeper deduplication only helps if both send the same token, so the
// scenarios block B at an exact point, let A commit, and check what is stored. Nothing here
// depends on the token format or on how claims are built.

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// handoffStuck bounds a scenario that can no longer make progress, so that it fails instead of
// hanging. No outcome depends on it otherwise.
const handoffStuck = 30 * time.Second

// pause stops a writer, once, until the test releases it.
type pause struct {
	reached, release chan struct{}
	hit, open        sync.Once
}

func newPause(t *testing.T) *pause {
	p := &pause{reached: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(p.resume) // never leave the blocked writer behind
	return p
}

func (p *pause) stop() {
	p.hit.Do(func() {
		close(p.reached)
		<-p.release
	})
}

func (p *pause) resume() { p.open.Do(func() { close(p.release) }) }

// gateBackend is one writer's view of the shared ClickHouse, with optional hooks.
type gateBackend struct {
	Backend
	afterLookup func()            // the answer is taken, the writer has not seen it yet
	afterDetail func()            // same, for Detail
	onInsert    func(n int) error // before the n-th INSERT (from 1) reaches the backend; an error replaces it
	inserts     atomic.Int32
}

func (g *gateBackend) Lookup(ctx context.Context, q LookupQuery) (LookupResult, error) {
	res, err := g.Backend.Lookup(ctx, q)
	if g.afterLookup != nil {
		g.afterLookup()
	}
	return res, err
}

func (g *gateBackend) Detail(ctx context.Context, q LookupQuery) ([]PartHit, []string, error) {
	parts, answered, err := g.Backend.Detail(ctx, q)
	if g.afterDetail != nil {
		g.afterDetail()
	}
	return parts, answered, err
}

func (g *gateBackend) Insert(ctx context.Context, req InsertRequest) error {
	n := int(g.inserts.Add(1))
	if g.onInsert != nil {
		if err := g.onInsert(n); err != nil {
			return err
		}
	}
	return g.Backend.Insert(ctx, req)
}

type handoffEnv struct {
	clock *vclock
	f     *fakeCH
}

func newHandoffEnv() *handoffEnv {
	clock := newVClock()
	return &handoffEnv{clock: clock, f: newFake(clock, 1, 1, faultCfg{rollups: 1})}
}

func (e *handoffEnv) writer(t *testing.T, g *gateBackend) *Sink {
	t.Helper()
	g.Backend = e.f
	s := New(Config{Topic: "flows-raw", Now: e.clock.Now, Sleep: e.clock.Sleep, ReportInterval: -1}, g)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

type span struct{ from, to int64 }

// writeSpans writes one block per span, in order, numbered from seq (the sink's next sanzu_seq), and
// returns the offsets reported as failures.
func writeSpans(s *Sink, seq uint64, spans ...span) ([]int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), handoffStuck)
	defer cancel()
	var failed []int64
	for i, sp := range spans {
		blk := testBlock(0, seq+uint64(i), sp.from, sp.to, t0)
		res, err := s.Write(ctx, blk)
		if err != nil {
			return failed, fmt.Errorf("write [%d..%d]: %w", sp.from, sp.to, err)
		}
		for _, fl := range res.Failures {
			failed = append(failed, blk.Rows[fl.Index].Offset)
		}
	}
	return failed, nil
}

// interleave starts B, waits until it stops at p, lets A write all its blocks, then releases B.
// It returns the offsets each writer reported as failures.
func interleave(t *testing.T, p *pause, b *Sink, bSpans []span, a *Sink, aSeq uint64, aSpans []span) (bFailed, aFailed []int64) {
	t.Helper()
	var bErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		bFailed, bErr = writeSpans(b, 1, bSpans...)
	}()
	select {
	case <-p.reached:
	case <-done:
		t.Fatalf("scenario not reached: B finished without stopping at the gate (err %v)", bErr)
	case <-time.After(handoffStuck):
		t.Fatal("scenario not reached: B never got to the gate")
	}
	aFailed, aErr := writeSpans(a, aSeq, aSpans...)
	p.resume()
	<-done
	if aErr != nil || bErr != nil {
		t.Fatalf("A: %v, B: %v", aErr, bErr)
	}
	return bFailed, aFailed
}

// offsetRanges renders ascending offsets as "200..249, 260".
func offsetRanges(offs []int64) string {
	var out []string
	for i := 0; i < len(offs); {
		j := i
		for j+1 < len(offs) && offs[j+1] == offs[j]+1 {
			j++
		}
		if i == j {
			out = append(out, fmt.Sprint(offs[i]))
		} else {
			out = append(out, fmt.Sprintf("%d..%d", offs[i], offs[j]))
		}
		i = j + 1
	}
	return strings.Join(out, ", ")
}

// checkExactlyOnce: every offset of the held spans is stored once in raw on every replica, except
// the bad ones, which must not be stored.
func (e *handoffEnv) checkExactlyOnce(t *testing.T, held []span, bad ...int64) {
	t.Helper()
	e.f.settle()
	lo, hi := held[0].from, held[0].to
	for _, sp := range held {
		lo, hi = min(lo, sp.from), max(hi, sp.to)
	}
	isHeld := func(o int64) bool {
		for _, sp := range held {
			if o >= sp.from && o <= sp.to {
				return true
			}
		}
		return false
	}
	isBad := map[int64]bool{}
	for _, o := range bad {
		isBad[o] = true
	}
	for _, rep := range e.f.allReplicas() {
		raw := e.f.rawCount(rep)
		var dup, lost, stored []int64
		for o := lo; o <= hi; o++ {
			n := raw[identity{0, o, t0}]
			switch {
			case !isHeld(o):
			case isBad[o]:
				if n > 0 {
					stored = append(stored, o)
				}
			case n > 1:
				dup = append(dup, o)
			case n == 0:
				lost = append(lost, o)
			}
		}
		if len(dup) > 0 {
			t.Errorf("%s: %d offsets stored more than once: %s", rep, len(dup), offsetRanges(dup))
		}
		if len(lost) > 0 {
			t.Errorf("%s: %d offsets lost: %s", rep, len(lost), offsetRanges(lost))
		}
		if len(stored) > 0 {
			t.Errorf("%s: bad rows stored: %s", rep, offsetRanges(stored))
		}
	}
}

func TestHandoffRace(t *testing.T) {
	t.Run("control_single_writer", func(t *testing.T) {
		e := newHandoffEnv()
		b := e.writer(t, &gateBackend{})
		held := []span{{100, 399}}
		failed, err := writeSpans(b, 1, held...)
		if err != nil || len(failed) != 0 {
			t.Fatalf("err %v, failures %v", err, failed)
		}
		e.checkExactlyOnce(t, held)
	})

	// The Docker trace (partition 13) scaled down: A's stream has a hole at 100..149. B's lookup
	// finds A's first block, and while B is in confirm() A commits its second one.
	t.Run("S1_trace_replay", func(t *testing.T) {
		e := newHandoffEnv()
		a := e.writer(t, &gateBackend{})
		if _, err := writeSpans(a, 1, span{150, 199}); err != nil {
			t.Fatal(err)
		}
		p := newPause(t)
		b := e.writer(t, &gateBackend{afterDetail: func() {
			e.clock.Add(9 * time.Second) // the time confirm() took; within MaxLookupAge
			p.stop()
		}})
		held := []span{{100, 399}}
		interleave(t, p, b, held, a, 2, []span{{200, 249}})
		e.checkExactlyOnce(t, held)
	})

	// B's lookup finds nothing; A looks up and commits before B's INSERT arrives.
	t.Run("S2_stale_lookup_no_hits", func(t *testing.T) {
		e := newHandoffEnv()
		p := newPause(t)
		b := e.writer(t, &gateBackend{onInsert: func(int) error { p.stop(); return nil }})
		a := e.writer(t, &gateBackend{})
		held := []span{{100, 299}}
		interleave(t, p, b, held, a, 1, []span{{200, 299}})
		e.checkExactlyOnce(t, held)
	})

	// B's first INSERT fails with an unknown outcome (nothing committed); A commits; B's identical
	// retry then commits too.
	t.Run("S3_identical_retry", func(t *testing.T) {
		e := newHandoffEnv()
		p := newPause(t)
		bg := &gateBackend{onInsert: func(n int) error {
			if n == 1 {
				p.stop()
				return errConn
			}
			return nil
		}}
		b := e.writer(t, bg)
		a := e.writer(t, &gateBackend{})
		held := []span{{100, 299}}
		interleave(t, p, b, held, a, 1, []span{{200, 299}})
		if n := bg.inserts.Load(); n < 2 {
			t.Fatalf("scenario not reached: B sent %d INSERTs, no retry", n)
		}
		e.checkExactlyOnce(t, held)
	})

	// A bad row makes both writers bisect, along different boundaries. B stops before the INSERT of
	// its first half (the second INSERT: the first one is the rejected whole claim); A bisects its
	// own claim to the end; B's half [100..199] then overlaps what A stored from 150.
	t.Run("S4_data_error_bisect", func(t *testing.T) {
		e := newHandoffEnv()
		e.f.markBad(0, 250)
		p := newPause(t)
		b := e.writer(t, &gateBackend{onInsert: func(n int) error {
			if n == 2 {
				p.stop()
			}
			return nil
		}})
		a := e.writer(t, &gateBackend{})
		held := []span{{100, 299}}
		bFailed, aFailed := interleave(t, p, b, held, a, 1, []span{{150, 299}})
		for name, failed := range map[string][]int64{"A": aFailed, "B": bFailed} {
			if len(failed) != 1 || failed[0] != 250 {
				t.Errorf("%s reported failures %v, want [250]", name, failed)
			}
		}
		e.checkExactlyOnce(t, held, 250)
	})
}

// An OK says that the token is used, not that the claim's rows are stored under it: the INSERT may have been
// deduplicated against another writer's. While the new owner's INSERT (u0, rows 0..15) is on its way, the old
// owner stores u0 with row 0 only, then rows 1..13 as u1, and dies before u1 reaches the rollup. The new owner's
// u0 is deduplicated and returns OK; rows 1..13 are then found stored, and their rollup must be healed.
func TestOKOfADeduplicatedInsertDoesNotOwnOtherUnits(t *testing.T) {
	g := newGenEnv(t)
	old, _ := g.sink(Variant{})
	owner, m := g.sink(Variant{})
	onItsWay := true
	g.ch.beforeInsert = func(InsertRequest) {
		if !onItsWay {
			return
		}
		onItsWay = false
		g.write(old, 1, span{0, 0})
		g.f.dropMV = func(InsertRequest) bool { old.Close(); return true }
		if _, err := writeSpans(old, 2, span{1, 13}); err == nil {
			t.Fatal("the old owner should have been stopped")
		}
		g.f.dropMV = nil
		g.rollupIs(1, 13, 0)
	}
	g.write(owner, 1, span{0, 15})
	g.rollupIs(0, 15, 1)
	g.checkExactlyOnce(t, []span{{0, 15}})
	if ins, already := m.inserted.Load(), m.already.Load(); ins != 3 || already != 13 {
		t.Errorf("counted %d inserted, %d already stored; want 3 (0, 14, 15) and 13 (1..13): row 0 has the unit the owner got its OK for", ins, already)
	}
}
