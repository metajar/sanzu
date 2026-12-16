package sink

import (
	"context"
	"testing"
	"time"
)

// Another layout while an INSERT is under way and its answer is lost: the identical retry finishes under the old
// token and the claim is acknowledged. The next claim holds with the reason layout and sends nothing.
func TestLayoutHoldLetsRetriesFinish(t *testing.T) {
	e := newLayoutEnv(t, 1)
	s := e.start()
	e.refresh(s, 1)
	var tokens []string
	e.genEnv.ch.beforeInsert = func(req InsertRequest) {
		tokens = append(tokens, req.Token)
		if len(tokens) == 1 {
			e.refresh(s, 1, 1)
			e.refresh(s, 1, 1)
			if !held(s) {
				t.Error("not held")
			}
			e.f.script = func(InsertRequest) *scripted { return &scripted{replica: "ch-1-1", unk319: true} }
		} else {
			e.f.script = nil
		}
	}
	if failed, err := writeSpans(s, 1, span{0, 9}); err != nil || len(failed) > 0 {
		t.Fatalf("the INSERT under way did not finish: %v %v", failed, err)
	}
	if len(tokens) < 2 || tokens[0] != tokens[1] {
		t.Errorf("tokens %v, want the retry under the first one", tokens)
	}
	e.rollupIs(0, 9, 1)
	n := len(tokens)
	e.genEnv.start(s, 2, span{10, 19}).holds(30*time.Minute, ReasonLayout)
	if len(tokens) != n {
		t.Errorf("sent %v under the old layout", tokens[n:])
	}
}

// Rows without provenance hold too.
func TestLayoutHoldStopsPlainRows(t *testing.T) {
	e := newLayoutEnv(t, 1)
	s := e.start()
	e.refresh(s, 1, 1)
	e.refresh(s, 1, 1)
	before := e.insertCalls()
	done := make(chan error, 1)
	go func() {
		_, err := s.Write(context.Background(), Block{Partition: NoProvenance, Rows: []Row{{Partition: NoProvenance, Time: t0, Body: []byte(`{"a":1}`)}}})
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("the row was sent: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	if n := e.insertCalls(); n != before {
		t.Errorf("%d INSERTs", n-before)
	}
	s.bmu.Lock()
	defer s.bmu.Unlock()
	if r := s.blocked[0].reason; r != ReasonLayout { // plain rows are counted under partition 0
		t.Errorf("blocked reason %q of %v", r, s.blocked)
	}
}
