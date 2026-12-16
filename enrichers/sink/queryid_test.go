package sink

import (
	"context"
	"reflect"
	"slices"
	"testing"
)

func TestQueryIDRoundTrip(t *testing.T) {
	for _, q := range []QueryID{
		{Process: "0a1b2c", Seq: 1, Weights: []int{1}, Rows: RowSet{1, "00112233445566ff"}},
		{Process: "ff", Seq: 1 << 40, Weights: []int{1, 3, 0, 12}, Rows: RowSet{50000, "ffffffffffffffff"}},
	} {
		if got, ok := ParseQueryID(q.String()); !ok || !reflect.DeepEqual(got, q) {
			t.Errorf("%s reads as %+v, %v", q, got, ok)
		}
	}
	for _, id := range []string{"", "sanzu-sink-0a1b2c-7", "sanzu-sink-check", "sanzu-sink-0a-7-l-r1x00112233445566ff", "sanzu-sink-0a-7-l1.-r1x00112233445566ff",
		"sanzu-sink-0a-7-l1-r1x0011", "x-sanzu-sink-0a-7-l1-r1x00112233445566ff", "d19f84e3-a2f5-49a6-adc1-94cf3ed235c2",
		"sanzu-sink-0a-99999999999999999999999-l1-r1x00112233445566ff"} {
		if q, ok := ParseQueryID(id); ok {
			t.Errorf("%q reads as %+v", id, q)
		}
	}
}

// The order of the rows does not matter; every part of their identity does, the body does not.
func TestRowSet(t *testing.T) {
	base := func() []*Row {
		return []*Row{{Partition: 1, Offset: 5, Time: 100, Exporter: "::1"}, {Partition: 1, Offset: 6, Time: 100, Exporter: "::1"}, {Partition: 1, Offset: 7, Time: 101, Exporter: "::2"}}
	}
	want := rowSetOf(base())
	if want.N != 3 || len(want.Hash) != 16 {
		t.Fatalf("%+v", want)
	}
	rev := base()
	slices.Reverse(rev)
	rev[0].Body = []byte("{}")
	if got := rowSetOf(rev); got != want || rev[0].Offset != 7 {
		t.Errorf("reversed: %+v, want %+v, and the caller's order kept", got, want)
	}
	for name, change := range map[string]func(r *Row){
		"partition": func(r *Row) { r.Partition++ }, "offset": func(r *Row) { r.Offset += 10 },
		"time": func(r *Row) { r.Time++ }, "exporter": func(r *Row) { r.Exporter = "::3" },
	} {
		rs := base()
		change(rs[1])
		if rowSetOf(rs) == want {
			t.Errorf("another %s gives the same hash", name)
		}
	}
	if rowSetOf(base()[:2]) == want {
		t.Error("fewer rows give the same hash")
	}
}

// qidLog records the query ids of the INSERTs; the first one fails without an effect.
type qidLog struct {
	*fakeCH
	topo Topology
	ids  []string
}

func (q *qidLog) Check(context.Context) (Topology, error) { return q.topo, nil }
func (q *qidLog) Insert(ctx context.Context, r InsertRequest) error {
	q.ids = append(q.ids, r.QueryID)
	if len(q.ids) == 1 {
		return errConn
	}
	return q.fakeCH.Insert(ctx, r)
}

// What the sink sends: an identical retry has the same rows, layout and process, and the next number.
func TestInsertCarriesLayoutAndRows(t *testing.T) {
	clock := newVClock()
	be := &qidLog{fakeCH: newFake(clock, 1, 1, faultCfg{rollups: 1})}
	be.topo, _ = be.fakeCH.Check(context.Background())
	be.topo.Weights = []int{4}
	s := New(Config{Topic: "flows-raw", Now: clock.Now, Sleep: clock.Sleep, ReportInterval: -1}, be)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := writeSpans(s, 1, span{0, 9}); err != nil {
		t.Fatal(err)
	}
	if len(be.ids) != 2 {
		t.Fatalf("%d INSERTs, want the failed one and its retry", len(be.ids))
	}
	a, ok1 := ParseQueryID(be.ids[0])
	b, ok2 := ParseQueryID(be.ids[1])
	if !ok1 || !ok2 || a.Rows != b.Rows || a.Rows.N != 10 || a.Process != b.Process || b.Seq != a.Seq+1 || !slices.Equal(b.Weights, []int{4}) {
		t.Errorf("ids %v", be.ids)
	}
}
