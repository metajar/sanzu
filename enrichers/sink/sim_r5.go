package sink

import (
	"fmt"
	"time"
)

// R5 as evidence: what a process got OK for. It keeps, like the sink, per partition, day and shard the units of one
// generation, for as long as the process lives (a partition that goes and comes back keeps them).

type okCell struct {
	proc      int
	partition int32
	day       int
	shard     int
}

type okUnits struct {
	gen   uint32
	units map[uint32]okUnit
}

type okUnit struct {
	at   time.Time // when the first OK reached the process
	rows string    // what was sent: an identical re-send is not a choice of the number
}

func rowsKey(rows []*Row) string {
	var b []byte
	for _, r := range rows {
		b = fmt.Appendf(b, "%d:%d,", r.Partition, r.Offset)
	}
	return string(b)
}

// gotOK: the answer OK of this INSERT reached proc. Caller holds f.mu.
func (f *fakeCH) gotOK(proc int, req InsertRequest) {
	if req.Unit == 0 {
		return
	}
	c := okCell{proc, req.Partition, req.Day, req.Shard}
	if f.okSeen == nil {
		f.okSeen = map[okCell]*okUnits{}
	}
	u := f.okSeen[c]
	if u != nil && req.Gen < u.gen {
		return // a late OK of an older generation says nothing about the newer one
	}
	if u == nil || u.gen != req.Gen {
		u = &okUnits{gen: req.Gen, units: map[uint32]okUnit{}}
		f.okSeen[c] = u
	}
	if _, ok := u.units[req.Unit]; !ok {
		u.units[req.Unit] = okUnit{f.clock.Now(), rowsKey(req.Rows)}
	}
}

// ownAbove: the highest unit at or above req's that proc had got OK for, in req's cell and generation, at the time of the
// claim's lookup (0: none). The same unit with the same rows is a re-send, not a choice. Caller holds f.mu.
func (f *fakeCH) ownAbove(proc int, req InsertRequest, lookup time.Time) (high uint32) {
	u := f.okSeen[okCell{proc, req.Partition, req.Day, req.Shard}]
	if u == nil || u.gen != req.Gen || req.Unit == 0 {
		return 0
	}
	for n, o := range u.units {
		if n >= req.Unit && !o.at.After(lookup) && !(n == req.Unit && o.rows == rowsKey(req.Rows)) {
			high = max(high, n)
		}
	}
	return high
}
