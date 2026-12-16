package sink

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// QueryID is what the query id of an INSERT attempt says: system.part_log and system.query_log keep it, so the logs
// tell which process sent an INSERT, for which shard layout and with which rows. This file alone writes and reads it:
//
//	sanzu-sink-<process>-<seq>-l<weight>.<weight>...-r<rows>x<hash>
//
// An INSERT that a Distributed table forwards runs under another id on the receiving server: there the sink's id is
// query_log's initial_query_id.
type QueryID struct {
	Process string // random per process (hex)
	Seq     uint64 // the attempt's number in it
	Weights []int  // the weight of every shard, by shard number: the layout that the sender cut its claims by
	Rows    RowSet
}

// RowSet identifies the rows of an INSERT: how many, and a hash over the sorted (partition, offset, time_received,
// exporter). Not the rest of a row: two processes may have enriched the same record differently.
type RowSet struct {
	N    int
	Hash string // 16 hex digits
}

func (q QueryID) String() string {
	w := make([]string, len(q.Weights))
	for i, n := range q.Weights {
		w[i] = strconv.Itoa(n)
	}
	return fmt.Sprintf("sanzu-sink-%s-%d-l%s-r%dx%s", q.Process, q.Seq, strings.Join(w, "."), q.Rows.N, q.Rows.Hash)
}

var queryIDRE = regexp.MustCompile(`^sanzu-sink-([0-9a-f]+)-(\d+)-l(\d+(?:\.\d+)*)-r(\d+)x([0-9a-f]{16})$`)

// ParseQueryID reads a query id. ok is false for any other id, also one of a sink before 0.2.0 (it says neither
// layout nor rows).
func ParseQueryID(id string) (q QueryID, ok bool) {
	m := queryIDRE.FindStringSubmatch(id)
	if m == nil {
		return QueryID{}, false
	}
	seq, e1 := strconv.ParseUint(m[2], 10, 64)
	n, e2 := strconv.Atoi(m[4])
	if e1 != nil || e2 != nil {
		return QueryID{}, false
	}
	q = QueryID{Process: m[1], Seq: seq, Rows: RowSet{N: n, Hash: m[5]}}
	for _, f := range strings.Split(m[3], ".") {
		w, err := strconv.Atoi(f)
		if err != nil {
			return QueryID{}, false
		}
		q.Weights = append(q.Weights, w)
	}
	return q, true
}

// LayoutWeights: the topology's weights as a QueryID carries them, one per shard (nil weights are all 1).
func LayoutWeights(t Topology) []int {
	if len(t.Weights) > 0 {
		return t.Weights
	}
	return UniformWeights(max(t.Shards, 1))
}

// rowSetOf: the order of the rows does not matter.
func rowSetOf(rows []*Row) RowSet {
	rs := slices.Clone(rows)
	slices.SortFunc(rs, func(a, b *Row) int {
		return cmp.Or(cmp.Compare(a.Partition, b.Partition), cmp.Compare(a.Offset, b.Offset), cmp.Compare(a.Time, b.Time), cmp.Compare(a.Exporter, b.Exporter))
	})
	h := sha256.New()
	var buf []byte
	for _, r := range rs {
		buf = binary.BigEndian.AppendUint32(buf[:0], uint32(r.Partition))
		buf = binary.BigEndian.AppendUint64(buf, uint64(r.Offset))
		buf = binary.BigEndian.AppendUint64(buf, uint64(r.Time))
		h.Write(buf)
		io.WriteString(h, r.Exporter)
		h.Write([]byte{0})
	}
	return RowSet{N: len(rows), Hash: hex.EncodeToString(h.Sum(nil)[:8])}
}
