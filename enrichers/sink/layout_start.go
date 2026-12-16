package sink

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"
)

// The start-up check of the shard layout: the newest INSERTs of the current generation must have been cut by the
// layout that the cluster has now. If not, rows that Kafka delivers again belong to other shards, or carry other
// tokens, than when they were stored, and an old process may still be running: Connect does not start. After a raise
// the generation has no INSERT yet, so it does.
//
// A wrong refusal stops ingestion and is worse than a missed one: what cannot be read refuses nothing.

const (
	// layoutBack: how far back the log is read for the newest INSERT. Kafka keeps 48 h.
	layoutBack = 96 * time.Hour
	// layoutBudget: the reads together take no longer, whatever the size of the log.
	layoutBudget = 10 * time.Second
)

// layoutSlices: the log is read back to so long ago, one slice after the other, until one has an INSERT. On a stack
// that just restarted that is the first; after a stop no more than about twice its length is read.
var layoutSlices = func() (out []time.Duration) {
	for d := 10 * time.Minute; d < layoutBack; d *= 2 {
		out = append(out, d)
	}
	return append(out, layoutBack)
}()

// LayoutQuery asks for the layouts of the INSERTs under unit tokens of Topic and Gen that finished in [Since, Until).
type LayoutQuery struct {
	Topic        string
	Gen          uint32
	Since, Until time.Time
}

// SentLayout: an INSERT at time At was cut by this layout. Weights is nil when only the number of shards is known
// (an INSERT of a sink before 0.2.0, whose query id does not name them).
type SentLayout struct {
	Gen     uint32
	Shards  int
	Weights []int
	At      time.Time
}

// LayoutBackend is optional on Backend.
type LayoutBackend interface {
	// LastLayouts: the newest INSERTs of the range, at most one per server, second and number of shards. Servers
	// that do not answer are left out.
	LastLayouts(ctx context.Context, q LayoutQuery) ([]SentLayout, error)
}

var _ LayoutBackend = (*HTTPBackend)(nil)

// same: the INSERT can have been cut by layout own.
func (l SentLayout) same(own []int) bool {
	if l.Weights == nil {
		return l.Shards == len(own)
	}
	return slices.Equal(layoutOf(Topology{Shards: len(l.Weights), Weights: l.Weights}), own)
}

func (l SentLayout) text() string {
	if l.Weights == nil {
		return fmt.Sprintf("%d shard(s)", l.Shards)
	}
	return layoutText(layoutOf(Topology{Shards: len(l.Weights), Weights: l.Weights}))
}

// sentByAnother returns the newest INSERT of the current generation if it was cut by another layout than own (nil:
// there is none). It counts only when it is newer than every INSERT by own by more than the servers' clocks differ,
// and when every replica answered: a silent one may show a raise that the others have not received yet. err: not known.
func (s *Sink) sentByAnother(ctx context.Context, topo Topology) (*SentLayout, error) {
	own := layoutOf(topo)
	lb, ok := s.be.(LayoutBackend)
	if !ok || s.cfg.Mode == "rows" {
		return nil, nil // rows mode: every row has a token of its own, which names no shard
	}
	ctx, cancel := context.WithTimeout(ctx, layoutBudget)
	defer cancel()
	res, err := s.be.Lookup(ctx, LookupQuery{Day: Day(s.cfg.Now().Unix(), s.loc.Load()), Offsets: []int64{0}})
	if err != nil {
		return nil, fmt.Errorf("reading the generation: %w", err)
	}
	if len(res.Answered) == 0 {
		return nil, errors.New("reading the generation: no replica answered")
	}
	gen, usable, _ := s.generation(res.Gens)
	now := s.cfg.Now()
	end := now.Add(-layoutBack)
	if f := usable.Add(-clockSkew); gen > 0 && f.After(end) {
		end = f // none of its INSERTs is older
	}
	var other, mine *SentLayout
	until := now.Add(clockSkew)
	for _, back := range layoutSlices {
		since := now.Add(-back)
		if since.Before(end) {
			since = end
		}
		if !since.Before(until) {
			break
		}
		got, err := lb.LastLayouts(ctx, LayoutQuery{Topic: s.cfg.Topic, Gen: gen, Since: since, Until: until})
		if err != nil {
			return nil, fmt.Errorf("reading the INSERT log (system.query_log): %w", err)
		}
		for i := range got {
			to := &other
			if got[i].same(own) {
				to = &mine
			}
			if *to == nil || got[i].At.After((*to).At) {
				*to = &got[i]
			}
		}
		// an INSERT by own that is little older may lie in the next slice
		if mine != nil || other != nil && other.At.Sub(since) > clockSkew {
			break
		}
		until = since
	}
	if other == nil || mine != nil && other.At.Sub(mine.At) <= clockSkew {
		return nil, nil
	}
	for _, reps := range topo.Replicas {
		for _, r := range reps {
			if !slices.Contains(res.Answered, r) {
				return nil, fmt.Errorf("the newest INSERT (%s) was sent for %s, but %s did not answer, which may show a newer generation", other.At.UTC().Format(time.RFC3339), other.text(), r)
			}
		}
	}
	return other, nil
}

// checkLayout is the check at start-up.
func (s *Sink) checkLayout(ctx context.Context, topo Topology) error {
	own := layoutOf(topo)
	l, err := s.sentByAnother(ctx, topo)
	if err != nil {
		s.historyRead("layout_unread")
		s.cfg.Log.Warn("sink: the shard layout of earlier INSERTs is not known, so it is not compared with the cluster's, and Connect starts. The comparison is not repeated while it runs. If the number of shards or their weights were changed, rows can be stored twice. "+layoutSteps, "now", layoutText(own), "err", err)
		return nil
	}
	if l == nil {
		return nil
	}
	return fmt.Errorf("sink: Connect does not start: the cluster has %s, the newest INSERT (%s) was sent for %s: rows could be stored twice. %s",
		layoutText(own), l.At.UTC().Format(time.RFC3339), l.text(), layoutSteps)
}

// LastLayouts reads system.query_log on every server. The sink's query id is the initial_query_id, also where a
// Distributed table forwarded the INSERT. The filter on it spares reading the Settings map of all other queries,
// which is nearly all of the cost.
func (b *HTTPBackend) LastLayouts(ctx context.Context, q LayoutQuery) ([]SentLayout, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return nil, err
	}
	rows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT q, s, t FROM clusterAllReplicas(%s, view(`+
		`SELECT q, extract(tok, 'of(\\d+)$') AS s, t FROM (`+
		`SELECT initial_query_id AS q, toUnixTimestamp(event_time) AS t, Settings['insert_deduplication_token'] AS tok FROM system.query_log `+
		`WHERE type = 'QueryFinish' AND event_date >= toDate(toDateTime(%d)) AND event_time >= toDateTime(%d) AND event_time < toDateTime(%d) `+
		`AND startsWith(initial_query_id, 'sanzu-sink-') AND startsWith(tok, %s) AND match(substring(tok, %d), %s)`+
		`) ORDER BY t DESC LIMIT 1 BY s, t LIMIT 5000))`,
		sqlStr(cluster), q.Since.Unix(), q.Since.Unix(), q.Until.Unix(), sqlStr(q.Topic+":"), len(q.Topic)+2,
		sqlStr(fmt.Sprintf(`^\d+:d\d{8}:g%d:u\d+:s\d+of\d+$`, q.Gen))), b.lookupParams(""), b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return nil, err
	}
	out := make([]SentLayout, 0, len(rows))
	for _, r := range rows {
		n, err := strconv.Atoi(jstr(r, "s"))
		if err != nil || n < 1 {
			return nil, fmt.Errorf("sink: reading the layouts of earlier INSERTs: unexpected number of shards %q", jstr(r, "s"))
		}
		l := SentLayout{Gen: q.Gen, Shards: n, At: time.Unix(jint(r, "t"), 0)}
		if id, ok := ParseQueryID(jstr(r, "q")); ok {
			l.Weights = id.Weights
		}
		out = append(out, l)
	}
	return out, nil
}
