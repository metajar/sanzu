package sink

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// A log that does not reach back (B4). ClickHouse renames system.query_log to query_log_0 when its definition
// changes (another TTL, some upgrades) and starts an empty one, and its TTL can be shorter than the history needs.
// The units of INSERTs that are no longer logged are unknown to rule R4, so if their rows are deleted without a
// raise of the generation their indices can be used again.
//
// What tells such a log from a fresh install, where nothing older exists: a cell's indices are used from 0 on
// without a gap. If the lowest one in any server's log is above 0, the INSERTs below it were sent and are not
// logged. Times cannot tell: rows can be much older, or newer, than the INSERT that stored them. Not seen: a cell
// none of whose INSERTs is logged; it shows once the sink has sent the next one.

// shortEvery: how often the starts of the logs are read, and the WARN is repeated, while a cell looks short.
const shortEvery = time.Hour

// LogStartBackend is optional on FinishedBackend: where each server's INSERT log starts.
type LogStartBackend interface {
	// LogStarts: per server that answered, the time of the oldest row of its system.query_log (zero: it is empty).
	LogStarts(ctx context.Context, servers []string) (map[string]time.Time, error)
}

var _ LogStartBackend = (*HTTPBackend)(nil)

// historyShort warns when the cell's first INSERTs are in no log and a server's log starts after need, the start of
// the history that the claim needs. The claim goes on either way. The caller holds h.busy.
func (s *Sink) historyShort(ctx context.Context, h *shardHistory, shard int, k historyKey, need time.Time) {
	lb, ok := s.be.(LogStartBackend)
	if !ok {
		return
	}
	// a silent server may have them: it has a WARN of its own, and what it missed is read when it answers
	if h.low[k] == 0 || len(h.missed) > 0 {
		delete(h.shortSince, k)
		return
	}
	now := s.cfg.Now()
	since, seen := h.shortSince[k]
	if !seen {
		h.shortSince[k] = now
		return
	}
	// Once more after the next read: the servers flush their logs every 7.5 s, not at the same moment.
	if h.to.Sub(since) < historyTTL || !h.shortAt.IsZero() && now.Sub(h.shortAt) < shortEvery {
		return
	}
	h.shortAt = now
	servers := slices.Concat(s.topology().Replicas...)
	starts, err := lb.LogStarts(ctx, servers)
	if err != nil {
		if ctx.Err() == nil {
			s.cfg.Log.Warn("sink: the start of the INSERT log (system.query_log) could not be read, to tell whether it is too short", "shard", shard, "err", err)
		}
		return
	}
	var short []string
	for _, r := range slices.Sorted(maps.Keys(starts)) {
		switch at := starts[r]; {
		case at.IsZero():
			short = append(short, r+" (empty)")
		case at.After(need):
			short = append(short, fmt.Sprintf("%s (oldest row %s)", r, at.UTC().Format(time.RFC3339)))
		}
	}
	if len(short) == 0 {
		return
	}
	s.historyRead("units_short")
	s.cfg.Log.Warn("sink: the INSERT log (system.query_log) does not reach back as far as needed, and INSERTs of this cell are in no server's log. "+
		"Units that only they used are not noticed if they are missing from raw: raise the generation after every delete. "+
		"Was system.query_log renamed to query_log_0 (a new TTL, an upgrade), or is its TTL below 4 days?",
		"servers", strings.Join(short, ", "), "needed_from", need.UTC().Format(time.RFC3339),
		"shard", shard, "partition", k.p, "day", k.day, "first_logged", h.low[k])
}

// LogStarts reads the first row of each server's query_log in the order of its key, and a marker row per server, so
// that an empty log is not taken for a server that does not answer.
func (b *HTTPBackend) LogStarts(ctx context.Context, servers []string) (map[string]time.Time, error) {
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return nil, err
	}
	rows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT h, o FROM clusterAllReplicas(%s, view(`+
		`SELECT hostName() AS h, toInt64(toUnixTimestamp(event_time)) AS o FROM (SELECT event_time FROM system.query_log ORDER BY event_date, event_time LIMIT 1) `+
		`UNION ALL SELECT hostName() AS h, toInt64(0) AS o))`, sqlStr(cluster)), b.lookupParams(""), b.cfg.LookupTimeout+2*time.Second)
	if err != nil {
		return nil, err
	}
	at := map[string]int64{}
	for _, r := range rows {
		h := jstr(r, "h")
		at[h] = max(at[h], jint(r, "o"))
	}
	out := map[string]time.Time{}
	names, omitted, err := b.hostNames(ctx, servers)
	if err != nil {
		return nil, err
	}
	for _, host := range servers { // names: of those that are not omitted, in the same order
		if omitted[host] {
			continue
		}
		name := names[0]
		names = names[1:]
		if o, ok := at[name]; ok {
			out[host] = time.Time{}
			if o > 0 {
				out[host] = time.Unix(o, 0)
			}
		}
	}
	return out, nil
}
