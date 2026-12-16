package sink

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Expired rows (rule R7). The parts of a day go from raw one by one as its DELETE TTL passes. The units of such
// a cell then have holes that nothing will ever fill, and a claim in it would hold for ever. So a row that
// old, which raw would delete anyway, is not sent: it is returned as a failure (to the DLQ) and counted.

const (
	// expiredMargin: a day's parts go from the start of the day plus the TTL on, so a row received at the end
	// of that day has the TTL minus one day left when the first part goes; the second day is for the claims
	// under way and for clocks.
	expiredMargin = 48 * time.Hour
	// expiredFloor: rows younger than this are always accepted: flows-raw keeps 48 h (and the segment being
	// written), and a replay of what Kafka still has must never end in the DLQ for its age.
	expiredFloor = 60 * time.Hour
	// minRawTTL: with a shorter one, rows that Kafka still holds can belong to a day whose parts are going.
	minRawTTL = expiredFloor + expiredMargin
)

// rowAgeLimit returns the age from which rows are refused for a raw DELETE TTL (0: none, nothing is refused).
func rowAgeLimit(ttl time.Duration) time.Duration {
	if ttl <= 0 {
		return 0
	}
	return max(ttl-expiredMargin, expiredFloor)
}

// expired returns the error of a row that is too old to be stored, or nil.
func (s *Sink) expired(r *Row) error {
	ttl := s.topology().RawTTL
	limit := rowAgeLimit(ttl)
	if limit == 0 || s.cfg.Mode != "claims" || !r.HasProvenance() {
		return nil
	}
	at := time.Unix(r.Time, 0)
	if s.cfg.Now().Sub(at) <= limit {
		return nil
	}
	return fmt.Errorf("expired: time_received %s is more than %s ago, and raw deletes rows after %s: not sent to ClickHouse",
		at.UTC().Format(time.RFC3339), limit, ttl)
}

// futureWarnEvery: at most one WARN about rows from the future per partition in this time.
const futureWarnEvery = 5 * time.Minute

// noteFuture counts a row whose time_received is further ahead than the INSERT history reaches back before a day
// (historyDayMargin), and warns: if its day's units are deleted from raw without a raise, the history may miss
// that they were used. The row is stored like any other. This process's clock is the reference: against 24 h the
// difference between it and the servers' clocks does not matter.
func (s *Sink) noteFuture(r *Row) {
	if s.cfg.Mode != "claims" || !r.HasProvenance() {
		return // it takes no unit
	}
	now := s.cfg.Now()
	at := time.Unix(r.Time, 0)
	ahead := at.Sub(now)
	if ahead <= historyDayMargin {
		return
	}
	s.cfg.Metrics.FutureRows(1)
	// the blocks of a partition are written one group at a time, so this read and store do not race with themselves
	if last, ok := s.futureWarned.Load(r.Partition); ok && now.Sub(last.(time.Time)) < futureWarnEvery {
		return
	}
	s.futureWarned.Store(r.Partition, now)
	s.cfg.Log.Warn("sink: a row's time_received is more than 24 h ahead: check the collector's clock. The row is stored",
		"partition", r.Partition, "offset", r.Offset, "time_received", at.UTC().Format(time.RFC3339), "ahead", ahead.Round(time.Second))
}

// engineTTL is parseDeleteTTL for system.tables' engine_full, which the refresh reads (it has no column TTLs).
func engineTTL(engineFull string) (time.Duration, bool) {
	if engineFull == "" {
		return 0, false
	}
	return parseDeleteTTL(" ENGINE = " + engineFull)
}

// startExpired logs and publishes the limit, at start-up and when a refresh finds another TTL.
func (s *Sink) startExpired(topo Topology) {
	if s.cfg.Mode != "claims" {
		return
	}
	limit := rowAgeLimit(topo.RawTTL)
	if em, ok := s.cfg.Metrics.(ExpiredMetrics); ok {
		em.RowAgeLimit(topo.RawTTL.Seconds(), limit.Seconds())
	}
	switch {
	case limit == 0:
		s.cfg.Log.Info("sink: raw has no DELETE TTL on time_received: rows are accepted whatever their age")
	case topo.RawTTL < minRawTTL:
		s.cfg.Log.Warn("sink: INGEST CAN STALL: raw's DELETE TTL is too short. Once the parts of a day start to expire, its units have holes, and a partition that still has rows of that day to store (a replay, a consumer that lags) holds until the generation is raised (reason unit_missing). Set the DELETE TTL of raw to min_raw_ttl or more",
			"min_raw_ttl", minRawTTL, "raw_ttl", topo.RawTTL, "row_age_limit", limit)
	default:
		s.cfg.Log.Info("sink: rows older than row_age_limit go to the DLQ", "raw_ttl", topo.RawTTL, "row_age_limit", limit)
	}
}

// ttlDeleteRE: one rule of a TTL clause that deletes whole rows by time_received, as ClickHouse prints it
// (toIntervalDay(15)) or as it is written (INTERVAL 15 DAY DELETE). Rules that move, recompress or aggregate
// parts, or delete only some rows (WHERE), do not match.
var ttlDeleteRE = regexp.MustCompile(`(?i)^(?:toDateTime\(time_received\)|time_received) \+ (?:toInterval([a-z]+)\((\d+)\)|INTERVAL (\d+) ([a-z]+?)S?)(?: DELETE)?$`)

// The shortest length of each unit: a limit that comes out too short only refuses rows sooner.
var ttlUnits = map[string]time.Duration{"second": time.Second, "minute": time.Minute, "hour": time.Hour, "day": 24 * time.Hour,
	"week": 7 * 24 * time.Hour, "month": 28 * 24 * time.Hour, "quarter": 90 * 24 * time.Hour, "year": 365 * 24 * time.Hour}

// parseDeleteTTL reads the age at which a table deletes its rows from its create_table_query (0: no such
// rule). ok is false when the table has a TTL clause none of whose rules is known not to delete rows.
func parseDeleteTTL(ddl string) (ttl time.Duration, ok bool) {
	ddl = strings.Join(strings.Fields(ddl), " ")
	if i := strings.Index(ddl, " ENGINE = "); i >= 0 {
		ddl = ddl[i:] // columns may have TTLs of their own
	}
	i := strings.Index(ddl, " TTL ")
	if i < 0 {
		return 0, true
	}
	clause := ddl[i+len(" TTL "):]
	if j := strings.Index(clause, " SETTINGS "); j >= 0 {
		clause = clause[:j]
	}
	ok = true
	for _, rule := range splitTopLevel(clause) {
		m := ttlDeleteRE.FindStringSubmatch(rule)
		if m == nil {
			if up := strings.ToUpper(rule); !strings.Contains(up, " TO VOLUME ") && !strings.Contains(up, " TO DISK ") && !strings.Contains(up, " RECOMPRESS ") {
				ok = false
			}
			continue
		}
		n, err := strconv.ParseInt(m[2]+m[3], 10, 32)
		unit, known := ttlUnits[strings.ToLower(m[1]+m[4])]
		if err != nil || !known {
			ok = false
			continue
		}
		if d := time.Duration(n) * unit; ttl == 0 || d < ttl {
			ttl = d
		}
	}
	return ttl, ok
}

// splitTopLevel splits at the commas outside parentheses.
func splitTopLevel(s string) []string {
	var out []string
	depth, from := 0, 0
	for i, c := range s {
		switch c {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				out = append(out, strings.TrimSpace(s[from:i]))
				from = i + 1
			}
		}
	}
	return append(out, strings.TrimSpace(s[from:]))
}
