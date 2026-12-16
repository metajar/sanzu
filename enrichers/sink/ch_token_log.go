package sink

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// TokenLogs reads system.query_log (which INSERTs carried a token, and under which id a server ran a forwarded one) and
// system.part_log (which of them created a part, per table: error = 0; 389: dropped as a duplicate, so the part exists). since bounds how far
// back. A forwarded INSERT runs under a generated id whose initial_query_id is the sink's; that holds because Insert sends
// async_insert = 0 (an INSERT from the server's own queue names no sender). Only columns that sanzu-users.xml grants. Each query returns a row per server, so a silent one is known; Answered are those that answered every query.
func (b *HTTPBackend) TokenLogs(ctx context.Context, tokens []string, since time.Duration) (TokenLogs, error) {
	out := TokenLogs{Tokens: map[string]TokenLog{}}
	out.Tables, out.Optional = b.judgedTables(ctx)
	all := slices.Concat(out.Tables, out.Optional)
	if len(tokens) == 0 || len(all) == 0 {
		return out, nil
	}
	cluster, err := b.clusterName(ctx)
	if err != nil {
		return out, err
	}
	list := func(l []string) string {
		q := make([]string, len(l))
		for i, x := range l {
			q[i] = sqlStr(x)
		}
		sort.Strings(q)
		return strings.Join(q, ",")
	}
	when := fmt.Sprintf("event_date >= toDate(now() - %[1]d) AND event_time >= now() - %[1]d", int(since/time.Second))
	answered := map[string]int{}
	reads := 0
	up, old := map[string]int{}, map[string]bool{} // the last read
	// read runs sel (columns a, b, c) on every server and adds the marker row
	read := func(sel string, row func(a, b, c string)) error {
		rows, _, err := b.selectJSON(ctx, fmt.Sprintf(`SELECT h, a, b, c FROM clusterAllReplicas(%s, view(`+
			`SELECT hostName() AS h, '' AS a, '' AS b, '' AS c UNION ALL SELECT DISTINCT hostName() AS h, %s))`, sqlStr(cluster), sel),
			b.lookupParams(""), b.cfg.LookupTimeout+2*time.Second)
		if err != nil {
			return err
		}
		reads++
		got := map[string]bool{}
		for _, r := range rows {
			rep, err := b.replica(ctx, jstr(r, "h"))
			if err != nil {
				return err
			}
			got[rep.host] = true
			switch a, b := jstr(r, "a"), jstr(r, "b"); {
			case a == "":
			case row != nil:
				row(a, b, jstr(r, "c"))
			case a == "up":
				up[rep.host], _ = strconv.Atoi(b)
			default:
				old[rep.host+" "+b] = true
			}
		}
		for h := range got {
			answered[h]++
		}
		return nil
	}
	tokOf, idOf := map[string]string{}, map[string]string{} // by the id a server ran it under: the token, the sink's id
	note := func(q, initial, tok string) {
		if initial == "" {
			initial = q
		}
		tokOf[q], idOf[q] = tok, initial
		if t := out.Tokens[tok]; !slices.Contains(t.Inserts, initial) {
			t.Inserts = append(t.Inserts, initial)
			out.Tokens[tok] = t
		}
	}
	if err := read(fmt.Sprintf(`query_id AS a, initial_query_id AS b, Settings['insert_deduplication_token'] AS c FROM system.query_log `+
		`WHERE %s AND Settings['insert_deduplication_token'] IN (%s)`, when, list(tokens)), note); err != nil {
		return out, err
	}
	if len(tokOf) == 0 {
		return out, nil
	}
	ids := func() (l []string) {
		for q := range tokOf {
			l = append(l, q)
		}
		return l
	}
	// a server that got the INSERT forwarded may not log its token
	if err := read(fmt.Sprintf(`query_id AS a, initial_query_id AS b, '' AS c FROM system.query_log `+
		`WHERE %s AND query_id != initial_query_id AND initial_query_id IN (%s)`, when, list(ids())), func(q, initial, _ string) {
		note(q, initial, tokOf[initial])
	}); err != nil {
		return out, err
	}
	if err := read(fmt.Sprintf(`query_id AS a, table AS b, toString(error) AS c FROM system.part_log `+
		`WHERE %s AND database = %s AND table IN (%s) AND event_type = 'NewPart' AND error IN (0, 389) AND query_id IN (%s)`,
		when, sqlStr(b.cfg.Database), list(append([]string{b.cfg.LocalTable}, all...)), list(ids())), func(q, table, code string) {
		t, id := out.Tokens[tokOf[q]], idOf[q]
		if code != "0" {
			if table != b.cfg.LocalTable && !slices.Contains(t.Dropped, table) {
				t.Dropped = append(t.Dropped, table)
			}
		} else if table == b.cfg.LocalTable {
			if !slices.Contains(t.Raw, id) {
				t.Raw = append(t.Raw, id)
			}
		} else {
			if t.Rollups == nil {
				t.Rollups = map[string][]string{}
			}
			if !slices.Contains(t.Rollups[table], id) {
				t.Rollups[table] = append(t.Rollups[table], id)
			}
		}
		out.Tokens[tokOf[q]] = t
	}); err != nil {
		return out, err
	}
	// Whose logs have no gap: a restart may have lost rows that were not flushed, and a log that starts later than the
	// period (TTL, a new or truncated table) says nothing about its beginning.
	secs := int(since / time.Second)
	older := func(table string) string {
		return fmt.Sprintf(`SELECT hostName() AS h, 'older' AS a, '%[1]s' AS b, '' AS c FROM system.%[1]s `+
			`WHERE event_date >= toDate(now() - %[2]d) - 1 AND event_time < now() - %[2]d LIMIT 1`, table, secs)
	}
	if err := read(`'up' AS a, toString(uptime()) AS b, '' AS c UNION ALL `+older("query_log")+` UNION ALL `+older("part_log"), nil); err != nil {
		return out, err
	}
	for h, n := range answered {
		if n == reads {
			out.Answered = append(out.Answered, h)
			if up[h] > secs && old[h+" query_log"] && old[h+" part_log"] {
				out.Whole = append(out.Whole, h)
			}
		}
	}
	sort.Strings(out.Answered)
	sort.Strings(out.Whole)
	return out, nil
}
