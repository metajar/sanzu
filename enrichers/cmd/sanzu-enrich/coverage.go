package main

// coverage answers, before an enricher is turned on: of the keys recent flows
// actually carry, how many would it resolve?

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/metajar/sanzu/enrichers/sdk"
)

var (
	tableRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)
	sideRe  = regexp.MustCompile(`^(in|out)_if_(name|description|boundary)$`)
)

// keyQuery selects the distinct key tuples of one binding, with what the skip
// rules need: the matching ifindex and the core processors' flags.
func keyQuery(b sdk.Binding, table string, since time.Duration, limit int) string {
	var cols []string
	for _, col := range b.Key {
		cols = append(cols, col)
		if m := sideRe.FindStringSubmatch(col); m != nil {
			cols = append(cols, m[1]+"_if_index")
		}
	}
	slices.Sort(cols)
	cols = slices.Compact(cols)
	list := strings.Join(cols, ", ")
	return fmt.Sprintf("SELECT %s, arrayFilter(x -> x IN ('exporter','interface','geoip','prefix'), enrich_missing) AS core_flags, count() AS flows "+
		"FROM %s WHERE time_received > now() - INTERVAL %d SECOND GROUP BY %s, core_flags ORDER BY flows DESC LIMIT %d FORMAT JSONEachRow",
		list, table, int(since.Seconds()), list, limit)
}

func queryRows(ctx context.Context, base, query string, each func(sdk.Row) error) error {
	u, err := url.Parse(base)
	if err != nil || u.Host == "" {
		return errors.New("--clickhouse must be an http(s) URL")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), strings.NewReader(query))
	if err != nil {
		return err
	}
	if user := os.Getenv("CLICKHOUSE_USER"); user != "" {
		req.Header.Set("X-ClickHouse-User", user)
	}
	if pw := os.Getenv("CLICKHOUSE_PASSWORD"); pw != "" {
		req.Header.Set("X-ClickHouse-Key", pw)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 500))
		return fmt.Errorf("ClickHouse answered %s: %s", resp.Status, body)
	}
	lines := bufio.NewScanner(resp.Body)
	lines.Buffer(nil, 1<<20)
	for lines.Scan() {
		row, err := decodeRow(lines.Bytes())
		if err != nil {
			return fmt.Errorf("ClickHouse result: %w", err)
		}
		if err := each(row); err != nil {
			return err
		}
	}
	return lines.Err()
}

type tally struct {
	keys, flows uint64
}

type missed struct {
	key    string
	reason string
	flows  uint64
}

func (a *app) coverage(tool *sdk.Tool, args []string) error {
	fs := a.flags("coverage")
	ch := fs.String("clickhouse", os.Getenv("CLICKHOUSE_URL"), "")
	since := fs.Duration("since", time.Hour, "")
	maxKeys := fs.Int("max-keys", 1000, "")
	table := fs.String("table", "sanzu.flows", "")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *ch == "" || !tableRe.MatchString(*table) || *since < time.Second || *maxKeys < 1 {
		return errors.New("coverage needs --clickhouse URL, a table name, --since >= 1s and --max-keys >= 1")
	}
	ctx := context.Background()
	statuses := []string{sdk.StatusHit, sdk.StatusNotFound, sdk.StatusUnavailable, sdk.StatusSkipped}
	for i, b := range tool.Info().Bindings {
		counts := map[string]*tally{}
		for _, s := range statuses {
			counts[s] = &tally{}
		}
		var misses []missed
		var total tally
		err := queryRows(ctx, *ch, keyQuery(b, *table, *since, *maxKeys), func(row sdk.Row) error {
			var flows uint64
			if _, err := fmt.Sscan(fmt.Sprint(row["flows"]), &flows); err != nil {
				return fmt.Errorf("ClickHouse result without a flow count")
			}
			row["enrich_missing"] = row["core_flags"]
			callCtx, cancel := context.WithTimeout(ctx, tool.Settings().ListTimeout)
			defer cancel()
			v := tool.ResolveBinding(callCtx, i, row)
			for _, t := range []*tally{counts[v.Status], &total} {
				t.keys++
				t.flows += flows
			}
			if v.Status == sdk.StatusNotFound || v.Status == sdk.StatusUnavailable {
				var parts []string
				for _, col := range b.Key {
					parts = append(parts, fmt.Sprintf("%s=%v", col, row[col]))
				}
				slices.Sort(parts)
				why := strings.TrimSpace(v.Status + " " + v.Reason + " " + v.Error)
				misses = append(misses, missed{strings.Join(parts, " "), why, flows})
			}
			return nil
		})
		if err != nil {
			return err
		}
		fmt.Fprintf(a.out, "binding %s: %d distinct keys, %d flows in the last %s\n", b.Prefix, total.keys, total.flows, *since)
		for _, s := range statuses {
			c := counts[s]
			fmt.Fprintf(a.out, "  %-12s %8d keys %12d flows (%.1f%%)\n", s, c.keys, c.flows, 100*float64(c.flows)/float64(max(1, total.flows)))
		}
		if total.keys == uint64(*maxKeys) {
			fmt.Fprintf(a.out, "  only the %d busiest keys were checked (--max-keys)\n", *maxKeys)
		}
		slices.SortStableFunc(misses, func(x, y missed) int { return int(y.flows) - int(x.flows) })
		for _, m := range misses[:min(10, len(misses))] {
			fmt.Fprintf(a.out, "  missed: %s (%d flows): %s\n", m.key, m.flows, m.reason)
		}
	}
	return nil
}
