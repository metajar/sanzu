package sdk

// The ClickHouse column check (design 5.8): an enricher whose columns are not in
// the table must not write them, or the values would be dropped silently.

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	schemaTimeout = 5 * time.Second
	schemaRecheck = time.Minute
)

func tableColumns(ctx context.Context, ch ClickHouse) (map[string]bool, error) {
	db, table := ch.Database, ch.Table
	if db == "" {
		db = "sanzu"
	}
	if table == "" {
		table = "flows"
	}
	u, err := url.Parse(ch.URL)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("bad ClickHouse URL")
	}
	q := u.Query()
	q.Set("param_db", db)
	q.Set("param_tbl", table)
	u.RawQuery = q.Encode()
	ctx, cancel := context.WithTimeout(ctx, schemaTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(),
		strings.NewReader("SELECT name FROM system.columns WHERE database = {db:String} AND table = {tbl:String} FORMAT TabSeparated"))
	if err != nil {
		return nil, err
	}
	if ch.User != "" {
		req.Header.Set("X-ClickHouse-User", ch.User)
	}
	if ch.Password != "" {
		req.Header.Set("X-ClickHouse-Key", ch.Password)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("ClickHouse answered %s: %.200s", resp.Status, body)
	}
	cols := map[string]bool{}
	for _, line := range strings.Split(string(body), "\n") {
		if line != "" {
			cols[line] = true
		}
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("table %s.%s has no visible columns", db, table)
	}
	return cols, nil
}

// schemaLoop checks until ClickHouse answers, and again every minute while any
// column is missing. checked is closed after the first attempt.
func (r *engineRuntime) schemaLoop(ctx context.Context, ch ClickHouse, log Logger, checked chan struct{}) {
	first := true
	defer func() {
		if first {
			close(checked)
		}
	}()
	backoff := time.Second
	for {
		cols, err := safeCall(func() (map[string]bool, error) { return tableColumns(ctx, ch) })
		wait := schemaRecheck
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Warnf("enrichers: cannot check the ClickHouse columns yet, enriching anyway: %v", err)
			wait, backoff = backoff, min(2*backoff, 30*time.Second)
		} else {
			missing := false
			for _, e := range r.order {
				in := e.base()
				var lost []string
				for _, c := range in.def.columns(in.bindings) {
					if !cols[c.Name] {
						lost = append(lost, c.Name)
					}
				}
				was := in.schemaMissing.Swap(len(lost) > 0)
				switch {
				case len(lost) > 0:
					missing = true
					in.log.Errorf("enricher %s is degraded: ClickHouse lacks column(s) %s. Apply its migration (clickhouse/migrations/03*_enrich_%s.sql).",
						in.name, strings.Join(lost, ", "), in.name)
				case was:
					in.log.Infof("enricher %s: its columns exist now", in.name)
				}
			}
			if !missing {
				return
			}
		}
		if first {
			first = false
			close(checked)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}
