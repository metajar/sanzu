package sdk

// The ClickHouse column check (design 5.8): an enricher whose columns are not in
// the tables must not write them. Both the Distributed table and its local table
// are checked: a column on `flows` but not on `flows_local` fails the insert
// (Code 16). system.columns of one node shows only that node's flows_local,
// which is enough to catch a migration that was not applied to the local table.

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

const (
	schemaTimeout = 5 * time.Second
	schemaRecheck = time.Minute
)

const columnsQuery = "SELECT table, name FROM system.columns WHERE database = {db:String} AND table IN ({tbl:String}, {local:String}) FORMAT TabSeparated"

type chTable struct {
	name string // database.table
	cols map[string]bool
}

// tableColumns reads the columns of the table rows are inserted into and of its
// local table. Tables it could read are returned even with an error.
func tableColumns(ctx context.Context, ch ClickHouse) ([]chTable, error) {
	db, table := ch.Database, ch.Table
	if db == "" {
		db = "sanzu"
	}
	if table == "" {
		table = "flows"
	}
	tables := []string{table}
	if !strings.HasSuffix(table, "_local") {
		tables = append(tables, table+"_local")
	}
	u, err := url.Parse(ch.URL)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("bad ClickHouse URL")
	}
	q := u.Query()
	q.Set("param_db", db)
	q.Set("param_tbl", tables[0])
	q.Set("param_local", tables[len(tables)-1])
	u.RawQuery = q.Encode()
	ctx, cancel := context.WithTimeout(ctx, schemaTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(),
		strings.NewReader(columnsQuery))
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
	cols := map[string]map[string]bool{}
	for _, line := range strings.Split(string(body), "\n") {
		if t, name, ok := strings.Cut(line, "\t"); ok {
			if cols[t] == nil {
				cols[t] = map[string]bool{}
			}
			cols[t][name] = true
		}
	}
	var found []chTable
	var unseen []string
	for _, t := range tables {
		if cols[t] == nil {
			unseen = append(unseen, db+"."+t)
		} else {
			found = append(found, chTable{db + "." + t, cols[t]})
		}
	}
	if unseen != nil {
		return found, fmt.Errorf("no visible columns in %s", strings.Join(unseen, ", "))
	}
	return found, nil
}

// schemaLoop checks until both tables could be read, and again every minute while
// any column is missing. checked is closed after the first attempt.
func (r *engineRuntime) schemaLoop(ctx context.Context, ch ClickHouse, log Logger, checked chan struct{}) {
	first := true
	defer func() {
		if first {
			close(checked)
		}
	}()
	backoff := time.Second
	for {
		tables, err := safeCall(func() ([]chTable, error) { return tableColumns(ctx, ch) })
		if ctx.Err() != nil {
			return
		}
		missing := false
		for _, e := range r.order {
			in := e.base()
			var lost, where []string
			for _, t := range tables {
				for _, c := range in.def.columns(in.bindings) {
					if !t.cols[c.Name] {
						if !slices.Contains(lost, c.Name) {
							lost = append(lost, c.Name)
						}
						if !slices.Contains(where, t.name) {
							where = append(where, t.name)
						}
					}
				}
			}
			switch {
			case len(lost) > 0:
				missing = true
				in.schemaMissing.Store(true)
				in.log.Errorf("enricher %s is degraded: ClickHouse lacks column(s) %s on %s. Apply its migration (clickhouse/migrations/03*_enrich_%s.sql).",
					in.name, strings.Join(lost, ", "), strings.Join(where, " and "), in.name)
			case err == nil && in.schemaMissing.Swap(false): // only a full check clears it
				in.log.Infof("enricher %s: its columns exist now", in.name)
			}
		}
		wait := schemaRecheck
		if err != nil {
			log.Warnf("enrichers: cannot check the ClickHouse columns yet, enriching anyway unless a column is known to be missing: %v", err)
			wait, backoff = backoff, min(2*backoff, 30*time.Second)
		} else if !missing {
			return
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
