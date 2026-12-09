package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/metajar/sanzu/enrichers/sdk"
)

func squash(s string) string { return strings.Join(strings.Fields(s), " ") }

// The Go copy of the core rollup SELECT and key must be the one in 0100-0102.
func TestRollupCoreMatchesMigrations(t *testing.T) {
	for _, rt := range rollupTables {
		data, err := os.ReadFile(filepath.Join("..", "..", "..", "clickhouse", "migrations", map[string]string{"1m": "0100_flows_1m.sql", "5m": "0101_flows_5m.sql", "1h": "0102_flows_1h.sql"}[rt.suffix]))
		if err != nil {
			t.Fatal(err)
		}
		sql := string(data)
		i := strings.Index(sql, "AS SELECT")
		if i < 0 {
			t.Fatal("no MV in migration for", rt.suffix)
		}
		want := strings.TrimSuffix(strings.TrimSpace(sql[i+len("AS "):]), ";")
		if got := rollupSelect(rt, nil); squash(got) != squash(want) {
			t.Errorf("%s MV SELECT differs from 0100-0102:\n got: %s\nwant: %s", rt.suffix, squash(got), squash(want))
		}
		m := regexp.MustCompile(`(?s)ORDER BY \((.*?)\)\nTTL`).FindStringSubmatch(sql)
		if m == nil || squash(m[1]) != squash(rollupCoreOrderBy) {
			t.Errorf("%s ORDER BY differs from 0100-0102: %v", rt.suffix, m)
		}
	}
}

func rollupInfos(cols ...sdk.Column) []sdk.Info {
	return []sdk.Info{{Name: "x", Columns: cols}}
}

func TestRollupMigration(t *testing.T) {
	cols := []sdk.Column{
		{Name: "a_site", CHType: "LowCardinality(String)", Rollup: true},
		{Name: "a_desc", CHType: "String"},
		{Name: "a_n", CHType: "UInt64", Rollup: true},
	}
	// Nothing flagged: no migration.
	if sql, err := rollupMigration(310, rollupInfos(cols[1]), nil); sql != nil || err != nil {
		t.Fatalf("unflagged: %s %v", sql, err)
	}
	sql, err := rollupMigration(310, rollupInfos(cols...), nil)
	if err != nil {
		t.Fatal(err)
	}
	s := string(sql)
	for _, rt := range rollupTables {
		for _, want := range []string{
			"ALTER TABLE sanzu.flows_" + rt.suffix + "_local ON CLUSTER '{cluster}'",
			"ALTER TABLE sanzu.flows_" + rt.suffix + " ON CLUSTER '{cluster}'",
			"ALTER TABLE sanzu.flows_" + rt.suffix + "_mv ON CLUSTER '{cluster}'\nMODIFY QUERY\nSELECT",
		} {
			if !strings.Contains(s, want) {
				t.Errorf("missing %q in\n%s", want, s)
			}
		}
	}
	for _, want := range []string{
		"ADD COLUMN IF NOT EXISTS a_site LowCardinality(String),\n    ADD COLUMN IF NOT EXISTS a_n UInt64,\n    MODIFY ORDER BY (time_received,",
		"ip_tos, forwarding_status, a_site, a_n);",
		"forwarding_status,\n    a_site, a_n,\n    sum(bytes)",
		"GROUP BY\n    time_received, sampling_rate",
	} {
		if !strings.Contains(squashKeep(s), squashKeep(want)) {
			t.Errorf("missing %q in\n%s", want, s)
		}
	}
	if strings.Contains(s, "a_desc") {
		t.Error("an unflagged column is in the rollup migration")
	}
	if strings.Contains(s, "DROP") {
		t.Error("the migration drops something")
	}
	// Each MODIFY QUERY is followed, before anything else, by the rename away and back
	// in one statement (MV dedup tokens name the view as after a restart, U6).
	stmts := strings.Split(s, ";\n")
	modified := 0
	for i, st := range stmts {
		m := regexp.MustCompile(`ALTER TABLE sanzu\.(flows_\w+_mv) ON CLUSTER '\{cluster\}'\nMODIFY QUERY`).FindStringSubmatch(st)
		if m == nil {
			continue
		}
		modified++
		want := "RENAME TABLE sanzu." + m[1] + " TO sanzu." + m[1] + "_0310, sanzu." + m[1] + "_0310 TO sanzu." + m[1] + "\n    ON CLUSTER '{cluster}'"
		if i+1 >= len(stmts) || strings.TrimSpace(stmts[i+1]) != want {
			t.Errorf("MODIFY QUERY of %s not followed by %q", m[1], want)
		}
	}
	if modified != len(rollupTables) {
		t.Errorf("%d MODIFY QUERY statements, want %d", modified, len(rollupTables))
	}

	// A later flag appends to the key and the full SELECT keeps the earlier columns.
	have := []rollupColumn{{"a_site", "LowCardinality(String)"}, {"a_n", "UInt64"}}
	more := append(cols, sdk.Column{Name: "b_role", CHType: "LowCardinality(String)", Rollup: true})
	sql, err = rollupMigration(311, rollupInfos(more...), have)
	if err != nil {
		t.Fatal(err)
	}
	s = string(sql)
	if strings.Count(s, "ADD COLUMN IF NOT EXISTS a_site") != 0 || !strings.Contains(s, "ADD COLUMN IF NOT EXISTS b_role") {
		t.Errorf("only the new column is added:\n%s", s)
	}
	if !strings.Contains(squash(s), "forwarding_status, a_site, a_n, b_role);") || !strings.Contains(squash(s), "a_site, a_n, b_role, sum(bytes)") {
		t.Errorf("key and SELECT keep the earlier columns first:\n%s", s)
	}
	// Nothing new: no file. A changed type is refused.
	if sql, err := rollupMigration(311, rollupInfos(cols...), have); sql != nil || err != nil {
		t.Errorf("re-run: %s %v", sql, err)
	}
	if _, err := rollupMigration(311, rollupInfos(sdk.Column{Name: "a_n", CHType: "String", Rollup: true}), have); err == nil {
		t.Error("type change accepted")
	}
}

func squashKeep(s string) string { return squash(strings.ReplaceAll(s, "\n", " ")) }

// Exactly-once condition: the targets get their columns and key before any MV
// is changed, and no MV selects a column its target lacks.
func TestRollupMigrationOrdersTargetsBeforeMVs(t *testing.T) {
	core := map[string]bool{}
	for _, c := range strings.Split(rollupCoreSelect, ",") {
		core[strings.TrimSpace(c)] = true
	}
	cols := []sdk.Column{{Name: "a_site", CHType: "LowCardinality(String)", Rollup: true}, {Name: "a_n", CHType: "UInt64", Rollup: true}}
	sql, err := rollupMigration(310, rollupInfos(cols...), []rollupColumn{{"old_k", "LowCardinality(String)"}})
	if err != nil {
		t.Fatal(err)
	}
	body := string(sql)
	chk, mv := strings.Index(body, "throwIf("), strings.Index(body, "_mv ON CLUSTER")
	if !strings.Contains(body, "SET alter_sync = 2;") || chk < 0 || mv < 0 || chk > mv {
		t.Errorf("want alter_sync = 2 and the replica check before the first MV change:\n%s", body)
	}
	if !strings.Contains(body, "* 3 * 2,") || !strings.Contains(body, "name IN ('a_site', 'a_n') AND is_in_sorting_key") {
		t.Errorf("replica check does not name the new columns:\n%s", body)
	}
	if !strings.Contains(body, "may carry the empty value") {
		t.Error("the empty-value sentence is missing")
	}
	stmts := strings.Split(body, ";\n")
	have := map[string]map[string]bool{} // table -> added columns so far
	addRe := regexp.MustCompile(`ADD COLUMN IF NOT EXISTS (\w+)`)
	seenMV := false
	for _, st := range stmts {
		m := regexp.MustCompile(`ALTER TABLE sanzu\.(flows_\w+)`).FindStringSubmatch(st)
		if m == nil {
			continue
		}
		table := m[1]
		if strings.HasSuffix(table, "_mv") {
			seenMV = true
			target := strings.TrimSuffix(table, "_mv") + "_local"
			sel := st[strings.Index(st, "SELECT"):strings.Index(st, "FROM sanzu.flows_local")]
			for _, c := range []string{"old_k", "a_site", "a_n"} {
				if strings.Contains(sel, c) && !have[target][c] && c != "old_k" {
					t.Errorf("%s selects %s before %s has it", table, c, target)
				}
			}
			continue
		}
		if seenMV {
			t.Errorf("a target (%s) is altered after an MV was modified", table)
		}
		have[table] = map[string]bool{}
		for _, a := range addRe.FindAllStringSubmatch(st, -1) {
			have[table][a[1]] = true
		}
		if strings.HasSuffix(table, "_local") && !strings.Contains(st, "MODIFY ORDER BY") {
			t.Errorf("%s has no MODIFY ORDER BY", table)
		}
	}
	if !seenMV {
		t.Fatal("no MV statement")
	}
}
