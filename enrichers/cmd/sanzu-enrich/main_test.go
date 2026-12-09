package main

import (
	"bytes"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/metajar/sanzu/enrichers/sdk"
)

func write(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// throwaway copies the module (not any enricher) into a temporary repository.
func throwaway(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	src := filepath.Join("..", "..")
	for _, part := range []string{"go.mod", "go.sum", "sdk", "remote", "template", "cmd"} {
		err := filepath.WalkDir(filepath.Join(src, part), func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			rel, err := filepath.Rel(src, p)
			if err != nil {
				return err
			}
			write(t, filepath.Join(root, "enrichers", rel), read(t, p))
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	// The copy starts with no enrichers, whatever the real tree has.
	write(t, filepath.Join(root, "enrichers", "cmd", "sanzu-enrich", "imports.go"),
		string(importsFile([]string{module + "/remote"}, true)))
	write(t, filepath.Join(root, "clickhouse", "migrations", "0001_flows.sql"), "-- core\n")
	write(t, filepath.Join(root, "clickhouse", "migrations", "0102_flows_1h.sql"), "-- core\n")
	write(t, filepath.Join(root, helmValues), throwawayValues)
	return root
}

// throwawayValues has a block for an enricher the copy does not have: kept.
const throwawayValues = `image: {}
# ---- Enrichers
enrichers:
  # gone, but a person removes its block
  old_one:
    enabled: true
    settings: {}

# ---- next
dlqReplay:
  enabled: false
`

func goRun(t *testing.T, root string, args ...string) (string, error) {
	t.Helper()
	cmd := exec.Command("go", args...)
	cmd.Dir = filepath.Join(root, "enrichers")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestNewAndGenOnThrowawayCopy(t *testing.T) {
	if testing.Short() {
		t.Skip("compiles a copy of the module")
	}
	root := throwaway(t)
	var out, errs bytes.Buffer
	cli := func(args ...string) int {
		out.Reset()
		errs.Reset()
		return run(append([]string{"--root", root}, args...), &out, &errs)
	}
	if cli("new", "exporter_team", "--keys", "exporter_address:ip", "--outputs", "team") != 0 {
		t.Fatal(errs.String())
	}
	if cli("new", "all_types", "--keys", "src_addr:ip,in_if_name:string,dst_port:uint64",
		"--outputs", "a,b:highcard,c:uint64,d:int64,e:float64,f:bool,g:[]string") != 0 {
		t.Fatal(errs.String())
	}
	for _, bad := range [][]string{
		{"new", "exporter_team", "--keys", "a:ip", "--outputs", "b"},
		{"new", "sdk", "--keys", "a:ip", "--outputs", "b"},
		{"new", "geoip", "--keys", "a:ip", "--outputs", "b"},
		{"new", "x", "--keys", "a", "--outputs", "b"},
		{"new", "x", "--keys", "a:ip", "--outputs", "b:int"},
	} {
		if cli(bad...) == 0 {
			t.Errorf("%v accepted", bad)
		}
	}

	// A remote enricher is declared by its YAML alone.
	write(t, filepath.Join(root, "connect", "enrichers", "billing.yaml"),
		"billing:\n  type: remote\n  url: ${BILLING_URL:}\n  keys: {address: src_addr}\n  outputs: {customer: string}\n")

	// --check before gen: stale, and nothing written.
	if o, err := goRun(t, root, "run", "./cmd/sanzu-enrich", "gen", "--check"); err == nil || !strings.Contains(o, "imports.go") {
		t.Fatalf("check on a stale tree: %v\n%s", err, o)
	}
	o, err := goRun(t, root, "run", "./cmd/sanzu-enrich", "gen")
	if err != nil {
		t.Fatalf("gen: %v\n%s", err, o)
	}
	for _, rel := range []string{cliImports, connectImports, bentoImports} {
		got := read(t, filepath.Join(root, rel))
		for _, p := range []string{"all_types", "exporter_team", "remote"} {
			if !strings.Contains(got, `_ "`+module+"/"+p+`"`) {
				t.Errorf("%s lacks %s:\n%s", rel, p, got)
			}
		}
		if strings.Contains(got, "/template\"") || strings.Contains(got, "/sdk\"") {
			t.Errorf("%s imports a non-enricher:\n%s", rel, got)
		}
	}
	migrations := func(pattern string) []string {
		m, _ := filepath.Glob(filepath.Join(root, "clickhouse", "migrations", pattern))
		for i := range m {
			m[i] = filepath.Base(m[i])
		}
		return m
	}
	if got := strings.Join(migrations("03*"), " "); got != "0300_enrich_all_types.sql 0301_enrich_billing.sql 0302_enrich_exporter_team.sql" {
		t.Fatalf("migrations: %s", got)
	}
	want := "-- 0302: columns of the exporter_team enricher (written by `sanzu-enrich gen`). Additive only.\n" +
		"\nALTER TABLE sanzu.flows_local ON CLUSTER '{cluster}'\n    ADD COLUMN IF NOT EXISTS exporter_team_team LowCardinality(String);\n" +
		"\nALTER TABLE sanzu.flows ON CLUSTER '{cluster}'\n    ADD COLUMN IF NOT EXISTS exporter_team_team LowCardinality(String);\n"
	if got := read(t, filepath.Join(root, "clickhouse", "migrations", "0302_enrich_exporter_team.sql")); got != want {
		t.Errorf("migration:\n%s", got)
	}
	yamlPath := filepath.Join(root, "connect", "enrichers", "exporter_team.yaml")
	if y := read(t, yamlPath); !strings.Contains(y, "enabled: ${SANZU_ENRICH_EXPORTER_TEAM_ENABLED:false}") || !strings.Contains(y, "url: ${SANZU_ENRICH_EXPORTER_TEAM_URL:} # required") {
		t.Errorf("yaml:\n%s", y)
	}
	for rel, has := range map[string]string{
		"docs/schema-enrichers.md": "| `exporter_team` | `exporter_team_team` | `LowCardinality(String)` |",
		"deploy/enrichers.env":     "SANZU_ENRICH_EXPORTER_TEAM_TOKEN=",
		"enrichers/manifest.json":  `"column_count": 9`,
	} {
		if got := read(t, filepath.Join(root, rel)); !strings.Contains(got, has) {
			t.Errorf("%s lacks %q:\n%s", rel, has, got)
		}
	}

	// Helm: a disabled block per new enricher, after the existing ones; the rest kept.
	block := func(name, doc, config string) string {
		return "  # " + doc + " (added by `sanzu-enrich gen`)\n  " + name + ":\n    enabled: false\n    config: {}" + config +
			"\n    secretRef: {} # Secret per key: {name: s, key: k} of token\n    settings: {}\n"
	}
	wantValues := strings.Replace(throwawayValues, "    settings: {}\n", "    settings: {}\n"+
		block("all_types", "Attributes from a JSON API", "    # keys: url")+
		block("billing", "remote enricher billing", "")+
		block("exporter_team", "Attributes from a JSON API", "    # keys: url"), 1)
	if got := read(t, filepath.Join(root, helmValues)); got != wantValues {
		t.Errorf("values.yaml:\n%s\nwant:\n%s", got, wantValues)
	}
	// Compose passes every variable of deploy/enrichers.env but the snapshot directory.
	if got := read(t, filepath.Join(root, composeEnv)); !strings.Contains(got, "      SANZU_ENRICH_EXPORTER_TEAM_ENABLED:\n      SANZU_ENRICH_EXPORTER_TEAM_URL:\n      SANZU_ENRICH_EXPORTER_TEAM_TOKEN:\n") ||
		strings.Contains(got, "SNAPSHOT_DIR") {
		t.Errorf("%s:\n%s", composeEnv, got)
	}

	// The scaffolds compile and pass their own conformance tests.
	if o, err := goRun(t, root, "test", "-count=1", "./exporter_team", "./all_types"); err != nil {
		t.Fatalf("scaffold tests: %v\n%s", err, o)
	}
	if o, err := goRun(t, root, "vet", "./..."); err != nil {
		t.Fatalf("vet: %v\n%s", err, o)
	}

	check := func() (string, error) { return goRun(t, root, "run", "./cmd/sanzu-enrich", "gen", "--check") }
	if o, err := check(); err != nil {
		t.Fatalf("check after gen: %v\n%s", err, o)
	}

	// Edited YAML is kept.
	write(t, yamlPath, read(t, yamlPath)+"  ttl: 1h\n")
	if o, err := check(); err != nil {
		t.Fatalf("check with an edited YAML: %v\n%s", err, o)
	}

	// A stale derived file fails the check and is named.
	write(t, filepath.Join(root, "deploy", "enrichers.env"), "# old\n")
	if o, err := check(); err == nil || !strings.Contains(o, "deploy/enrichers.env") {
		t.Fatalf("stale env file: %v\n%s", err, o)
	}
	write(t, filepath.Join(root, composeEnv), "# old\n")
	write(t, filepath.Join(root, helmValues), throwawayValues)
	if o, err := check(); err == nil || !strings.Contains(o, composeEnv) || !strings.Contains(o, helmValues) {
		t.Fatalf("stale compose and values: %v\n%s", err, o)
	}
	if o, err := goRun(t, root, "run", "./cmd/sanzu-enrich", "gen"); err != nil {
		t.Fatalf("gen: %v\n%s", err, o)
	}

	// A new output gets a new migration; the applied ones are left alone.
	code := filepath.Join(root, "enrichers", "exporter_team", "exporter_team.go")
	before := read(t, filepath.Join(root, "clickhouse", "migrations", "0302_enrich_exporter_team.sql"))
	write(t, code, strings.Replace(read(t, code), "type Out struct {\n", "type Out struct {\n\tOwner string `sanzu:\"owner\"`\n", 1))
	if o, err := goRun(t, root, "run", "./cmd/sanzu-enrich", "gen"); err != nil {
		t.Fatalf("gen with a new column: %v\n%s", err, o)
	}
	added := read(t, filepath.Join(root, "clickhouse", "migrations", "0303_enrich_exporter_team.sql"))
	if !strings.Contains(added, "exporter_team_owner") || strings.Contains(added, "exporter_team_team") {
		t.Errorf("second migration:\n%s", added)
	}
	if read(t, filepath.Join(root, "clickhouse", "migrations", "0302_enrich_exporter_team.sql")) != before {
		t.Error("an existing migration was edited")
	}

	// A rollup output gets one more migration, after the column migrations; gen
	// again writes nothing, and the earlier files stay as they are.
	write(t, code, strings.Replace(read(t, code), "Owner string `sanzu:\"owner\"`", "Owner string `sanzu:\"owner,rollup\"`", 1))
	if o, err := goRun(t, root, "run", "./cmd/sanzu-enrich", "gen"); err != nil {
		t.Fatalf("gen with a rollup output: %v\n%s", err, o)
	}
	rollupSQL := read(t, filepath.Join(root, "clickhouse", "migrations", "0304_enrich_rollups.sql"))
	for _, want := range []string{
		"ALTER TABLE sanzu.flows_1h_local ON CLUSTER '{cluster}'\n    ADD COLUMN IF NOT EXISTS exporter_team_owner LowCardinality(String),\n    MODIFY ORDER BY (time_received,",
		"ALTER TABLE sanzu.flows_5m ON CLUSTER '{cluster}'\n    ADD COLUMN IF NOT EXISTS exporter_team_owner LowCardinality(String);",
		"ALTER TABLE sanzu.flows_1m_mv ON CLUSTER '{cluster}'\nMODIFY QUERY\nSELECT",
	} {
		if !strings.Contains(rollupSQL, want) {
			t.Errorf("rollup migration lacks %q:\n%s", want, rollupSQL)
		}
	}
	if strings.Contains(rollupSQL, "exporter_team_team") {
		t.Error("an unflagged output is a rollup key")
	}
	if o, err := goRun(t, root, "run", "./cmd/sanzu-enrich", "gen"); err != nil || strings.Contains(o, "wrote clickhouse") {
		t.Fatalf("a second gen writes migrations: %v\n%s", err, o)
	}
	if o, err := check(); err != nil {
		t.Fatalf("check after rollup gen: %v\n%s", err, o)
	}
	if !strings.Contains(read(t, filepath.Join(root, "docs", "schema-enrichers.md")), "| `exporter_team_owner` | `LowCardinality(String)` | yes |") ||
		!strings.Contains(read(t, filepath.Join(root, "enrichers", "manifest.json")), `"rollup": true`) {
		t.Error("docs or manifest do not mark the rollup column")
	}
	if read(t, filepath.Join(root, "clickhouse", "migrations", "0303_enrich_exporter_team.sql")) != added {
		t.Error("an existing migration was edited")
	}

	// Colliding numbers fail.
	write(t, filepath.Join(root, "clickhouse", "migrations", "0303_other.sql"), "-- x\n")
	if o, err := check(); err == nil || !strings.Contains(o, "collide") {
		t.Fatalf("collision: %v\n%s", err, o)
	}
	os.Remove(filepath.Join(root, "clickhouse", "migrations", "0303_other.sql"))

	// A type change cannot be generated.
	write(t, code, strings.Replace(read(t, code), "Owner string `sanzu:\"owner,rollup\"`", "Owner string `sanzu:\"owner,highcard\"`", 1))
	if o, err := check(); err == nil || !strings.Contains(o, "hand-written migration") {
		t.Fatalf("type change: %v\n%s", err, o)
	}
}

func service(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/list":
			io.WriteString(w, `{"key":{"device":"192.0.2.1","port":"Gi1"},"values":{"team":"core"}}`+"\n")
		case "/":
			body, _ := io.ReadAll(r.Body)
			q := string(body)
			if r.Header.Get("X-ClickHouse-User") != "reader" || !strings.Contains(q, "FROM sanzu.flows WHERE time_received > now() - INTERVAL 7200 SECOND") ||
				!strings.Contains(q, "exporter_address, in_if_index, in_if_name") {
				http.Error(w, "bad query: "+q, http.StatusBadRequest)
				return
			}
			io.WriteString(w, `{"exporter_address":"::ffff:192.0.2.1","in_if_index":1,"in_if_name":"GigabitEthernet1","core_flags":[],"flows":"90"}
{"exporter_address":"::ffff:192.0.2.1","in_if_index":2,"in_if_name":"Gi2","core_flags":[],"flows":"6"}
{"exporter_address":"::ffff:192.0.2.1","in_if_index":0,"in_if_name":"","core_flags":[],"flows":"3"}
{"exporter_address":"::ffff:192.0.2.1","in_if_index":9,"in_if_name":"","core_flags":[],"flows":"1"}
`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestInspectionCommands(t *testing.T) {
	srv := service(t)
	dir := t.TempDir()
	write(t, filepath.Join(dir, "rt.yaml"), "rt:\n  type: remote\n  url: "+srv.URL+"\n  list: true\n  keys:\n    device: exporter_address\n    port: {column: in_if_name, norm: ifname}\n  outputs: {team: string}\n")
	t.Setenv("CLICKHOUSE_USER", "reader")
	cli := func(want int, args ...string) (string, string) {
		t.Helper()
		var out, errs bytes.Buffer
		if got := run(append([]string{"--root", t.TempDir(), "--dir", dir}, args...), &out, &errs); got != want {
			t.Fatalf("%v: exit %d, want %d\n%s%s", args, got, want, out.String(), errs.String())
		}
		return out.String(), errs.String()
	}
	has := func(s string, parts ...string) {
		t.Helper()
		for _, p := range parts {
			if !strings.Contains(s, p) {
				t.Errorf("output lacks %q:\n%s", p, s)
			}
		}
	}

	o, _ := cli(0, "list-enrichers")
	has(o, "rt (type remote)", "device:ip, port:string", "rt_team")

	o, _ = cli(0, "rt", "lookup", "device=::ffff:192.0.2.1", "port=GigabitEthernet1")
	has(o, `"port": "gigabitethernet1"`, `"device": "192.0.2.1"`, `"status": "hit"`, `"team": "core"`)
	o, _ = cli(0, "rt", "lookup", "device=192.0.2.9", "port=Gi1")
	has(o, `"status": "not_found"`, `"flag": "rt"`)
	_, e := cli(1, "rt", "lookup", "device=192.0.2.9")
	has(e, `missing key field "port"`, "device, port")

	o, e = cli(0, "rt", "list", "--limit", "5")
	has(o, `{"key":{"device":"192.0.2.1","port":"gigabitethernet1"},"values":{"team":"core"}}`)
	has(e, "1 entries")

	row := filepath.Join(dir, "row.json")
	write(t, row, `{"exporter_address":"::ffff:192.0.2.1","in_if_name":"Gi2","enrich_missing":[]}`)
	o, _ = cli(0, "rt", "explain", "--row", row)
	has(o, "binding rt_", "port<-in_if_name=Gi2", "verdict not_found", "flags added to enrich_missing: [rt]")

	o, _ = cli(0, "rt", "coverage", "--clickhouse", srv.URL, "--since", "2h")
	has(o, "4 distinct keys, 100 flows", "hit                 1 keys           90 flows (90.0%)",
		"not_found           1 keys            6 flows", "unavailable         1 keys            1 flows",
		"skipped             1 keys            3 flows", "missed: exporter_address=::ffff:192.0.2.1 in_if_name=Gi2 (6 flows): not_found")

	cli(1, "rt", "frobnicate")
	cli(1, "nope", "list")
	cli(2)
	_, e = cli(1, "rt", "coverage", "--clickhouse", srv.URL, "--table", "x; DROP")
	has(e, "coverage needs")
}

func TestDegradedToolSaysWhy(t *testing.T) {
	dir := t.TempDir()
	write(t, filepath.Join(dir, "rt.yaml"), "rt:\n  type: remote\n  url: ${NOPE_URL:}\n  keys: {device: exporter_address}\n  outputs: {team: string}\n")
	var out, errs bytes.Buffer
	if run([]string{"--root", t.TempDir(), "--dir", dir, "rt", "list"}, &out, &errs) != 1 || !strings.Contains(errs.String(), "rt:unavailable") {
		t.Fatal(errs.String())
	}
	if problems, err := sdk.Check(dir, nil); err != nil || len(problems) != 0 {
		t.Errorf("a disabled enricher is not a problem: %v %v", problems, err)
	}
}
