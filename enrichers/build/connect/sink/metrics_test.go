package sinkout

// Every sink counter exists at 0 from the start of the process. A series born at its first event is
// born at its final value, and increase() of a series that never changed is 0: an alert on it misses
// that event (prometheus/rules/sanzu-alerts.yaml, SanzuSinkUnverified).
// The same file is in enrichers/build/bento/sink (only the imports differ).

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"
	_ "github.com/redpanda-data/connect/v4/public/components/prometheus"

	core "github.com/metajar/sanzu/enrichers/sink"
)

type muxFunc struct{ *http.ServeMux }

func (m muxFunc) HandleFunc(p string, h func(http.ResponseWriter, *http.Request)) {
	m.ServeMux.HandleFunc(p, h)
}

// startScrape runs the real output in a stream with the engine's Prometheus exporter, against a
// ClickHouse that refuses the connection, and returns a scrape of /metrics.
func startScrape(t *testing.T) func() string {
	t.Helper()
	sb := service.NewStreamBuilder()
	mux := http.NewServeMux()
	sb.SetHTTPMux(muxFunc{mux})
	for _, err := range []error{
		sb.SetYAML(`
input:
  generate: {interval: 1h, mapping: 'root = {}'}
output:
  label: clickhouse
  sanzu_clickhouse:
    urls: ["http://127.0.0.1:1"]
    mode: rows
    token_meta: tok
`),
		sb.SetMetricsYAML("prometheus: {add_process_metrics: true}"),
		sb.SetLoggerYAML("level: NONE"),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	st, err := sb.Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = st.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return func() string {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		return w.Body.String()
	}
}

// coreFiles parses the non-test files of enrichers/sink.
func coreFiles(t *testing.T) []*ast.File {
	t.Helper()
	names, err := filepath.Glob("../../../sink/*.go")
	if err != nil || len(names) == 0 {
		t.Fatalf("no source of enrichers/sink: %v", err)
	}
	var fs []*ast.File
	for _, n := range names {
		if strings.HasSuffix(n, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), n, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		fs = append(fs, f)
	}
	return fs
}

// healConstants are the values of the string constants Heal* of enrichers/sink.
func healConstants(t *testing.T, fs []*ast.File) (vals []string) {
	for _, f := range fs {
		for _, d := range f.Decls {
			g, ok := d.(*ast.GenDecl)
			if !ok || g.Tok != token.CONST {
				continue
			}
			for _, s := range g.Specs {
				v := s.(*ast.ValueSpec)
				for i, n := range v.Names {
					if !strings.HasPrefix(n.Name, "Heal") || i >= len(v.Values) {
						continue
					}
					lit, ok := v.Values[i].(*ast.BasicLit)
					if !ok || lit.Kind != token.STRING {
						t.Fatalf("constant %s is not a string literal: this test cannot read it", n.Name)
					}
					x, _ := strconv.Unquote(lit.Value)
					vals = append(vals, x)
				}
			}
		}
	}
	return vals
}

// classCount is the number of constants Class* of enrichers/sink (an iota block).
func classCount(fs []*ast.File) (n int) {
	for _, f := range fs {
		for _, d := range f.Decls {
			if g, ok := d.(*ast.GenDecl); ok && g.Tok == token.CONST {
				for _, s := range g.Specs {
					for _, name := range s.(*ast.ValueSpec).Names {
						if strings.HasPrefix(name.Name, "Class") {
							n++
						}
					}
				}
			}
		}
	}
	return n
}

// literalArgs are the string literals enrichers/sink passes first to a method of one of these names.
func literalArgs(fs []*ast.File, methods ...string) (vals []string) {
	for _, f := range fs {
		ast.Inspect(f, func(n ast.Node) bool {
			c, ok := n.(*ast.CallExpr)
			if !ok || len(c.Args) == 0 {
				return true
			}
			sel, ok := c.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			for _, m := range methods {
				if lit, ok := c.Args[0].(*ast.BasicLit); ok && sel.Sel.Name == m && lit.Kind == token.STRING {
					x, _ := strconv.Unquote(lit.Value)
					vals = append(vals, x)
				}
			}
			return true
		})
	}
	return vals
}

func TestCountersExistAtZeroFromTheStart(t *testing.T) {
	scrape := startScrape(t)
	fs := coreFiles(t)

	type series struct{ name, label, value string }
	var want []series
	add := func(name, label string, least int, values ...string) {
		if len(values) < least {
			t.Fatalf("%s: only %q found in the source of enrichers/sink: this test reads it wrongly", name, values)
		}
		slices.Sort(values)
		for _, v := range slices.Compact(values) {
			want = append(want, series{name, label, v})
		}
	}
	add("sanzu_sink_rollup_heals_total", "result", 10, healConstants(t, fs)...)
	add("sanzu_sink_rows_total", "result", 3, literalArgs(fs, "Rows")...)
	add("sanzu_sink_window_reads_total", "kind", 4, literalArgs(fs, "WindowReads", "historyRead")...)
	var classes []string
	for c := range classCount(fs) {
		classes = append(classes, core.Class(c).String())
	}
	add("sanzu_sink_errors_total", "class", 3, classes...)

	// every other counter the adapter creates, so that a new one is not forgotten
	src, err := parser.ParseFile(token.NewFileSet(), "sink.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	labelled := map[string]bool{"sanzu_sink_replicas_skipped_total": true} // replica names are not known at the start
	for _, s := range want {
		labelled[s.name] = true
	}
	for _, name := range literalArgs([]*ast.File{src}, "NewCounter") {
		if !labelled[name] {
			want = append(want, series{name: name})
		}
	}
	// the engine's own counters: SanzuDLQRateNonZero and SanzuConnectOutputErrors rely on this
	want = append(want, series{name: "output_sent"}, series{name: "output_error"})

	missing := func(text string) (out []string) {
		for _, s := range want {
			re := `(?m)^` + s.name + `(\{[^}]*\})? (\S+)$`
			if s.label != "" {
				re = `(?m)^` + s.name + `\{[^}]*` + s.label + `="` + regexp.QuoteMeta(s.value) + `"[^}]*\} (\S+)$`
			}
			m := regexp.MustCompile(re).FindStringSubmatch(text)
			switch {
			case m == nil:
				out = append(out, s.name+"{"+s.label+"="+s.value+"}: no series")
			case m[len(m)-1] != "0" && s.name != "sanzu_sink_errors_total" && s.name != "output_error":
				// (the refused connection may already have counted errors)
				out = append(out, s.name+"{"+s.label+"="+s.value+"} = "+m[len(m)-1]+", want 0")
			}
		}
		return out
	}
	var text string
	for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		// the engine creates its output counters when the output starts
		if text = scrape(); strings.Contains(text, "output_sent") {
			break
		}
	}
	for _, m := range missing(text) {
		t.Error(m)
	}
	if !strings.Contains(text, "\nprocess_start_time_seconds ") {
		t.Error("no process_start_time_seconds: the alerts' clause for a fresh process reads it")
	}
}
