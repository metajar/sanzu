// Command sanzu-enrich develops and inspects enrichers. It is built with the
// same enricher packages as the Sanzu Connect image (imports.go).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/metajar/sanzu/enrichers/sdk"
)

const usage = `usage: sanzu-enrich [--root DIR] [--dir DIR] <command>

  list-enrichers                      enrichers, their keys and columns
  <name> lookup field=value ...       what a flow with this key would get
  <name> list [--limit N]             the table a listed enricher would build
  <name> explain --row row.json       per binding: key, verdict and flags
  <name> coverage --clickhouse URL [--since 1h] [--max-keys N] [--table sanzu.flows]
                                      hit / not found / unavailable over recent flows
                                      (CLICKHOUSE_USER, CLICKHOUSE_PASSWORD)
  new <name> --keys f:ip|string|uint64,... --outputs f[:type],...
                                      scaffold enrichers/<name>/
  gen [--check]                       write (or check) every generated file

--root is the repository (found from the working directory); --dir the
configuration directory (default <root>/connect/enrichers).`

type app struct {
	root, dir string
	out, err  io.Writer
}

// errFailed ends with exit status 1 after the message was already printed.
var errFailed = errors.New("failed")

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	a := &app{out: stdout, err: stderr}
	fs := a.flags("sanzu-enrich")
	fs.StringVar(&a.root, "root", "", "")
	fs.StringVar(&a.dir, "dir", "", "")
	err := fs.Parse(args)
	if err == nil {
		err = a.command(fs.Args())
	}
	switch {
	case err == nil:
		return 0
	case errors.Is(err, flag.ErrHelp):
		return 2
	case !errors.Is(err, errFailed):
		fmt.Fprintln(stderr, "sanzu-enrich:", err)
	}
	return 1
}

func (a *app) flags(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(a.err)
	fs.Usage = func() { fmt.Fprintln(a.err, usage) }
	return fs
}

// findRoot walks up to the directory that holds enrichers/go.mod.
func findRoot() string {
	d, err := os.Getwd()
	if err != nil {
		return ""
	}
	for {
		if _, err := os.Stat(filepath.Join(d, "enrichers", "go.mod")); err == nil {
			return d
		}
		parent := filepath.Dir(d)
		if parent == d {
			return ""
		}
		d = parent
	}
}

func (a *app) command(args []string) error {
	if a.root == "" {
		a.root = findRoot()
	}
	if a.dir == "" && a.root != "" {
		a.dir = filepath.Join(a.root, "connect", "enrichers")
	}
	if len(args) == 0 {
		fmt.Fprintln(a.err, usage)
		return flag.ErrHelp
	}
	switch args[0] {
	case "help":
		fmt.Fprintln(a.out, usage)
		return nil
	case "list-enrichers":
		return a.listEnrichers()
	case "new":
		return a.scaffold(args[1:])
	case "gen":
		return a.generate(args[1:])
	}
	if len(args) < 2 {
		return fmt.Errorf("unknown command %q (try help)", args[0])
	}
	name, verb, rest := args[0], args[1], args[2:]
	commands := map[string]func(*sdk.Tool, []string) error{
		"lookup": a.lookup, "list": a.list, "explain": a.explain, "coverage": a.coverage,
	}
	cmd := commands[verb]
	if cmd == nil {
		return fmt.Errorf("unknown command %q for %s (try help)", verb, name)
	}
	tool, err := sdk.OpenTool(name, sdk.ToolOptions{Dir: a.dir, Logger: stderrLogger{a.err}})
	if err != nil {
		return err
	}
	defer tool.Close()
	if err := tool.Problem(); err != nil {
		return fmt.Errorf("%s would run degraded (flag %s%s on every flow): %w", name, name, sdk.FlagSuffixUnavailable, err)
	}
	return cmd(tool, rest)
}

type stderrLogger struct{ w io.Writer }

func (l stderrLogger) Debugf(string, ...any)     {}
func (l stderrLogger) Infof(f string, a ...any)  { fmt.Fprintf(l.w, f+"\n", a...) }
func (l stderrLogger) Warnf(f string, a ...any)  { fmt.Fprintf(l.w, f+"\n", a...) }
func (l stderrLogger) Errorf(f string, a ...any) { fmt.Fprintf(l.w, f+"\n", a...) }

func (a *app) listEnrichers() error {
	infos, err := sdk.Describe(a.dir, nil)
	if err != nil {
		return err
	}
	for _, i := range infos {
		kind := "compiled in"
		if i.Type != "" {
			kind = "type " + i.Type
		}
		var keys, cols []string
		for _, k := range i.Keys {
			keys = append(keys, k.Name+":"+k.Type)
		}
		for _, c := range i.Columns {
			cols = append(cols, c.Name)
		}
		fmt.Fprintf(a.out, "%s (%s): %s\n  keys:    %s\n  columns: %s\n", i.Name, kind, i.Doc, strings.Join(keys, ", "), strings.Join(cols, ", "))
	}
	return nil
}

func (a *app) printJSON(v any, indent bool) error {
	enc := json.NewEncoder(a.out)
	enc.SetEscapeHTML(false)
	if indent {
		enc.SetIndent("", "  ")
	}
	return enc.Encode(v)
}

func (a *app) lookup(tool *sdk.Tool, args []string) error {
	fields := map[string]any{}
	for _, kv := range args {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			return fmt.Errorf("want field=value, got %q", kv)
		}
		fields[k] = v
	}
	if _, err := tool.Key(fields); err != nil {
		var names []string
		for _, k := range tool.Info().Keys {
			names = append(names, k.Name)
		}
		return fmt.Errorf("%w (key fields: %s)", err, strings.Join(names, ", "))
	}
	ctx, cancel := context.WithTimeout(context.Background(), tool.Settings().ListTimeout)
	defer cancel()
	v := tool.Resolve(ctx, fields)
	if err := a.printJSON(v, true); err != nil {
		return err
	}
	if v.Status == sdk.StatusUnavailable {
		return errFailed
	}
	return nil
}

func (a *app) list(tool *sdk.Tool, args []string) error {
	fs := a.flags("list")
	limit := fs.Int("limit", 0, "")
	if err := fs.Parse(args); err != nil {
		return err
	}
	type entry struct {
		Key    map[string]any `json:"key"`
		Values map[string]any `json:"values,omitempty"`
		Status string         `json:"status,omitempty"`
	}
	var entries []entry
	unusable := 0
	ctx, cancel := context.WithTimeout(context.Background(), tool.Settings().ListTimeout)
	defer cancel()
	err := tool.List(ctx, func(key, values map[string]any, status string) {
		e := entry{Key: key, Values: values}
		if status != sdk.StatusHit {
			e.Status = status
			unusable++
		}
		entries = append(entries, e)
	})
	if err != nil {
		return err
	}
	slices.SortFunc(entries, func(x, y entry) int { return strings.Compare(fmt.Sprint(x.Key), fmt.Sprint(y.Key)) })
	shown := entries
	if *limit > 0 && len(shown) > *limit {
		shown = shown[:*limit]
	}
	for _, e := range shown {
		if err := a.printJSON(e, false); err != nil {
			return err
		}
	}
	fmt.Fprintf(a.err, "%d entries, %d ambiguous or unwritable, %d shown\n", len(entries), unusable, len(shown))
	return nil
}

func decodeRow(data []byte) (sdk.Row, error) {
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.UseNumber()
	var row sdk.Row
	if err := dec.Decode(&row); err != nil || row == nil {
		return nil, fmt.Errorf("the row must be one JSON object: %v", err)
	}
	return row, nil
}

func (a *app) explain(tool *sdk.Tool, args []string) error {
	fs := a.flags("explain")
	path := fs.String("row", "", "")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *path == "" {
		return errors.New("explain needs --row row.json (- for stdin)")
	}
	var data []byte
	var err error
	if *path == "-" {
		data, err = io.ReadAll(os.Stdin)
	} else {
		data, err = os.ReadFile(*path)
	}
	if err != nil {
		return err
	}
	row, err := decodeRow(data)
	if err != nil {
		return err
	}
	info := tool.Info()
	ctx, cancel := context.WithTimeout(context.Background(), tool.Settings().ListTimeout+time.Minute)
	defer cancel()
	var flags []string
	for i, v := range tool.Explain(ctx, row) {
		var from []string
		for field, col := range info.Bindings[i].Key {
			from = append(from, fmt.Sprintf("%s<-%s=%v", field, col, row[col]))
		}
		slices.Sort(from)
		fmt.Fprintf(a.out, "binding %s: %s\n", v.Prefix, strings.Join(from, " "))
		if v.Key != nil {
			fmt.Fprintf(a.out, "  key     %v\n", v.Key)
		}
		fmt.Fprintf(a.out, "  verdict %s %s %s\n", v.Status, v.Reason, v.Error)
		for _, o := range info.Outputs {
			if v.Values != nil {
				fmt.Fprintf(a.out, "  %s%s = %v\n", v.Prefix, o.Name, v.Values[o.Name])
			}
		}
		if v.Flag != "" && !slices.Contains(flags, v.Flag) {
			flags = append(flags, v.Flag)
		}
	}
	fmt.Fprintf(a.out, "flags added to enrich_missing: %v\n", flags)
	return nil
}
