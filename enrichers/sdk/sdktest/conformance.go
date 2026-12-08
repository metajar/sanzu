package sdktest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/metajar/sanzu/enrichers/sdk"
	"gopkg.in/yaml.v3"
)

// Fixtures tell Conformance what the enricher's test double holds. Keys map Key
// field names to values; Want maps Out field names to the expected values (a
// subset; strings, uint64, int64, float64, bool or []string).
type Fixtures struct {
	Config map[string]any    // the config: mapping of the enricher
	Env    map[string]string // secrets and ${VAR} values
	Dir    string            // instead of Config: a configuration directory (YAML-declared types)

	Found       []Case
	NotFound    []map[string]any // keys the source does not have
	Ambiguous   []map[string]any // keys matching several objects
	Unavailable []map[string]any // keys for which the double fails (5xx, 403, 404 of the API, timeout)

	Timeout time.Duration // per call (default 2s)
}

// Case is a key the source has.
type Case struct {
	Key  map[string]any
	Want map[string]any
}

// Conformance checks the rules the runtime relies on. Run it with -race.
func Conformance(t *testing.T, name string, fx Fixtures) {
	t.Helper()
	if fx.Timeout == 0 {
		fx.Timeout = 2 * time.Second
	}
	env := func(k string) string { return fx.Env[k] }
	tool, err := sdk.OpenTool(name, sdk.ToolOptions{Dir: fx.Dir, Env: env, Config: fx.Config})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer tool.Close()
	if err := tool.Problem(); err != nil {
		t.Fatalf("the enricher would run degraded: %v", err)
	}
	lookup, list, prefixes := tool.Capabilities()
	if !lookup && !list && !prefixes {
		t.Fatal("the source implements none of Looker, Lister, PrefixLister")
	}
	if len(fx.Found) == 0 {
		t.Fatal("Fixtures.Found is empty: nothing would be checked")
	}
	call := func(key map[string]any) (map[string]any, error) {
		ctx, cancel := context.WithTimeout(context.Background(), fx.Timeout)
		defer cancel()
		return tool.Lookup(ctx, key)
	}
	resolve := func(key map[string]any) sdk.Verdict {
		ctx, cancel := context.WithTimeout(context.Background(), fx.Timeout)
		defer cancel()
		return tool.Resolve(ctx, key)
	}

	t.Run("cancelled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		prompt := func(what string, f func()) {
			done := make(chan struct{})
			go func() { defer close(done); f() }()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatalf("%s ignores a cancelled context", what)
			}
		}
		if lookup {
			var err error
			prompt("Lookup", func() { _, err = tool.Lookup(ctx, fx.Found[0].Key) })
			if errors.Is(err, sdk.ErrNotFound) || errors.Is(err, sdk.ErrAmbiguous) {
				t.Fatalf("a cancelled Lookup must be an ordinary error, got %v", err)
			}
		}
		if list || prefixes {
			var err error
			n := 0
			prompt("List", func() {
				err = tool.List(ctx, func(map[string]any, map[string]any, string) { n++ })
			})
			if err == nil && n == 0 {
				t.Fatal("a cancelled List that lists nothing must return an error")
			}
		}
	})

	t.Run("normalization round trip", func(t *testing.T) {
		if prefixes {
			return
		}
		keys := []map[string]any{}
		for _, c := range fx.Found {
			keys = append(keys, c.Key)
		}
		for _, k := range append(append(keys, fx.NotFound...), fx.Ambiguous...) {
			once, err := tool.Key(k)
			if err != nil {
				t.Fatalf("key %v: %v", k, err)
			}
			twice, err := tool.Key(once)
			if err != nil || !reflect.DeepEqual(once, twice) {
				t.Fatalf("normalizing %v is not stable: %v then %v (%v)", k, once, twice, err)
			}
		}
	})

	if lookup {
		t.Run("lookup", func(t *testing.T) {
			for _, c := range fx.Found {
				got, err := call(c.Key)
				if err != nil {
					t.Fatalf("Lookup(%v): %v", c.Key, err)
				}
				checkWant(t, c, got)
				checkFits(t, c.Key, got)
			}
			for _, k := range fx.NotFound {
				if _, err := call(k); !errors.Is(err, sdk.ErrNotFound) {
					t.Errorf("Lookup(%v) of an unknown key: want sdk.ErrNotFound, got %v", k, err)
				}
			}
			for _, k := range fx.Ambiguous {
				if _, err := call(k); !errors.Is(err, sdk.ErrAmbiguous) {
					t.Errorf("Lookup(%v) matching several objects: want sdk.ErrAmbiguous, got %v", k, err)
				}
			}
			for _, k := range fx.Unavailable {
				_, err := call(k)
				if err == nil || errors.Is(err, sdk.ErrNotFound) || errors.Is(err, sdk.ErrAmbiguous) {
					t.Errorf("Lookup(%v) against a failing source must be an ordinary error (never not-found), got %v", k, err)
				}
			}
		})
		t.Run("concurrent lookups", func(t *testing.T) {
			var wg sync.WaitGroup
			for i := range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, _ = call(fx.Found[i%len(fx.Found)].Key)
				}()
			}
			wg.Wait()
		})
	}

	if list || prefixes {
		t.Run("list", func(t *testing.T) {
			type entry struct {
				key, vals map[string]any
			}
			var listed []entry
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			err := tool.List(ctx, func(k, v map[string]any, status string) {
				if status == sdk.StatusHit {
					listed = append(listed, entry{k, v})
				}
			})
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			tool.Reload()
			for _, c := range fx.Found {
				v := resolve(c.Key)
				if v.Status != sdk.StatusHit {
					t.Fatalf("listed table: %v is %s %s %s, want a hit", c.Key, v.Status, v.Reason, v.Error)
				}
				checkWant(t, c, v.Values)
				if lookup {
					got, err := call(c.Key)
					if err != nil || !reflect.DeepEqual(got, v.Values) {
						t.Errorf("List and Lookup disagree for %v: list %v, lookup %v (%v)", c.Key, v.Values, got, err)
					}
				}
			}
			for _, k := range fx.NotFound {
				if v := resolve(k); v.Status == sdk.StatusHit {
					t.Errorf("listed table has the unknown key %v: %v", k, v.Values)
				}
			}
			for _, k := range fx.Ambiguous {
				if v := resolve(k); v.Status != sdk.StatusUnavailable {
					t.Errorf("listed table: ambiguous key %v is %s", k, v.Status)
				}
			}
			for i, e := range listed {
				checkFits(t, e.key, e.vals)
				if prefixes {
					continue
				}
				again, err := tool.Key(e.key)
				if err != nil || !reflect.DeepEqual(again, e.key) {
					t.Fatalf("listed key %v does not survive normalization: %v (%v)", e.key, again, err)
				}
				if lookup && i < 50 {
					got, err := call(e.key)
					if err != nil || !reflect.DeepEqual(got, e.vals) {
						t.Errorf("List and Lookup disagree for %v: list %v, lookup %v (%v)", e.key, e.vals, got, err)
					}
				}
			}
		})
	}

	t.Run("runtime", func(t *testing.T) {
		dir := fx.Dir
		if dir == "" {
			dir = t.TempDir()
			data, err := yaml.Marshal(map[string]any{name: map[string]any{"enabled": true, "config": fx.Config, "preload_wait": "30s", "wait_budget": fx.Timeout.String(), "wait_allowance": "1m"}})
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, name+".yaml"), data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		log := &Logger{}
		rt, err := sdk.NewRuntime(sdk.RuntimeOptions{Dir: dir, Env: env, Logger: log})
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close(context.Background())
		info := tool.Info()
		if !slices.ContainsFunc(rt.Columns(), func(c sdk.Column) bool { return c.Enricher == name }) {
			t.Fatalf("%s is not enabled in Fixtures.Dir", name)
		}
		for _, c := range fx.Found {
			row := Row()
			for _, b := range info.Bindings {
				for field, col := range b.Key {
					row[col] = c.Key[field]
				}
			}
			rt.ProcessBatch(context.Background(), []sdk.Row{row})
			if f := Flags(row); len(f) != 0 {
				t.Fatalf("row for %v is flagged %v; log:\n%s", c.Key, f, strings.Join(log.Lines(), "\n"))
			}
			for _, col := range rt.Columns() {
				if _, ok := row[col.Name]; !ok && col.Enricher == name {
					t.Errorf("column %s was not written", col.Name)
				}
			}
			for _, b := range info.Bindings {
				got := map[string]any{}
				for _, o := range info.Outputs {
					got[o.Name] = row[b.Prefix+o.Name]
				}
				checkWant(t, c, got)
			}
		}
	})
}

func plain(v any) any {
	switch x := v.(type) {
	case []any:
		out := []string{}
		for _, e := range x {
			out = append(out, fmt.Sprint(e))
		}
		return out
	case []string:
		return append([]string{}, x...)
	case int:
		return fmt.Sprint(x)
	case uint64, int64, float64:
		return fmt.Sprint(x)
	}
	return v
}

func checkWant(t *testing.T, c Case, got map[string]any) {
	t.Helper()
	for f, want := range c.Want {
		v, ok := got[f]
		if !ok {
			t.Fatalf("Want names the unknown output %q (outputs: %v)", f, maps.Keys(got))
		}
		if !reflect.DeepEqual(plain(v), plain(want)) {
			t.Errorf("key %v: output %s = %v, want %v", c.Key, f, v, want)
		}
	}
}

// checkFits rejects values ClickHouse would store wrongly.
func checkFits(t *testing.T, key, vals map[string]any) {
	t.Helper()
	check := func(f string, s string) {
		if !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
			t.Errorf("key %v: output %s has a NUL or invalid UTF-8: %q", key, f, s)
		}
	}
	for f, v := range vals {
		switch x := v.(type) {
		case string:
			check(f, x)
		case []any:
			for _, e := range x {
				check(f, fmt.Sprint(e))
			}
		}
	}
}
