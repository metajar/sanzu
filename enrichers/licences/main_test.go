package main

import (
	"crypto/sha256"
	"debug/buildinfo"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func text(t *testing.T, name string) string {
	t.Helper()
	b, err := templateFS.ReadFile("templates/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

const (
	gpl = "Copyright A\nThis program is free software under the GNU General Public License, version 3.\n"
	// Terms of nobody the tool knows.
	custom = "Copyright A\nUse is permitted for people who are nice.\n"
)

func write(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, content := range files {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// program makes a module "app" that links example.com/dep (from dep/, version
// v1.0.0) with its package dep/sub/pkg, and returns the module directory.
// depFiles are dep's files beside its Go code.
func program(t *testing.T, depFiles map[string]string) string {
	t.Helper()
	t.Setenv("GOFLAGS", "-mod=mod")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOWORK", "off")
	root := t.TempDir()
	write(t, root, map[string]string{
		"app/go.mod":         "module example.com/app\n\ngo 1.27\n\nrequire example.com/dep v1.0.0\n\nreplace example.com/dep => ../dep\n",
		"app/main.go":        "package main\n\nimport (\n\t_ \"example.com/dep\"\n\t_ \"example.com/dep/sub/pkg\"\n\t_ \"example.com/app/lib\"\n)\n\nfunc main() {}\n",
		"app/lib/lib.go":     "package lib\n",
		"dep/go.mod":         "module example.com/dep\n\ngo 1.27\n",
		"dep/dep.go":         "package dep\n",
		"dep/sub/pkg/p.go":   "package pkg\n",
		"dep/unused/u.go":    "package unused\n",
		"dep/unused/COPYING": gpl,
	})
	write(t, filepath.Join(root, "dep"), depFiles)
	return filepath.Join(root, "app")
}

func config(t *testing.T, s string) Config {
	t.Helper()
	name := filepath.Join(t.TempDir(), "c.json")
	write(t, filepath.Dir(name), map[string]string{"c.json": s})
	cfg, err := loadConfig(name)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Own = append(cfg.Own, "example.com/app")
	return cfg
}

// rules returns the rules named in a (joined) error.
func rules(err error) []string {
	var names []string
	var walk func(error)
	walk = func(err error) {
		if j, ok := err.(interface{ Unwrap() []error }); ok {
			for _, e := range j.Unwrap() {
				walk(e)
			}
			return
		}
		var e *Error
		if errors.As(err, &e) {
			names = append(names, e.Rule)
		} else if err != nil {
			names = append(names, err.Error())
		}
	}
	walk(err)
	slices.Sort(names)
	return slices.Compact(names)
}

func readIndex(t *testing.T, out string) map[string][]string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(out, indexName))
	if err != nil {
		t.Fatal(err)
	}
	rows := map[string][]string{}
	for _, l := range strings.Split(strings.TrimSpace(string(b)), "\n")[1:] {
		f := strings.Split(l, "\t")
		rows[f[0]] = f
	}
	return rows
}

func TestRules(t *testing.T) {
	mit, mpl := text(t, "mit.txt"), text(t, "mpl-2.0.txt")
	exception := func(licence string) string {
		return `{"exceptions":[{"module":"example.com/dep","licence":"` + licence + `","reason":"r"}]}`
	}
	composed := func(file string) string {
		return fmt.Sprintf(`{"exceptions":[{"module":"example.com/dep","licence":"composite","reason":"r","sha256":"%x"}]}`, sha256.Sum256([]byte(file)))
	}
	for name, c := range map[string]struct {
		files map[string]string
		cfg   string
		want  []string // rules; none: it passes
	}{
		"allowed":                 {map[string]string{"LICENSE": mit}, `{}`, nil},
		"no file":                 {nil, `{}`, []string{"no-licence-file"}},
		"only a notice":           {map[string]string{"NOTICE": "A"}, `{}`, []string{"no-licence-file"}},
		"unknown text":            {map[string]string{"LICENSE": custom}, `{}`, []string{"unknown-text"}},
		"no terms at all":         {map[string]string{"LICENSE": "see our web page\n"}, `{}`, []string{"unknown-text"}},
		"unknown after a known":   {map[string]string{"LICENSE": mit + custom}, `{}`, []string{"unknown-text"}},
		"GPL":                     {map[string]string{"LICENSE": gpl}, `{}`, []string{"not-allowed"}},
		"GPL after MIT":           {map[string]string{"LICENSE": mit + gpl}, `{}`, []string{"not-allowed"}},
		"MPL":                     {map[string]string{"LICENSE": mpl}, `{}`, []string{"not-allowed"}},
		"MPL excepted":            {map[string]string{"LICENSE": mpl}, exception("MPL-2.0"), nil},
		"other licence excepted":  {map[string]string{"LICENSE": mpl}, exception("GPL"), []string{"not-allowed", "stale-entry"}},
		"stale exception":         {map[string]string{"LICENSE": mit}, exception("MPL-2.0"), []string{"stale-entry"}},
		"composite":               {map[string]string{"LICENSE": mit + custom}, composed(mit + custom), nil},
		"composite, no known one": {map[string]string{"LICENSE": custom}, composed(custom), []string{"unknown-text"}},
		"composite, GPL":          {map[string]string{"LICENSE": mit + custom + gpl}, composed(mit + custom + gpl), []string{"not-allowed"}},
		"composite, new terms":    {map[string]string{"LICENSE": mit + custom + custom}, composed(mit + custom), []string{"composite-changed"}},
		"composite, no hash":      {map[string]string{"LICENSE": mit + custom}, exception("composite"), []string{"composite-changed"}},
		"composite, now known":    {map[string]string{"LICENSE": mit}, composed(mit + custom), []string{"stale-entry"}},
		"no reason":               {map[string]string{"LICENSE": mpl}, `{"exceptions":[{"module":"example.com/dep","licence":"MPL-2.0"}]}`, []string{"no-reason"}},
		"subdirectory":            {map[string]string{"LICENSE": mit, "sub/LICENSE": gpl}, `{}`, []string{"not-allowed"}},
		"stale own":               {map[string]string{"LICENSE": mit}, `{"own":["example.com/gone"]}`, []string{"stale-entry"}},
		"stale note":              {map[string]string{"LICENSE": mit}, `{"notes":[{"module":"example.com/gone","note":"n"}]}`, []string{"stale-entry"}},
		"stale extra":             {map[string]string{"LICENSE": mit}, `{"extra":[{"module":"example.com/gone","file":"x"}]}`, []string{"stale-entry"}},
		"extra not there":         {map[string]string{"LICENSE": mit}, `{"extra":[{"module":"example.com/dep","file":"licenses/x"}]}`, []string{"missing-file"}},
		"extra states it":         {map[string]string{"licenses/A.txt": mit}, `{"extra":[{"module":"example.com/dep","file":"licenses/A.txt","classify":true}]}`, nil},
		"extra only copied":       {map[string]string{"licenses/A.txt": mit}, `{"extra":[{"module":"example.com/dep","file":"licenses/A.txt"}]}`, []string{"no-licence-file"}},
		"licenses directory":      {map[string]string{"LICENSE": mit, "licenses/x.md": "x"}, `{}`, []string{"unlisted-directory"}},
		"LICENSES directory":      {map[string]string{"LICENSE": mit, "LICENSES/x.md": "x"}, `{}`, []string{"unlisted-directory"}},
		"listed directory":        {map[string]string{"LICENSE": mit, "licenses/x.md": "x"}, `{"extra":[{"module":"example.com/dep","file":"licenses/x.md"}]}`, nil},
		"RCL":                     {map[string]string{"LICENSE": text(t, "rcl.txt")}, `{}`, []string{"not-allowed"}},
		"RCL excepted":            {map[string]string{"LICENSE": text(t, "rcl.txt")}, exception(rcl), nil},
		"own without a file":      {nil, `{"own":["example.com/dep"]}`, nil},
	} {
		t.Run(name, func(t *testing.T) {
			dir := program(t, c.files)
			err := collect(dir, "", ".", filepath.Join(t.TempDir(), "out"), config(t, c.cfg))
			if got := rules(err); !slices.Equal(got, c.want) {
				t.Fatalf("rules %v, want %v\n%v", got, c.want, err)
			}
		})
	}
}

func tree(t *testing.T, root string) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(p)
		rel, _ := filepath.Rel(root, p)
		files[rel] = string(b)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestOutput(t *testing.T) {
	mit := text(t, "mit.txt")
	dir := program(t, map[string]string{"LICENSE": mit, "NOTICE": "Made by A", "PATENTS": "none", "sub/COPYING": text(t, "isc.txt"),
		"sub/pkg/license.go": "package pkg\n"})
	var trees []map[string]string
	out := ""
	for range 2 {
		out = filepath.Join(t.TempDir(), "out")
		if err := collect(dir, "", ".", out, config(t, `{}`)); err != nil {
			t.Fatal(err)
		}
		trees = append(trees, tree(t, out))
	}
	if !maps.Equal(trees[0], trees[1]) {
		t.Error("two runs differ")
	}
	if got := trees[0]["example.com/dep@v1.0.0/NOTICE"]; got != "Made by A" {
		t.Errorf("NOTICE: %q", got)
	}
	got := slices.Sorted(maps.Keys(trees[0]))
	for _, name := range got {
		if strings.Contains(name, "unused") || strings.HasSuffix(name, ".go") {
			t.Errorf("collected %s", name)
		}
	}
	row := readIndex(t, out)["example.com/dep"]
	want := []string{"example.com/dep", "v1.0.0", "ISC AND MIT",
		"example.com/dep@v1.0.0/LICENSE,example.com/dep@v1.0.0/NOTICE,example.com/dep@v1.0.0/PATENTS,example.com/dep@v1.0.0/sub/COPYING",
		"https://proxy.golang.org/example.com/dep/@v/v1.0.0.zip", "replaced by a local copy"}
	if !slices.Equal(row, want) {
		t.Errorf("row %q\nwant %q", row, want)
	}
	if g := readIndex(t, out)[goModule]; g[2] != "BSD-3-Clause" || trees[0][goModule+"@"+g[1]+"/PATENTS"] == "" {
		t.Errorf("Go row %q", g)
	}
	if err := collect(dir, "", ".", out, config(t, `{}`)); err == nil {
		t.Error("collected into a directory that is not empty")
	}
}

// A main module that is not ours needs the version of its source.
func TestMainVersion(t *testing.T) {
	dir := program(t, map[string]string{"LICENSE": text(t, "mit.txt")})
	write(t, dir, map[string]string{"LICENSE": text(t, "mit.txt")})
	err := collect(dir, "", ".", filepath.Join(t.TempDir(), "out"), Config{})
	if err == nil || !strings.Contains(err.Error(), "no version") {
		t.Error(err)
	}
}

func TestEscape(t *testing.T) {
	want := "https://proxy.golang.org/github.com/!i!b!m/sarama/@v/v1.0.0-!x.zip"
	if got := proxyURL("github.com/IBM/sarama", "v1.0.0-X"); got != want {
		t.Error(got)
	}
}

// The build may give another go.mod by GOFLAGS (the Connect build will).
func TestModfile(t *testing.T) {
	dir := program(t, map[string]string{"LICENSE": text(t, "mit.txt")})
	write(t, filepath.Dir(dir), map[string]string{
		"app/alt.mod":        "module example.com/app\n\ngo 1.27\n\nrequire example.com/dep v1.2.0\n\nreplace example.com/dep => ../other\n",
		"other/go.mod":       "module example.com/dep\n\ngo 1.27\n",
		"other/dep.go":       "package dep\n",
		"other/sub/pkg/p.go": "package pkg\n",
		"other/LICENSE":      text(t, "isc.txt"),
	})
	t.Setenv("GOFLAGS", "-mod=mod -modfile=alt.mod")
	out := filepath.Join(t.TempDir(), "out")
	if err := collect(dir, "", ".", out, config(t, `{}`)); err != nil {
		t.Fatal(err)
	}
	if row := readIndex(t, out)["example.com/dep"]; row[1] != "v1.2.0" || row[2] != "ISC" {
		t.Errorf("row %q", row)
	}
}

// Tags and the environment select what is linked, as in the build.
func TestTags(t *testing.T) {
	dir := program(t, map[string]string{"LICENSE": text(t, "mit.txt"), "tagged/t.go": "package tagged\n", "tagged/LICENSE": gpl})
	write(t, dir, map[string]string{"tagged.go": "//go:build extra\n\npackage main\n\nimport _ \"example.com/dep/tagged\"\n"})
	for tags, want := range map[string][]string{"": nil, "extra": {"not-allowed"}} {
		err := collect(dir, tags, ".", filepath.Join(t.TempDir(), "out"), config(t, `{}`))
		if got := rules(err); !slices.Equal(got, want) {
			t.Errorf("tags %q: %v", tags, err)
		}
	}
}

func TestCheck(t *testing.T) {
	dir := program(t, map[string]string{"LICENSE": text(t, "mit.txt")})
	out := filepath.Join(t.TempDir(), "out")
	write(t, dir, map[string]string{"LICENSE": text(t, "mit.txt")})
	cfg := config(t, `{"notes":[{"module":"example.com/app","version":"v9.0.0","note":"n"}]}`)
	cfg.Own = nil
	if err := collect(dir, "", ".", out, cfg); err != nil {
		t.Fatal(err)
	}
	idx := filepath.Join(out, indexName)
	original, err := os.ReadFile(idx)
	if err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"."}, {"main.go"}} { // as a package, and as a file (goflow2)
		bin := filepath.Join(t.TempDir(), "bin")
		cmd := exec.Command("go", append([]string{"build", "-buildvcs=false", "-o", bin}, args...)...)
		cmd.Dir = dir
		if b, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, b)
		}
		info, err := buildinfo.ReadFile(bin)
		if err != nil {
			t.Fatal(err)
		}
		if err := check(idx, info); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		for name, c := range map[string]struct {
			old, new string
			want     []string
		}{
			"version":      {"example.com/dep\tv1.0.0", "example.com/dep\tv1.0.1", []string{"version"}},
			"Go version":   {"go\tgo", "go\tgox", []string{"version"}},
			"not indexed":  {"\nexample.com/dep\t", "\nexample.com/other\t", []string{"not-indexed", "not-linked"}},
			"missing file": {"dep@v1.0.0/LICENSE", "dep@v1.0.0/GONE", []string{"missing-file"}},
		} {
			write(t, out, map[string]string{indexName: strings.Replace(string(original), c.old, c.new, 1)})
			if got := rules(check(idx, info)); !slices.Equal(got, c.want) {
				t.Errorf("%v, %s: %v, want %v", args, name, got, c.want)
			}
		}
		write(t, out, map[string]string{indexName: string(original)})
	}
}

func TestLabel(t *testing.T) {
	name := filepath.Join(t.TempDir(), indexName)
	write(t, filepath.Dir(name), map[string]string{indexName: "module\tversion\tlicences\tfiles\tsource\tnotes\n" +
		"a\tv1\tMIT AND composite AND CC\t\t\t\n" + "b\tv1\tApache-2.0 AND MIT\t\t\t\n" + "c\tv1\t" + ownLicences + "\t\t\t\n"})
	want := "Apache-2.0 AND LicenseRef-Creative-Commons AND MIT"
	if err := checkLabel(name, want); err != nil {
		t.Error(err)
	}
	for _, label := range []string{"", "MIT", want + " AND GPL"} {
		if got := rules(checkLabel(name, label)); !slices.Equal(got, []string{"label"}) {
			t.Errorf("%q: %v", label, got)
		}
	}
}

// Every template is recognised as itself, also indented, commented and re-wrapped.
func TestTemplates(t *testing.T) {
	for _, f := range templateFiles {
		if f.licence == "" {
			continue
		}
		s := strings.ReplaceAll(text(t, f.file), "<*>", "Some Name")
		for _, v := range []string{s, "// " + strings.ReplaceAll(s, "\n", "\n// "), strings.Join(strings.Fields(s), "\n  ")} {
			found, unknown := recognise("Copyright A\n\n" + v)
			// Re-wrapping moves list numbers into the middle of lines.
			if !slices.Equal(found, []string{f.licence}) || unknown {
				t.Errorf("%s: found %v, unknown %v", f.file, found, unknown)
			}
		}
	}
}

func TestForbidden(t *testing.T) {
	for _, f := range forbidden {
		if found, _ := recognise("Under the " + f.phrase + ".\n"); !slices.Equal(found, []string{f.licence}) {
			t.Errorf("%s: %v", f.phrase, found)
		}
	}
}
