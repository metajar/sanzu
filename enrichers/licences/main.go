// Command licences puts the licence texts of everything a Go binary links into
// one directory, with an index, and fails on a licence that is not allowed.
//
//	licences collect -config c.json -out /licenses [-tags t] ./cmd/x   (in the module directory)
//	licences check -index /licenses/INDEX.tsv -binary /x [-label "$(the image's licences label)"]
//
// GOFLAGS, GOOS, GOARCH and CGO_ENABLED are the caller's: set them as for the build.
package main

import (
	"bytes"
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"slices"
	"strings"
	"unicode"
)

// Allowed for every module. Anything else needs an exception in the config.
var allowed = []string{"Apache-2.0", "BSD-2-Clause", "BSD-3-Clause", "ISC", "MIT"}

// composite, as the licence of an exception, accepts a file that holds terms
// the tool does not know beside the ones it does: the one file, by its sha256,
// that was read for the entry.
const composite = "composite"

const (
	repository  = "https://github.com/metajar/sanzu"
	goModule    = "go" // the index row of the Go distribution itself
	indexName   = "INDEX.tsv"
	ownLicences = "(Sanzu, no licence file)"
)

// Config is what differs between the images. Every entry must still apply.
type Config struct {
	// Sanzu's own modules: listed, not examined.
	Own []string `json:"own"`
	// A licence accepted for one module, with why.
	Exceptions []struct{ Module, Licence, Reason, SHA256 string } `json:"exceptions"`
	// Files a module keeps elsewhere. Classify: it states the module's licence;
	// else it is only copied.
	Extra []struct {
		Module, File string
		Classify     bool
	} `json:"extra"`
	// Module: facts about a linked module that go list cannot tell. Version
	// names the upstream version of a main module.
	Notes []struct{ Module, Version, Note string } `json:"notes"`
}

type module struct {
	Path, Version, Dir string
	Main               bool
	Replace            *module
}

type pkg struct {
	Dir      string
	Standard bool
	Module   *module
}

type linked struct {
	module
	dirs []string
}

var (
	textName  = regexp.MustCompile(`(?i)^(licen[sc]e|copying|notice|patents|copyright)`)
	grantName = regexp.MustCompile(`(?i)^(licen[sc]e|copying)`) // a module needs one of these
	checkName = regexp.MustCompile(`(?i)^(licen[sc]e|copying|copyright)`)
)

// Error carries the rule that failed, for the tests.
type Error struct{ Rule, Msg string }

func (e *Error) Error() string { return e.Rule + ": " + e.Msg }

func fail(rule, format string, args ...any) error {
	return &Error{rule, fmt.Sprintf(format, args...)}
}

func goCmd(dir string, args ...string) ([]byte, error) {
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go %s: %w\n%s", strings.Join(args, " "), err, stderr.String())
	}
	return out, nil
}

// linkedModules returns the modules with a package in the binary, by path.
func linkedModules(dir, tags, mainPkg string) ([]*linked, error) {
	out, err := goCmd(dir, "list", "-deps", "-json=Dir,Standard,Module", "-tags="+tags, mainPkg)
	if err != nil {
		return nil, err
	}
	byPath := map[string]*linked{}
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var p pkg
		if err := dec.Decode(&p); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, err
		}
		if p.Standard {
			continue
		}
		if p.Module == nil {
			// A package of files named on the command line has no module.
			return nil, fmt.Errorf("%s: package without a module; name a package, not files", p.Dir)
		}
		m := byPath[p.Module.Path]
		if m == nil {
			m = &linked{module: *p.Module}
			byPath[m.Path] = m
		}
		m.dirs = append(m.dirs, p.Dir)
	}
	var ms []*linked
	for _, m := range byPath {
		ms = append(ms, m)
	}
	slices.SortFunc(ms, func(a, b *linked) int { return strings.Compare(a.Path, b.Path) })
	return ms, nil
}

// texts returns the licence-like files of the module root and of every
// directory on the way to a linked package, relative to the root.
func texts(root string, dirs []string) ([]string, error) {
	seen := map[string]bool{".": true}
	for _, d := range dirs {
		rel, err := filepath.Rel(root, d)
		if err != nil || !filepath.IsLocal(rel) {
			return nil, fmt.Errorf("package directory %s is not under its module %s", d, root)
		}
		for ; rel != "."; rel = filepath.Dir(rel) {
			seen[rel] = true
		}
	}
	var files []string
	for d := range seen {
		entries, err := os.ReadDir(filepath.Join(root, d))
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			if e.Type().IsRegular() && textName.MatchString(e.Name()) && filepath.Ext(e.Name()) != ".go" {
				files = append(files, filepath.ToSlash(filepath.Join(d, e.Name())))
			}
		}
	}
	slices.Sort(files)
	return files, nil
}

// licenceDirs fails on a directory of licence texts in the module root that the
// config says nothing about: the tool would not look into it.
func (c *collector) licenceDirs(mod, root string) error {
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, d := range entries {
		if !d.IsDir() || !strings.EqualFold(d.Name(), "licenses") {
			continue
		}
		listed := false
		for _, e := range c.cfg.Extra {
			listed = listed || e.Module == mod && strings.HasPrefix(e.File, d.Name()+"/")
		}
		if !listed {
			c.errorf("unlisted-directory", "%s: %s/ is not named in the config's extra files", mod, d.Name())
		}
	}
	return nil
}

// escape is the module proxy's spelling of a path or version.
func escape(s string) string {
	var b strings.Builder
	for _, r := range s {
		if unicode.IsUpper(r) {
			b.WriteByte('!')
			r = unicode.ToLower(r)
		}
		b.WriteRune(r)
	}
	return b.String()
}

func proxyURL(path, version string) string {
	return "https://proxy.golang.org/" + escape(path) + "/@v/" + escape(version) + ".zip"
}

type row struct {
	module, version, licences string
	files                     []string
	source                    string
	notes                     []string
}

type collector struct {
	out  string
	cfg  Config
	used map[string]bool // config entries that applied
	errs []error
}

func (c *collector) errorf(rule, format string, args ...any) {
	c.errs = append(c.errs, fail(rule, format, args...))
}

func (c *collector) copyFile(src, dst string) error {
	b, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	dst = filepath.Join(c.out, dst)
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	return os.WriteFile(dst, b, 0o644)
}

func (c *collector) module(m *linked) (row, error) {
	version, root := m.Version, m.Dir
	r := row{module: m.Path}
	for _, n := range c.cfg.Notes {
		if n.Module == m.Path {
			c.used["note "+m.Path] = true
			if n.Version != "" {
				version = n.Version
			}
			if n.Note != "" {
				r.notes = append(r.notes, n.Note)
			}
		}
	}
	own := slices.Contains(c.cfg.Own, m.Path)
	srcPath, srcVersion := m.Path, version
	if rep := m.Replace; rep != nil {
		root = rep.Dir
		if rep.Version != "" {
			r.notes = append(r.notes, "replaced by "+rep.Path+" "+rep.Version)
			srcPath, srcVersion = rep.Path, rep.Version
		} else if !own {
			r.notes = append(r.notes, "replaced by a local copy")
		}
	}
	if version == "" {
		version = "(devel)"
	}
	r.version = version
	switch {
	case own:
		r.source = repository
	case srcVersion == "":
		return r, fmt.Errorf("%s: no version; give it one in the config's notes", m.Path)
	default:
		r.source = proxyURL(srcPath, srcVersion)
	}

	files, err := texts(root, m.dirs)
	if err != nil {
		return r, err
	}
	if !own {
		if err := c.licenceDirs(m.Path, root); err != nil {
			return r, err
		}
	}
	classify := map[string]bool{}
	for _, f := range files {
		classify[f] = checkName.MatchString(filepath.Base(f))
	}
	grant := slices.ContainsFunc(files, func(f string) bool { return grantName.MatchString(filepath.Base(f)) })
	for _, e := range c.cfg.Extra {
		if e.Module != m.Path {
			continue
		}
		c.used["extra "+m.Path+" "+e.File] = true
		if _, err := os.Stat(filepath.Join(root, e.File)); errors.Is(err, fs.ErrNotExist) {
			c.errorf("missing-file", "%s: %s is listed in the config and is not there", m.Path, e.File)
			continue
		}
		files = append(files, e.File)
		classify[e.File] = e.Classify
		grant = grant || e.Classify
	}
	slices.Sort(files)
	files = slices.Compact(files)

	var licences []string
	for _, f := range files {
		dst := m.Path + "@" + version + "/" + f
		if err := c.copyFile(filepath.Join(root, f), dst); err != nil {
			return r, err
		}
		r.files = append(r.files, dst)
		if !classify[f] {
			continue
		}
		b, err := os.ReadFile(filepath.Join(root, f))
		if err != nil {
			return r, err
		}
		found, unknown := recognise(string(b))
		// COPYRIGHT may hold names only; a licence file must say something known.
		if len(found) == 0 && grantName.MatchString(filepath.Base(f)) || unknown {
			sum := fmt.Sprintf("%x", sha256.Sum256(b))
			read, listed := c.composite(m.Path, sum)
			if read && len(found) > 0 {
				licences = append(licences, composite)
			} else if listed && !read {
				c.errorf("composite-changed", "%s@%s: %s is not the file its composite exception was made for: read it again, then give its sha256 (%s)", m.Path, version, f, sum)
			} else if !own {
				c.errorf("unknown-text", "%s@%s: %s holds terms the tool does not recognise (recognised: %v)", m.Path, version, f, found)
			}
		}
		licences = append(licences, found...)
	}
	slices.Sort(licences)
	licences = slices.Compact(licences)
	r.licences = strings.Join(licences, " AND ")
	if own {
		if r.licences == "" {
			r.licences = ownLicences
		}
		return r, nil
	}
	if !grant {
		c.errorf("no-licence-file", "%s@%s has no licence file", m.Path, version)
	}
	for _, l := range licences {
		if l != composite && !slices.Contains(allowed, l) && !c.excepted(m.Path, l) {
			c.errorf("not-allowed", "%s@%s: licence %s is not allowed", m.Path, version, l)
		}
	}
	return r, nil
}

func (c *collector) excepted(module, licence string) bool {
	for _, e := range c.cfg.Exceptions {
		if e.Module == module && e.Licence == licence {
			c.used[key(module, licence, e.SHA256)] = true
			return true
		}
	}
	return false
}

// composite says whether the module has a composite exception, and whether one
// was made for the file with this hash.
func (c *collector) composite(module, sum string) (read, listed bool) {
	for _, e := range c.cfg.Exceptions {
		if e.Module != module || e.Licence != composite {
			continue
		}
		listed = true
		// A changed file is reported as that, not as a stale entry too.
		c.used[key(module, composite, e.SHA256)] = true
		read = read || e.SHA256 == sum
	}
	return read, listed
}

func key(module, licence, sum string) string {
	return strings.TrimSpace("exception " + module + " " + licence + " " + sum)
}

func (c *collector) stale() {
	check := func(key string) {
		if !c.used[key] {
			c.errorf("stale-entry", "config entry no longer applies, remove it: %s", key)
		}
	}
	for _, e := range c.cfg.Exceptions {
		if e.Reason == "" {
			c.errorf("no-reason", "exception without a reason: %s %s", e.Module, e.Licence)
		}
		check(key(e.Module, e.Licence, e.SHA256))
	}
	for _, m := range c.cfg.Own {
		check("own " + m)
	}
	for _, e := range c.cfg.Extra {
		check("extra " + e.Module + " " + e.File)
	}
	for _, n := range c.cfg.Notes {
		check("note " + n.Module)
	}
}

// goRow copies the licence of the toolchain that builds the binary.
func (c *collector) goRow(dir string) (row, error) {
	out, err := goCmd(dir, "env", "GOROOT", "GOVERSION")
	if err != nil {
		return row{}, err
	}
	env := strings.Fields(string(out))
	if len(env) < 2 {
		return row{}, fmt.Errorf("go env: %q", out)
	}
	root, version := env[0], env[1]
	r := row{module: goModule, version: version, source: "https://go.dev/dl/" + version + ".src.tar.gz"}
	for _, f := range []string{"LICENSE", "PATENTS"} {
		dst := goModule + "@" + version + "/" + f
		if err := c.copyFile(filepath.Join(root, f), dst); err != nil {
			return r, err
		}
		r.files = append(r.files, dst)
	}
	b, err := os.ReadFile(filepath.Join(root, "LICENSE"))
	if err != nil {
		return r, err
	}
	found, unknown := recognise(string(b))
	if unknown || !slices.Equal(found, []string{"BSD-3-Clause"}) {
		c.errorf("unknown-text", "Go's LICENSE is not the BSD-3-Clause it was: %v", found)
	}
	r.licences = strings.Join(found, " AND ")
	return r, nil
}

// collect fills out, which must not exist or be empty, for the binary that the
// module in dir builds from mainPkg.
func collect(dir, tags, mainPkg, out string, cfg Config) error {
	if entries, err := os.ReadDir(out); err == nil && len(entries) > 0 {
		return fmt.Errorf("%s is not empty", out)
	}
	mods, err := linkedModules(dir, tags, mainPkg)
	if err != nil {
		return err
	}
	c := &collector{out: out, cfg: cfg, used: map[string]bool{}}
	var rows []row
	for _, m := range mods {
		if slices.Contains(cfg.Own, m.Path) {
			c.used["own "+m.Path] = true
		}
		r, err := c.module(m)
		if err != nil {
			return err
		}
		rows = append(rows, r)
	}
	g, err := c.goRow(dir)
	if err != nil {
		return err
	}
	rows = append(rows, g)
	c.stale()
	if len(c.errs) > 0 {
		return errors.Join(c.errs...)
	}

	slices.SortFunc(rows, func(a, b row) int { return strings.Compare(a.module, b.module) })
	var index strings.Builder
	index.WriteString("module\tversion\tlicences\tfiles\tsource\tnotes\n")
	for _, r := range rows {
		fmt.Fprintf(&index, "%s\t%s\t%s\t%s\t%s\t%s\n", r.module, r.version, r.licences,
			strings.Join(r.files, ","), r.source, strings.Join(r.notes, "; "))
	}
	return os.WriteFile(filepath.Join(out, indexName), []byte(index.String()), 0o644)
}

// check compares the index with the modules recorded in the built binary, and
// looks for every file it names.
func check(index string, info *debug.BuildInfo) error {
	b, err := os.ReadFile(index)
	if err != nil {
		return err
	}
	versions := map[string]string{}
	var errs []error
	for i, line := range strings.Split(strings.TrimSuffix(string(b), "\n"), "\n") {
		f := strings.Split(line, "\t")
		if i == 0 {
			continue
		}
		if len(f) != 6 {
			return fmt.Errorf("%s: line %d has %d columns", index, i+1, len(f))
		}
		versions[f[0]] = f[1]
		for _, name := range strings.Split(f[3], ",") {
			if name == "" {
				continue
			}
			if _, err := os.Stat(filepath.Join(filepath.Dir(index), name)); err != nil {
				errs = append(errs, fail("missing-file", "%s is in the index and not there", name))
			}
		}
	}
	if versions[goModule] != info.GoVersion {
		errs = append(errs, fail("version", "Go: index %q, binary %q", versions[goModule], info.GoVersion))
	}
	delete(versions, goModule)
	// The main module has no version of its own in the binary, and a binary built
	// from named files does not record it at all.
	if info.Main.Path != "" {
		if _, ok := versions[info.Main.Path]; !ok {
			errs = append(errs, fail("not-indexed", "main module %s", info.Main.Path))
		}
		delete(versions, info.Main.Path)
	}
	for _, d := range info.Deps {
		v, ok := versions[d.Path]
		switch {
		case !ok:
			errs = append(errs, fail("not-indexed", "%s %s is in the binary only", d.Path, d.Version))
		// Built from named files, the main module is a dependency without a version.
		case v != d.Version && d.Version != "(devel)":
			errs = append(errs, fail("version", "%s: index %s, binary %s", d.Path, v, d.Version))
		}
		delete(versions, d.Path)
	}
	for m, v := range versions {
		errs = append(errs, fail("not-linked", "%s %s is in the index only", m, v))
	}
	return errors.Join(errs...)
}

// expression is the image's licences label (an SPDX expression) as the index
// gives it: every licence of a row, once. A name that is not SPDX's own becomes a
// LicenseRef; "composite" and Sanzu's own rows name no licence.
func expression(index string) (string, error) {
	b, err := os.ReadFile(index)
	if err != nil {
		return "", err
	}
	var all []string
	for i, line := range strings.Split(strings.TrimSuffix(string(b), "\n"), "\n") {
		f := strings.Split(line, "\t")
		if i == 0 || len(f) != 6 || f[2] == ownLicences {
			continue
		}
		for _, l := range strings.Split(f[2], " AND ") {
			switch l {
			case composite:
				continue
			case "CC":
				l = "LicenseRef-Creative-Commons"
			}
			all = append(all, l)
		}
	}
	slices.Sort(all)
	return strings.Join(slices.Compact(all), " AND "), nil
}

func loadConfig(name string) (cfg Config, err error) {
	f, err := os.Open(name)
	if err != nil {
		return cfg, err
	}
	defer f.Close()
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	return cfg, d.Decode(&cfg)
}

func checkLabel(index, label string) error {
	want, err := expression(index)
	if err == nil && label != want {
		err = fail("label", "the image's licences label is %q, the index gives %q: set IMAGE_LICENSES in the Dockerfile to that", label, want)
	}
	return err
}

func set(fl *flag.FlagSet, name string) (found bool) {
	fl.Visit(func(f *flag.Flag) { found = found || f.Name == name })
	return found
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: licences collect|check")
	}
	fl := flag.NewFlagSet(args[0], flag.ContinueOnError)
	switch args[0] {
	case "collect":
		config, out, tags := fl.String("config", "", "JSON file"), fl.String("out", "", "new directory"), fl.String("tags", "", "build tags")
		if err := fl.Parse(args[1:]); err != nil {
			return err
		}
		if fl.NArg() != 1 || *out == "" {
			return errors.New("usage: licences collect -config c.json -out dir [-tags t] ./main/package")
		}
		cfg, err := loadConfig(*config)
		if err != nil {
			return err
		}
		return collect(".", *tags, fl.Arg(0), *out, cfg)
	case "check":
		index, binary := fl.String("index", "", "INDEX.tsv"), fl.String("binary", "", "the built binary")
		label := fl.String("label", "", "the image's licences label: fails unless the index gives the same")
		if err := fl.Parse(args[1:]); err != nil {
			return err
		}
		info, err := buildinfo.ReadFile(*binary)
		if err != nil {
			return err
		}
		err = check(*index, info)
		if set(fl, "label") {
			err = errors.Join(err, checkLabel(*index, *label))
		}
		return err
	}
	return fmt.Errorf("unknown command %q", args[0])
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "licences: FAIL:")
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
