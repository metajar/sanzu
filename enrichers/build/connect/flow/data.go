package flow

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"net"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/oschwald/geoip2-golang"
	"github.com/redpanda-data/benthos/v4/public/bloblang"
)

// Paths of the data files, as the four enrich_* resources (connect/processors/*.yaml) read them.
type paths struct {
	Exporters, ExportersMeta   string
	Interfaces, InterfacesMeta string
	GeoIPDB, GeoIPEpoch        string // GEOIP_DB, GEOIP_DB_EPOCH (as given, "" = from GeoIPMeta)
	GeoIPMeta                  string // gen/geoip.blobl: geoip_meta, geoip_class
	PrefixesDB, PrefixesMeta   string // gen/prefixes.mmdb, gen/prefixes.blobl: prefixes_meta, prefixes_external
}

type exporterEnt struct {
	name, site, role, rate string
}

type ifaceEnt struct {
	name, desc, boundary string
	speed                uint64
}

// data is a snapshot of the enrichment data and of each enrich_* resource's state (mode).
// An enricher's data is read once, when its Bloblang core is first built, as the core reads it;
// a snapshot is never changed, the next one replaces it (proc.snapshot).
type data struct {
	mode           [4]uint8   // modeOK, modeBroken, modeFile, modeAbsent (index: exporter, interface, geoip, prefix)
	stamps         [4][]stamp // modeBroken: the data files as they were when the core failed to build
	exporters      map[string]exporterEnt
	exporterEpoch  any // int64 or float64, as Bloblang evaluates the meta literal
	interfaces     map[string]ifaceEnt
	interfaceEpoch any
	geoClass       map[string]any
	geoEpoch       any
	geoDB          *geoip2.Reader
	prefExternal   map[string]any
	prefEpoch      any
	prefDB         *geoip2.Reader
}

const (
	modeOK     = iota // native reads the data: flows enriched here
	modeBroken        // the core cannot be built (data file missing or corrupt): flows flagged and counted as its guard does
	modeFile          // the core is built, but native does not read its data file: flows take the fallback
	modeAbsent        // no enrich_<name> resource (the processor was removed): not run, as in the Bloblang form
)

func (d *data) Close() {
	if d.geoDB != nil {
		d.geoDB.Close()
	}
	if d.prefDB != nil {
		d.prefDB.Close()
	}
}

// The generated lookup files (connect/data/tools/build_*.py). The native path reads their
// literal with Bloblang and implements the expression around it; with a file in any other shape
// (that the core still builds from) the enricher's flows take the Bloblang path (modeFile).
var (
	reExporters  = templateRe("exporters_lookup", `\.get\(this\)`)
	reInterfaces = templateRe("interfaces_lookup", `\.get\(this\)`)
	reGeoClass   = regexp.MustCompile(`(?s)\nmap geoip_class \{\n  root = (\{.*?\n  \})\.get\(if this\.has_prefix\("::ffff:"\) \{ this\.slice\(6, 10\)\.replace_all\("\.", "~1"\) \} else \{ this\.slice\(0, 2\) \}\)\n\}\n`)
	rePrefExt    = regexp.MustCompile(`(?s)\nmap prefixes_external \{\n  root = (\{.*?\n  \})\.get\(if this\.has_prefix\("::ffff:"\) \{ this\.slice\(6, 10\)\.replace_all\("\.", "~1"\) \} else \{ this\.slice\(0, 3\) \}\) == true\n\}\n`)
)

func templateRe(name, access string) *regexp.Regexp {
	return regexp.MustCompile(`(?s)^(?:#[^\n]*\n)*map ` + name + ` \{\n  root = (\{.*\})` + access + `\n\}\n?$`)
}

func quote(path string) string { return strconv.Quote(path) }

func parse(m string) (*bloblang.Executor, error) { return bloblang.Parse(m) }

func query(m string, in any) (any, error) {
	e, err := parse(m)
	if err != nil {
		return nil, err
	}
	return e.Query(in)
}

// literal evaluates the `{...}` literal matched by re in file (Bloblang parses it: same keys, same
// string unescaping as the cores).
func literal(file string, re *regexp.Regexp) (map[string]any, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	m := re.FindSubmatch(b)
	if m == nil {
		return nil, fmt.Errorf("%s: not in the generated layout the native path reads", file)
	}
	v, err := query("root = "+string(m[1]), nil)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%s: literal is %T, not an object", file, v)
	}
	return obj, nil
}

// epoch evaluates `<expr>` in a mapping importing file; the result must be a number the age
// arithmetic (timestamp_unix() - epoch) takes as Bloblang does: int64 or float64.
func epoch(expr string, in any, files ...string) (any, error) {
	var sb strings.Builder
	for _, f := range files {
		sb.WriteString("import " + quote(f) + "\n")
	}
	sb.WriteString("root = " + expr)
	v, err := query(sb.String(), in)
	if err != nil {
		return nil, err
	}
	switch v.(type) {
	case int64, float64:
		return v, nil
	}
	return nil, fmt.Errorf("epoch is %T (%v), want a number", v, v)
}

// load reads enricher i's data into d (on error d keeps none of it).
func load(i int, p paths, d *data) error {
	switch i {
	case 0:
		return loadExporters(p, d)
	case 1:
		return loadInterfaces(p, d)
	case 2:
		return loadGeoIP(p, d)
	}
	return loadPrefixes(p, d)
}

// files are the data files enricher i's core reads.
func (p paths) files(i int) []string {
	switch i {
	case 0:
		return []string{p.Exporters, p.ExportersMeta}
	case 1:
		return []string{p.Interfaces, p.InterfacesMeta}
	case 2:
		return []string{p.GeoIPMeta, p.GeoIPDB}
	}
	return []string{p.PrefixesMeta, p.PrefixesDB}
}

func loadExporters(p paths, d *data) error {
	lit, err := literal(p.Exporters, reExporters)
	if err != nil {
		return err
	}
	m := make(map[string]exporterEnt, len(lit))
	for k, v := range lit {
		s, isStr := v.(string)
		if !isStr {
			return fmt.Errorf("%s: value of %q is %T, not a string", p.Exporters, k, v)
		}
		f := strings.Split(s, "|")
		if len(f) != 4 {
			return fmt.Errorf("%s: value of %q has %d fields, want 4", p.Exporters, k, len(f))
		}
		if f[3] != "" {
			if _, err := strconv.ParseInt(f[3], 0, 64); err != nil {
				return fmt.Errorf("%s: rate of %q: %w", p.Exporters, k, err)
			}
		}
		m[k] = exporterEnt{f[0], f[1], f[2], f[3]}
	}
	ep, err := epoch(`null.apply("exporters_meta").epoch`, nil, p.ExportersMeta)
	if err != nil {
		return fmt.Errorf("%s: %w", p.ExportersMeta, err)
	}
	if err := selfCheckLookup(p.Exporters, "exporters_lookup", lit); err != nil {
		return err
	}
	d.exporters, d.exporterEpoch = m, ep
	return nil
}

func loadInterfaces(p paths, d *data) error {
	lit, err := literal(p.Interfaces, reInterfaces)
	if err != nil {
		return err
	}
	m := make(map[string]ifaceEnt, len(lit))
	for k, v := range lit {
		s, isStr := v.(string)
		if !isStr {
			return fmt.Errorf("%s: value of %q is %T, not a string", p.Interfaces, k, v)
		}
		f := strings.Split(s, "|")
		if len(f) != 4 {
			return fmt.Errorf("%s: value of %q has %d fields, want 4", p.Interfaces, k, len(f))
		}
		speed, err := strconv.ParseUint(f[2], 0, 64) // = Bloblang .uint64() of a string
		if err != nil {
			return fmt.Errorf("%s: speed of %q: %w", p.Interfaces, k, err)
		}
		m[k] = ifaceEnt{f[0], f[1], f[3], speed}
	}
	ep, err := epoch(`null.apply("interfaces_meta").epoch`, nil, p.InterfacesMeta)
	if err != nil {
		return fmt.Errorf("%s: %w", p.InterfacesMeta, err)
	}
	if err := selfCheckLookup(p.Interfaces, "interfaces_lookup", lit); err != nil {
		return err
	}
	d.interfaces, d.interfaceEpoch = m, ep
	return nil
}

// loadGeoIP: the class literal, the epoch rule of geoip.yaml, the DB (as geoip_asn opens it).
func loadGeoIP(p paths, d *data) error {
	class, err := literal(p.GeoIPMeta, reGeoClass)
	if err != nil {
		return err
	}
	ep, err := epoch(`if this == "" { null.apply("geoip_meta").epoch } else { this.number().catch(null.apply("geoip_meta").epoch) }`,
		p.GeoIPEpoch, p.GeoIPMeta)
	if err != nil {
		return fmt.Errorf("%s: %w", p.GeoIPMeta, err)
	}
	if err := selfCheckBucket(p.GeoIPMeta, "geoip_class", func(t string) any { return class[geoBucket(t)] }); err != nil {
		return err
	}
	db, err := geoip2.Open(p.GeoIPDB)
	if err != nil {
		return err
	}
	d.geoClass, d.geoEpoch, d.geoDB = class, ep, db
	return nil
}

func loadPrefixes(p paths, d *data) error {
	ext, err := literal(p.PrefixesMeta, rePrefExt)
	if err != nil {
		return err
	}
	ep, err := epoch(`null.apply("prefixes_meta").epoch`, nil, p.PrefixesMeta)
	if err != nil {
		return fmt.Errorf("%s: %w", p.PrefixesMeta, err)
	}
	if err := selfCheckBucket(p.PrefixesMeta, "prefixes_external", func(t string) any { return ext[prefBucket(t)] == true }); err != nil {
		return err
	}
	db, err := geoip2.Open(p.PrefixesDB)
	if err != nil {
		return err
	}
	d.prefExternal, d.prefEpoch, d.prefDB = ext, ep, db
	return nil
}

// geoBucket and prefBucket are the keys of geoip_class / prefixes_external for an address text
// as normalize writes it ("::", "::ffff:a.b.c.d" or 8 groups of 4 hex digits): the get() path
// with "." escaped is the plain text, and none of these texts holds "~".
func geoBucket(t string) string {
	if strings.HasPrefix(t, "::ffff:") {
		return t[6:10]
	}
	return t[:min(2, len(t))]
}

func prefBucket(t string) string {
	if strings.HasPrefix(t, "::ffff:") {
		return t[6:10]
	}
	return t[:min(3, len(t))]
}

// probeAddrs are address texts covering every bucket form, for the start-up self-checks.
func probeAddrs() []string {
	rnd := rand.New(rand.NewSource(1))
	out := []string{"::"}
	var b [16]byte
	for i := 0; i < 1500; i++ {
		rnd.Read(b[:])
		switch i % 3 {
		case 0:
			out = append(out, string(appendIP(nil, b[:4])))
		case 1:
			out = append(out, string(appendIP(nil, b[:])))
		default: // first octet / group swept, mapped and special forms
			x := b
			x[0] = byte(i / 3)
			out = append(out, string(appendIP(nil, x[:4])))
			x[1] = byte(i)
			out = append(out, string(appendIP(nil, x[:])))
			m := [16]byte{10: 0xff, 11: 0xff, 12: x[0], 13: x[1], 14: x[2], 15: x[3]}
			out = append(out, string(appendIP(nil, m[:])))
		}
	}
	return out
}

// selfCheckBucket compares the native bucket lookup with the file's own map on probe addresses.
func selfCheckBucket(file, mapName string, native func(string) any) error {
	e, err := parse("import " + quote(file) + "\nroot = this.apply(" + quote(mapName) + ")")
	if err != nil {
		return fmt.Errorf("%s: %w", file, err)
	}
	for _, t := range probeAddrs() {
		want, err := e.Query(t)
		if err != nil {
			return fmt.Errorf("%s: %s(%q): %w", file, mapName, t, err)
		}
		if got := native(t); !sameScalar(got, want) {
			return fmt.Errorf("%s: %s(%q) is %v, the native lookup gives %v", file, mapName, t, want, got)
		}
	}
	return nil
}

// selfCheckLookup runs the file's lookup map the way the core calls it (escaped get() path) on
// every key (up to 20,000) and some misses, against the literal the native path uses.
func selfCheckLookup(file, mapName string, lit map[string]any) error {
	e, err := parse("import " + quote(file) + "\nroot = this.replace_all(\"~\", \"~0\").replace_all(\".\", \"~1\").apply(" + quote(mapName) + ")")
	if err != nil {
		return fmt.Errorf("%s: %w", file, err)
	}
	keys := make([]string, 0, len(lit))
	for k := range lit {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if len(keys) > 20000 {
		step := len(keys) / 20000
		sub := keys[:0:0]
		for i := 0; i < len(keys); i += step {
			sub = append(sub, keys[i])
		}
		keys = sub
	}
	keys = append(keys, "::", "::ffff:0.0.0.0", "::ffff:0.0.0.0/1", "0000:0000:0000:0000:0000:0000:0000:0000")
	for _, k := range keys {
		want, err := e.Query(k)
		if err != nil {
			return fmt.Errorf("%s: %s(%q): %w", file, mapName, k, err)
		}
		if got := lit[k]; !sameScalar(got, want) {
			return fmt.Errorf("%s: %s(%q) is %v, the native lookup gives %v", file, mapName, k, want, got)
		}
	}
	return nil
}

func sameScalar(a, b any) bool {
	switch a.(type) {
	case nil, string, bool:
		return a == b
	}
	return false
}

// asnRec is a geoip_asn result as the core sees it: the reader's record through
// json.Marshal + json.Decoder.UseNumber (connect's maxmind method).
type asnRec struct {
	num uint64 // AutonomousSystemNumber (a json.Number in Bloblang: same digits)
	org string // AutonomousSystemOrganization
}

// asn looks an address up like `text.geoip_asn(path)`: ip is what net.ParseIP(text) returns for
// the text normalize wrote.
func asn(db *geoip2.Reader, ip net.IP) (asnRec, error) {
	r, err := db.ASN(ip)
	if err != nil {
		return asnRec{}, err
	}
	org := r.AutonomousSystemOrganization
	if !utf8.ValidString(org) { // the JSON round trip replaces invalid bytes
		b, err := json.Marshal(org)
		if err != nil {
			return asnRec{}, err
		}
		if err := json.Unmarshal(b, &org); err != nil {
			return asnRec{}, err
		}
	}
	return asnRec{uint64(r.AutonomousSystemNumber), org}, nil
}
