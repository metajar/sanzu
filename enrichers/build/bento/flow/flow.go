// Package flow registers the `sanzu_flow` batch processor: the native (Go) form of the Connect
// pipeline's hot path. For each flows-raw record it does what the Bloblang path
// (connect/processors/flow.yaml, resource flow_bloblang) does: protobuf decode, the normalize
// mapping, enrich_exporter, enrich_interface, enrich_geoip, enrich_prefix, enrich_plugins and
// compact, and writes the same row bytes, the same enrich_missing and the same sanzu_enrich_*
// metric calls, from the same data files.
//
// It never imitates an error: a record it does not model exactly (a decode or normalize failure,
// an encoding goflow2 does not write, a value normalize would reject, unexpected metadata, an
// unusual data record, a data file in a shape it does not read) is handed to the `fallback`
// processors (the Bloblang path) as it arrived. Error text, DLQ bytes, sanzu_raw and metrics of
// those records are therefore the Bloblang path's own. sanzu_flow_fallback_total{reason} counts
// them.
//
// A data file that is missing or corrupt (its enrich_*_core cannot be built) is handled here, as
// the resource's guard does it: the flow is flagged ("<name>" in enrich_missing) and counted
// (lookups, misses, errors +1), without the Bloblang path's cost of trying to build the core
// again for every flow. Like Connect, it tries again when the file changes, and enriches once the
// core builds.
//
// enrichers/build/connect/flow is the same package for Redpanda Connect: keep the two in step (the diff is
// the import paths and this comment).
package flow

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/warpstreamlabs/bento/public/service"
)

// ProcessorName is the component name used in connect/processors/flow.yaml.
const ProcessorName = "sanzu_flow"

func spec() *service.ConfigSpec {
	str := func(name, def, desc string) *service.ConfigField {
		return service.NewStringField(name).Default(def).Description(desc)
	}
	return service.NewConfigSpec().
		Summary("Decodes, normalizes and enriches goflow2 records into sanzu.flows rows (the native form of flow_bloblang).").
		Description("Writes the row bytes the Bloblang path writes. Records it does not model exactly go through `fallback` unchanged.").
		Fields(
			str("exporters", "/connect/data/gen/exporters.blobl", "enrich_exporter's lookup file."),
			str("exporters_meta", "/connect/data/gen/exporters_meta.blobl", "enrich_exporter's meta file."),
			str("interfaces", "/connect/data/gen/interfaces.blobl", "enrich_interface's lookup file."),
			str("interfaces_meta", "/connect/data/gen/interfaces_meta.blobl", "enrich_interface's meta file."),
			str("geoip_db", "/connect/data/gen/geoip.mmdb", "enrich_geoip's database (GEOIP_DB)."),
			str("geoip_db_epoch", "", "GEOIP_DB_EPOCH (empty: geoip_meta's epoch)."),
			str("geoip_meta", "/connect/data/gen/geoip.blobl", "enrich_geoip's meta and class file."),
			str("prefixes_db", "/connect/data/gen/prefixes.mmdb", "enrich_prefix's database."),
			str("prefixes_meta", "/connect/data/gen/prefixes.blobl", "enrich_prefix's meta and external file."),
			service.NewProcessorListField("plugins").Default([]any{}).
				Description("Run on the native rows (as enrich_plugins runs inside the Bloblang path's try)."),
			service.NewProcessorListField("fallback").
				Description("The Bloblang path, for records the native path does not model; must keep the batch size."),
		)
}

func init() {
	if err := service.RegisterBatchProcessor(ProcessorName, spec(), newProc); err != nil {
		panic(err)
	}
}

var (
	procNames = [4]string{"exporter", "interface", "geoip", "prefix"}
	cores     = [4]string{"enrich_exporter_core", "enrich_interface_core", "enrich_geoip_core", "enrich_prefix_core"}
)

type proc struct {
	paths             paths
	res               *service.Resources
	cur               atomic.Pointer[data] // nil until the first batch
	mu                sync.Mutex           // held while a new snapshot is made
	plugins, fallback []*service.OwnedProcessor
	lookups, misses   *service.MetricCounter
	errs, sdefault    *service.MetricCounter
	age               *service.MetricGauge
	fallbackN         *service.MetricCounter
	counters          [4]atomic.Int64 // counter() of each enrich_*_core mapping
	pool              sync.Pool
	now               func() int64
}

func newProc(conf *service.ParsedConfig, res *service.Resources) (service.BatchProcessor, error) {
	var p paths
	for _, f := range []struct {
		name string
		dst  *string
	}{
		{"exporters", &p.Exporters}, {"exporters_meta", &p.ExportersMeta},
		{"interfaces", &p.Interfaces}, {"interfaces_meta", &p.InterfacesMeta},
		{"geoip_db", &p.GeoIPDB}, {"geoip_db_epoch", &p.GeoIPEpoch}, {"geoip_meta", &p.GeoIPMeta},
		{"prefixes_db", &p.PrefixesDB}, {"prefixes_meta", &p.PrefixesMeta},
	} {
		v, err := conf.FieldString(f.name)
		if err != nil {
			return nil, err
		}
		*f.dst = v
	}
	plugins, err := conf.FieldProcessorList("plugins")
	if err != nil {
		return nil, err
	}
	fallback, err := conf.FieldProcessorList("fallback")
	if err != nil {
		return nil, err
	}
	if len(fallback) == 0 {
		return nil, fmt.Errorf("%s: fallback must name the Bloblang path", ProcessorName)
	}
	m := res.Metrics()
	pr := &proc{
		paths:     p,
		res:       res,
		plugins:   plugins,
		fallback:  fallback,
		lookups:   m.NewCounter("sanzu_enrich_lookups_total", "processor"),
		misses:    m.NewCounter("sanzu_enrich_misses_total", "processor"),
		errs:      m.NewCounter("sanzu_enrich_errors_total", "processor"),
		sdefault:  m.NewCounter("sanzu_enrich_sampling_default_total", "processor"),
		age:       m.NewGauge("sanzu_enrich_data_age_seconds", "processor"),
		fallbackN: m.NewCounter("sanzu_flow_fallback_total", "reason"),
		now:       func() int64 { return time.Now().Unix() },
	}
	pr.pool.New = func() any { return &scratch{} }
	// Never fail on data here: a resource that fails to build errors every flow (DLQ). The data
	// is read at the first batch, when the Bloblang cores would be built (snapshot).
	return pr, nil
}

// stamp is what changes when a data file is replaced: existence, size, modification time.
type stamp struct {
	ok        bool
	size, mod int64
}

func stamps(files []string) []stamp {
	st := make([]stamp, len(files))
	for i, f := range files {
		if fi, err := os.Stat(f); err == nil {
			st[i] = stamp{true, fi.Size(), fi.ModTime().UnixNano()}
		}
	}
	return st
}

func changed(old []stamp, files []string) bool {
	for i, f := range files {
		fi, err := os.Stat(f)
		now := stamp{}
		if err == nil {
			now = stamp{true, fi.Size(), fi.ModTime().UnixNano()}
		}
		if now != old[i] {
			return true
		}
	}
	return false
}

// snapshot returns the current data. The first call reads each enricher's data; when that fails
// it builds the enricher's enrich_*_core (probeCore) to tell a broken file from one in another
// shape. Later calls look again only at an enricher whose core failed to build, when one of its
// data files changed (as Connect tries the core again on every use: a repaired file is picked
// up, a healthy one is never read again).
func (p *proc) snapshot(ctx context.Context) *data {
	d := p.cur.Load()
	if d != nil && !p.retry(d) {
		return d
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	cur := p.cur.Load()
	if cur != nil && !p.retry(cur) {
		return cur
	}
	next := &data{}
	if cur != nil {
		*next = *cur
	}
	log := p.res.Logger()
	for i := range cores {
		files := p.paths.files(i)
		if cur != nil && (cur.mode[i] != modeBroken || !changed(cur.stamps[i], files)) {
			continue
		}
		if cur == nil && !hasResource(p.res, "enrich_"+procNames[i]) {
			next.mode[i] = modeAbsent // fixed by the config: never looked at again
			log.Infof("%s: no resource enrich_%s, %s enrichment off (as in the Bloblang form)", ProcessorName, procNames[i], procNames[i])
			continue
		}
		st := stamps(files) // before reading: a change during it is seen next time
		// Data the native path reads (the generated files, exactly) builds the core too, so the
		// core is built only when it does not: to tell a broken file (the core fails: flag and
		// count, as its guard does) from one in another shape (the Bloblang path's flows). The
		// cores hold the same tables again: never build them for nothing.
		if lerr := load(i, p.paths, next); lerr != nil {
			if err := probeCore(ctx, p.res, cores[i]); err != nil {
				next.mode[i], next.stamps[i] = modeBroken, st
				log.Warnf("%s: %s cannot be built (data file missing or corrupt), flows are flagged %q: %v", ProcessorName, cores[i], procNames[i], err)
				continue
			}
			next.mode[i], next.stamps[i] = modeFile, nil
			log.Warnf("%s: %s data not read natively, its flows take the Bloblang path: %v", ProcessorName, procNames[i], lerr)
			continue
		}
		next.mode[i], next.stamps[i] = modeOK, nil
		if cur != nil {
			log.Infof("%s: %s built, %s enrichment resumed", ProcessorName, cores[i], procNames[i])
		}
	}
	p.cur.Store(next)
	return next
}

// retry: an enricher's core failed to build and one of its data files has changed since.
func (p *proc) retry(d *data) bool {
	for i, m := range d.mode {
		if m == modeBroken && changed(d.stamps[i], p.paths.files(i)) {
			return true
		}
	}
	return false
}

func (p *proc) ProcessBatch(ctx context.Context, batch service.MessageBatch) ([]service.MessageBatch, error) {
	d := p.snapshot(ctx)
	for _, m := range d.mode {
		if m == modeFile {
			p.fallbackN.Incr(int64(len(batch)), reasonDataFile)
			return service.ExecuteProcessors(ctx, p.fallback, batch)
		}
	}
	s := p.pool.Get().(*scratch)
	defer p.pool.Put(s)
	s.d = d

	out := make(service.MessageBatch, len(batch))
	var good, bad service.MessageBatch
	var goodIdx, badIdx []int
	rows := s.rows[:0]
	ends := s.ends[:0]
	for i, m := range batch {
		reason := reasonErrored
		if m.GetError() == nil {
			if raw, err := m.AsBytes(); err != nil {
				reason = reasonDecode
			} else {
				pv, hp := m.MetaGetMut("kafka_partition")
				ov, ho := m.MetaGetMut("kafka_offset")
				reason = p.build(s, raw, pv, hp, ov, ho)
			}
		}
		if reason != "" {
			p.fallbackN.Incr(1, reason)
			bad = append(bad, m)
			badIdx = append(badIdx, i)
			continue
		}
		p.apply(s)
		rows = append(rows, s.row...)
		ends = append(ends, len(rows))
		good = append(good, m)
		goodIdx = append(goodIdx, i)
	}
	p.flush(s)
	// one allocation for the batch's rows (they are held and released together)
	arena := make([]byte, len(rows))
	copy(arena, rows)
	start := 0
	for k, m := range good {
		m.SetBytes(arena[start:ends[k]:ends[k]])
		start = ends[k]
	}
	s.rows, s.ends = rows, ends

	if len(good) > 0 {
		if len(p.plugins) > 0 && !skipPlugins(p.res) {
			res, err := run(ctx, p.plugins, good, "plugins")
			if err != nil {
				return nil, err
			}
			good = res
		}
		for k, m := range good {
			// compact: `root = content()` (serializes a row a plugin turned structured)
			b, err := m.AsBytes()
			if err == nil {
				m.SetBytes(b)
			}
			out[goodIdx[k]] = m
		}
	}
	if len(bad) > 0 {
		res, err := run(ctx, p.fallback, bad, "fallback")
		if err != nil {
			return nil, err
		}
		for k, m := range res {
			out[badIdx[k]] = m
		}
	}
	return []service.MessageBatch{out}, nil
}

// run executes processors that must return every message, in order.
func run(ctx context.Context, procs []*service.OwnedProcessor, in service.MessageBatch, what string) (service.MessageBatch, error) {
	batches, err := service.ExecuteProcessors(ctx, procs, in)
	if err != nil {
		return nil, err
	}
	if len(batches) == 1 && len(batches[0]) == len(in) {
		return batches[0], nil
	}
	var res service.MessageBatch
	for _, b := range batches {
		res = append(res, b...)
	}
	if len(res) != len(in) {
		return nil, fmt.Errorf("%s: %s returned %d messages for %d", ProcessorName, what, len(res), len(in))
	}
	return res, nil
}

// Counters of one enrich_* resource, summed over a batch (index into scratch.cnt).
const (
	cLookups = iota
	cMisses
	cErrors
	cDefault
)

// apply records the metric calls the four enrich_* resources make for one flow: counter
// increments are summed per batch (flush; a series an Incr(0) would create is created), the age
// gauge is set at once, as the resource does.
func (p *proc) apply(s *scratch) {
	for i := range s.st {
		st := s.st[i]
		if s.counter[i] && p.counters[i].Add(1)%1000 == 1 {
			// counter() % 1000 == 1: the age-refresh case (miss 0, error 0)
			switch i {
			case 0:
				st = stage{kind: mFull, looked: 1, def: st.def}
			case 1:
				looked := int64(1)
				if st.kind == mNone {
					looked = 0
				}
				st = stage{kind: mFull, looked: looked}
			default:
				st = stage{kind: mFull, looked: 1}
			}
		} else if st.kind == mFull && i != 1 {
			st.looked = 1
		}
		c, t := &s.cnt[i], &s.touched[i]
		switch st.kind {
		case mPlain:
			c[cLookups]++
			t[cLookups] = true
		case mDefault:
			c[cLookups]++
			c[cDefault]++
			t[cLookups], t[cDefault] = true, true
		case mFull:
			c[cLookups] += st.looked
			c[cMisses] += st.miss
			c[cErrors] += st.err
			t[cLookups], t[cMisses], t[cErrors] = true, true, true
			if i == 0 {
				c[cDefault] += st.def
				t[cDefault] = true
			}
			p.setAge(s.d, i)
		case mBroken: // the guard's catch: lookups, misses, errors +1 (no age)
			c[cLookups]++
			c[cMisses]++
			c[cErrors]++
			t[cLookups], t[cMisses], t[cErrors] = true, true, true
		}
	}
}

// flush makes the batch's counter increments.
func (p *proc) flush(s *scratch) {
	for i := range s.cnt {
		for j, m := range [4]*service.MetricCounter{p.lookups, p.misses, p.errs, p.sdefault} {
			if s.touched[i][j] {
				m.Incr(s.cnt[i][j], procNames[i])
			}
		}
	}
	s.cnt, s.touched = [4][4]int64{}, [4][4]bool{}
}

// setAge sets sanzu_enrich_data_age_seconds as `metric: {type: gauge, value: '${! age }'}` does
// with age = timestamp_unix() - epoch (Bloblang arithmetic, string form, then the metric
// processor's number parsing: negative values are dropped).
func (p *proc) setAge(d *data, i int) {
	var epoch any
	switch i {
	case 0:
		epoch = d.exporterEpoch
	case 1:
		epoch = d.interfaceEpoch
	case 2:
		epoch = d.geoEpoch
	default:
		epoch = d.prefEpoch
	}
	now := p.now()
	var str string
	switch e := epoch.(type) {
	case int64:
		str = strconv.FormatInt(now-e, 10)
	case float64:
		str = strconv.FormatFloat(float64(now)-e, 'g', -1, 64)
	default:
		return
	}
	if v, err := strconv.ParseInt(str, 10, 64); err == nil {
		if v >= 0 {
			p.age.Set(v, procNames[i])
		}
		return
	}
	f, err := strconv.ParseFloat(str, 64)
	if err != nil || f < 0 {
		return
	}
	p.age.SetFloat64(f, procNames[i])
}

func (p *proc) Close(ctx context.Context) error {
	for _, ps := range [][]*service.OwnedProcessor{p.plugins, p.fallback} {
		for _, o := range ps {
			_ = o.Close(ctx)
		}
	}
	if d := p.cur.Load(); d != nil {
		d.Close() // the readers of every snapshot (a reader is opened once, by the snapshot that reads it)
	}
	return nil
}
