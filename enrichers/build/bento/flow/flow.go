// Package flow registers the `sanzu_flow` batch processor: the native (Go) form of the Connect
// pipeline's hot path. For each flows-raw record it does what the Bloblang path
// (connect/processors/flow.yaml, resource flow_bloblang) does: protobuf decode, the normalize
// mapping, enrich_exporter, enrich_interface, enrich_geoip, enrich_prefix, enrich_plugins and
// compact, and writes the same row bytes, the same enrich_missing and the same sanzu_enrich_*
// metric calls, from the same data files.
//
// It never imitates an error: a record it does not model exactly (a decode or normalize failure,
// an encoding goflow2 does not write, a value normalize would reject, unexpected metadata, an
// unusual data record), and every record when a data file was unusable at start, is handed to the
// `fallback` processors (the Bloblang path) as it arrived. Error text, DLQ bytes, sanzu_raw and
// metrics of those records are therefore the Bloblang path's own. sanzu_flow_fallback_total
// {reason} counts them.
//
// enrichers/build/connect/flow is the same package for Redpanda Connect: keep the two in step (the diff is
// the import paths and this comment).
package flow

import (
	"context"
	"fmt"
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

var procNames = [4]string{"exporter", "interface", "geoip", "prefix"}

type proc struct {
	data              *data // nil: degraded, everything takes the fallback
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
	// Never fail on data: a failed resource would error every flow (DLQ). Like the Bloblang cores,
	// the data is read once here; unusable data = every flow takes the Bloblang path, which flags
	// and counts them as it always has.
	if pr.data, err = loadData(p); err != nil {
		res.Logger().Warnf("%s: native path off, every flow takes the Bloblang path: %v", ProcessorName, err)
		pr.data = nil
	}
	return pr, nil
}

func (p *proc) ProcessBatch(ctx context.Context, batch service.MessageBatch) ([]service.MessageBatch, error) {
	if p.data == nil {
		p.fallbackN.Incr(int64(len(batch)), reasonDegraded)
		return service.ExecuteProcessors(ctx, p.fallback, batch)
	}
	s := p.pool.Get().(*scratch)
	defer p.pool.Put(s)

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
		if len(p.plugins) > 0 {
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
			p.setAge(i)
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
func (p *proc) setAge(i int) {
	var epoch any
	switch i {
	case 0:
		epoch = p.data.exporterEpoch
	case 1:
		epoch = p.data.interfaceEpoch
	case 2:
		epoch = p.data.geoEpoch
	default:
		epoch = p.data.prefEpoch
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
	if p.data != nil {
		p.data.Close()
	}
	return nil
}
