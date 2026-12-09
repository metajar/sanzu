package sdk

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type engineRuntime struct {
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	order   []runner // dependency order
	columns []Column
	log     Logger
	clock   func() time.Time

	gated     atomic.Bool
	gateOnce  sync.Once
	gateStart time.Time
	checked   chan struct{} // nil without a schema check
	closeOnce sync.Once
}

// schemaGateWait bounds the first batch's wait for the first column check.
const schemaGateWait = 10 * time.Second

func newRuntime(opts RuntimeOptions) (Runtime, error) {
	if opts.Logger == nil {
		opts.Logger = nopLogger{}
	}
	if opts.Env == nil {
		opts.Env = os.Getenv
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	entries, err := loadConfig(opts.Dir, opts.Env)
	if err != nil {
		return nil, fmt.Errorf("sdk: %w", err)
	}
	if _, err := os.Stat(opts.Dir); err != nil {
		opts.Logger.Warnf("enrichers: no configuration directory %q: nothing is enabled", opts.Dir)
	}
	names, err := dependencyOrder(entries)
	if err != nil {
		return nil, fmt.Errorf("sdk: %w", err)
	}

	r := &engineRuntime{log: opts.Logger, clock: opts.Now}
	r.ctx, r.cancel = context.WithCancel(context.Background())
	metrics := newMetricSet(opts.Metrics)
	type output struct {
		in      *instance
		binding int
	}
	owner := map[string]output{}
	for _, n := range names {
		e := entries[n]
		in := e.instance(opts.Logger, metrics, opts.Now)
		for i := range in.bound {
			for j := range in.bound[i].keys {
				k := &in.bound[i].keys[j]
				if up, ok := owner[k.col]; ok {
					k.setProducer(up.in.name)
					k.upstream, k.upBinding = up.in, up.binding
				}
			}
		}
		for i := range in.bound {
			for _, col := range in.bound[i].cols {
				owner[col] = output{in, i}
			}
		}
		r.columns = append(r.columns, e.def.columns(e.bindings)...)
		run := e.def.create(in, e.cfg)
		if in.degraded != "" {
			in.log.Errorf("enricher %s is degraded, flows are flagged %s: %s", n, in.flagUn, in.degraded)
		}
		r.order = append(r.order, run)
	}
	for _, e := range r.order {
		e.start(r.ctx, &r.wg)
		e.observe(opts.Now().UnixNano())
	}
	if opts.ClickHouse != nil && len(r.order) > 0 {
		r.checked = make(chan struct{})
		ch := *opts.ClickHouse
		log := redactingLogger{opts.Logger, []string{ch.Password}}
		r.wg.Add(1)
		go func() {
			defer r.wg.Done()
			r.schemaLoop(r.ctx, ch, log, r.checked)
		}()
	}
	if len(r.order) > 0 {
		r.wg.Add(1)
		go func() {
			defer r.wg.Done()
			r.observeLoop()
		}()
	}
	return r, nil
}

// instance builds the untyped state of one configured enricher.
func (e *entryConfig) instance(log Logger, m *metricSet, clock func() time.Time) *instance {
	in := newInstance(e.def, e.settings, e.bindings, redactingLogger{log, e.secrets}, m, clock)
	if len(e.problems) > 0 {
		in.degrade(strings.Join(e.problems, "; "))
	}
	// Secrets marshal redacted, so they never enter the hash.
	data, err := json.Marshal([]any{e.cfg.Interface(), e.bindings, e.def.fingerprint})
	if err != nil {
		data = []byte(err.Error())
	}
	in.configHash = string(data)
	return in
}

// dependencyOrder sorts the enabled enrichers so that one keyed on another's
// output runs after it. Names break ties.
func dependencyOrder(entries map[string]*entryConfig) ([]string, error) {
	var names []string
	for n, e := range entries {
		if e.enabled {
			names = append(names, n)
		}
	}
	slices.Sort(names)
	owner := map[string]string{}
	for _, n := range names {
		for _, c := range entries[n].def.columns(entries[n].bindings) {
			owner[c.Name] = n
		}
	}
	deps := map[string][]string{}
	for _, n := range names {
		for _, b := range entries[n].bindings {
			for _, col := range b.Key {
				if o := owner[col]; o != "" && !slices.Contains(deps[n], o) {
					deps[n] = append(deps[n], o)
				}
			}
		}
	}
	var order []string
	placed := map[string]bool{}
	for len(order) < len(names) {
		progressed := false
		for _, n := range names {
			if placed[n] || slices.ContainsFunc(deps[n], func(d string) bool { return !placed[d] }) {
				continue
			}
			order = append(order, n)
			placed[n], progressed = true, true
			break
		}
		if !progressed {
			var stuck []string
			for _, n := range names {
				if !placed[n] {
					stuck = append(stuck, n)
				}
			}
			return nil, fmt.Errorf("dependency cycle between enrichers: %s", strings.Join(stuck, ", "))
		}
	}
	return order, nil
}

func (r *engineRuntime) observeLoop() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-t.C:
			r.observe()
		}
	}
}

func (r *engineRuntime) observe() {
	defer r.recovered()
	now := r.clock().UnixNano()
	for _, e := range r.order {
		e.base().guard("reporting", func() { e.observe(now) })
	}
}

func (r *engineRuntime) recovered() {
	if p := recover(); p != nil {
		r.log.Errorf("enrichers: recovered from a panic: %v", p)
	}
}

// gate holds the first batches until listed tables are loaded (or preload_wait
// passes): waiting costs latency, enriching too early costs accuracy.
func (r *engineRuntime) gate(ctx context.Context) {
	r.gateOnce.Do(func() { r.gateStart = time.Now() })
	// await reports false if the caller or the runtime gave up.
	await := func(done <-chan struct{}, limit time.Duration, late func()) bool {
		select {
		case <-done:
			return true
		default:
		}
		timer := time.NewTimer(time.Until(r.gateStart.Add(limit)))
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			late()
		case <-ctx.Done():
			return false
		case <-r.ctx.Done():
			return false
		}
		return true
	}
	if r.checked != nil && !await(r.checked, schemaGateWait, func() {}) {
		return
	}
	for _, e := range r.order {
		in := e.base()
		done := e.ready()
		if done == nil || in.degraded != "" {
			continue
		}
		if !await(done, in.settings.PreloadWait, func() {
			in.log.Warnf("enricher %s: no complete list after %s: unknown keys are flagged %s until there is one", in.name, in.settings.PreloadWait, in.flagUn)
		}) {
			return
		}
	}
	r.gated.Store(true)
}

func (r *engineRuntime) ProcessBatch(ctx context.Context, rows []Row) {
	defer r.recovered()
	if len(rows) == 0 || len(r.order) == 0 {
		return
	}
	if !r.gated.Load() {
		r.gate(ctx)
	}
	now := r.clock().UnixNano()
	for _, e := range r.order {
		r.run(ctx, e, rows, now)
	}
}

func (r *engineRuntime) run(ctx context.Context, e runner, rows []Row, now int64) {
	defer r.recovered()
	e.process(ctx, rows, now)
}

func (r *engineRuntime) Columns() []Column { return slices.Clone(r.columns) }

func (r *engineRuntime) Close(ctx context.Context) error {
	var err error
	r.closeOnce.Do(func() {
		r.cancel()
		done := make(chan struct{})
		go func() {
			r.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
			for _, e := range r.order {
				e.stop()
			}
		case <-ctx.Done():
			err = ctx.Err() // a source is ignoring cancellation
		}
	})
	return err
}
