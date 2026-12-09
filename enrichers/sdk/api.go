// Package sdk is the Sanzu enricher SDK: the contract an enricher author codes
// against (this file) and the engine-neutral runtime that runs enrichers inside a
// Connect or Bento processor.
//
// This file is the frozen interface between units (design:
// STATE/plans/enricher-framework-design.md, sections 5 and 8). Change it only
// through the lead. Everything else in the package implements it.
//
// An enricher author writes one Go file:
//
//	type Config struct {
//		URL   string     `sanzu:"url,required"`
//		Token sdk.Secret `sanzu:"token,required"`
//	}
//	type Key struct {
//		Device sdk.IP `sanzu:"device"`
//	}
//	type Out struct {
//		Site string   `sanzu:"site"`
//		Tags []string `sanzu:"tags"`
//	}
//	func init() {
//		sdk.Register(sdk.Def[Config, Key, Out]{
//			Name:     "netbox_device",
//			Doc:      "NetBox device attributes by exporter address",
//			Bindings: []sdk.Binding{{Prefix: "exporter_nb_", Key: map[string]string{"device": "exporter_address"}}},
//			New:      func(c Config) (any, error) { return &source{c: c}, nil },
//		})
//	}
//	func (s *source) Lookup(ctx context.Context, k Key) (Out, error) { ... }       // Looker
//	func (s *source) List(ctx context.Context, emit func(Key, Out)) error { ... } // Lister (optional)
package sdk

import (
	"context"
	"errors"
	"net/netip"
	"time"
)

// ---------------------------------------------------------------------------
// Errors a source returns.

// ErrNotFound: the source authoritatively has no object for the key. The flow is
// flagged "<name>" (truth as of processing, not repairable). Negative-cached.
var ErrNotFound = errors.New("sdk: not found")

// ErrAmbiguous: the key matched more than one object. Never pick one: the flow is
// flagged "<name>:unavailable" (reason "ambiguous"). Not cached as not-found.
var ErrAmbiguous = errors.New("sdk: ambiguous match")

// Any other error (transport, 5xx, 403, timeout, decode) means "source
// unavailable": flag "<name>:unavailable", never cached as not-found.

// ---------------------------------------------------------------------------
// Source capabilities. The value returned by Def.New must implement at least one
// of Looker, Lister or PrefixLister (checked when the enricher is built; if none,
// the enricher is degraded, never a crash).

// Looker resolves one key. Required for lookup-only sources; optional for listed
// ones (then used for the List/Lookup agreement sample and lookup_unlisted).
// Must honour ctx (the SDK cancels it on wait-budget expiry).
type Looker[K comparable, O any] interface {
	Lookup(ctx context.Context, k K) (O, error)
}

// Lister enumerates the whole source. Implementing it makes the enricher
// "listed": the SDK preloads, re-lists every sync_interval, swaps the table
// atomically (truncation-guarded), and treats a key absent from a complete table
// as not found without calling the source. emit may be called from one goroutine
// only; returning an error (or ctx cancellation) means the list is incomplete and
// is NOT applied.
type Lister[K comparable, O any] interface {
	List(ctx context.Context, emit func(K, O)) error
}

// PrefixLister enumerates a source keyed by IP prefixes (e.g. customer prefixes).
// The enricher's Key must then have exactly one field, of type IP; the SDK builds
// a longest-prefix-match table and never caches per address. List-only.
type PrefixLister[O any] interface {
	ListPrefixes(ctx context.Context, emit func(netip.Prefix, O)) error
}

// MissFlagger is optional. When a key is authoritatively not found (ErrNotFound,
// or absent from a complete table), the SDK asks FlagMiss; false means "absence is
// expected here" (e.g. a public address that is not a customer): defaults are
// written and no flag is added. Without it, every authoritative miss is flagged
// "<name>". FlagMiss must be cheap and pure (it runs on the hot path).
type MissFlagger[K comparable] interface {
	FlagMiss(k K) bool
}

// Duplicate keys: if List / ListPrefixes emits the same key (after
// normalization) more than once in one full list, that key is ambiguous, even if
// the values are identical: lookups of it flag "<name>:unavailable" (reason
// "ambiguous") until a later list emits it once. Never last-wins.

// ---------------------------------------------------------------------------
// Definition and registration.

// Def describes one enricher. C, K and O are structs whose exported fields carry
// `sanzu:"name[,opt...]"` tags:
//
//	Config (C) field types: string, Secret, bool, int, int64, uint64, float64,
//	  time.Duration, []string. Options: required.
//	  Values come from connect/enrichers/<Name>.yaml `config:`; a Secret field
//	  is read only from env SANZU_ENRICH_<NAME>_<FIELD> (upper case), never YAML.
//	Key (K) field types: string, IP, uint64 (row numbers of any width).
//	  A numeric row column bound to a string Key field arrives as plain decimal
//	  ("3", "4294967295"; never exponent notation). A numeric key value 0, an
//	  empty string or the zero IP means "not reported": the binding is skipped,
//	  defaults written, no flag (subject to the dependency rule in design 5.4).
//	  Options: norm=lower | norm=shorthost | norm=ifname (applied to row keys and
//	  to keys emitted by List alike).
//	Out (O) field types and ClickHouse columns:
//	  string   -> LowCardinality(String)   (option highcard -> String)
//	  uint64   -> UInt64
//	  int64    -> Int64
//	  float64  -> Float64
//	  bool     -> Bool
//	  []string -> Array(LowCardinality(String))
//	  Column name = Binding.Prefix + tag name. Default value: the zero value.
//	  Option rollup (string without highcard, uint64, int64, bool): the column
//	  also becomes a KEY column of flows_1m/5m/1h. Only for values that are a
//	  function of existing rollup keys (exporter_address, interface index) or have
//	  a small fixed domain; never descriptions, tags or free text (every new
//	  value splits rollup rows). See docs/enrichers.md.
type Def[C any, K comparable, O any] struct {
	// Name: lower_snake_case, unique. Used for the flag in enrich_missing, the
	// metrics label processor="<Name>", the YAML file name and env var prefix.
	Name string
	// Doc: one line for docs and the CLI.
	Doc string
	// Bindings: one per lookup the enricher does on each flow (e.g. in and out
	// interface). Key maps a Key field's tag name to a row column.
	Bindings []Binding
	// Bind, if set, overrides Bindings from the config (e.g. match interfaces by
	// in_if_index when an ifIndex custom field is configured, else by in_if_name).
	// The generator calls it with the zero Config to list columns, so every
	// alternative must yield the same Prefixes.
	Bind func(cfg C) []Binding
	// New builds the source from its config. An error degrades the enricher
	// (flags "<name>:unavailable", reason "degraded"); it never stops Connect.
	New func(cfg C) (any, error)
	// Defaults overrides SDK defaults for this enricher (zero fields = SDK default).
	Defaults Settings
}

// Binding: one lookup per flow.
type Binding struct {
	Prefix string            // output column prefix, e.g. "in_if_nb_"
	Key    map[string]string // Key tag name -> row column, e.g. {"device": "exporter_address"}
}

// Register adds an enricher to the process-wide registry. Call it from init().
// It panics on a programming error (duplicate name, bad tags, unsupported field
// type), so `go test` of the enricher package fails fast.
func Register[C any, K comparable, O any](d Def[C, K, O]) { register(d) }

// ---------------------------------------------------------------------------
// Settings: per-enricher knobs, SDK defaults in DefaultSettings, overridable in
// Def.Defaults and in connect/enrichers/<name>.yaml (same names, snake_case).
type Settings struct {
	SyncInterval    time.Duration // listed: full list period (default 10m, ±10 % jitter)
	PreloadWait     time.Duration // first batch waits this long for first full lists (2m)
	StaleAfter      time.Duration // flag ":stale" for values older than this (listed: 2 x SyncInterval; lookup: TTL)
	MaxDeleteRatio  float64       // reject a full list removing more than this share (0.10) ...
	MaxDeleteFloor  int           // ... unless it removes at most this many entries (10): small tables can shrink
	TTL             time.Duration // lookup-only positive TTL (15m); refresh-ahead at 80 %
	NegativeTTL     time.Duration // not-found TTL (1m)
	WaitBudget      time.Duration // lookup-only: max wait per flow on a cold miss (20ms)
	WaitAllowance   time.Duration // lookup-only: max total waiting per second per enricher per replica (50ms)
	SourceRPS       float64       // max source calls per second per replica (20)
	MaxInFlight     int           // concurrent source calls (8)
	Timeout         time.Duration // per source call (5s); lists use ListTimeout
	ListTimeout     time.Duration // one full list (5m)
	MaxBytes        int64         // table byte bound (256 MiB)
	BreakerFailures int           // consecutive errors that open the breaker (5)
	BreakerCooldown time.Duration // first cooldown, doubling to 5m (30s)
	LookupUnlisted  bool          // listed: also Lookup keys absent from a complete table (false)
	SnapshotDir     string        // "" = no snapshot; Helm/Docker set /var/lib/sanzu-enrich
}

// ---------------------------------------------------------------------------
// Key and value helper types.

// IP is a normalized address: IPv4-mapped IPv6 is unmapped, so the row's
// "::ffff:192.0.2.1" equals a source's "192.0.2.1" or "192.0.2.1/32", and
// expanded and compressed IPv6 compare equal. The zero IP means "not reported"
// (row "::" or ""): the binding is skipped without a flag.
type IP struct{ netip.Addr }

// ParseIP accepts the row form (IPv6 text, IPv4 as ::ffff:a.b.c.d), plain IPv4,
// and an address with a prefix length (the length is dropped).
func ParseIP(s string) (IP, error) { return parseIP(s) }

// Normalizers, exported so a source can compare its own spelling with a
// normalized key (e.g. a lookup by name against an exact-match API filter). They
// are the functions behind the `norm=` Key tag options.

// NormalizeIfName is norm=ifname: vendor abbreviations expanded, case folded.
func NormalizeIfName(s string) string { return normIfName(s) }

// NormalizeShortHost is norm=shorthost: lower case, domain stripped.
func NormalizeShortHost(s string) string { return normShortHost(s) }

// NormalizeLower is norm=lower.
func NormalizeLower(s string) string { return normLower(s) }

// Secret is a config string that is never logged or printed (String() redacts).
type Secret string

func (Secret) String() string { return "[redacted]" }

// Reveal returns the secret value; use it only to authenticate to the source.
func (s Secret) Reveal() string { return string(s) }

// ---------------------------------------------------------------------------
// Flags written to enrich_missing (design section 5.4).
const (
	FlagSuffixUnavailable = ":unavailable"
	FlagSuffixStale       = ":stale"
)

// ---------------------------------------------------------------------------
// Engine-facing runtime: what the Connect and Bento adapters call. Engine
// neutral: no Connect/Bento types cross this boundary.

// Row is one flow as the engine holds it after AsStructuredMut: column name ->
// value. Numbers may be any Go numeric kind or json.Number; the runtime reads
// key columns and writes output columns (and enrich_missing, a []any of
// strings) in place.
type Row = map[string]any

// Logger is the engine's logger.
type Logger interface {
	Debugf(format string, args ...any)
	Infof(format string, args ...any)
	Warnf(format string, args ...any)
	Errorf(format string, args ...any)
}

// Metrics is the engine's metrics registry. Label values are passed in the
// order of the label names.
type Metrics interface {
	Counter(name string, labelNames ...string) func(delta int64, labelValues ...string)
	Gauge(name string, labelNames ...string) func(value float64, labelValues ...string)
	Timer(name string, labelNames ...string) func(d time.Duration, labelValues ...string)
}

// ClickHouse lets the runtime check that every enabled enricher's columns exist
// in sanzu.flows at start (design 5.8). nil skips the check (unit tests).
type ClickHouse struct {
	URL, User, Password string
	Database, Table     string // "sanzu", "flows"
}

// RuntimeOptions configure a Runtime.
type RuntimeOptions struct {
	Dir        string              // directory of <name>.yaml files (connect/enrichers)
	Env        func(string) string // env lookup for ${VAR:default} and secrets (os.Getenv)
	Logger     Logger
	Metrics    Metrics
	ClickHouse *ClickHouse
	Now        func() time.Time // nil = time.Now (tests inject a clock)
}

// Runtime runs every enabled, registered enricher. NewRuntime never fails for
// runtime conditions (unreachable source, bad token, missing column): those
// degrade the enricher. It returns an error only for malformed YAML / unknown
// keys / an unknown enricher name / a dependency cycle (caught by lint and tests).
type Runtime interface {
	// ProcessBatch enriches rows in place, in dependency order, writing every
	// enabled enricher's output columns (defaults on miss/skip) and flags. The
	// first call waits up to PreloadWait for listed enrichers' first full list.
	// It never returns an error and recovers panics.
	ProcessBatch(ctx context.Context, rows []Row)
	// Columns lists the output columns of the enabled enrichers.
	Columns() []Column
	Close(ctx context.Context) error
}

// NewRuntime builds a Runtime from registered enrichers and opts.Dir.
func NewRuntime(opts RuntimeOptions) (Runtime, error) { return newRuntime(opts) }

// Column is one output column (for the generator, the schema check and docs).
type Column struct {
	Name     string // e.g. in_if_nb_description
	CHType   string // e.g. LowCardinality(String)
	Rollup   bool   // also a key column of flows_1m/5m/1h
	Enricher string
	Doc      string
}

// AllColumns lists the columns of every registered enricher (enabled or not),
// for the generator: migrations, docs/schema.md rows, column-count constants.
func AllColumns() []Column { return allColumns() }

// Registered lists registered enricher names, sorted.
func Registered() []string { return registered() }
