// Package sink is the Connect-free core of the exactly-once ClickHouse output:
// per-partition sequencing of blocks, claim cutting, the lookup/insert loop,
// bisect on data errors and the ClickHouse HTTP client. See
// .orchestrator/plans/exactly-once-design.md section 3.
package sink

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// NoProvenance is the kafka_partition value of rows that carry no provenance.
const NoProvenance int32 = -1

// Row is one message of a block.
type Row struct {
	Partition int32 // NoProvenance if the row has no kafka_partition
	Offset    int64
	Time      int64  // time_received, unix seconds
	Exporter  string // exporter_address as an IPv6 literal (ExporterOf); "" when absent or unparsable
	Body      []byte // one JSONEachRow line
	Token     string // rows mode: per-row token (token_meta)
	Err       error  // decode failure: never inserted, returned in Result
}

// HasProvenance reports whether the row can be claimed.
func (r *Row) HasProvenance() bool { return r.Partition != NoProvenance }

// Block is the output's unit: the messages of one input batch (one partition,
// consecutive offsets), stamped with sanzu_seq by the input processor.
type Block struct {
	Topic     string
	Partition int32
	Seq       uint64 // 0: not sequenced (unit tests, retries of resolved blocks)
	Rows      []Row
}

// RowFailure is a row that must go to the next fallback tier.
type RowFailure struct {
	Index  int // index into Block.Rows
	Err    error
	Decode bool // true: the message was already errored on input (never sent to ClickHouse)
}

// Result of Write: the failures; every other row is stored (inserted now or
// already stored). Write only returns an error on shutdown.
type Result struct{ Failures []RowFailure }

// Variant holds test-only knobs that break one property each. Production code
// never sets them.
type Variant struct {
	NoSequencing     bool // process blocks in arrival order
	ClaimSpansDays   bool // do not cut claims at day boundaries
	NoIdenticalRetry bool // after an INSERT error go back to the lookup instead of re-sending identically
	VerifyLastOnly   bool // look up only the last row of a claim
	NoConfirm        bool // trust every lookup hit
	NoSettle         bool // treat a hit that cannot be found again as not stored as soon as it is seen once
	NoUsableWait     bool // R1: send before the generation's usable_from
	SilentIsEmpty    bool // R2: a shard none of whose replicas answers holds nothing
	SmallestUnused   bool // R3: fill a hole in the units
	NoHighWater      bool // R4: ignore the units that INSERTs used
	NoOwnUnits       bool // R5 alone: forget the units this process got OK for
	NoUnitHistory    bool // R4 alone: ignore the units that the INSERT history shows
	HealOldGen       bool // R1: heal INSERTs of older generations
	NoHeal           bool // never heal (or count) the rollups of stored parts this process did not send
	AgeIsEvidence    bool // a part older than ConfirmAge counts as committed (before 5f59b28)
	OpenIsAbsent     bool // a row that one answer shows only in a part without commit evidence counts as not stored
	NoOwnerCheck     bool // send an INSERT again without asking whether another writer's rows hold its unit by now
	SilentHold       bool // a hold in hold() does not mark its partition blocked (the unseen-hold watch must catch it)
}

// Config of the sink core (the adapters fill it from the YAML).
type Config struct {
	Topic string
	Mode  string // "claims" (default) | "rows"

	MaxRows int
	// ClaimConcurrency: claims of one group (a block cut at every day change: a midnight with
	// interleaved collector clocks gives hundreds of short ones) are resolved this many at a time.
	// EXPERIMENTAL above 1: the property harness resolves claims one at a time, so interleavings of
	// the :v re-claim, settle and foreign-identity logic across claims of one day are not covered.
	// Default 1 (one at a time).
	ClaimConcurrency      int
	MinInsertInterval     time.Duration
	IdenticalRetryTimeout time.Duration
	VisibilityTimeout     time.Duration
	MaxInFlight           int
	BackoffInitial        time.Duration
	BackoffMax            time.Duration
	MaxLookupAge          time.Duration // redo a lookup older than this before a new INSERT (30 s)
	ConfirmAge            time.Duration // a part older than this without commit evidence is waited for (10 min)
	// Settle: before a row that the lookup reports and the detail query cannot find is treated as not
	// stored, that must hold across lookups at least this far apart (10 s default; negative disables).
	Settle time.Duration
	// NoHeal switches off the heal of rollups left short by an unknown INSERT (loop.go healStored): rows
	// found stored that this process did not send are then only counted (default: heal).
	NoHeal bool
	// HealLogWait: how long to wait for part_log / query_log to flush before a heal gives up and
	// counts (8 s: ClickHouse flushes system logs every 7.5 s).
	HealLogWait time.Duration
	// CloseGrace: Close waits this long for the groups being written to finish before it cancels them
	// (0: cancel at once). The process exits after Close, so the container's stop grace period must
	// cover the engine's shutdown_timeout plus this.
	CloseGrace          time.Duration
	PredecessorWatchdog time.Duration // 5 min: how long a partition may wait for a block seq that never reached the sink
	// OnFatal is called once, when the watchdog expires: the process should exit so that it is
	// restarted (unacknowledged offsets are re-read and deduplicated). Nil: only Healthy() and the log.
	OnFatal         func(reason string)
	ReportInterval  time.Duration // gauge refresh (1 s); negative disables the reporter (tests with a virtual clock)
	TopologyRefresh time.Duration // 60 s; 0 disables

	Now   func() time.Time
	Sleep func(ctx context.Context, d time.Duration) error

	Log     *slog.Logger
	Metrics Metrics

	Variant Variant
}

func (c *Config) defaults() {
	if c.Mode == "" {
		c.Mode = "claims"
	}
	if c.ClaimConcurrency <= 0 {
		c.ClaimConcurrency = 1
	}
	if c.MaxRows <= 0 {
		c.MaxRows = 50000
	}
	if c.MaxInFlight <= 0 {
		c.MaxInFlight = 8
	}
	if c.BackoffInitial <= 0 {
		c.BackoffInitial = time.Second
	}
	if c.BackoffMax <= 0 {
		c.BackoffMax = 10 * time.Second
	}
	if c.IdenticalRetryTimeout <= 0 {
		c.IdenticalRetryTimeout = 10 * time.Minute
	}
	if c.VisibilityTimeout <= 0 {
		c.VisibilityTimeout = 60 * time.Minute
	}
	if c.MaxLookupAge <= 0 {
		c.MaxLookupAge = 30 * time.Second
	}
	if c.Settle == 0 {
		c.Settle = 10 * time.Second
	}
	if c.HealLogWait <= 0 {
		c.HealLogWait = 8 * time.Second
	}
	if c.ConfirmAge <= 0 {
		c.ConfirmAge = 10 * time.Minute
	}
	if c.PredecessorWatchdog <= 0 {
		c.PredecessorWatchdog = 5 * time.Minute
	}
	if c.ReportInterval == 0 {
		c.ReportInterval = time.Second
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Sleep == nil {
		c.Sleep = realSleep
	}
	if c.Log == nil {
		c.Log = slog.New(slog.DiscardHandler)
	}
	if c.Metrics == nil {
		c.Metrics = NopMetrics{}
	}
}

func realSleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Metrics is implemented by the adapters (names in the plan: sanzu_sink_*).
type Metrics interface {
	Rows(result string, n int) // inserted | already_stored | dlq
	PartitionBlocked(partition int32, reason string, seconds float64)
	ClaimsLost(n int)
	RollupsUnverified(n int)
	Errors(class string, n int)
	ReplicaSkipped(replica string, n int)
	LookupSeconds(s float64)
	InsertSeconds(s float64)
	LookupRowsRead(n int64)
	Settles(n int)
	// ForeignOffsets counts lookup hits that stayed invisible to the detail query although every
	// replica answered and nothing was queued: another row holds the identity, or a part is gone.
	ForeignOffsets(n int)
	// FutureRows counts rows whose time_received is more than 24 h ahead of this process's clock (expired.go).
	FutureRows(n int)
	DetailLookups(n int)
	InsertRows(n int)
	Inserts(n int)
	// RollupHeals counts the outcome of a heal attempt for rows found stored that this process did not
	// send: HealOK, or the reason it was only counted (Heal* constants).
	RollupHeals(result string, n int)
}

// ExpiredMetrics is optional on Metrics: rows refused for their age (expired.go), and at start-up raw's DELETE
// TTL and the age limit derived from it, in seconds (0: none).
type ExpiredMetrics interface {
	ExpiredRows(n int)
	RowAgeLimit(rawTTL, limit float64)
}

// NopMetrics discards everything.
type NopMetrics struct{}

func (NopMetrics) Rows(string, int)                        {}
func (NopMetrics) PartitionBlocked(int32, string, float64) {}
func (NopMetrics) ClaimsLost(int)                          {}
func (NopMetrics) RollupsUnverified(int)                   {}
func (NopMetrics) Errors(string, int)                      {}
func (NopMetrics) ReplicaSkipped(string, int)              {}
func (NopMetrics) LookupSeconds(float64)                   {}
func (NopMetrics) InsertSeconds(float64)                   {}
func (NopMetrics) LookupRowsRead(int64)                    {}
func (NopMetrics) Settles(int)                             {}
func (NopMetrics) ForeignOffsets(int)                      {}
func (NopMetrics) FutureRows(int)                          {}
func (NopMetrics) DetailLookups(int)                       {}
func (NopMetrics) InsertRows(int)                          {}
func (NopMetrics) Inserts(int)                             {}
func (NopMetrics) RollupHeals(string, int)                 {}

// Blocked reasons.
const (
	ReasonPredecessor = "predecessor"
	ReasonVisibility  = "visibility"
	ReasonTransient   = "transient"
	ReasonConfig      = "config"
	// ReasonGeneration: the generation may not be used yet (usable_from), or the replicas that answer do not
	// show the one in use
	ReasonGeneration = "generation"
	// ReasonUnitMissing: a unit that INSERTs used is not in raw although every committed part was read: rows
	// were deleted or lost. An operator must raise the generation
	ReasonUnitMissing = "unit_missing"
	// ReasonUnitHistory: the units that INSERTs used (system.query_log) have not been read yet
	ReasonUnitHistory = "unit_history"
	// ReasonIdentity: the claim's INSERTs create parts in which its rows cannot be found
	ReasonIdentity = "identity"
)

// Topology is what the start-up checks learned from the cluster.
type Topology struct {
	Shards             int
	Weights            []int         // per shard: system.clusters shard_weight (nil: all 1)
	Replicas           [][]string    // per shard (0-based): the replica names Lookup reports in Answered
	Timezone           string        // server time zone (toYYYYMMDD uses it)
	DedupWindowSeconds int           // replicated_deduplication_window_seconds of the local table (-1: unknown)
	RawTTL             time.Duration // the age at which the local table deletes rows (0: never, or unknown)
	RawTTLRead         bool          // a refresh read RawTTL (false: keep the one before)
	Warnings           []string      // start-up checks that could not run (missing optional grants)
}

// InsertRequest is one INSERT: the claim's rows, identical on every retry.
type InsertRequest struct {
	Rows  []*Row
	Token string // "" = none (rows without provenance)
	// Gen and Unit are written into every row as sanzu_unit = Gen<<32 | Unit: the generation, and the
	// claim's index in its cell + 1. Unit 0: no sanzu_unit (rows without provenance, rows mode).
	Gen, Unit uint32
	// QueryID of this attempt (set per attempt by the sink, "" lets the server choose): InsertCreated
	// asks the server logs whether an attempt created a part or was deduplicated.
	QueryID   string
	Shard     int // 0-based; always sent (insert_shard_id = Shard + 1)
	Partition int32
	Day       int
	// dropMV: test only (the fake): the raw part commits and the rollup pushes die with the query,
	// as when the sender is stopped and the INSERT is cancelled.
	dropMV bool
}

// LookupQuery asks which of Offsets of (Partition, Day) are stored.
type LookupQuery struct {
	Partition int32
	Day       int
	Shard     int // the claim's shard (0-based); every shard is read
	Offsets   []int64
	Times     []int64 // Detail only: time_received of each offset (primary-key filter)
	// Exporters (Detail only): the distinct exporter_address values of the rows (IPv6 literals), the
	// second primary-key column. nil: no filter (some row had none).
	Exporters []string
}

// LookupResult: Hits is a subset of Offsets; Answered lists the replicas that
// answered (compare with Topology.Replicas to find silent ones).
type LookupResult struct {
	Hits     []int64
	Answered []string
	RowsRead int64
	// Units: every (replica, part, sanzu_unit > 0) of the cell (Day, Partition) stored on any replica,
	// read in the same snapshot as Hits. The sink keeps the claim's shard and counts the units whose
	// part is committed.
	Units []UnitPart
	// Gens: what each replica that answered shows of sanzu.sink_generation (empty: generation 0).
	Gens []ReplicaGen
}

// ReplicaGen: a replica's highest generation (0: none was ever raised), from when it may be used, and the
// replica's clock at the read. UsableFrom is compared with Now, both the server's.
type ReplicaGen struct {
	Replica         string
	Gen             uint32
	UsableFrom, Now time.Time
}

// UnitPart: a part on a replica holds rows of units Lo..Hi of generation Gen (a contiguous run; a part with
// gaps, or with several generations, comes as several entries). Ranges, not one entry per unit: an
// end-of-day cell has ~17,000 units.
type UnitPart struct {
	Gen     uint32
	Lo, Hi  uint32
	Part    string
	Replica string
}

// UnitQuery asks which rows raw holds under one unit of a cell (UnitRows).
type UnitQuery struct {
	Partition int32
	Day       int
	Shard     int // 0-based; every shard is read, the caller keeps this one's replicas
	Gen, Unit uint32
	Offsets   []int64 // the rows of the INSERT that wants to use the unit
}

// UnitHolder: an Active part on a replica holds Rows different offsets under the unit, Asked of them in q.Offsets.
type UnitHolder struct {
	Part, Replica string
	Rows, Asked   int
}

// PartState is a part's commit evidence on one replica (as for PartHit).
type PartState struct {
	Part     string
	Replica  string
	Age      time.Duration
	InKeeper bool
}

// PartHit is one stored row's part, for hit confirmation.
type PartHit struct {
	Offset    int64
	Time      int64
	Part      string
	Replica   string
	Age       time.Duration // age of the part on that replica
	InKeeper  bool          // listed under <replica_path>/parts in Keeper
	Gen, Unit uint32        // the row's sanzu_unit (Unit 0: none)
}

// Heal results (RollupHeals).
const (
	HealOK            = "healed"
	HealMVOK          = "mv_ok"           // the INSERT's rollup parts exist: nothing was short, nothing to heal
	HealNoLog         = "no_log"          // part_log / query_log has no entry (disabled, TTL, not flushed)
	HealForeign       = "foreign_token"   // the INSERT's token is not one of this sink's claim tokens
	HealNotInClaim    = "not_in_claim"    // the original part's rows are not all rows of this resolve
	HealMerged        = "merged"          // the original part is merged away: its rows are no longer identifiable
	HealRowSet        = "rowset_mismatch" // the original part's rows are not what the token and row count say
	HealFailed        = "insert_failed"   // the identical re-send failed (data error, or gave up)
	HealOldGeneration = "old_generation"  // the INSERT is of an older generation than sanzu.sink_generation's: never sent again
	HealOtherInsert   = "other_insert"    // a rollup's part is from an INSERT with the same token and other rows than raw's
	HealWindowShort   = "window_short"    // the INSERT's deduplication record may be gone before the re-send ends, by count or by age
)

// PartOrigin is how a stored part was created, read from system.part_log (rows, time) and
// system.query_log (the insert_deduplication_token of the creating INSERT).
type PartOrigin struct {
	Part     string    // the original (level 0) part name
	Host     string    // the replica that created it (part names repeat across shards)
	Block    int64     // its block number (min = max of a level-0 part): persisted per row as _block_number once migration 0205 ran
	MVOK     bool      // every rollup table has a NewPart with this INSERT's query id on the shard: its materialized views pushed
	ViaMerge bool      // reached through a merge: the stored part holding its rows is a merge result
	Rows     int64     // rows of the original part
	Token    string    // "" when query_log has no token for it
	At       time.Time // creation time
	times    []int64   // time_received of its rows, once the heal has read them
	// Unlogged: a young part of one INSERT that no log has a creating event of, and why it is taken for young. Only
	// Part and Block are set.
	Unlogged string
}

// ErrBlockReused: PartRows found a block number holding another partition's rows. Block numbers
// restart when a partition was emptied (TRUNCATE, DROP PARTITION), so an old leaf's number can belong to
// a newer INSERT: the heal cannot use it and counts.
var ErrBlockReused = errors.New("sink: block number reused by another INSERT")

// blockOfOther is the ErrBlockReused that names the Kafka partition whose rows the block holds.
type blockOfOther struct {
	block     int64
	partition int32
}

func (e blockOfOther) Error() string {
	return fmt.Sprintf("%v: block %d holds rows of kafka partition %d", ErrBlockReused, e.block, e.partition)
}
func (e blockOfOther) Unwrap() error { return ErrBlockReused }

// RawRow is a stored row's identity, and its sanzu_unit (Gen<<32 | Unit).
type RawRow struct {
	Offset, Time int64
	Gen, Unit    uint32
	Exporter     string // as Row.Exporter
}

// FinishedQuery asks which units INSERTs of a shard have used.
type FinishedQuery struct {
	Topic         string
	Shard, Shards int      // Shard 0-based
	Replicas      []string // every server of the cluster: any of them can have logged an INSERT of the shard
	Since, Until  time.Time
}

// FinishedUnit: the indices that INSERTs used in a cell of the shard and a generation. Index is the highest one of
// an INSERT that finished (-1: none did). Lowest is the lowest one of any INSERT that ended, failed ones too: an
// index above 0 says that the logs do not have the cell's first INSERTs (history_short.go).
type FinishedUnit struct {
	Day       int
	Partition int32
	Gen       uint32
	Index     int
	Lowest    int
}

// FinishedBackend reads the INSERT log (system.query_log, rule R4). A Backend without it (a test's fake) has no
// INSERT history: only this process's own INSERTs count.
type FinishedBackend interface {
	// FinishedUnits: per (day, partition, generation), the highest index among the INSERTs under unit tokens
	// of the topic and the shard that finished without an error in [Since, Until). An INSERT that failed may
	// have used no index, so it never counts there, only for FinishedUnit.Lowest. silent: those of q.Replicas that did not answer.
	FinishedUnits(ctx context.Context, q FinishedQuery) (units []FinishedUnit, silent []string, err error)
}

// Backend is the ClickHouse side. The HTTP implementation is NewHTTPBackend;
// tests use a fake.
type Backend interface {
	// Check runs the start-up checks and returns the topology.
	Check(ctx context.Context) (Topology, error)
	Insert(ctx context.Context, req InsertRequest) error
	Lookup(ctx context.Context, q LookupQuery) (LookupResult, error)
	// Detail returns the part-level facts of the given offsets (rows only
	// matching q.Day / q.Partition), for hit confirmation.
	// It also returns the replicas that answered.
	Detail(ctx context.Context, q LookupQuery) (parts []PartHit, answered []string, err error)
	// PartOrigins traces the given parts (of the day partition) back through merges to the parts
	// the INSERTs created and returns their rows and tokens. incomplete ("" : complete) says why the
	// history is not complete: a part with no part_log event that is not provably old, a leaf without a
	// token in query_log, the leaf cap.
	// sinceSeen is the time elapsed since the sink first saw the parts: ages are judged as of then.
	PartOrigins(ctx context.Context, day int, parts []string, hosts []string, sinceSeen time.Duration) (origins []PartOrigin, incomplete string, err error)
	// TokenLogs returns which INSERTs carried each token and which of them created its parts, in raw and in every
	// rollup table, from the logs of the servers that answer. since: how far back.
	TokenLogs(ctx context.Context, tokens []string, since time.Duration) (TokenLogs, error)
	// PartRows returns the rows of the INSERT that created the level-0 part with this block number
	// (rows with _block_number = block in the day partition, over the given replicas: the claim's
	// shard). _block_number is persisted per row from migration 0205 on, so it survives merges; a part
	// merged before that returns something else and the caller's exact checks refuse it.
	PartRows(ctx context.Context, day int, partition int32, block int64, replicas []string) (rows []RawRow, answered []string, err error)
	// FetchesPending: a live replica has GET_PART entries for the day partition in
	// system.replication_queue. It names no replica that stayed silent, so one "false" proves nothing: the claim
	// asks again at every look of a settle (Config.Settle, 10 s), next to a lookup whose answer is complete.
	FetchesPending(ctx context.Context, day int, shard int) (bool, error)
	// PartStates returns the age and Keeper listing of the named parts of the day partition on the
	// replicas of the shard, and the replicas that answered. A part missing from the answer is gone
	// from that replica (merged, or an uncommitted part dropped).
	PartStates(ctx context.Context, day int, shard int, parts []string) ([]PartState, []string, error)
	// UnitRows returns the parts that hold rows of one unit, on every replica that answers, and those replicas. Before
	// an INSERT is sent again (owner_check.go): small, it reads the cell's entries in the lookup's projection, no raw rows.
	UnitRows(ctx context.Context, q UnitQuery) (holders []UnitHolder, answered []string, err error)
	// InsertCreated reads the server logs (system.part_log) for the INSERT attempts with these query
	// ids: created is true if one of them created a raw part on the shard; known is false when the logs
	// have no entry for any of them (not flushed yet, disabled, expired).
	InsertCreated(ctx context.Context, day int, shard int, queryIDs []string) (created, known bool, err error)
	// KeeperParts lists every part Keeper records for the day partition under any replica of the shard
	// (<zookeeper_path>/replicas/*/parts: committed parts, whatever the replicas' state), each with the
	// replicas on which an Active part covers its block range. ok is false when the listing cannot be
	// made (no replica of the shard names the table's Keeper path): no evidence. Called BEFORE the lookup
	// it vouches for.
	KeeperParts(ctx context.Context, day int, shard int) (view KeeperView, ok bool, err error)
}

// KeeperPart is a committed part of the shard as Keeper lists it, and the replicas holding an Active part
// that covers it (the same part, a merge or mutation of it). Empty CoveredOn: committed, readable nowhere.
// KeeperView: what Keeper says about a shard's day partition: its committed parts, and every replica it
// knows for the shard (a replica dropped with SYSTEM DROP REPLICA is no longer among them).
type KeeperView struct {
	Parts    []KeeperPart
	Replicas []KeeperReplica
}

// KeeperReplica: a replica under <zk>/replicas, and the host (as in Topology.Replicas) that reported it
// as its own in system.replicas ("" if no answering host did).
type KeeperReplica struct {
	Name string
	Host string
}

type KeeperPart struct {
	Name      string
	CoveredOn []string // hosts with an Active part covering it
	ListedBy  []string // Keeper replica names whose parts list holds it (for the operator: who has it)
}

// DedupEdge: one table's deduplication records on a shard, as Keeper holds them now
// (<zookeeper_path>/deduplication_hashes). NthNewest is the creation time of the window-th newest record
// (zero when fewer are held): an older one goes at the next cleanup by the count rule.
type DedupEdge struct {
	Table                     string
	Count                     int
	Oldest, Newest, NthNewest time.Time
}

// WindowBackend is optional on Backend: the records a table near its count window holds (span.go).
type WindowBackend interface {
	// DedupEdges: raw's and every rollup's deduplication records on the shard (Keeper).
	DedupEdges(ctx context.Context, shard int) ([]DedupEdge, error)
}

// DedupStat: one table's deduplication record set on a shard, from the stat of the Keeper node that holds
// it (<zookeeper_path>/deduplication_hashes; no listing). Created counts the records ever created under it:
// Keeper's cversion counts creations and removals of children, so Created = (cversion + Records) / 2.
type DedupStat struct {
	Table   string
	Records int
	Created int64
	Window  int // the table's replicated_deduplication_window (count)
}

// SpanBackend is optional on Backend: the span guard (design 3.5 "The count window"). Records are evicted
// by count too: at a high INSERT rate a table's newest replicated_deduplication_window records may span
// less than an identical retry needs. A Backend without it is not guarded.
type SpanBackend interface {
	// DedupStats: raw's and every rollup's record counters on the shard. One read of a few Keeper nodes.
	DedupStats(ctx context.Context, shard int) ([]DedupStat, error)
}

// SpanMetrics is optional on Metrics: DedupWindowSpan is the span guard's estimate, per shard (1-based)
// and table, of how long the count window keeps a record at the INSERT rate measured last (capped at
// replicated_deduplication_window_seconds: a record lives at most that long).
type SpanMetrics interface {
	DedupWindowSpan(shard int, table string, seconds float64)
}

// WindowMetrics is optional on Metrics: WindowReads counts the reads of the INSERT history ("units": one per
// slice; "units_partial": a replica did not answer it; "units_short": a server's log does not reach back far enough;
// "layout_unread": a start that could not compare the shard layout) and of the deduplication records ("stats", "edges":
// span.go). In steady state "units" and "stats" move once per shard every 3 min.
type WindowMetrics interface {
	WindowReads(kind string, n int)
}
