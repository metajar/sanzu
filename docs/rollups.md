# Rollup tables: `sanzu.flows_1m`, `flows_5m`, `flows_1h`

Pre-aggregated copies of `sanzu.flows` (PRD S5, S7, S8) for dashboards over longer time ranges. The DDL is in `clickhouse/migrations/0100_flows_1m.sql`, `0101_flows_5m.sql` and `0102_flows_1h.sql`; `tests/rollups.sh` checks them against a running stack.

## Tables

For each rollup `R` in `1m`, `5m`, `1h`:

| Object | Kind | Notes |
|---|---|---|
| `sanzu.flows_R_local` | `ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}', (bytes, packets, flow_count))` | One per replica. Holds the data. |
| `sanzu.flows_R` | `Distributed(sanzu, sanzu, flows_R_local, rand())` | Queries read here. |
| `sanzu.flows_R_mv` | Materialized view `TO sanzu.flows_R_local`, `FROM sanzu.flows_local` | Aggregates each insert block. |

| Rollup | `time_received` bucket | Partition | TTL (`ttl_only_drop_parts = 1`) |
|---|---|---|---|
| `flows_1m` | `toStartOfMinute` | `toYYYYMMDD(time_received)` | 7 days |
| `flows_5m` | `toStartOfFiveMinute` | `toYYYYMMDD(time_received)` | 90 days |
| `flows_1h` | `toStartOfHour` | `toYYYYMM(time_received)` | 365 days |

`sanzu.flows` keeps raw rows for 15 days, the first 3 on the data disk and the rest on the cold disk
(migration `0213`, [tiered retention](benchmarks/tiered-retention.md); moves and upgrade tested on a Docker stack,
[results](benchmarks/results/20261209T224047Z-T13-stack-tests.txt)).

### How rows get there

Connect inserts into the Distributed table `sanzu.flows`. With `internal_replication`, each insert block goes to one replica's `flows_local`. The MVs live on every replica and fire on that local insert; they write the aggregated block into that replica's `flows_R_local`, and replication copies the rollup part to the other replica. Parts fetched by replication do not fire MVs, so nothing is counted twice.

**Exactly-once mode (unreleased, [delivery.md](delivery.md)).** The sink inserts into `flows_local` of the shard it computes, not into the Distributed table, and the MVs fire the same way. A block that ClickHouse deduplicates fires no MV, so a duplicate never reaches the rollups. **Raw is exact; the rollups are exact except after an in-ClickHouse MV write failure.** A failed MV push leaves the raw part committed and a rollup short; the sink re-sends the INSERT identically until it is acknowledged, which heals it (`sanzu_sink_rollups_unverified_total` counts the ones it could not). Combined with a race between two writers for the same unit index of a cell ([delivery.md](delivery.md#how-it-works)), the rollups can be short or over, and so can the two sketches (each of the five tables deduplicates for itself, so they can also disagree with each other). The sink counts what it can see (`rollups_unverified`, `claims_lost`), not always. `SanzuRollupMismatch` reports it ([reconciliation](#reconciliation-raw-against-the-rollups), about 30 minutes after the hour ends) and a [rebuild from raw](#rebuild-a-rollup-from-raw) fixes it, after the provenance audit shows raw is clean.

The MVs see new inserts only. Rows already in `flows` when the migrations ran are not rolled up (see [Backfill](#backfill)).

### Views of your own on flows_local

**Unreleased: exactly-once delivery mode only.** The sink checks that every INSERT left a part in the tables of `rollup_tables` and in the two shipped sketches (`flows_distinct_5m_local`, `flows_distinct_1h_local`). The target of a view of your own is compared only where it has a part; a missing part means nothing there, because the view may filter rows. The sink says so once per table in its log (WARN). If your view has no filter, so that every INSERT gives it a row, name its target in `rollup_tables` and it is checked and repaired like the shipped ones. (Code on am/sink-fake-generation, not merged.)

## Columns

The rollups have the same column names and types as `flows`, so dashboard SQL works against any of the four tables by swapping the table name.

- `time_received DateTime`: the bucket start.
- Dimensions, all part of `ORDER BY` (in this order after `time_received`): `exporter_address`, `in_if_index`, `out_if_index`, `sampling_rate`, `flow_type`, `exporter_name`, `exporter_site`, `exporter_role`, `in_if_name`, `in_if_description`, `in_if_boundary`, `out_if_name`, `out_if_description`, `out_if_boundary`, `in_if_speed`, `out_if_speed`, `src_as`, `dst_as`, `src_country`, `dst_country`, `src_net_name`, `src_net_site`, `src_net_role`, `src_net_tenant`, `dst_net_name`, `dst_net_site`, `dst_net_role`, `dst_net_tenant`, `ip_version`, `proto`, `tcp_flags`, `ip_tos`, `forwarding_status`.
- Measures, all `UInt64`: `bytes` = `sum(bytes)`, `packets` = `sum(packets)`, `flow_count` = `count()` of raw flows. Unscaled.
- Not in the rollups: `src_addr`, `dst_addr`, `src_port`, `dst_port` (PRD S5, X3: addresses and ports stay in `flows` only, 15 days), `time_flow_start`, `time_flow_end` (not the bucketing time), `enrich_missing` (a data-quality flag, kept in `flows`).

### Enricher keys

Enricher outputs tagged `rollup` are key columns of `flows_1m`, `flows_5m` and `flows_1h` as well: `exporter_nb_site`, `exporter_nb_role`, `exporter_nb_tenant`, `in_if_nb_type`, `out_if_nb_type`, `src_customer_id` and `dst_customer_id` (migration `0303_enrich_rollups.sql`; `sanzu-enrich gen` writes later ones, see [schema-enrichers.md](schema-enrichers.md), column "Rollup"). They are appended to the sorting key, after the dimensions above, and each rollup view is replaced in place with `MODIFY QUERY`. Names, descriptions, tags, speeds and the NetBox platform stay raw-only: a rollup key is a stable identifier or a small classification, never a label someone edits.

- **Rows around the change may carry the empty value** for these keys: rows rolled up before the migration, and the minute of the swap, have `''` there. Their bytes, packets and `flow_count` are in the row for `''`; totals stay exact. In a live run (1,500 flows/s for 1,500 s, migration applied under insert) produced and stored were both 2,250,000, and raw, `flows_1m`, `flows_5m` and `flows_1h` agreed per hour on flow count, bytes and packets. There is no backfill.
- A flow enriched while NetBox is unavailable, or before its first sync, carries `''` and forms its own rollup row for as long as that lasts (reasoned, not measured).
- The [rebuild](#rebuild-a-rollup-from-raw) block selects these seven keys too, so a rebuilt hour keeps its split; `tests/rollups.sh` checks that the block's columns equal each rollup's.
- Cost: in the bench fleet each of the seven adds +0.00 % to the rows of the 1m, 5m and 1h rollups, alone and together, on 3,000,000 flows. That holds because the bench customers line up with the `src_net_*` / `dst_net_*` prefixes; customers that share a prefix multiply its rows. Add a key only after `tests/enrichers_rollup_cardinality.sh` shows at most +5 % 1h rows on your data. INSERT CPU for 50,000 rows was about 2.7 CPU-seconds before and after (2.64 and 2.78 mean of 5 reps, in sequence on a loaded host); no cost is claimed or ruled out beyond that.
- The migration orders its steps for a live cluster: targets get the columns and key first (`alter_sync = 2`), a check throws unless every replica has every new column (the views are then untouched), then `MODIFY QUERY` replaces each view and the view is renamed away and back (see [ALTER on an insert view](#alter-on-an-insert-view)). Stop Connect while it runs ([how](enrichers.md#outputs-as-rollup-keys)). Removing a `rollup` tag later does not remove the key.

### ALTER on an insert view

Never ALTER a materialized view that inserts into a rollup or another table (`MODIFY QUERY`, `MODIFY COMMENT`, `MODIFY SQL SECURITY`, `MODIFY DEFINER`, any `ALTER TABLE <view>`) without, right after it, renaming the view away and back in one statement, and with Connect stopped:

```sql
ALTER TABLE sanzu.flows_1m_mv ON CLUSTER '{cluster}' MODIFY QUERY ...;
RENAME TABLE sanzu.flows_1m_mv TO sanzu.flows_1m_mv_NNNN, sanzu.flows_1m_mv_NNNN TO sanzu.flows_1m_mv
    ON CLUSTER '{cluster}';
```

Why: the deduplication identity of a view's pushes includes the view, which ClickHouse 26.8 names by `database.table` after CREATE, ATTACH, RENAME or a server restart, but by UUID after any ALTER on it, until the next restart. A block re-sent across the two states (to another replica, or to the same one after a restart) is deduplicated in raw and stored again in the view's target. The rename puts the view back to the name form. The rename itself drops the view for about 0.2 ms, in which an INSERT skips it, hence Connect stopped. Refreshable views (`rollup_reconcile_mv`) do not push on INSERT and are exempt. `make test` runs `tests/migrations_mv_alter.sh`, which fails on a migration that ALTERs a non-refreshable view without the rename after it. Details and the minimal repro: [benchmarks/enricher-rollups.md](benchmarks/enricher-rollups.md#mv-dedup-after-alter).

Measurements and the reasons for each choice: [benchmarks/enricher-rollups.md](benchmarks/enricher-rollups.md).

## Querying

- Always `sum()` the measures and `GROUP BY` what you need. SummingMergeTree collapses rows with equal keys only when parts merge, and merges happen in the background, so one key can be in several unmerged rows.
- Flow counts: `count()` on `flows`, `sum(flow_count)` on a rollup.
- Rates: divide by the bucket width, never less than the table resolution (60, 300 or 3600 s).
- Freshness: queries of the `grafana` user are cached in ClickHouse for 60 s, so a panel may lag newly
  inserted rows by up to 60 s on top of the ingest delay (bound read from the ClickHouse 26.8 source, not
  yet tested on a stack; [query lanes](benchmarks/query-lanes.md)).

### Sampling rate

`bytes` and `packets` are stored as reported. Scaling happens only at query time, which is why `sampling_rate` is a key column: each rollup row has a single sampling rate, so scaling stays exact after aggregation.

A `sampling_rate` of 0 means neither the flow nor the exporter inventory knew the rate. When goflow2 reports 0, `enrich_exporter` fills in the exporter's `sampling_rate` from `connect/data/exporters.csv` if it has one ([docs/enrichment.md](enrichment.md#exporter-sampling-rate)), so a 0 that reaches ClickHouse is a genuine unknown. Such flows carry `sampling` in `enrich_missing` in the raw `flows` table (the rollups do not keep `enrich_missing`). The Docker generator always sends 0 from exporters that are not in the inventory, so its flows are flagged.

Rate 0 is still scaled as 1. Every dashboard uses exactly:

```sql
sum(bytes   * if(sampling_rate = 0, 1, sampling_rate))
sum(packets * if(sampling_rate = 0, 1, sampling_rate))
```

If an exporter really samples but neither reports its rate nor has one in the inventory, its traffic is under-counted by that rate. The traffic overview dashboard shows the share of bytes with `sampling_rate = 0` ("Traffic with unknown sampling rate"), and the Prometheus alert `SanzuExporterUnknownSamplingRate` fires per exporter when that share is above 1% for 15 minutes. The share is over reported bytes, unscaled on both sides (`sumIf(bytes, sampling_rate = 0) / sum(bytes)`), so it is the share of the exporter's records' bytes that lost their rate: a 1:100 exporter with 1 record in 10 at rate 0 reads 10%. Dividing by scaled bytes would read about 0.1% and the alert would miss it. The fix is to make the exporter send its sampler option table, or to set its `sampling_rate` in `exporters.csv`. The inventory rate applies only to flows ingested after Connect restarts with it; stored rows are not rescaled.

## Sampling error

Scaled bytes and packets are estimates. A table cell or stat that says "1.2 Gbit/s" is that, plus or minus a sampling error, and the dashboards show it as **±% at 95 %** next to the value: columns `±% bytes (95%)` and `±% packets (95%)` in the Top talkers tables and in "Sampling error by exporter", stats next to Total traffic and Total packets, and a time series "Sampling error per bucket". Nothing is shown with more precision than the data has.

### Model

Random packet sampling: every packet is kept independently with probability 1/N (sFlow; Random Sampled NetFlow and IPFIX random n-out-of-N; deterministic 1-in-N is close when the traffic is not periodic). For a cell (any set of rows r, raw or rollup, any `GROUP BY`) with unscaled bytes `b_r`, unscaled packets `k_r` and rate `N_r` (0 counts as 1, as everywhere):

- estimates: `P = Σ N_r·k_r`, `B = Σ N_r·b_r` (what the dashboards already show);
- packets: each sampled packet stands for N packets, and the number of kept packets in a class is Binomial, so `Var(P) = Σ_packets N·(N−1)·(1/N) = Σ_packets (N−1)` over the packets of the population. The unbiased estimate from the sample is `V_P = Σ_r N_r·(N_r−1)·k_r`;
- bytes: `Var(B) = (N−1)·Σ_population s_i²` (s_i is a packet's size), estimated by `N·(N−1)·Σ_sampled s_i²`. Per-packet sizes are not stored, only their sum `b`, so the bound `Σ_sampled s_i² ≤ S·Σ_sampled s_i = S·b` with S the largest packet size gives `V_B = Σ_r N_r·(N_r−1)·S·b_r`. This is an **upper bound**: the bytes ±% is "at most". For packets of equal size it is exact up to S / size; for a typical mix it overstates the interval by 1.2 to 1.3 times, for small packets such as DNS by 2.7 times (table below);
- `±% = 100 · 1.96 · sqrt(V) / estimate`.

Both sums are linear in the rows, so the formula is the same on `flows` and on every rollup and survives `GROUP BY`. All maths is float (`toFloat64`): `N²·k` overflows UInt64.

`S` is the hidden dashboard variable `max_packet_bytes`, default **1522** (Ethernet frame with a VLAN tag; covers NetFlow L3 bytes ≤ 1500 and sFlow frame lengths). On a jumbo-frame network set it to 9216 in the dashboard JSON, or the bytes interval can be too narrow.

### SQL

With `N = if(sampling_rate = 0, 1, sampling_rate)`. `tests/dashboards_static.py` requires every `bytes` and `packets` to sit inside the exact scaling expression, so the variances are written with the scaled values: `N·(N−1)·k = (k·N)·(N−1)`.

```sql
-- estimates (unchanged) and variances
sum(toFloat64(bytes   * N))                                  -- B
sum(toFloat64(bytes   * N) * (toFloat64(N) - 1) * ${max_packet_bytes})   -- V_B
sum(toFloat64(packets * N) * (toFloat64(N) - 1))             -- V_P
-- sampled packets in the cell, rows with N > 1 only
sumIf(toFloat64(packets * N) / toFloat64(N), sampling_rate > 1)          -- n
-- display
multiIf(count() = 0, '',
        max(N) <= 1 AND min(sampling_rate) = 0, 'unknown rate',
        max(N) <= 1, 'unsampled',
        n < 50, 'too few samples',
        concat('±', toString(round(p, 1 - toInt32(floor(log10(p))))), ' %',   -- p = 100 * 1.96 * sqrt(V) / estimate
               if(min(sampling_rate) = 0, ' (excl. unknown rate)', '')))
```

The time series returns the rounded number, or NULL (a gap) where the text would be "unknown rate", "unsampled" or "too few samples"; a bucket that mixes rate-0 rows with sampled rows shows the number without the marker. The exact SQL is built in `tests/sampling_error.py` and checked against the dashboard JSON by `--static`.

### Display rules

- 2 significant digits, never more: `±0.42 %`, `±3.1 %`, `±27 %`.
- All rows of the cell have `N ≤ 1` and at least one has `sampling_rate = 0`: **unknown rate**. The value may be under-counted by the real rate, so nothing about its precision is claimed.
- All rows of the cell have `sampling_rate = 1`: **unsampled**. Never ±0.
- A cell that mixes rate-0 rows with sampled rows shows the number with **(excl. unknown rate)** after it: the rate-0 rows add to the estimate but not to the variance, so the ±% describes the sampled part only.
- Fewer than **n_min = 50** sampled packets (`n`, rows with `N > 1`) in the cell: **too few samples** instead of a number.
- Rate-0 and rate-1 rows add to the estimates but not to the variance or to `n`.

### Why n_min = 50

The interval is a normal approximation around a count that is close to Poisson, so it is only as good as `n`. The simulation (below) draws cells with exactly known truth, 10 000 seeded runs per scenario, and measures how often the stated interval contains the truth:

- the packets interval at expected `n` of 1.5·n_min and up covers 94 % to 96 % for n_min = 30 as well as for 50. The bytes interval for packets of mixed size is dominated by the large packets, which are fewer: with n_min = 30, bimodal 40/1500 cells with mixed rates 1:100 and 1:1000 and `n` = 45 covered only 93.3 % to 93.7 % of the time (20 000 runs). With n_min = 50 the same scenarios cover 94.5 % or more, and so does every other scenario in the table;
- the candidates were 30, 50 and 100; 50 is the smallest where packets and bytes both stay at 94 % or more everywhere. 30 was the starting value; 100 hides more cells than it needs to.

Where the guarantee stops: it holds for cells whose *expected* sampled count is at least n_min. A cell whose expected `n` is below n_min can still show a number when its draw was lucky, and then its interval is too narrow (simulation, 1:1000, packets): expected n = 40 shows in 7 % of runs and covers 79 %; at 35, 1 % of runs show a number and none of them covers. The risk is small in absolute terms (those cells are rarely shown) but it is not zero.

### Where the number does not apply

The ±% covers random packet sampling only. It does not cover:

- rows with rate 0 (unknown rate): counted as 1 and not part of the variance. The cell says "unknown rate" when it has no sampled rows, or "(excl. unknown rate)" after the number when it has; the stat "Traffic with unknown sampling rate" gives their share;
- flow sampling (whole flows kept or dropped): a different variance, larger for few big flows;
- exporter or UDP loss (see `SanzuExporterUnknownSamplingRate` and the UDP loss test);
- packets larger than `max_packet_bytes`;
- top-N selection bias: the ranking is chosen from the estimates, so near-ties at the cut-off of a Top-N table may be ordered wrongly, and the entries that made it into the list are slightly biased up.

The Top-N bar gauges have no ± (the plugin has no error bar or second value); look the entry up in the table below it. Time series do not show error bars either; the error per bucket is in "Sampling error per bucket".

### Random and deterministic 1-in-N sampling

The formula assumes random (Bernoulli) packet sampling. Many routers sample deterministically instead: keep every Nth packet. For a cell whose packets are randomly interleaved with the rest of the exporter's traffic, that has no more variance than Bernoulli sampling (the kept positions are fixed in number, so a cell's share of them varies a little less), and the same formula is conservative. `--static` models it: a fixed number of kept positions, each in the cell with probability equal to the cell's share of the stream, which is within 1/N of every-Nth-packet sampling with randomly interleaved traffic (cell share of the aggregate stream 1 % and 20 %, N = 100 and 1000, IMIX and bimodal 40/1500, expected n 100 and 1000, 3000 runs each): packets coverage 0.944 to 0.967, bytes coverage 0.952 to 0.992, and the test asserts at least 0.94 for both.

It fails when the cell's traffic is synchronised with the sampler. In the adversarial case the cell sends exactly one packet every N packets of the aggregate stream (periodic probes, polling, a fixed packet train through a router): either the sampler's phase hits that residue and keeps every packet of the cell, so the estimate is N times the truth, or it does not and the cell is not seen at all. The same formula then covers the truth in 0 of 20 000 simulated runs. In practice the number is almost never shown: in 99 % of runs there are no samples ("too few samples"), and a wrong number appears only in the 1 in N runs where the phase hits (shown in 0.09 % to 1 % of runs for N = 1000 and 100). The ±% cannot detect this; it applies when traffic is not periodic at the sampler's period.

### How useful is the bytes bar

The bytes interval is an upper bound, because packet sizes are not stored. From the simulation (stated interval over the exact 95 % width):

- packets of one size, or mostly two sizes (all 1500, bimodal 40/1500): 1.0 to 1.02 times, essentially exact;
- a typical internet mix (IMIX): about 1.3 times the exact width, so the bar is useful and slightly cautious;
- other mixed-size traffic (uniform 40-1500): about 1.24 times;
- small-packet traffic (DNS-like, 60-300 bytes): about 2.7 times, so there the bytes bar is mostly a caution, not a measurement. The packets bar has no such slack.

The T7 zipf load generator (`loadtest/gen_data.py`) cannot measure this: it draws per-flow byte and packet totals (`bytes`, `packets` per flow record), not per-packet sizes, so there is no packet-size distribution to sample from. The size-class simulation in `tests/sampling_error.py` is the measurement.

### Simulation

`python3 tests/sampling_error.py --static` (part of `make test`, under 30 s, stdlib only, seeded and deterministic) runs it. Populations are size classes (packets per size), Bernoulli sampling is done exactly as Binomial(count, 1/N) per class, the truth is `Σ count·size`. Scenarios: rates 1:10, 1:100, 1:1000, 1:4096 and a cell mixing 1:100 and 1:1000; size mixes all 1500, bimodal 40/1500, IMIX (7×40, 4×576, 1×1500), DNS-like 60–300 and uniform 40–1500; expected `n` of 75, 100, 150, 1000 and 100 000; 10 000 runs each. The table gives the range over the five `n` values; `stated / true` is the median of the stated bytes interval over the exact 95 % half-width, so 1.00 means exact and 2.7 means 2.7 times too wide.

The test asserts packets coverage within 0.93 to 0.97 and bytes coverage at least 0.94 in every scenario. Bytes cover "at least 95 %" only up to the Monte Carlo and Poisson lattice wobble: where all packets have one size, the bytes interval is the packets interval (times 1.01), and coverage of a Poisson interval wobbles between 0.94 and 0.96 with the exact `n`.

| rates | size mix | packets coverage | bytes coverage | stated / true bytes half-width |
|---|---|---|---|---|
| 1:10 | all 1500 | 0.947–0.955 | 0.947–0.958 | 1.01–1.01 |
| 1:10 | bimodal 40/1500 | 0.945–0.952 | 0.949–0.954 | 1.02–1.02 |
| 1:10 | IMIX | 0.945–0.951 | 0.985–0.990 | 1.31–1.32 |
| 1:10 | DNS-like 60-300 | 0.940–0.952 | 1.000–1.000 | 2.68–2.69 |
| 1:10 | uniform 40-1500 | 0.948–0.951 | 0.980–0.986 | 1.24–1.24 |
| 1:100 | all 1500 | 0.941–0.954 | 0.941–0.957 | 1.01–1.01 |
| 1:100 | bimodal 40/1500 | 0.940–0.951 | 0.946–0.954 | 1.02–1.02 |
| 1:100 | IMIX | 0.946–0.953 | 0.984–0.991 | 1.31–1.32 |
| 1:100 | DNS-like 60-300 | 0.947–0.952 | 1.000–1.000 | 2.68–2.69 |
| 1:100 | uniform 40-1500 | 0.947–0.951 | 0.981–0.985 | 1.24–1.24 |
| 1:1000 | all 1500 | 0.944–0.950 | 0.944–0.954 | 1.01–1.01 |
| 1:1000 | bimodal 40/1500 | 0.944–0.951 | 0.947–0.955 | 1.02–1.02 |
| 1:1000 | IMIX | 0.944–0.951 | 0.984–0.990 | 1.31–1.32 |
| 1:1000 | DNS-like 60-300 | 0.941–0.954 | 1.000–1.000 | 2.68–2.69 |
| 1:1000 | uniform 40-1500 | 0.943–0.951 | 0.981–0.986 | 1.24–1.24 |
| 1:4096 | all 1500 | 0.947–0.957 | 0.949–0.957 | 1.01–1.01 |
| 1:4096 | bimodal 40/1500 | 0.944–0.952 | 0.946–0.957 | 1.02–1.02 |
| 1:4096 | IMIX | 0.944–0.954 | 0.985–0.991 | 1.31–1.32 |
| 1:4096 | DNS-like 60-300 | 0.943–0.952 | 1.000–1.000 | 2.68–2.69 |
| 1:4096 | uniform 40-1500 | 0.940–0.953 | 0.980–0.985 | 1.24–1.24 |
| 1:100 + 1:1000 | all 1500 | 0.942–0.952 | 0.944–0.953 | 1.00–1.01 |
| 1:100 + 1:1000 | bimodal 40/1500 | 0.943–0.949 | 0.944–0.954 | 1.02–1.02 |
| 1:100 + 1:1000 | IMIX | 0.945–0.950 | 0.979–0.989 | 1.31–1.32 |
| 1:100 + 1:1000 | DNS-like 60-300 | 0.943–0.951 | 1.000–1.000 | 2.67–2.69 |
| 1:100 + 1:1000 | uniform 40-1500 | 0.945–0.954 | 0.975–0.986 | 1.24–1.24 |

`python3 tests/sampling_error.py --live` (`make test-sampling-error`, needs the stack) inserts rows with `flow_type = 'TEST-SAMPLING-...'`, mixed rates including 0 and 1, and runs the new panels' SQL against `flows`, `flows_1m`, `flows_5m` and `flows_1h`. It compares each ±% with the Python formula and checks the "unknown rate" (rate 0 with rate 1), "unsampled" (rate 1 only), "(excl. unknown rate)" (rate 0 with sampled rows) and "too few samples" cases.

## Sizing: rows and disk per flow

**Read this first: every rollup size below is an upper bound for the independent-dimension zipf generator, not a forecast.** `LOADTEST_CARDINALITY=zipf` draws the exporter, interfaces, AS pair, countries and own prefix independently per flow, which is close to the worst case for a rollup. Real traffic repeats keys far more (an interface pair sees a limited set of AS pairs, a prefix sits in one country). A synthetic bounded-correlation model (each interface sees at most K AS pairs; synthetic, not measured traffic) gives 0.38 rollup rows per raw row at K = 10 and 0.77 at K = 100 for the same 3,000,000 flows, against 0.96 independent. Measure your own ratio (`loadtest/study/rollup_ratio.py --source`, `bytes_per_flow.py --sizes`) before sizing.

### How much the rollups shrink the data

A rollup row exists per distinct combination of its key columns in each time bucket, so rows per raw row depend on how many flows fall into one bucket and on how many distinct values the key columns take together. With the generator, one bucket of 3,000,000 flows produces 0.93 to 0.97 rollup rows per raw row and 0.998 at 60,000 flows per bucket (counts, not timings; extrapolations beyond 3,000,000 are fitted upper bounds and marked as such in the study). With the shipped key, which carries the AS pair, both countries, the interface indexes and the own-prefix attributes, the rollups cut row counts by a few percent on high-cardinality traffic with uncorrelated dimensions. They still make long-range dashboards fast, because they drop the address and port columns and the 15-day limit, but plan their disk as a copy of the raw table per tier on such traffic, not as a small fraction of it.

Rows removed at N = 3,000,000 when a column group is dropped from the key (run A): the AS pair -60.4 %, the interface indexes with their attributes -26.4 %, the two countries -6.2 %, the own-prefix attributes -3.3 %, the header fields (protocol, TCP flags, ToS, forwarding status, IP version) together -0.2 %. Dropping all geography (AS pair, countries, own prefix) would leave 0.006 rows per raw row. Adding a column multiplies the rows: a column that is a function of the current key costs +0.00 % (every NetBox and customer enricher output of the bench fleet, see [Enricher keys](#enricher-keys)); a per-flow column costs about +4 % at 3,000,000 flows per bucket (`src_port` +4.4 %, `dst_port` +4.3 %, `src_addr` +4.2 %, a source /24 or /48 +3.9 %) and more as buckets grow (`src_port` +11 % in an hour at 50,000 flows/s, extrapolated). With correlated keys the same columns cost far more (synthetic K = 10: +159 % for the same per-flow column at 3,000,000), so whether a port or address fits a rollup depends on how well the rest of the key already collapses. Method, tables and the checks of the model: [benchmarks/rollup-ratio.md](benchmarks/rollup-ratio.md).

### Disk use per flow

Measured on the same dataset (3,000,000 zipf flows, enrichers on; one replica, after `OPTIMIZE ... FINAL`): a raw flow costs 38.6 bytes in `flows_local` (compression ratio 6.5; 36.4 with the enrichers off), and a rollup row 16.0 (1m), 14.5 (5m) and 13.8 (1h) bytes. At these cardinalities the three rollups together cost 43.3 bytes per raw flow, more than the raw table: **an upper bound for the independent-dimension zipf generator, not a forecast**; with the correlated model's 0.38 to 0.77 rows per raw row they would be smaller. To size a deployment:

```
bytes per day on one replica = flows/s x 86400 x bytes per raw flow(table)
raw: 38.6;  rollup tier: rows per raw row(tier, flows per bucket) x bytes per rollup row(tier)
disk per replica = sum over tables of bytes per day x retention days   (raw 15, 1m 7, 5m 90, 1h 365)
```

Worked per replica with the generator's keys, **upper bound for the independent-dimension zipf generator, not a forecast** (rollup rows per raw row at 10,000 and 50,000 flows/s include the fitted extrapolation of the study):

| flows/s | raw 15 d | 1m 7 d | 5m 90 d | 1h 365 d | total |
|---|---|---|---|---|---|
| 1,000 | 0.05 TB | 0.01 TB | 0.11 TB | 0.42 TB | 0.59 TB |
| 10,000 | 0.50 TB | 0.10 TB | 1.08 TB | 4.02 TB | 5.7 TB |
| 50,000 | 2.50 TB | 0.46 TB | 5.27 TB | 19.57 TB | 27.8 TB |

On these keys the 1h rollup kept a year is the largest table, about 8x the raw table kept for 15 days; on real, correlated traffic expect less. Before compaction slack; marks and index files add about 1-2 % and are not counted.

Of the raw column, 3 days (up to about 4, parts move whole) are on the data disk and the other 12 on the
cold disk: at 10,000 flows/s about 100 GB and 400 GB per replica (arithmetic on the 38.6 bytes;
[tiered retention](benchmarks/tiered-retention.md#sizing)). The 5m column is the `flows_5m` rollup, still
kept 90 days.

The default column codecs are kept (**no migration 0210**). The rule, fixed before measuring, was at least 15 % off the size of `flows_local` with at most +5 % dashboard query CPU and +10 % INSERT CPU. Four candidates reach 15 % (-15.1 % to -27.0 %), but each raises the CPU of the dashboard query set by 10 to 36 % (median of 9 paired reps on a loaded host, load average 11 to 21) and INSERT CPU by 3 to 16 %. The one change that costs no query CPU, `ZSTD(3)` on the three IPv6 columns, saves 11.5 % with INSERT CPU +9 %. Where disk is the constraint, start from those codecs and measure. Not measured: background merge CPU, cold-cache wall-clock. Details: [benchmarks/storage.md](benchmarks/storage.md).

### Disk of the sketch tables

The [sketch tables](#distinct-addresses-beyond-15-days-sketch-tables) have one row per (bucket, exporter, interface pair, boundary pair), so their row count follows the key population (16,341 rows per bucket for the 260 exporters of the dataset, saturated from 300,000 flows per bucket), not the flow rate. Measured bytes per raw flow covered: 12.2 at 300,000 flows per bucket, falling to 10.4 at 3,000,000. Extrapolated per replica: at 10,000 flows/s about 9.0 GB/day (5m, 0.27 TB kept 30 days) and up to 9.0 GB/day (1h, up to 3.3 TB kept 365 days); at 50,000 flows/s up to 45 GB/day for 5m (up to 1.35 TB) and up to 9.6 GB/day for 1h (up to 3.5 TB). Per day the bytes cap at 116 GB for 5m and 9.6 GB for 1h whatever the rate. These are upper bounds for the independent-dimension zipf generator and its 100,000-address population, not forecasts; more exporters or interfaces mean proportionally more rows.

## Distinct addresses beyond 15 days: sketch tables

The rollups carry no addresses, so "how many distinct source or destination addresses in the last 30 days" cannot come from them, and raw keeps 15 days. `sanzu.flows_distinct_5m` (30 days; migration `0214`, 90 before) and `sanzu.flows_distinct_1h` (365 days) answer it. They are `ReplicatedAggregatingMergeTree` tables (`_local` plus a Distributed table, like the rollups), filled by materialized views on `flows_local` from migration `0211_distinct_sketch.sql` on, with one `uniqCombined64(14)` state of `src_addr` and one of `dst_addr` per time bucket, exporter, interface pair and boundary pair. There is no backfill: states cannot be rebuilt from the rollups.

`uniqCombined64Merge(14)` over any set of rows estimates the distinct addresses. Measured against `uniqExact` over 40 seeds and the shared zipf dataset, the RMSE is at most 1.0 % and the maximum error 2.9 % (from the zipf dataset; 2.58 % over the seeds; single sketches and merged states of 288 x 5 min and 720 x 1 h, cardinalities from 1,000 to 1,000,000; below about 1,000 addresses per row the count is exact). The Traffic overview panels ("Distinct source addresses", "Distinct destination addresses", "Distinct source / destination addresses per bucket") carry the label

```
estimated; RMSE 1.0 %, max 2.9 % (40 seeds + zipf data)
```

in title, description and legend, and read `flows_distinct_5m` for ranges that start within the last 30 days, else `flows_distinct_1h`, over every whole bucket that overlaps the range (so up to 5 minutes or an hour outside it). Precision 14 passed the pick rule by a thin margin (worst RMSE 0.963 %); 40 seeds put about +-11 % of relative uncertainty on an RMSE, so other or more seeds could land above 1.0 % (the measurement itself is deterministic), and the rule would then pick precision 17.

- With sampling, the addresses are those of stored flow records, so the value is a lower bound of the number of hosts.
- A row with large cardinalities costs about 2 x 12.3 KB at precision 14 (two states). Sketch bytes follow the number of (bucket, exporter, interface pair, boundary pair) keys, not the flow rate. Against the dataset's 260 exporters the key population was 16,341 rows per bucket (see [Disk of the sketch tables](#disk-of-the-sketch-tables)); a real fleet's was not measured.
- The two views add about 48 ms CPU (+16 %) per 50,000 inserted rows on top of the rollups, with a rep-to-rep spread of +-30 % on a loaded host: read it as tens of milliseconds. Connect rows/s with and without them was not measured in this study.
- The sketch tables are not counts. They **are reconciled** since migration 0218. Per closed hour and exporter (migration 0219, makes the additive rollups' check per exporter too: `rollup_reconcile` gets `differing_exporters`, because totals over exporters can cancel) the check compares `uniqCombined64Merge(14)` of each sketch's source and destination address states with raw's `uniqCombined64(14)` of `src_addr` and `dst_addr`. On ClickHouse 26.8 a sketch's merged estimate equals raw's `uniqCombined64(14)` for the same rows (per exporter, aligned boundaries; checked by the lead), so a difference is a difference in the rows. The check itself has not run on a server yet. It feeds `SanzuRollupMismatch`, can show a shortfall, but not a double (a block pushed twice changes nothing and the sketch is still right) and not a lost block whose addresses the exporter also had elsewhere in that hour. Hours before the sketches' first data are skipped (upgrades from 0.1.1). The rebuild of the three rollups below does not apply to them; their own is [here](#rebuild-a-distinct-address-sketch-from-raw).

`make test-distinct-sketch` checks them against `uniqExact` on both replicas. Method, tables of error and bytes: [benchmarks/distinct-sketch.md](benchmarks/distinct-sketch.md).

## Searching raw flows by address

`flows_local` has two bloom_filter skip indexes, `src_addr_bf` and `dst_addr_bf` (`bloom_filter(0.01)`, `GRANULARITY 4`, migration `0212_addr_index.sql`), about 0.7 bytes per row per index (1.39 B/row for the pair, 3.7 % of `flows_local` at 37.32 B/row). An exact address in the Raw flows dashboard reads about 1 % of the granules instead of all of them: on 102M rows over 15 days, a rare address took 363 ms of CPU instead of 10,816 ms (a rare address with an exporter and protocol: 372 ms instead of 9,591 ms). The dashboard adds an exact-address conjunct to its filter, so results do not change.

**Equality only.** The index does not help CIDR ranges (x1.04 of the unindexed CPU for an IPv6 /64) or addresses that appear in nearly every granule (a busy host: x0.97). Those scan the selected time range, as before, so narrow it. The false-positive floor (about 1 % of the granules) scales with the table. An address projection would also serve CIDRs and busy hosts, but cost 30.1 % of `flows_local` and +21.8 % INSERT CPU against +0.8 % for the filters, and was not adopted.

The migration adds the indexes and starts `MATERIALIZE INDEX` for existing parts, which runs as a **background mutation** on every replica and is not waited for; the migration returns at once. Watch it with

```sql
SELECT * FROM system.mutations WHERE database = 'sanzu' AND table = 'flows_local' AND NOT is_done
```

Until a part is materialized, lookups on it answer as before, correctly but slowly; new parts get the index on INSERT. On a 102M-row table the first build of the granularity-4 indexes took 7.1 s (`src_addr_bf`) and 6.5 s (`dst_addr_bf`) (one replica, load average 4-23); at 50,000 flows/s the table holds about 640 times more rows, so expect minutes to tens of minutes per index per replica (extrapolated, not measured). The indexes coexist with the exactly-once projection `prov_units` (it replaced `prov_bm`); the sink's offset lookup reads `prov_units`.

Wall-clock p50 and p95 under concurrency were **not measured** (no quiet window); the figures above are CPU time. Details and the method: [benchmarks/addr-lookup.md](benchmarks/addr-lookup.md).

## Prefix talkers (evaluated, not kept)

A 1-hour rollup by source /24 (/48 for IPv6) and destination prefix would not aggregate: at the zipf defaults it keeps 0.84 rows per flow at 3M flows per hour and an estimated 0.69 at 50,000 flows/s, 11.9 bytes per row, i.e. about 21 % of the raw table's bytes per day (the threshold set beforehand was 5 %) and, over a year of history, 5.1x the 15 days of raw. There is no `flows_prefix_1h` and no migration for it. Prefix-level questions beyond 15 days are not answerable from the rollups; use the AS and country columns of the 1h rollup, or export raw. See [benchmarks/prefix-talkers.md](benchmarks/prefix-talkers.md).

## Reconciliation: raw against the rollups

An insert into `flows_local` and the three MV inserts it triggers are not one transaction: a crash between them can leave the raw rows stored and a rollup short, or the reverse (ClickHouse issue [104661](https://github.com/ClickHouse/ClickHouse/issues/104661), closed as not planned), and ClickHouse's [guide on insert retries](https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries) warns that the views can end up out of sync with the source table. Sanzu does not prevent this; it detects it.

`sanzu.rollup_reconcile_mv` (migration `0201_rollup_reconcile.sql`, replaced by `0202_rollup_reconcile_48h.sql`: migration 0219 then also counts the exporters that differ, `differing_exporters`, so one exporter short and another over cannot cancel) is a refreshable materialized view that runs on every replica every 15 minutes. It compares, per hour, `count()`, `sum(bytes)` and `sum(packets)` of that replica's `flows_local` with `sum(flow_count)`, `sum(bytes)` and `sum(packets)` of its `flows_1m_local`, `flows_5m_local` and `flows_1h_local`, and appends the result to that replica's `sanzu.rollup_reconcile` (a plain MergeTree, not replicated, rows kept 30 days).

### Which hours are checked

An hour is **closed** 10 minutes after it ends. Each run checks:

- the last 3 closed hours;
- one older closed hour in rotation, 3 to 47 hours before the last closed one. By the rotation arithmetic each of those hours comes up at least every 15 hours, and for the last time 33.5 to 48 hours after it ends;
- the hour 48 hours before the last closed one, so every hour is looked at again at the four runs 48 h 15 min to 49 h after it ends. By then Kafka's default 48 h retention has passed for all of its flows, so data that arrived late (after an outage) is checked too;
- up to 12 hours whose newest check differed and that are less than 6 days old (least recently checked first), so a difference is not forgotten when its hour leaves the 3-hour window, and a repaired hour clears at the next run.

An hour is **mismatched** when its two newest checks both found the **same** non-zero difference. A single check can catch an insert or a replication fetch half way (the raw part is there, the rollup part not yet, or the reverse); such a difference is gone or has changed by the next check. A lost or doubled block stays the same. With the 15-minute schedule, drift in a recent hour is mismatched at the second run after the hour closes, about 30 minutes after the hour ends. While late data keeps arriving for an hour and the difference keeps changing, it is not counted until it settles. Drift that appears late in an hour's life is found at its next visit, which can be up to about 15 hours later.

A check started by hand with `SYSTEM REFRESH VIEW` counts like a scheduled one. Two of them a few seconds apart can both catch the same passing difference (a replica still fetching a part), and the hour then reads as mismatched until a later check finds it equal. Leave time for replication between manual checks.

What it does not see:

- a difference that cancels out within one hour (the same flows, bytes and packets lost and doubled);
- wrong dimension values with right totals;
- rows that never reached `flows_local` (loss before ClickHouse is not a raw/rollup difference);
- duplicates stored through `flows_local`: a batch inserted again after a crash between "ClickHouse stored it" and "Kafka offset committed" (redelivered in different batches, or after the dedup window) fires the MVs again, so raw and all three rollups inflate together and still agree (a block doubled in raw alone, which a ClickHouse crash can also leave, is a difference and is reported: see step 3 under [When SanzuRollupMismatch fires](#when-sanzurollupmismatch-fires)). The provenance audit finds those duplicates while the raw rows are retained ([schema.md](schema.md#audit)); measured rates are in [benchmarks/insert-faults.md](benchmarks/insert-faults.md). Preventing them is a separate follow-up, not done here;
- differences between two replicas, as long as each replica is consistent with itself;
- drift that appears in an hour more than about 49 hours after it ended, unless the hour is already flagged. The 48-hour visit is fixed in the view: it does not follow Kafka's retention, which Helm makes configurable (`kafka.topics.flowsRaw.retentionHours`, default 48), so with a longer retention, late data past 49 hours is not covered. A DLQ replay can also add rows to older hours (`flows-dlq` keeps 168 h, and replayed rows keep their `time_received`: [dlq-replay.md](dlq-replay.md));
- an hour's 48-hour visit on a replica that runs no check during that hour (down, or its refresh failing);
- any hour older than 6 days. A mismatched hour that is not repaired within 6 days drops out of the count and the alert clears, although the rollups stay wrong; its rows stay in `rollup_reconcile` for 30 days.

### Reading the table

Each replica has only its own rows, so read all of them with `clusterAllReplicas`, as an admin (Docker: `default`; Kubernetes: `sanzu_admin`). The `grafana` user may read the table of the replica it is connected to, but not the other replicas (no `REMOTE` grant). `differs` is 1 when any of the three figures differs. The hours whose newest check differs:

```sql
SELECT replica, hour, `rollup`,
       argMax(raw_flows - rollup_flows, check_time)     AS flows_diff,   -- positive: rollup is short, or raw has duplicates
       argMax(raw_bytes - rollup_bytes, check_time)     AS bytes_diff,   -- negative: rollup has too much
       argMax(raw_packets - rollup_packets, check_time) AS packets_diff,
       max(check_time) AS last_check
FROM clusterAllReplicas('{cluster}', sanzu.rollup_reconcile)
WHERE hour > now() - INTERVAL 6 DAY
GROUP BY replica, hour, `rollup`
HAVING argMax(differs, check_time)
ORDER BY hour, replica, `rollup`
```

(`rollup` is also an SQL keyword: quote it with backticks, `GROUP BY rollup` on its own is a syntax error.)

`SYSTEM REFRESH VIEW sanzu.rollup_reconcile_mv` runs a check now, on the replica you are connected to only. `system.view_refreshes` shows the last run, its duration and any error.

### Metrics and alerts

Prometheus scrapes every replica (job `clickhouse-rollup-reconcile`; on Kubernetes an endpoint of the ClickHouse PodMonitor, present when `monitoring.serviceMonitors.enabled`):

| Series | Meaning |
|---|---|
| `sanzu_rollup_mismatch_hours{rollup, replica}` | mismatched hours of the last 6 days, 0 when all agree |
| `sanzu_rollup_check_age_seconds{replica}` | seconds since the newest check |

`SanzuRollupMismatch` fires when a count is above 0 for 5 minutes. `SanzuRollupReconcileStale` fires when a replica has had no check for more than an hour: until it is fixed, "no mismatch" from that replica means nothing.

### Cost

Each run reads `time_received`, `bytes` and `packets` of the raw rows in the checked hours (the rollups are far smaller). Every hour has its own `time_received` range in the query, so only those hours are read. It runs with `max_threads = 2`.

Measured on 2026-12-08 on the Docker stack (16-core host shared with other work, 1-minute load average 15-22), with one closed hour of synthetic raw rows at 16,000 flows/s (57.6 million rows, 6,000 dimension combinations per minute) and the other checked hours nearly empty: 5 forced refreshes on each of the 2 replicas took 2.0-3.5 s (`system.view_refreshes.last_success_duration_ms`), reading 58.1 million rows / 1.08 GiB uncompressed; the five on one replica used 1.9-2.8 CPU seconds and 7.6 MiB peak memory (`system.query_log`).

The 48-hour visit (migration 0202) adds one hour to every run. Measured on 2026-12-09 on the same stack and kind of data (load average 22-39), with the full hour placed 48 hours back and the views of 0201 and 0202 run alternately, 30 forced refreshes each over both replicas: 0201, which does not read that hour, took 0.05-0.15 s (median 0.08 s) and read under 300 rows; 0202 took 1.7-4.3 s (median 2.4 s) and read 58.0 million rows / 1.08 GiB, with 1.7-3.8 CPU seconds and at most 9 MiB peak memory per refresh.

Estimate, not measured: at a steady 16,000 flows/s all 5 regularly checked hours are full, so a run reads about 290 million rows and takes about 5 times as long as with one full hour (roughly 10-18 s on that host, on the order of 1-2% of one core per replica averaged over 15 minutes). While hours are differing, each run also reads up to 12 of them: up to 17 hours, about 3.4 times the steady figure.

### When SanzuRollupMismatch fires

1. List the hours with the query above. Note which replicas, which rollups and the sign of the difference.
2. Rule out the passing cases: a replica that is catching up (`system.replication_queue`), or late data still arriving (consumer lag, a DLQ replay). Wait for them to finish and check again.
3. Decide which side is wrong. **Rebuilding assumes the raw rows are right**, and it overwrites the rollup. First run the provenance audit for the hour ([schema.md](schema.md#audit)), or look at `SanzuProvenanceDuplicates`.
   - **Exactly-once mode (unreleased, [delivery.md](delivery.md)).** If raw has 0 duplicate `(partition, offset)` pairs and no rows are missing against Kafka, **raw is authoritative: rebuild all three rollups from it.** In this mode a rollup can differ from raw after a rollup push failed inside ClickHouse. One failing push aborts all three pushes of that INSERT, and when a second writer raced for the same unit index all three rollups can end up over raw by the same remainder and agree with each other: their agreement is no sign that raw is wrong. A rebuild from raw fixes this case (verified in the fault tests, [benchmarks/exactly-once.md](benchmarks/exactly-once.md)). If the audit does find duplicate rows in raw, treat the hour as in at-least-once mode below.
   - **At-least-once mode.** If the audit reports duplicate rows and raw is above a rollup, raw holds a block twice and that rollup is right: do not rebuild it. That happened after ClickHouse was killed mid-insert ([benchmarks/insert-faults.md](benchmarks/insert-faults.md)), sometimes with one rollup doubled along with raw and the others right, so a rollup that agrees with raw is not proof that raw is right. Removing duplicate raw rows is not documented yet; leave such an hour as it is and record it. With no duplicate rows reported:
     - One or two rollups differ from raw and another agrees with raw: rebuild the ones that differ.
     - All three rollups agree with each other and differ from raw: the raw table may be the wrong side (it lost a block, or doubled one outside the audited window). Do not rebuild until you know. Compare `flows_local` on the other replica, and check ClickHouse's logs around the hour for crashes and failed inserts.
4. Rebuild the hour (next section), then run `SYSTEM REFRESH VIEW sanzu.rollup_reconcile_mv` on every replica and check that the newest rows no longer differ. The alert clears after the next scrape.

Record what happened: a mismatch means an insert went wrong somewhere.

## Rebuild a rollup from raw

This section rebuilds `flows_1m`, `flows_5m` and `flows_1h`; the two distinct-address sketches have [their own rebuild](#rebuild-a-distinct-address-sketch-from-raw) (run in a single-server test, not on a replicated cluster).

Delete the rollup rows of the time range, then insert them again from the raw rows. **Never run the `INSERT` on its own**: the rollups are SummingMergeTree tables, so rows inserted a second time are added to the first, and the range counts twice (reconciliation then shows a negative difference).

### When Connect may keep running (exactly-once mode)

*Derived from the code, checked in the simulator: open (the lead gives the result).* Why 60 minutes: a sink process can still send a stored INSERT again to repair a rollup, but only as long as raw keeps its deduplication record: `replicated_deduplication_window_seconds` after the raw part was created, 3600 s as shipped. The offsets are committed after that. So 60 minutes after every partition is past the hour, no repair of its rows can come any more. Two exceptions: (1) if you raised `replicated_deduplication_window_seconds`, wait that long instead (`clickhouse/replay_offsets.sh --caught-up` takes it into account and prints the time; if it cannot read the window on every server it ends with status 5 and prints none); (2) a Connect process or a ClickHouse server that was frozen (paused VM, SIGSTOP) and goes on later is not covered: then stop Connect, rebuild, raise, start. The generation raise protects raw's unit numbers, and a rebuild does not touch raw. But an INSERT that is less than an hour old may still be sent again by the sink, and then its rows would be in the rollup twice. So there are two cases.

**A. Connect keeps running, no raise, if all of this holds:**

1. The hour has ended, and every partition's committed offset is past its last record. A held or lagging partition counts as not past. Read-only check, Connect may run: `clickhouse/replay_offsets.sh --docker [--project NAME] --caught-up --from 'YYYY-MM-DD HH:00' --to 'YYYY-MM-DD HH:00'` (or `--helm --namespace NS --release NAME`; whole hours in the server's time zone, `--to` exclusive). It prints one line per partition (partition, committed, needed, past) on stdout, and on stderr either `PAST: ...` with the time from which the rebuild is allowed (60 minutes after the check, or the deduplication window of `flows_local` if that is longer: take that time, do not work it out yourself) or `NOT YET ...` with the reason. Exit 0: every partition is past and the range ended at least 30 minutes ago; only 0 allows case A, from the printed time, if no DLQ replay is started before the rebuild is done. Exit 1: not yet (a partition is behind or held, an hour has not ended or ended less than 30 minutes ago, or a DLQ replay runs); exit 2: usage; exit 5: could not check, also when every partition has passed but the deduplication window of `flows_local` cannot be read on every server (the message says so, and no time is printed). With anything but 0 use case B. Limit: a producer held up for more than 30 minutes beside another one on the same partition is not noticed. PAST was seen in a live run (Docker, 24 partitions); NOT YET and the error cases are tested against doubles only.
2. 60 minutes, or the deduplication window of `flows_local` if that is longer, have gone by since that was checked.
3. No DLQ replay runs during the rebuild.
4. Raw holds the whole hour, and the rebuild deletes first and runs with `deduplicate_insert = 'disable'` (the block below does).

**B. Otherwise** (newer hours, or no time to wait): scale Connect to 0, check that no INSERT by `sanzu_ingest` is running, rebuild, raise the generation (`clickhouse/raise_generation.sh`), start Connect.

Deleting rollup rows **without** rebuilding them still needs the raise if Connect writes or replays that day ([delete-and-replay](operations-runbook.md#deleting-raw-rows-and-replaying-them-backfill)). In at-least-once mode there is no raise: keep Connect and any DLQ replay away from the range.

Conditions of the rebuild itself:

- The range is whole hours, `from` inclusive to `to` exclusive.
- The raw rows of the whole range still exist and are complete (raw is kept 15 days). Rebuilding an hour whose raw rows have expired deletes the only copy.
- Nothing may WRITE rows into the range between your delete and your insert: Connect is at 0 (case B) or past the range (case A), and no DLQ replay runs. A row that arrives in between is rolled up by the MV and again by your insert. While Connect stands still nothing arrives, and rows that Connect stores after the restart reach the rollup through the view, once. In exactly-once mode [the rule above](#when-connect-may-keep-running-exactly-once-mode) says when Connect may still run; in at-least-once mode Connect is at 0 as well.
- Run it on one replica of each affected shard, against the `_local` tables, after `SYSTEM SYNC REPLICA sanzu.flows_local`. Replication takes the change to the other replicas. Do not use the Distributed tables: with more than one shard they would put the rebuilt rows on other shards than their raw rows.

Optionally keep a copy of what you are about to delete:

```sql
CREATE TABLE sanzu.flows_1m_before_rebuild AS sanzu.flows_1m_local ENGINE = MergeTree ORDER BY time_received;
INSERT INTO sanzu.flows_1m_before_rebuild
SELECT * FROM sanzu.flows_1m_local WHERE time_received >= '2026-12-08 12:00:00' AND time_received < '2026-12-08 13:00:00';
```

Then, with the range as query parameters (`clickhouse-client --param_from='2026-12-08 12:00:00' --param_to='2026-12-08 13:00:00' --multiquery`), for `flows_1m`. For `flows_5m` and `flows_1h` change the table name in both statements and `toStartOfMinute` to `toStartOfFiveMinute` or `toStartOfHour`. `tests/rollups.sh` runs exactly this block against all three rollups.

<!-- rebuild-sql (tests/rollups.sh runs this block) -->
```sql
SET deduplicate_insert = 'disable';

ALTER TABLE sanzu.flows_1m_local
    DELETE WHERE time_received >= {from:DateTime} AND time_received < {to:DateTime}
    SETTINGS mutations_sync = 2;

INSERT INTO sanzu.flows_1m_local
SELECT
    toStartOfMinute(time_received) AS time_received,
    sampling_rate, flow_type,
    exporter_address, exporter_name, exporter_site, exporter_role,
    in_if_index, out_if_index,
    in_if_name, in_if_description, in_if_boundary,
    out_if_name, out_if_description, out_if_boundary,
    in_if_speed, out_if_speed,
    src_as, dst_as, src_country, dst_country,
    src_net_name, src_net_site, src_net_role, src_net_tenant,
    dst_net_name, dst_net_site, dst_net_role, dst_net_tenant,
    ip_version, proto, tcp_flags, ip_tos, forwarding_status,
    sum(bytes) AS bytes, sum(packets) AS packets, count() AS flow_count,
    src_customer_id, dst_customer_id,
    exporter_nb_site, exporter_nb_role, exporter_nb_tenant,
    in_if_nb_type, out_if_nb_type
FROM (SELECT * FROM sanzu.flows_local          -- filter in a subquery, so it applies to the
      WHERE time_received >= {from:DateTime}   -- raw time and not to the bucket alias
        AND time_received < {to:DateTime})
GROUP BY ALL;
```

The `INSERT` has no column list, so the `SELECT` must list **exactly the columns of the rollup, in the order of `system.columns`**: the original dimensions, the three measures, then the columns that migrations added later (the seven enricher keys of 0303 come last, after `flow_count`). `SELECT as_select FROM system.tables WHERE database = 'sanzu' AND name = 'flows_1m_mv'` shows the query of the current view, and a later `sanzu-enrich gen` rollup output adds columns to it and to this block. `tests/rollups.sh` fails if the block's columns differ from those of any `flows_R_local`.

Keep `SET deduplicate_insert = 'disable'`. ClickHouse remembers the hashes of recent inserts into a Replicated table, also after their rows are deleted. On 26.8.55.16 (2026-12-08), an `INSERT ... SELECT` with a fixed row order, repeated after a `DELETE`, was silently skipped with the default settings and left the hour empty; `insert_deduplicate = 0` did not prevent it, because `deduplicate_insert` supersedes it. (The same statement without an explicit order was not skipped in that run; do not rely on that.)

### Rebuild a distinct-address sketch from raw

For `flows_distinct_5m` and `flows_distinct_1h`, under the same conditions as the three rollups: the same [rule for when Connect may keep running](#when-connect-may-keep-running-exactly-once-mode), whole hours, raw holds the whole range (15 days; the sketches themselves are kept 90 and 365 days, so a sketch of an older hour cannot be rebuilt), run on one replica of each affected shard against the `_local` tables after `SYSTEM SYNC REPLICA sanzu.flows_local`. **Tested only in part:** the statements are the `SELECT` of the sketch views (migration 0211) in the delete-first form of the rebuild above. They were run on ClickHouse 26.8.55.16 in a single-server test without replication (`clickhouse local`, 340,000 raw rows over 4 hours; in two hours the sketches lacked raw rows or held 5,000 addresses that raw does not have): before, 7,640 of 15,360 groups (5m) and 640 of 1,280 (1h) were wrong; after, 0 and 0 over all 4 hours, the neighbouring hours were untouched, and a second run changed nothing. Not run on a replicated cluster, with the Replicated engine, or with Connect running. Keep `SET deduplicate_insert = 'disable'`. Do it for `flows_distinct_5m_local` with `toStartOfFiveMinutes`, and again for `flows_distinct_1h_local` with `toStartOfHour`:

<!-- sketch-rebuild-sql (not run by tests/rollups.sh) -->
```sql
SET deduplicate_insert = 'disable';

ALTER TABLE sanzu.flows_distinct_5m_local
    DELETE WHERE time_received >= {from:DateTime} AND time_received < {to:DateTime}
    SETTINGS mutations_sync = 2;

INSERT INTO sanzu.flows_distinct_5m_local
SELECT
    toStartOfFiveMinutes(time_received) AS time_received,
    exporter_address, in_if_index, out_if_index, in_if_boundary, out_if_boundary,
    uniqCombined64State(14)(src_addr) AS src_addrs,
    uniqCombined64State(14)(dst_addr) AS dst_addrs
FROM (SELECT * FROM sanzu.flows_local
      WHERE time_received >= {from:DateTime}
        AND time_received < {to:DateTime})
GROUP BY ALL;
```

The delete matters: a sketch only grows, so an address that does not belong to the hour (the **over** case) stays unless the rows are deleted first. Afterwards run `SYSTEM REFRESH VIEW sanzu.distinct_reconcile_mv` on every replica and check that the newest rows no longer differ.

A rebuild only re-adds the raw rows as they are stored. It does **not** re-enrich: names, boundaries, countries and sampling rates were set when each flow was ingested, and a corrected inventory applies to flows ingested after Connect loads it. No procedure here changes them afterwards.

## Backfill

The MVs see new inserts only, so rows stored before they existed are not in the rollups. To add them, [rebuild](#rebuild-a-rollup-from-raw) the hours concerned, for each rollup. Because the rebuild deletes first, it cannot double count, including for rows near the cut-over that the MVs had already rolled up. In exactly-once mode follow [the rule for when Connect may keep running](#when-connect-may-keep-running-exactly-once-mode). Backfill copies the stored column values; it cannot fill in enrichment that was empty at ingest. The raw table holds only 15 days, so a backfill can recover at most that much history.

## Tests

`tests/rollups.sh` (after `make up`) checks, quiet on success:

1. Schema on both replicas: engine, partition key, TTL, sort key prefix and exact column list of each `_local` table; the Distributed tables; the MVs reading `flows_local`.
2. Exact per-bucket `sum(bytes)`, `sum(packets)`, `sum(flow_count)` for synthetic rows (unique `flow_type = 'TEST-...'`, mixed sampling rates including 0, spread over one minute, two 5-minute buckets and two hours), read through each Distributed table and each replica's `_local` table.
3. Generator rows reach `flows` and all three rollups within 90 s.
4. Reconciliation, on both replicas: the stored data reconciles with no difference; then rows deleted from `flows_1m`, extra bytes in `flows_5m`, a row in `flows_1h` for an hour with no raw rows, drift in an hour outside the rotation, and drift in the hour 48 hours before the last closed one are each recorded; the deployed view's hour list, evaluated for every quarter hour of a simulated week, revisits every hour 48 to 49 hours after it ends; one check alone counts nothing, two make `sanzu_rollup_mismatch_hours` non-zero in Prometheus and `SanzuRollupMismatch` pending; the rebuild block above clears it; the same `INSERT` without the `DELETE` is caught as a double count. It needs `docker compose` (to reach the second replica) and takes a few minutes, mostly waiting for scrapes.

`tests/sampling_error.py --static` (in `make test`) runs the sampling-error simulation and checks that the dashboard SQL contains the formula; `--live` (`make test-sampling-error`) checks the panels on synthetic rows against `flows` and every rollup. See [Sampling error](#sampling-error).
