# 08 - Flow-analytics cardinality and rollup practice

Method notes. Pages were read with WebFetch (a small model extracts from the page; quotes are as returned, under ~125 chars each) or with curl for raw GitHub files and the sFlow page. Where I read code (Akvorado definition.go, migrations_helpers.go) I only extract facts, not code (AGPL). "not verified" = I could not confirm.

## A. Akvorado (ClickHouse; AGPL, cite ideas only)

A1. Consolidated tables per resolution exist and drop IP and port columns.
- URL: https://raw.githubusercontent.com/akvorado/akvorado/main/console/data/docs/80-design.md
- Quote: "Next to it, *Akvorado* maintains consolidated tables, one per resolution: `flows_1m0s`, `flows_5m0s` and `flows_1h0m0s`. They hold the same flows aggregated over a time interval, without the columns that have too many different values, like IP addresses and ports. Each table has its own retention, so you can keep one year of hourly data and only two weeks of raw data. When a query does not need the missing columns, the console reads the smallest table that can answer it."

A2. Default resolutions and TTLs.
- URL: https://raw.githubusercontent.com/akvorado/akvorado/main/console/data/docs/50-configuration.md (section "ClickHouse")
- Quote: "Here is the default configuration, featuring a 1-year retention of data:" followed by interval 0 ttl 360h (15 days), 1m ttl 168h (1 week), 5m ttl 2160h (3 months), 1h ttl 8760h (1 year).
- Quote: "consolidated tables do not contain information about source/destination IP addresses and ports by default. That's why you may want to keep the interval-0 table data a bit longer."
- Quote: "`max-partitions` defines the number of partitions to use when creating consolidated tables"

A3. Opt-in per-column control: main-table-only.
- Same URL, schema section. Quote: "It is also possible to make some columns available on the main table only or on all tables with `main-table-only` and `not-main-table-only`." Example keeps SrcMAC/DstMAC main-only and puts `not-main-table-only: SrcAddr, DstAddr` (i.e. addresses CAN be forced into aggregated tables).
- Internals doc: https://raw.githubusercontent.com/akvorado/akvorado/main/console/data/docs/81-internals.md - "Use `ClickHouseMainOnly` if the column is expected to take up a lot of space."

A4. Which columns are main-only (from source, facts only). URL: https://raw.githubusercontent.com/akvorado/akvorado/main/common/schema/definition.go
- ClickHouseMainOnly: SrcAddr, DstAddr, SrcNetMask/DstNetMask, SrcNetPrefix/DstNetPrefix (materialized), SrcASPath/DstASPath (Array(UInt32)), communities (Array), SrcPort, DstPort (also at least one more IPv6 col and several UInt32 cols: NextHop and similar).
- Kept in aggregated tables (not main-only): SrcAS, DstAS, Src/DstNetName, NetRole, NetSite, NetRegion, NetTenant, Src/DstCountry (FixedString(2)), GeoState, Dst1stAS/2ndAS/3rdAS (generated from path), InIfName, InIfDescription, InIfSpeed, InIfConnectivity, InIfProvider, InIfBoundary (and Out*), EType, Proto, ForwardingStatus, Exporter name/group/role/site/region/tenant, PacketSizeBucket (alias).
- Disabled by default (opt-in): TCPFlags (UInt16), IPTos (UInt8), IPTTL, ICMP type/code, VLAN, MAC etc. (Group L3L4 / L2). So Akvorado does NOT keep tcp_flags/ip_tos unless the operator enables them; once enabled they are non-main-only i.e. part of the aggregated key.
- Implication for IPs: aggregated tables hold NO address and NO prefix (prefix is main-only), only network NAMES/roles from an operator-supplied networks list, plus AS and country. This matches Sanzu's design (own-prefix names kept, no raw IPs).

A5. NotSortingKey concept (facts from source). Same definition.go + clickhouse.go (https://raw.githubusercontent.com/akvorado/akvorado/main/common/schema/clickhouse.go): function ClickHouseSortingKeys skips columns that are `ClickHouseNotSortingKey || ClickHouseMainOnly`.
- Consolidated tables use SummingMergeTree summing only Bytes and Packets (migrations_helpers.go: `mergeTreeEngine(... "Summing", Tuple(Bytes, Packets))`), and ORDER BY = primary keys + every non-main-only, non-NotSortingKey column.
- Primary keys (in order): TimeReceived, ExporterAddress, EType, Proto, InIfName, SrcAS, ForwardingStatus, OutIfName, DstAS, SamplingRate.
- NotSortingKey columns (so NOT part of the aggregate key; they ride along as functionally dependent on the key columns): ExporterName/Group/Role/Site/Region/Tenant, InIfDescription, InIfSpeed, InIfConnectivity, InIfProvider, InIfBoundary, Bytes, Packets (and aliased columns like PacketSize). Idea: interface description/speed/provider are treated as attributes of the interface (name), not independent dimensions, so they do not multiply rows. Caveat: rows with differing values would not merge, so this relies on them being a function of the key. (Inference, not stated in docs.)
- SamplingRate is in the primary key: rows with different sampling rates are never summed together. Bytes/packets stored are RAW sampled values, not multiplied at ingest (see A6).

A6. Sampling rate handling.
- Raw table stores SamplingRate per flow (UInt64, primary key column). I did not verify where the multiplication by SamplingRate happens (console query layer presumably); not verified.
- https://raw.githubusercontent.com/akvorado/akvorado/main/console/data/docs/14-scaling.md - Quote: "Various bottlenecks can cause dropped packets. This is problematic because the reported sampling rate becomes incorrect, and you cannot reliably calculate the number of bytes and packets."
- https://raw.githubusercontent.com/akvorado/akvorado/main/console/data/docs/50-configuration.md - rate-limit: "When the rate is exceeded, excess flows are dropped before being written to ClickHouse. The sampling rate of the remaining flows is adjusted to compensate for the dropped flows."
- Also `default-sampling-rate` / `override-sampling-rate` configurable per subnet.

A7. IP handling in the console. console/query/column.go has `ConsoleTruncateIP` flag on SrcAddr/DstAddr and filter code that "matches a truncated address as a subnet" (source: https://raw.githubusercontent.com/akvorado/akvorado/main/console/query/column.go). That is query-time truncation of main-table addresses, not a stored /24 rollup.

A8. Design rationale for dropping IPs/ports (maintainer). URL: https://vincent.bernat.ch/en/blog/2022-clickhouse-meetup-akvorado
- Quote: "IP addresses and TCP and UDP ports" are omitted from aggregate tables; privacy drives the IP removal and ports "are mostly random" (paraphrase by extractor; exact wording not verified).
- Quote: "They keep data for seven days, 90 days, and for five years very efficiently." (2022 defaults; docs now 1 week / 3 months / 1 year.)
- Quote: "It should be a multiple of the resolution of the table for data to look good."
- Queries requesting src/dst IP must use the main table.

A9. Dictionaries / query-time vs ingest-time enrichment.
- Same Bernat page: AS number to name dictionary (about 100,000 entries), protocol number to name; networks dictionary uses IP_TRIE layout and "is applied during ingestion" (i.e. network name/role/site stored in the row, per extractor). Custom dictionaries doc (50-configuration.md): `ip_trie` layout "for a single `String` key containing a prefix, like `2001:db8::/32`, matched against an IP address dimension."
- ASN names: `clickhouse.asns` "maps AS number to names (overriding the builtin ones)"; names resolved at query time via dictionary (not stored per row) - docs 13-operating.md notes "The `networks` dictionary can use a lot of memory." Exact where-applied for ASN names not fully verified.
- Materialization trade-off (50-configuration.md): "With `materialize`, you can control if an dimension computed from other dimensions (e.g. `SrcNetPrefix` and `DstNetPrefix`) is computed at query time (the default) or materialized at ingest time. This reduces the query time, but increases the storage needs."

A10. Exporter/interface classification. 80-design.md: "Interface rules add a *boundary* (external or internal), a *network provider* and a *connectivity type* (PNI, IX, transit) to each interface." Console tip (01-explore.md): filter `InIfBoundary = external` "because without it, the same traffic is counted again on the internal interfaces."

A11. Console top-N + Other. https://raw.githubusercontent.com/akvorado/akvorado/main/console/data/docs/01-explore.md - Quote: "Everything that does not fit in the 10 first values goes to a band named 'Other'." and "Use 'Top by' to decide which values are kept when the limit is reached. `avg` keeps the values with the highest average over the period, `max` keeps the ones with the highest peak." This is query-time top-K+Other, not storage-time.

A12. Index choices on the main table (50-configuration.md): bloom(0.001) on SrcAddr/DstAddr, SrcAS/DstAS, ports, countries; `set(0)` on boundary/connectivity/provider; minmax on ExporterName.

A13. Numbers.
- https://vincent.bernat.ch/en/blog/2022-akvorado-flow-collector - Quote: "Akvorado is performant enough to handle 100 000 flows per second with 64 GB of RAM and 24 vCPU." and "With 2 TB of disk, you should expect to keep data for a few years."
- https://vincent.bernat.ch/en/blog/2022-clickhouse-meetup-akvorado - Quote: "Currently it's 30,000 flows/s and the target is 100,000 flows/s." and "It's half a terabyte of data" for the main table's 15 days; 1 TB disk on the VM. DERIVED (mine, rough): 30,000 x 86,400 x 15 = 3.9e10 flows; 5e11 B / 3.9e10 = about 13 bytes per flow compressed. Caveat: rate may have varied, "half a terabyte" may be approximate, and might include aggregates. Treat as order-of-magnitude (10-20 B/flow). No rollup-ratio number is published by Akvorado.
- 13-operating.md gives a query on system.parts_columns to compute per-column compression ratio; no numbers.
- NANOG (secondary, not fetched; mailman URL redirects): search snippet claimed "1 TB seems enough to keep data for about 5 years at 30k flows/s" - not verified.

## B. Other flow stacks

B1. goflow2 compose example (ClickHouse). URL: https://raw.githubusercontent.com/netsampler/goflow2/main/compose/kcg/clickhouse/create.sh
- Raw table flows_raw columns: time_*, sequence_num, sampling_rate, sampler_address, src_addr, dst_addr, src_as, dst_as, etype, proto, src_port, dst_port, bytes, packets; PARTITION BY date ORDER BY time_received_ns.
- Rollup flows_5m: SummingMergeTree keyed (date, timeslot, src_as, dst_as, etypeMap.etype) with sums bytes, packets, count(). No IPs, no ports, no interfaces; it also stores `count` (number of sampled flow records) alongside bytes/packets. README: "stores raw data and aggregates over specific columns using `MATERIALIZED TABLES` and `VIEWS`" (https://raw.githubusercontent.com/netsampler/goflow2/main/compose/kcg/README.md). Sampling rate is not applied in the rollup (raw sums).

B2. IPinfo + goflow2 + ClickHouse: https://community.ipinfo.io/t/monitor-network-traffic-with-clickhouse-goflow2-and-ipinfo/6675 - no rollups; src/dst_addr stored as String; ASN/country joined via IP_TRIE dictionary ("uses an IP_TRIE internally so this is very fast"); aggregate queries group by country/ASN not IP. No storage numbers.

B3. Cloudflare Network Analytics v2. URL: https://blog.cloudflare.com/building-network-analytics-v2/
- Quote: packet-sample time series data is "rolled up into one-minute buckets and inserted into a ClickHouse database for long-term storage."
- Quote: "In our experience, that table is roughly 0.002% of the original data size" (a precomputed per-attack aggregate table with min/max Dest IP, min/max Dest Port, sum(Sample Interval); "not all columns of the original table are included"). This is the one published rollup-size ratio for a network-sample system (about 50,000x), but it is per-attack summaries, not a time x dimension rollup, so not directly comparable to Sanzu.
- Technique worth citing: "we only really want to know whether there is one value or multiple values" - replace uniq() of IP/port with min/max comparison (one value vs many), summed `sum(SI)` (sample interval) carries the sampling weight.

B4. Cloudflare ABR. URL: https://blog.cloudflare.com/explaining-cloudflares-abr-analytics/
- Quotes: "When using ABR with ClickHouse, we write the same data at multiple resolutions into separate tables."; "Usually, we cover seven orders of magnitude – from 100% to 0.0001% of the original events."; "Rollups save space by computing either complete or partial aggregations of the data as it arrives."; "They also destroy some information."; "Useful answers do not benefit from being overly exact."; "If your site has a lot of traffic and you're looking at the Top K URLs or browser types, there will be no difference visible at different resolutions."; "The estimate of topK derived from a sample is biased and dependent on the distribution of the underlying data."; "instead of taking a random sample of all requests, we take a random sample of IP addresses" (distinct reservoir sampling for unique counts). Note: ABR is sampling-based (different sample rates per table), not time-rollup; but the philosophy (precision no better than needed) transfers.

B5. ElastiFlow: https://docs.elastiflow.com/additional-resources-reference-articles/faq/storage_optimization - only gives "reducing the storage requirements to store NetObserv flow data by up to 70%" (TSDS) and "up to 60%" on OpenSearch. Nothing on cardinality or record size. Vendor claims. (The "flow record size" doc I was asked for was not found.)

B6. pmacct + ClickHouse: not read (no source located in time). not verified.

## C. Druid / Imply

C1. Druid powered-by page. URL: https://druid.apache.org/druid-powered (first 100,000 of 100,802 chars read; last 802 not read).
- Cisco: "network flow data" real-time analytics platform.
- Verizon: "network analytics platform" with "traffic capacity management using Netflow and network statistics."
- Jolata: "the realtime network perfomance managment platform."
- Hexaglobe: "network and CDN analytics."
- Swisscom: anomaly detection across "core-network devices."
- Shopee: "network performance analysis."
- Netflix: "content flow" etc.
- (Quotes are extractor-returned fragments; page lists none with rollup ratios.)

C2. Druid rollup docs. URL: https://druid.apache.org/docs/latest/ingestion/rollup/
- Quote: "Rollup is a form of summarization or pre-aggregation." ; rollup can "reduce row counts by potentially orders of magnitude."
- Quote: "Design your schema with fewer dimensions and lower cardinality dimensions to yield better rollup ratios."
- Quote: "Use sketches to avoid storing high cardinality dimensions, which decrease rollup ratios."
- Quote: "You don't need raw values from high-cardinality dimensions."
- Best effort: "Druid may not perfectly aggregate input data." Kafka/Kinesis always best-effort.
- Paraphrase of "Maximizing rollup ratio" (extractor could not quote verbatim): compare COUNT of stored rows with ingested events via a `num_rows`/count metric; use coarser queryGranularity (e.g. PT5M instead of PT1M); consider keeping a full datasource plus a smaller abbreviated one for common queries; compact/reindex if best-effort.

C3. Netflix Druid. Netflix blog (netflixtechblog.com and medium) returned HTTP 403 - NOT read. Secondary only (WebSearch summary, not verified against source): "ingesting over 2 million events per second and querying over 1.5 trillion rows" (Imply case study https://imply.io/case-studies/netflix-delivers-real-time-observability-for-playback-quality/ read directly: "Netflix ingests 2 million events per second and queries 1.5 trillion rows in milliseconds"). The "115 billion rows per day" figure came only from a search snippet; not verified. No rollup ratio, segment counts, or IP sketch details verified.

C4. Imply network pages. imply.io/blog/an-end-to-end-streaming-analytics-stack-for-network-telemetry-data/, /blog/kappa-architecture-at-ntt/, /blog/who-is-knocking/ all returned only site teasers/navigation (old posts gone after site redesign); web.archive.org blocked by the fetch tool. So: no verified Imply flow-rollup ratios, dimension pruning, or IP sketch guidance. Search snippets (unverified) say NTT GIN flow analytics "is centered around a 'traffic matrix'" and the Imply NTT case study lists ">100 thousand events each second" (case-study page stat).

## D. Generic techniques

D1. Top-K / heavy hitters: Space-Saving (Metwally, Agrawal, El Abbadi, ICDT 2005; UCSB TR 2005-23) https://old.cs.ucsb.edu/research/tech_reports/reports/2005-23.pdf (search metadata only, paper body not read). Stated (via search summary): returns top-k' elements with guarantees and "significant space reductions with no loss in accuracy" - not verified from the PDF.
- ClickHouse topK: https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/topk - "Implements the Filtered Space-Saving algorithm for analyzing TopK"; "This function does not provide a guaranteed result."; "If uniq(column) > N * load_factor, result of topK function will be approximate."

D2. Count-Min sketch: Cormode and Muthukrishnan, J. Algorithms 55(1):58-75, 2005, https://www.cs.ox.ac.uk/people/graham.cormode/pubs/html/CormodeMuthukrishnan04CMJalg.html (title/abstract-level only via search; paper not read).

D3. Prefix aggregation (/24, /48), port bucketing, tcp_flags combos: I found NO authoritative engineering source with measured effects. Evidence found: Akvorado drops IPs/ports entirely in rollups and keeps network names from a prefix list; Cloudflare keeps min/max IP and port per aggregate; Akvorado has `PacketSizeBucket` as bucketed alias dimension. tcp_flags: Akvorado has it opt-in only (UInt16, disabled by default). Not verified any stated effect on cardinality.

D4. Lossy flow compression paper (arXiv 2504.20729, https://arxiv.org/html/2504.20729v1): "Results reveal that scalar quantization provides the best tradeoff between compression and accuracy."; campus dataset one day: ">14.3 million flows, ... 14.9 GB of Gzip-compressed logs" (14.9e9/14.3e6 about 1000 B/flow for rich logs with 175 features; not comparable to ClickHouse columnar). Not about rollups.

## E. Sampling accuracy (sFlow)

URL: https://sflow.org/packetSamplingBasics/index.htm (equations are images; I downloaded and viewed them: .../images/sampling-equation-5.jpg is Equation 4 and Equation 17; sampling-equation-3.jpg is Eq 3; sampling-equation-4.jpg is Eq 16).
- Eq 3 (image): 95% interval = [N_c - 1.96*sigma, N_c + 1.96*sigma].
- Eq 4 (image, read visually): %error <= 196 * sqrt(1/c). c = number of samples in the class.
- Eq 16 (image): %error = 196 * sqrt( (1/c - 1/n) * (n/(n-1)) ); for n >> c reduces to Eq 17 = 196*sqrt(1/c).
- Text quotes: "In this case one can be 95% confidant that the actual number of voice was between 381,000 and 419,000." ; "400,000 packets +/- 4.8% voice frames were sent, or in other words that the largest likely error is 4.8%."; "One can read off the percentage error for the example where c was 1,000. This gives approximately 6%."; "the accuracy of measurements doesn't depend on the total number of frames, but simply on the number of samples used to make the measurement."; 9 samples gives "65%"; 36 samples gives "about 33%"; about 6,700 samples gives "only 2.4%".
- Check: 196/sqrt(9)=65.3, 196/sqrt(36)=32.7, 196/sqrt(1000)=6.2, 196/sqrt(6700)=2.4. Formulas match page examples.
- Samples needed (my arithmetic, c >= (196/e)^2): +-30% 43; +-20% 96; +-10% 384; +-5% 1,537; +-2% 9,604; +-1% 38,416.
- Implications for Sanzu rollups (inference): the error applies per ESTIMATED CLASS (each dimension combination x time bucket), counting the number of sampled flow records/packets in it, not bytes. A 1m cell with fewer than ~96 contributing samples has >20% error at 95%; with sampling 1:N, a cell needs about 384*N packets (true) for +-10%. E.g. N=1000 needs about 384,000 packets in the cell in that bucket. So small cells (rare tcp_flags x interface x AS combos) at 1m resolution are statistically noise; rollups should expose sample count (store count of flow records and/or sampled packets alongside scaled bytes) and the UI should not present exact-looking digits. Note: this formula assumes packet-sampling classes; byte estimates use Eq 18 (B_c = avg packet size * N_c) so they add size variance (not quantified on the page). NetFlow flow-sampling/exporter-side flow aggregation changes the statistics (flow records are not independent samples); not verified.

## F. Bytes per flow in ClickHouse (published)

- Akvorado: no published figure; derived about 13 B/flow from Bernat's "half a terabyte" for 15 days at 30k flows/s (A13), main table with IPs and ports. Treat as order-of-magnitude.
- ntopng: a search snippet claimed "estimated at an average of 60 bytes per flow"; I could not find that sentence on ntop pages I fetched (flow_dump, ntop.org/?p=45002, clickhouse_monitor 404). NOT VERIFIED.
- Cloudflare: 0.002% aggregate-table ratio (B3), not bytes/flow.
- No published bytes/rollup-row figure found.

## Sources read (URL, what it gave)
- https://raw.githubusercontent.com/akvorado/akvorado/main/console/data/docs/80-design.md - consolidated tables
- .../81-internals.md - schema authoring notes (MainOnly)
- .../50-configuration.md - resolutions, TTLs, main-table-only, materialize, indexes, dictionaries, rate-limit
- .../13-operating.md, .../14-scaling.md, .../01-explore.md - ops/space queries, sampling caveat, top-N/Other
- https://raw.githubusercontent.com/akvorado/akvorado/main/common/schema/definition.go, clickhouse.go, orchestrator/clickhouse/migrations_helpers.go - column flags, sorting key, SummingMergeTree (facts only)
- https://vincent.bernat.ch/en/blog/2022-clickhouse-meetup-akvorado, https://vincent.bernat.ch/en/blog/2022-akvorado-flow-collector - sizing, rationale
- https://sflow.org/packetSamplingBasics/index.htm plus equation images - sampling error
- https://druid.apache.org/druid-powered, https://druid.apache.org/docs/latest/ingestion/rollup/
- https://imply.io/case-studies/netflix-delivers-real-time-observability-for-playback-quality/
- https://blog.cloudflare.com/building-network-analytics-v2/, https://blog.cloudflare.com/explaining-cloudflares-abr-analytics/
- https://raw.githubusercontent.com/netsampler/goflow2/main/compose/kcg/clickhouse/create.sh and README.md
- https://community.ipinfo.io/t/monitor-network-traffic-with-clickhouse-goflow2-and-ipinfo/6675
- https://docs.elastiflow.com/additional-resources-reference-articles/faq/storage_optimization
- https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/topk
- https://arxiv.org/html/2504.20729v1
- Search-only (not opened): Space-Saving and Count-Min paper pages.

## Failed / unusable URLs
- https://raw.githubusercontent.com/akvorado/akvorado/main/doc/05-design.md - 404 (docs path is console/data/docs/)
- https://netflixtechblog.medium.com/... and https://netflixtechblog.com/how-netflix-uses-druid-... - 403 (a curl retry was blocked by the permission classifier; not pursued)
- https://imply.io/blog/an-end-to-end-streaming-analytics-stack-for-network-telemetry-data/, .../kappa-architecture-at-ntt/, .../who-is-knocking/ - loaded but contained no article text
- https://web.archive.org/* - blocked in this environment
- https://www.sflow.org/... (www host) - TLS cert mismatch; the non-www host works
- https://mailman.nanog.org/pipermail/nanog/2023-March/221837.html - 301 to lists.nanog.org, not followed
- https://www.ntop.org/guides/ntopng/self_monitoring/clickhouse_monitor.html - 404; ntop flow_dump and ?p=9316, ?p=45002 had no bytes-per-flow text
- Not attempted/found: pmacct+ClickHouse, ElastiFlow "flow record size" page, Netflix Sonar/VPC flow log post, Verizon/Cisco Druid talks.
