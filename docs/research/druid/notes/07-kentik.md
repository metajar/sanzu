# 07 - Kentik public facts (KDE, Full/Fast, sampling, retention)

Method note: WebFetch returns model-summarised text with a ~125-char quote cap, so "quotes" below are exact only where shown in quotation marks; everything else is a faithful paraphrase of the fetch result. Fetched 2026-12-08. Nothing here is from private sources. "(MKT)" = marketing claim. "(NV)" = not verified.

## 1. KDE architecture as publicly described

1.1 Custom-built, not an off-the-shelf DB. Whitepaper (Jul 2015): "Given the lack of viable open or commercial components, the Kentik team proceeded to design and build the Kentik Data Engine". Alternatives it says it rejected: Hadoop-ecosystem ("all of which exhibited disqualifying issues with ingest rate and/or query times"), Impala/Drill (could not support ingest, capacity, multi-tenancy), Pig/Hive "too slow", key:value stores, simple TSDBs; commercial Teradata/Vertica rejected on cost/capacity. Conceptually "architected like Google's Dremel". https://info.kentik.com/rs/869-PAD-887/images/Kentik-KDE-whitepaper-Jul2015.pdf (PDF text extracted locally).
 - NFD 2017 slides (Dan Ellis): team "evaluated Elasticsearch, Hadoop, Cassandra, Storm, Spark, SILK, Druid, and Kafka" and found none met needs (performance, multi-tenancy, network features) - paraphrase of fetch of https://www.slideshare.net/slideshow/kentik-detect-engine-network-field-day-2017/72516794. So Druid was publicly named as evaluated and rejected (2017). ClickHouse: no Kentik statement found (searched; "no evidence", NV for 2018+).
 - 2015 whitepaper also says the frontend was PostgreSQL: "A front end/API in PostgreSQL. Queries are parsed by Postgres and passed to the KDE system, which breaks up each query by time and target, checks a persistent subquery cache, doles out subqueries to the backend nodes that have the data, and combines the results."

1.2 Hybrid of three layers (2017 slides): ingest/fusion layer, distributed column-store DB + query engine, real-time stream processing for anomaly detection. Same slides: "Storage converts row-oriented data to column-oriented and compresses it with ZFS"; fused kFlow rows serialized with Cap'n Proto, sharded into small chunks written over HTTP to N storage nodes, metadata supervisor DB tracks shard locations. Whitepaper: "Data is stored in columnar format sliced by time for months to years, and also to a set of in-RAM machines for more recent data."

1.3 Ingest path (2017 slides, paraphrase): BGP VIP -> relay servers sharded by source IP (validate sender is a customer) -> proxies (detect NetFlow v5/v9, IPFIX, sFlow, kFlow; "check whether resampling is needed based on a configured sample rate"; one client process per device) -> client converts to kFlow and enriches (BGP routes, GeoIP, SNMP interface names, business tags, application, NPM data) -> storage. So enrichment is at ingest, per device, before storage.
 - Current KB: "Data is sent to ktranslate in Kentik's normalized kflow format"; Kentik "enriches them with additional data (SNMP, GeoIP, BGP, threat feeds)" before storage. https://kb.kentik.com/docs/using-kentik-firehose.md
 - Flow tags applied at ingest, not retroactive: "as Kentik ingests the data into the Kentik Data Engine (KDE)"; "they cannot be applied retroactively". https://kb.kentik.com/docs/flow-tags.md
 - Custom dimensions: populator values stored per flow record ("Only one populator value can be stored per flow record."); limits Pro 4 dims / 5,000 populators; Premium 10 / 25,000; 128-char values. https://kb.kentik.com/docs/custom-dimensions.md. (Page does not state explicitly ingest vs retroactive.)
 - KDE KB: at ingest flow correlated with GeoIP and BGP; separate database per customer; each main table split into time slices (1 min for Full, 1 h for Fast), each slice has at least two shards on different machines. https://kb.kentik.com/Eb01.htm (fetch paraphrase). Table design "Universal Data Records" dynamically maps fields by device type (no fixed schema). https://kb.kentik.com/docs/kde-tables.md

1.4 Agents. kproxy "performs rate limiting and resampling to keep maximum Flows Per Second (FPS)" within license; guidance "RAM allocation of 1GB per 1000 flow records per second (FPS)" and "One CPU core per 5000 flow records per second (before rate-limiting)"; "kproxy agents do not de-duplicate flow"; "Kentik's standalone kproxy agent is deprecated and will reach end-of-life on May 1, 2027" (replaced by Universal Agent). https://kb.kentik.com/docs/kentik-proxy-agent.md , https://kb.kentik.com/docs/sunsetting-kproxy.md
 - Firehose/ktranslate: copy of enriched flow to your own sink (JSON, Avro, etc.); "Kentik recommends one ktranslate instance per 100k flows per second". https://kb.kentik.com/docs/using-kentik-firehose.md

1.5 Query fan-out and caching. Blog Part 1 (Apr 25 2016, Jim Meehan): one-week count over ~1.76 billion rows took 4.726 s, split into 10,800 one-minute subqueries run in parallel; re-run with cached subqueries 0.420 s. https://www.kentik.com/blog/inside-the-kentik-data-engine-part-1/ . Whitepaper: caching "by one-minute and one-hour time periods", persistent subquery cache, "Rate-limiting of ad-hoc, un-cached queries to guard system usability against large new queries". 2017 slides: queries split into small chunks, users rate limited/prioritised, isolation "down to the thread level", multi-user cache so no user monopolises it. KB: masters split queries into slices and assign subqueries to workers holding shards (Eb01).
 - Part 2 (May 2 2016): time series computed at query time, not precomputed: "None of the per-interval data above was pre-calculated; it was generated on the fly, at query time." https://www.kentik.com/blog/inside-the-kentik-data-engine-part-2/
 - Direct SQL/PostgreSQL access to KDE and the Query SQL method are deprecated ("as of May 1, 2025"). https://kb.kentik.com/Eb01.htm

## 2. Full vs Fast dataseries

2.1 Both built at ingest, independent. https://kb.kentik.com/docs/resolution-overview.md (a.k.a. https://kb.kentik.com/Ab04.htm). Table cells (exact, per fetch of Ab04): Retention Full "Standard (Detailed)", Fast "Extended (Historical)"; Query speed "Standard" vs "High-Speed"; Granularity Full "Every record", Fast "Downsampled (30 fps)"; Port detail Full "All ports preserved", Fast "Ports > 32767 grouped to 65535"; Aggregation Full "None", Fast "7-tuple aggregation". The page does not explain further how Fast is built; "30 fps" is not defined there (NV what it means: per-device? per-key?).
 - Blog Part 1: Fast is "subsampled but keeps all dimensions" (paraphrase); Fast byte/packet sum over the same week took 0.782 s vs 68.625 s Full (post estimates ~20 PB / 23 trillion packets), results "very close" (vendor claim, MKT).
 - Whitepaper-era blog (2017 "Three little NetFlow databases"): "Kentik doesn't roll up, summarize, reduce, chop, boil, or fricassee network flow data." (MKT; sits oddly with Fast's 7-tuple aggregation + 30 fps downsample). https://www.kentik.com/blog/three-little-netflow-databases-in-a-big-bad-world/
 - 2017 slides: data older than one month is "resampled and unified" ("what a process (device) said over an hour").

2.2 Auto-selection: Dashboards <24 h Full, >=24 h Fast. Data Explorer: <=3 h always Full; 3-24 h default Full (toggle); 24-72 h default Fast (toggle); >72 h always Fast. API: `i_fast_dataset` unset same defaults; false = Full up to 72 h; true = Fast always. "Avoid using the Fast dataseries for timespans under 3 hours and the Full dataseries for timespans over 72 hours." Fast intervals "snap" to the nearest hour (edge flat-lining). Data Explorer time-series flow aggregation windows: Full 1/5/10/20 min; Fast 1/6/12 h (https://kb.kentik.com/docs/query-settings-overview.md). Query dropdown: "Auto, Full, or Fast".

2.3 Retention (exact days). KB gives no numbers: licenses page says plan cards show "Fast and Full retention, in days" (https://kb.kentik.com/docs/licenses.md). Public pricing page (international plans) rows: "Traffic Visibility Retention Data (Days)" = 120 (Pro, Premier) and "Forensic Retention Data (Days)" = 45 (Pro, Premier); Included FPS 1000 (Core and Cloud, Pro/Premier). https://kentik.com/product/plans-pricing-international . Mapping 120 = Fast, 45 = Full is MY INFERENCE (row labels do not say Fast/Full). A 2021 Kentik PDF reportedly says "45 days of full data-set retention and 120 days of fast data-set retention" - that came only via a search-engine snippet; the PDF text could not be extracted (https://www.kentik.com/pdfs/KentikProductsServicesOverview.pdf, NV directly). Raw Flow Explorer: "The retention period for raw flow data is seven days." and "The maximum row count is 15000." https://kb.kentik.com/docs/raw-flow-explorer.md . Whitepaper (2015) claimed "Retaining all raw incoming data for months at a time" as a requirement; blog Part 2 drilled to one-minute resolution ~90 days back (2016). Plans can contractually extend retention (snippet only, NV).

## 3. Cardinality / top-N / unique counts
 - Portal: "Visualization depth: Determines how many rows (1-40) will be plotted in the graph." Table row limit "maximum of 350 unless the visualization type is Table"; Table view "may include up to 50,000 rows". https://kb.kentik.com/docs/query-settings-overview.md , https://kb.kentik.com/docs/data-explorer.md
 - Query API: `depth` = "The number of results in the pool from which topX will be determined", "digit between 25 and 250"; same page also says "actual results range from 25 to 350" (inconsistent in the docs). https://kb.kentik.com/docs/query-api.md , https://kb.kentik.com/Ec04.htm
 - "Other": pie charts show "a ring segment labeled Other (traffic not plotted on the other segments)" when Show Total Overlay is on (query-settings-overview).
 - Unique metrics: "Metrics labeled as 'unique' are evaluated across all instances on queried devices within each individual time slice of the query's time range, but not between different time slices." https://kb.kentik.com/docs/general-metrics . So unique src IP over a long range is not a true range-wide distinct count. Exact vs approximate (HLL etc.): not stated anywhere I found (NV).
 - Top-X algorithm: query-settings-overview: "The top-X sample series from the initial flow aggregation are aggregated into time series buckets" - top-X pool then bucketed; no published error bound.
 - API rate limits: 4 concurrent Query API requests per customer; soft 30/min, hard 100/min, 1,500/h. https://kb.kentik.com/docs/apis-overview.md

## 4. Performance claims (all vendor, MKT unless noted)
 - Jun 2015 whitepaper: "over 40 billion flow records/day, peaks of millions of flows per second of ingest, and trillions of accessible records"; production since June 2014 (Ashburn, San Jose, Amsterdam); portal pages load "in a few seconds or less".
 - Apr 2016 blog: 1 week / 1.76 B rows count 4.726 s (cached 0.420 s); Part 2: country-pair 1-week 0.675 s; 1-hour full-res series ~90 days ago 1.293 s; hour series for 1 week 0.430 s. Data from one ~250 Gbps carrier backbone router.
 - Sep 2017 NFD16 slides: 125+ billion flows stored/day; 1,000,000+ FPS; 50 "large" queries/s plus thousands of subqueries; 75+ TB/day stored (25+ TB compressed). Same figure heard from NFD14 per a search snippet (NV). Page https://techfieldday.com/video/kentik-data-engine-with-avi-freedman/ itself only says "designed by Kentik for the particularly high ingest required to maintain full resolution of all network flow data."
 - No current (2024-26) public latency or volume figures found.

## 5. Sampling / accuracy
 - Device sampling is the customer's; KB: "Kentik will not sample less than a 5:1 ratio, meaning a minimum 20% of the flows will be saved." Statuses: green Full Resolution; yellow Downsampled (ratio <1:5); red Low Resolution (>=1:5). Downsampling "only when incoming flow exceeds your licensed FPS limit". Risks listed: reduced visibility, accuracy gaps, data loss. Kentik recommends pre-sampled flow from devices. https://kb.kentik.com/docs/flow-overview.md ; also https://kb.kentik.com/Ab02.htm
 - FPS definition: "FPS represents flow records for NetFlow/IPFIX (aggregated metadata) but represents sampled packets (datagrams) for sFlow." https://kb.kentik.com/docs/estimating-flow-rate.md
 - Rescaling: blog Part 1 says aggregation functions "adjust byte and packet counts for the router's sampling rate" (paraphrase); `sample_rate` is a queryable column. KB flow-overview: Kentik "is designed to support and normalize" vendor sampling algorithms (paraphrase from search snippet).
 - Accuracy blog (Jun 19 2017, Jim Meehan): router sampling 1:10,000, a known ~560 pps flow measured at avg 547 pps over a short window; authors "plan additional testing". https://www.kentik.com/blog/accuracy-in-low-volume-netflow-sampling/ . No published error bound for resampling above licence (NV).

## 6. Weaknesses / limits / incidents
 - Fast: hour-snapping artefacts; 7-tuple aggregation; port folding (>32767 -> 65535) means per-port forensics need Full (<=72 h guidance).
 - Forensic window short: 45 d (inferred) and raw flow 7 d.
 - Unique counts per slice only; top-X depth caps; API quotas; direct SQL removed (May 2025); kproxy EOL May 2027.
 - Incident Oct 4-7 2022 (EMEA): ingest bug wrote malformed records, "No data was lost"; queries forced to Full while Fast ("trending") dataset was rebuilt "slowed query performance more than expected". https://status.kentik.eu/incidents/ch873ykmd1b4 (shows Fast must be rebuilt separately from Full).
 - No public forum complaints found (Reddit/forums not retrievable by my tools; NV).

## 7. Where Sanzu could plausibly beat Kentik (REASONING from cited facts, not Kentik statements)
 - Retention: Kentik public plans show 45 d full-resolution (inferred) / 120 d Fast; Sanzu raw 15 d is shorter than Kentik's forensic window and its rollups (1m 7 d, 5m 90 d, 1h 1 y) are longer than 120 d only at 1h. Beating 45 d raw needs raw >45 d, or store a higher-fidelity tier than Fast.
 - Exactness of aggregates: Fast is 30 fps-downsampled and 7-tuple aggregated with ports folded; ClickHouse rollups (SummingMergeTree/AggregatingMergeTree) over all records, with ports kept, would be lossless for sums. Distinct counts: Kentik's are per time slice; Sanzu can offer range-wide uniqExact/HLL via stored states.
 - Cardinality: Kentik caps top-X depth (1-40 UI, 25-250 API); ClickHouse queries have no such cap, but cost grows.
 - Resampling: Kentik discards flows above licensed FPS (min 20% kept); self-hosted pipeline has no licence-driven loss; limit is hardware.
 - Cost/ops: Kentik is SaaS with plan FPS (1,000 included on Pro/Premier); Sanzu is capacity-bound.
 - Where Kentik is ahead (public evidence): sub-5 s week-wide queries via per-minute subquery caching, multi-tenant fairness, BGP/GeoIP/SNMP enrichment at ingest, 125 B flows/day scale (2017). Sanzu must match cache-per-slice behaviour (e.g. materialised views, query cache) to compete on latency.

## Sources read
- https://kb.kentik.com/docs/resolution-overview.md and https://kb.kentik.com/Ab04.htm : Full/Fast table, selection rules.
- https://kb.kentik.com/Eb01.htm : KDE overview, slices, shards, SQL deprecation.
- https://kb.kentik.com/docs/flow-overview.md , https://kb.kentik.com/docs/estimating-flow-rate.md : downsampling, FPS.
- https://www.kentik.com/blog/inside-the-kentik-data-engine-part-1/ and -part-2/ : benchmarks.
- https://www.kentik.com/blog/three-little-netflow-databases-in-a-big-bad-world/ ; https://www.kentik.com/blog/accuracy-in-low-volume-netflow-sampling/
- https://info.kentik.com/rs/869-PAD-887/images/Kentik-KDE-whitepaper-Jul2015.pdf : architecture, alternatives (extracted by local script).
- https://www.slideshare.net/slideshow/kentik-detect-engine-network-field-day-2017/72516794 : NFD16 slides.
- https://techfieldday.com/video/kentik-data-engine-with-avi-freedman/
- https://kb.kentik.com/docs/raw-flow-explorer.md , raw-flow.md, licenses.md, kde-tables.md, custom-dimensions.md, flow-tags.md, data-enrichment.md, data-explorer.md, query-settings-overview.md, general-metrics, query-api.md, Ec04.htm, apis-overview.md, kentik-proxy-agent.md, sunsetting-kproxy.md, using-kentik-firehose.md, llms.txt (index)
- https://kentik.com/product/plans-pricing-international : 120/45-day rows.
- https://status.kentik.eu/incidents/ch873ykmd1b4

## Failed / partial
- https://www.kentik.com/pdfs/KentikProductsServicesOverview.pdf : compressed fonts, text not extractable; "45/120 days" statement NOT verified from source.
- https://kb.kentik.com/docs/raw-flow.md : no retention info.
- https://kb.kentik.com/docs/metrics-dimensions.md , data-enrichment.md : index-level only.
- Not fetched (time): vimeo/techfieldday Ian Pye talk transcript, NFD12/14 videos, kb data-retention-specific page (none found; llms.txt has no "retention" match), podcasts, StackShare, Reddit/forums.
