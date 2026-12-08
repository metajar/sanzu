# Druid storage and why filter/group-by is fast (notes for Sanzu Druid vs ClickHouse report)

Date of research: 2026-12-08. Druid docs at /docs/latest carry no version number on the page (copyright 2026). The GitHub releases API (https://api.github.com/repos/apache/druid/releases/latest) reported tag `druid-39.0.0`, published 2026-12-02, so "latest" is most likely 39.0.0 (inferred, not printed on the doc pages).

Verification levels used below:
- [RAW] = I downloaded the page HTML with curl, stripped tags, and the quote is copied from that text.
- [SUMM] = the quote comes from the WebFetch summariser (a small model), not my own read of the raw page; wording may be slightly off. Treat as "mostly verified, re-check exact wording before publishing a quote".
- "not verified" = could not confirm.

---------------------------------------------------------------------
## 1. Segment structure

**Time chunks / segment granularity** 
- [SUMM] https://druid.apache.org/docs/latest/ingestion/partitioning : "Druid always partitions datasources by time into _time chunks_." Each time chunk holds one or more segments; interval set by `segmentGranularity` in `granularitySpec`.
- [RAW] https://druid.apache.org/docs/latest/design/segments : "The time interval is configurable in the segmentGranularity parameter of the granularitySpec."
- [RAW] https://druid.apache.org/docs/latest/ingestion/ingestion-spec : segmentGranularity "Time chunking granularity for this datasource. Multiple segments can be created per time chunk." Also: "Avoid WEEK granularity for data partitioning because weeks don't align neatly with months and years".
- [SUMM] https://druid.apache.org/docs/latest/design/storage : "Each time range is called a chunk (for example, a single day, if your datasource is partitioned by day)." and "Each segment is a single file, typically comprising up to a few million rows of data." (that second sentence was attributed to the architecture page by the summariser; not verified which page).

**Columnar, three column types** 
- [RAW] segments page: "Segment files are columnar: the data for each column is laid out in separate data structures. By storing each column separately, Druid decreases query latency by scanning only those columns actually needed for a query. There are three basic column types: timestamp, dimensions, and metrics"
- [RAW] "Timestamp and metrics type columns are arrays of integer or floating point values compressed with LZ4."

**Dimension columns have three structures: dictionary, list, bitmap** 
- [RAW] segments page: "Dictionary: Maps values (which are always treated as strings) to integer IDs, allowing compact representation of the list and bitmap values."
- [RAW] "List: The column's values, encoded using the dictionary. Required for GroupBy and TopN queries. These operators allow queries that solely aggregate metrics based on filters to run without accessing the list of values."
- [RAW] "Bitmap: One bitmap for each distinct value in the column, to indicate which rows contain that value. Bitmaps allow for quick filtering operations because they are convenient for quickly applying AND and OR operators. Also known as inverted indexes."
- [RAW] "the dictionary and list grow linearly with the size of the data, but the size of the bitmap section is the product of data size and column cardinality. That is, there is one bitmap per separate column value."
- [RAW] "For each row in the list of column data, there is only a single bitmap that has a non-zero entry. This means that high cardinality columns have extremely sparse, and therefore highly compressible, bitmaps. Druid exploits this using compression algorithms that are specially suited for bitmaps, such as Roaring bitmap compression."

**Dictionary is per segment (inferred).** The docs say the dictionary is part of each dimension column inside each segment file ("Individual files for each column in the data" inside smoosh files) and that "Druid segments for the same datasource may have different schemas". No doc sentence says literally "dictionary is per segment"; this is an inference from the layout. Not verified in source (GitHub code search needed auth; I did not read apache/druid source).
- The groupBy page does mention `druid.query.groupBy.maxSelectorDictionarySize`: "Maximum amount of heap space (approximately) to use for per-segment string dictionaries." [RAW] https://druid.apache.org/docs/latest/querying/groupbyquery  (supports per-segment dictionaries).

**Null handling** [RAW] segments page: "String columns always store the null value if present in any row as id 0, the first position in the value dictionary and an associated entry in the bitmap value indexes used to filter null values. Numeric columns also store a null value bitmap index to indicate the null valued rows".

**Compression codecs** 
- [RAW] segments page: "Druid uses LZ4 by default to compress blocks of values for string, long, float, and double columns. Druid uses Roaring to compress bitmaps for string columns and numeric null values."
- [RAW] https://druid.apache.org/docs/latest/ingestion/ingestion-spec indexSpec table: `bitmap` default `{"type": "roaring"}` ("roaring or concise"); `dimensionCompression` "One of lz4, lzf, zstd, or uncompressed", default lz4; `metricCompression` options lz4, lzf, zstd, uncompressed, default lz4. Default JSON shown: `"indexSpec": { "bitmap": { "type": "roaring" }, "dimensionCompression": "lz4", "metricCompression": "lz4", "longEncoding": "longs" }`.
- [RAW] segments page: "You configure compression at the segment level, not for individual columns."
- Note: the 2014 paper says "Druid uses the LZF [24] compression algorithm" (historic; LZ4 is the current default).

**Long encoding** [RAW] ingestion-spec: "longEncoding ... Options are auto or longs. auto encodes the values using offset or lookup table depending on column cardinality, and store them with variable size. longs stores the value as-is with 8 bytes each." Default is `longs`.

**Front-coded string dictionaries** [RAW] ingestion-spec: `stringDictionaryEncoding` default `{"type":"utf8"}`; "Front coding is an optional incremental encoding strategy that lets you further compress STRING and COMPLEX<json> columns in Druid with minimal performance impact." "Front-coded dictionaries can reduce storage and improve performance by optimizing values with a shared common prefix to avoid storing duplicate data." "bucketSize ... You can set it to any power of 2 less than or equal to 128. bucketSize defaults to 4." "formatVersion ... Options are 0 and 1 (supported for Druid versions 26.0.0 and higher). formatVersion defaults to 1." (Relevance for IPs: shared-prefix benefit depends on the string form of the IP; not tested, not verified.)

**Multi-value columns** 
- [RAW] segments page: "a row with n values in the list has n non-zero valued entries in bitmaps." 
- [SUMM] https://druid.apache.org/docs/latest/querying/multi-value-dimensions : "Multi-value dimensions can only contain strings." Group-by: "_all_ values from matching rows will be used to generate one group per value." ... "it's possible for a query to return more groups than there are rows." Recommends: "we recommend using arrays whenever possible."

**Nested columns (COMPLEX<json>)** [RAW] https://druid.apache.org/docs/latest/querying/nested-columns :
- "Columns ingested as COMPLEX<json> are automatically optimized to store the most appropriate physical column based on the data processed. For example, if only LONG values are processed, Druid stores a LONG column, ARRAY columns if the data consists of arrays, or COMPLEX<json> in the general case if the data is actually nested. This is the same functionality that powers 'type aware' schema discovery."
- "The JSON_VALUE function is specially optimized to provide native Druid level performance when processing nested primitive values, as if they were flattened, traditional, Druid column types. It does this by reading from the specialized nested columns and indexes that are built and stored in JSON objects when Druid creates segments."
- "Some operations using JSON_VALUE run faster than those using native Druid columns. For example, filtering numeric types uses the indexes built for nested numeric columns, which are not available for Druid DOUBLE, FLOAT, or LONG columns."

**Which column types get bitmap indexes** [RAW] https://druid.apache.org/docs/latest/querying/filters : "Druid supports filtering on timestamp, string, long, and float columns. Note that only string columns and columns produced with the 'auto' ingestion spec also used by type aware schema discovery have bitmap indexes. Queries that filter on other column types must scan those columns."
- So: strings yes; classic `long`/`float`/`double` dimensions and `__time`: no (scan, only a null-value bitmap exists); columns of type `auto` (type-aware schema discovery, `useSchemaDiscovery: true`) yes, including numeric ones (per the nested-columns quote above). Which Druid version introduced `auto`/numeric indexes: not verified from the docs (I believe ~Druid 28, from memory only; not verified).

**Segment components** [RAW] segments page: `version.bin` ("4 bytes representing the current segment version as an integer. For example, for v9 segments the version is 0x0, 0x0, 0x0, 0x9."), `meta.smoosh` ("metadata (filenames and offsets) about the contents of the other smoosh files"), `XXXXX.smoosh` ("The files are 2 GB or less in size to remain within the limit of a memory-mapped ByteBuffer in Java.") containing "Individual files for each column in the data, including one for the __time column" and "An index.drd file". "The current segment format version is v9."

**Segment naming** [RAW]: `datasource_intervalStart_intervalEnd_version_partitionNum`.

**Projections (new in docs)** [RAW] ingestion-spec: "Projections are ingestion/compaction time aggregations that Druid computes on a subset of dimensions and metrics of a segment. They are stored within a segment. The pre-aggregated data reduces the number of rows the query engine needs to process when you run a query." Version introduced: not verified.

**Ingestion-time rollup** [RAW] ingestion-spec: `queryGranularity` "The resolution of timestamp storage within each segment"; `rollup` default true, "Whether to use ingestion-time rollup or not." (Details of the exact text per the summariser; page text confirms the fields exist.)

---------------------------------------------------------------------
## 2. Recommended segment size

- [RAW] https://druid.apache.org/docs/latest/design/segments : "For Druid to operate well under heavy query load, it is important for the segment file size to be within the recommended range of 300-700 MB. If your segment files are larger than this range, then consider either changing the granularity of the segment time interval or partitioning your data and/or adjusting the targetRowsPerSegment in your partitionsSpec. A good starting point for this parameter is 5 million rows."
- [SUMM] https://druid.apache.org/docs/latest/operations/segment-optimization : "it's generally recommended for each segment to have around 5 million rows." Bytes: "it's recommended to set 300 ~ 700MB." If conflict, row count wins. "S3 deep storage imposes an upper limit of 5 GB." Why: one thread per segment, so row count controls per-thread work; too large -> poor distribution across data servers; too small -> scheduling overhead. Caveat: optimum "can vary based on your workload".
- 2014 paper [RAW from PDF text]: "segment is typically 5–10 million rows" (line near Section 4) http://static.druid.io/docs/druid.pdf
- Note: if a datasource gets fewer than ~5M rows per time chunk the segments will be small; docs say to coarsen segmentGranularity (partitioning page [SUMM]: "hour or day ... hour is common for streaming because compaction can follow ingestion sooner").

---------------------------------------------------------------------
## 3. Secondary partitioning

Time partitioning always happens first: [SUMM] partitioning page: queries filtering on time "are able to use time partitioning to prune the set of segments to consider." [SUMM] https://druid.apache.org/docs/latest/design/storage or query-execution page: "Segments are always partitioned by time, so any segment whose interval overlaps the query interval is potentially relevant." Broker can also prune by filter, "but only if the data was range-partitioned on the filtered dimension" (summariser wording on query-execution; native-batch page says hashed also prunes if `partitionDimensions` set; see below).

From https://druid.apache.org/docs/latest/ingestion/native-batch [SUMM] (not read raw):
| type | rollup | broker pruning | notes |
|---|---|---|---|
| dynamic | best-effort | n/a | fastest; `maxRowsPerSegment` default 5000000 |
| hashed | perfect | yes, only if `partitionDimensions` set at ingestion | default 5,000,000 rows/segment if neither numShards nor targetRowsPerSegment |
| single_dim | perfect | yes, on one dimension | "targets segments of 500MB~1GB"; single-valued dims only |
| range (multi-dim) | perfect | yes, on leading dimensions | "improves over single-dimension range partitioning by allowing Druid to distribute segment sizes more evenly, and to prune on more dimensions"; slowest ingestion |
- Quotes: "The broker can use the partition information to prune segments early to speed up queries." / "Note that `partitionDimensions` must be set at ingestion time to enable secondary partition pruning at query time." / "For Broker-level segment pruning to be effective, you must include partition dimensions in the `WHERE` clause." / `LIKE` filters don't support pruning. Perfect rollup "optimizes the total size of generated segments and querying time but increases indexing time."
- [SUMM] partitioning page: "Partition on a natural dimension you often filter by to improve locality, compression, and query speed", and "Put the natural partitioning dimension first in sort order, since this often improves compression and performance more than partitioning alone." Also segments sorted without `__time` first "can only be read by Druid 31 or later".
- [RAW] ingestion-spec dimensionsSpec: "As a best practice, put the most frequently filtered dimensions at the beginning of the dimensions list. In this case, it would also be good to consider partitioning by those same dimensions."
- Rollup improvement: hashed/range give "perfect" rollup (all rows with same key+time bucket land in one segment and are merged), dynamic gives only best-effort. NetFlow caveat (my observation, not from docs): rollup ratio depends on how many flows share identical dimension tuples within queryGranularity; with src/dst IP and ports as dimensions it may be low. Not verified with data.

---------------------------------------------------------------------
## 4. Compaction

From https://druid.apache.org/docs/latest/data-management/compaction [SUMM]:
- Compaction "read[s] an existing set of segments for a given time interval" and combines them into compacted segments.
- Granularity: "Druid attempts to retain the granularity for the compacted segments" unless you change `granularitySpec`; coarser segment granularity can permanently lose finer data after a kill task on overshadowed segments.
- queryGranularity: "Druid chooses the finest level of granularity for the resulting compacted segment" when inputs differ.
- Rollup: "Druid only rolls up the output segment when `rollup` is set for all input segments." Switching from dynamic partitioning (best-effort rollup) to hash/range gives perfect rollup.
- Dimensions: you can "add or remove dimensions in the compaction task." If not specified, "The resulting compacted segment includes all dimensions of the input segments."
- Locking: Druid "locks the time interval being compacted"; "by default the ingestion task supersedes the compaction task." `dropExisting` in ioConfig is "a beta feature" (as of summariser's read).

From https://druid.apache.org/docs/latest/data-management/automatic-compaction [SUMM]:
- Config fields: `skipOffsetFromLatest` (relative to latest segment time), `granularitySpec` (for safe compaction set non-null `segmentGranularity`, `queryGranularity`, `rollup`), `dimensionsSpec`, `metricsSpec`, `tuningConfig` (example uses `partitionsSpec` type `range`), `taskPriority`, `skipIntervals`.
- "Auto-compaction skips datasources that have a segment granularity of `ALL`."
- Druid fetches all relevant segments before launching subtasks unless `granularitySpec`, `dimensionsSpec`, `metricsSpec` are all non-null.
- MSQ engine limitations: "Only dynamic and range-based partitioning are supported."; "You can only partition on string dimensions. However, multi-valued string dimensions are not supported."; "Segments can only be sorted on `__time` as the first column."; "Set `rollup` to `true` if and only if `metricSpec` is not empty or null."; aggregators must be mergeable/idempotent (e.g. longSum of `added` into `sum_added` unsupported).
- Whether auto-compaction can change queryGranularity / drop dimensions over age: the summariser says the page does not state it directly, but `queryGranularity`, `rollup`, `dimensionsSpec`, `metricsSpec` are all configurable fields. Per-age tiering (different granularity for old data) is by `skipOffsetFromLatest` plus granularitySpec; multi-rule-by-age config: not verified. Re-rollup to coarser queryGranularity is the documented idea ("implement an aggregation metric for older data" per compaction page [SUMM]); treat as "supported in principle, constraints above, not verified end to end".
- Important: rolling up to coarser queryGranularity is lossy and cannot be undone; dropping a dimension only works if remaining metrics are re-aggregatable (counts, sums, min/max; sketches ok if mergeable).

---------------------------------------------------------------------
## 5. Why filters on high-cardinality strings are fast, and when they are not

Why fast:
- Filter -> dictionary lookup of value to int id -> fetch that value's bitmap -> AND/OR bitmaps -> only the selected rows are read from the metric columns. [RAW] segments page: "Bitmaps allow for quick filtering operations because they are convenient for quickly applying AND and OR operators." "Once a query identifies which rows to select, it decompresses them, pulls out the relevant rows, and applies the desired aggregation operator. If a query doesn't require a column, Druid skips over that column's data." And queries that only aggregate metrics under filters "run without accessing the list of values."
- High cardinality makes each bitmap sparse (one non-zero bitmap per row), hence compressible (quote in section 1).
- 2014 paper [RAW from PDF], http://static.druid.io/docs/druid.pdf, section 4.1: "Druid creates additional lookup indices for string columns such that only those rows that pertain to a particular query filter are ever scanned." and "This approach of performing Boolean operations on large bitmap sets is commonly used in search engines." Concise result: test "cc2.8xlarge system with a single thread, 2G heap ... single day's worth of data collected from the Twitter garden hose ... 2,272,295 rows and 12 dimensions of varying cardinality." "In the unsorted case, the total Concise size was 53,451,144 bytes and the total integer array size was 127,248,520 bytes. Overall, Concise compressed sets are about 42% smaller than integer arrays. In the sorted case, the total Concise compressed size was 43,832,884 bytes" (the 2014 paper's own arithmetic: 53.45M vs 127.25M bytes is ~58% smaller, i.e. the paper's "42%" figure is the compressed/original ratio inverted or mis-stated; quote as given but do not rely on the percentage; not verified which is right.)
- Roaring vs Concise: [RAW] segments page: "For string column bitmaps, the differences between using Roaring and Concise are most pronounced for high cardinality columns. In this case, Roaring is substantially faster on filters that match many values, but in some cases Concise can have a lower footprint due to the overhead of the Roaring format (but is still slower when many values are matched)." Roaring paper abstract [RAW from PDF, arXiv 1402.6407, Software: Practice and Experience 2016]: "Roaring bitmaps (1) often compress significantly better (e.g., 2x) and (2) are faster than the compressed alternatives (up to 900x faster for intersections)." The paper text also says Roaring is "adopted by major database systems like Apache Spark and Druid". A mailing-list post summarised by search (https://groups.google.com/g/druid-development/c/_kw2jncIlp0, not opened): 40-200x faster intersections, and practitioners reported Roaring could use 20%+ more space than Concise; not verified, I did not open it. Druid PR https://github.com/apache/druid/pull/9548 (made roaring default?) not opened, not verified.

When NOT fast / no index:
- [RAW] filters page: only string and `auto` columns have bitmap indexes; "Queries that filter on other column types must scan those columns." Classic numeric dimension filters scan (string-style selector/in/bound values "will be applied to the numeric column values directly" [SUMM]); a regex on numeric "the numeric column values will be converted to strings during the scan" [RAW line 210 paraphrase: "(the "regex" filter) the numeric column values will be converted to strings during the scan"].
- [RAW] filters page: "it is often more optimal to use a like filter instead of a regex for simple matching of prefixes." (The page does not say which filters use bitmaps per filter type; I could not confirm LIKE/regex index use from docs. Not verified. Expression filter: [SUMM] "it might be less performant than a combination of the other filters on this page.")
- Range filters on strings: bound/range filters operate over the sorted dictionary; whether index-backed: not verified from docs.
- Filters that match very many values produce many bitmap ORs (Roaring doc quote above).
- Partition pruning does not work for LIKE ([SUMM] native-batch).
- Time: no bitmap on `__time`; time filtering is via segment pruning plus sorted `__time` (segments are time-sorted by default; since "Druid 31" can be sorted by other columns first [SUMM]).

---------------------------------------------------------------------
## 6. Group-by on high-cardinality dimensions

[RAW] https://druid.apache.org/docs/latest/querying/groupbyquery (page does not call it "v2"; only v2-style config exists):
- Memory: `druid.processing.buffer.sizeBytes` = "size of the off-heap hash table used for aggregation, per query" (summariser quote). "Historicals and ingestion tasks need one merge buffer for each groupBy query, unless parallel combination is enabled, in which case they need two merge buffers per query." "Brokers do not need merge buffers for basic groupBy queries. Queries with subqueries ... require one merge buffer if there is a single subquery..."
- Spilling: "By default, this is 0, which means aggregation will not use disk." "If maxOnDiskStorage is 0 (the default) then a query that exceeds either the on-heap dictionary limit, or the off-heap aggregation table limit, will fail with a 'Resource limit exceeded' error". "If maxOnDiskStorage is greater than 0, queries that exceed the in-memory limits will start using disk for aggregation. In this case, when either the on-heap dictionary or off-heap hash table fills up, partially aggregated records will be sorted and flushed to disk." "Queries that then go on to exceed maxOnDiskStorage will fail with a 'Resource limit exceeded' error".
- `maxSpillFileCount` text: "This situation arises on queries that group on high-cardinality dimensions and contain many aggregators"; default Integer.MAX_VALUE.
- Dictionary limits: `maxSelectorDictionarySize` "Maximum amount of heap space (approximately) to use for per-segment string dictionaries. If set to 0 (automatic), each query's dictionary can use 10% of the Java heap divided by druid.processing.numMergeBuffers, or 1GB, whichever is smaller." `maxMergingDictionarySize` exists too (merge-side dictionary).
- Final merge on the Broker is [SUMM] "single-threaded" for the outer query of nested groupBy; non-sorted groupBy streams ([SUMM] query-execution).
- TopN [SUMM] https://druid.apache.org/docs/latest/querying/topnquery : "TopNs are approximate in that each data process will rank their top K results"; "TopNs are much faster and resource efficient than GroupBys for this use case."; threshold default 1000 via `minTopNThreshold`; "Approximate results ONLY APPLY WHEN THERE ARE MORE THAN 1000 DIM VALUES"; "Getting exact results is a very resource intensive process." groupBy page [SUMM]: "the TopN query will sometimes be faster than groupBy" (single dimension, ordered by metric, approximate OK).
- Implication for NetFlow: top-N talkers (src IP by bytes) fits topN (approximate, single dim). Multi-dim (src,dst,port) group-by with high cardinality needs groupBy with spill configured; unbounded exact is memory-limited by default (fails rather than spills).
- Vectorization: groupBy has a vectorized path ("These properties only take effect when the groupBy query can be vectorized.") [SUMM]; supported-condition list not read, not verified.
- Group-by needs the dimension's "List" structure (segments page quote above), not just bitmaps.

---------------------------------------------------------------------
## 7. IP addresses

**Apache Druid core: no IP column type.** Core provides string-based and integer-based helper functions only. [RAW] https://druid.apache.org/docs/latest/querying/sql-scalar (section "IP address functions"):
- "IPV4_MATCH(address, subnet): Returns true if the `address` belongs to the `subnet` literal, else false. If `address` is not a valid IPv4 address, then false is returned. This function is more efficient if `address` is an integer instead of a string."
- "IPV4_PARSE(address): Parses `address` into an IPv4 address stored as an integer. ... Returns null if `address` cannot be represented as an IPv4 address."
- "IPV4_STRINGIFY(address): Converts `address` into an IPv4 address dotted-decimal string."
- "IPV6_MATCH(address, subnet): Returns 1 if the IPv6 `address` belongs to the `subnet` literal, else 0."
- "For the IPv6 address function, the `address` argument accepts a semicolon separated string" (sic); subnet is CIDR.
- These are expression/scalar functions: they are evaluated per row (expression/virtual-column filter), so I infer no bitmap-index use. Not verified in source. The docs only say expression filter "might be less performant". 
- IPv4 stored as integer (IPV4_PARSE) would be a classic `long` dimension, which (per the filters page) has no bitmap index unless `auto`-typed. Subnet match on a long-typed IP could be expressed as a numeric range filter (my suggestion, not in docs), and range on a `auto` long column may use the nested-column numeric index per nested-columns page quote. Not verified.
- IPv6 in core: only IPV6_MATCH on strings; no 128-bit type.
- Prefix filtering on strings: `like` filter "foo%" is the documented prefix mechanism ("it is often more optimal to use a like filter instead of a regex for simple matching of prefixes"), but a textual prefix is not a CIDR match.

**Imply distribution only: complex IP types** [SUMM, via WebFetch] https://docs.imply.io/2026.04/druid/querying/enhanced-ip :
- "Enhanced IP support in the Imply distribution of Apache Druid includes support for Internet Protocol version 6 (IPv6)"; needs extension `imply-utility-belt`; "IPv6 support is a beta feature." "Support for IPv6 is disabled by default."
- Types: `ipAddress` "Stores an IP address in a 128-bit binary format."; `ipPrefix` "Stores an IP prefix in a 136-bit binary format, comprised of a 128-bit address and an 8-bit prefix value."
- Functions: `IP_MATCH` ("Checks whether the IP address expr1 is equal to or located within the IP address or range expr2."), `IP_SEARCH`, `IP_PARSE`, `IP_STRINGIFY`, `IP_PREFIX_TRY_PARSE` etc.
- Caveats: "Enhanced IP support has not been optimized for performance." "Most Druid operations—including grouping, distinct count, and JOIN operations—require string-typed IP addresses." "The IPv4 functions in the SQL scalar and expression docs do not support IP address columns."
- This is not in Apache Druid; it is proprietary to Imply's distribution. Direct fetch of the unversioned URL https://docs.imply.io/latest/druid/querying/enhanced-ip returned an empty page via curl (JS rendered).
- Older Druid PR https://github.com/apache/druid/pull/8197 (2019) added the ipv4 expression functions; only seen in search results, not opened.

---------------------------------------------------------------------
## 2014 SIGMOD paper numbers (Yang et al., "Druid: A Real-time Analytical Data Store"), read in full from http://static.druid.io/docs/druid.pdf (12 pages, text extracted with pypdf)
(ACM landing page https://dl.acm.org/doi/10.1145/2588555.2595631 returned HTTP 403; not needed.)
- Storage: columnar; dictionary encoding of string columns; "Druid uses the LZF compression algorithm"; inverted indices as bitmaps for string columns; Concise compression; memory-mapped storage engine by default; segments "typically 5–10 million rows".
- Concise test: see section 5 numbers (Twitter garden hose, 2,272,295 rows, 12 dims, cc2.8xlarge single thread).
- Production query latency: "Across all the various data sources, average query latency is approximately 550 milliseconds, with 90% of queries returning in less than 1 second, 95% in under 2 seconds, and 99% of queries returning in less than 10 seconds." Setup: hot tier, ~50 data sources, "approximately 10.5TB of RAM", "approximately 10TB of segments loaded", "about 50 billion Druid rows", Xeon E5-2670, "1302 processing threads and 672 total cores", memory-mapped. Query mix: "Approximately 30% of queries are standard aggregates ... 60% of queries are ordered group bys over one or more dimensions with aggregates, and 10% ... search queries and metadata retrieval queries."
- Scan rate: "We benchmarked Druid's scan rate at 53,539,211 rows/second/core for select count(*) equivalent query over a given time interval and 36,246,530 rows/second/core for a select sum(float) type query." (TPC-H 100GB on m3.2xlarge historicals, c3.2xlarge brokers; compared only to MySQL MyISAM on RDS; "We chose not to select another open source column store because we were not confident we could correctly tune it for optimal performance.") 8 vs 48 cores: simple aggregations scale ~linearly; broker-heavy queries do not.
- Ingestion: "With the most basic data set (one that only has a timestamp column), our setup can ingest data at a rate of 800,000 events/second/core"; peak production "22914.43 events/second/core on a datasource with 30 dimensions and 19 metrics, running an Amazon cc2.8xlarge"; Table 3 peak events/s per datasource ranges 22,240.45 (30 dims, 10 metrics) to 162,462.41 (33 dims, 24 metrics) on a 6-node, 96-core, 360GB RAM ingestion setup with other tasks running concurrently. Large cluster: "approximately 500 MB/s (150,000 events/s or 2 TB/hour)".
- All numbers are 2014 hardware and Druid version; not comparable to current releases.

---------------------------------------------------------------------
## Gaps / not verified
- Per-filter index usage (LIKE, regex, bound on strings) not stated on the filters page I read; would need source (apache/druid, e.g. filter classes `getBitmapColumnIndex`) - GitHub code search required auth, so source not read.
- Whether dictionary is per segment: inferred only.
- Version where numeric/auto columns gained indexes; version where Roaring became default; versions for projections.
- Exact current compaction capabilities per age tier.
- Imply blog posts on segment internals / front coding: web search returned none; not read.
- Many [SUMM] items (partitioning, native-batch, compaction, auto-compaction, storage, architecture, segment-optimization, multi-value, topN, query-execution) rely on the summariser; query-execution page reportedly does NOT discuss bitmaps/vectorization.

---------------------------------------------------------------------
## Sources read
Fetched OK:
- https://druid.apache.org/docs/latest/design/segments (RAW) - column layout, dictionary/list/bitmap, LZ4/Roaring/Concise, 300-700 MB, 5M rows, segment files.
- https://druid.apache.org/docs/latest/design/storage (SUMM) - segments/chunks/deep storage/dictionary.
- https://druid.apache.org/docs/latest/design/architecture (SUMM) - Historicals/Brokers; no pruning/index detail.
- https://druid.apache.org/docs/latest/operations/segment-optimization (SUMM) - 5M rows, 300-700 MB, rationale.
- https://druid.apache.org/docs/latest/ingestion/partitioning (SUMM) - time chunks, sorting, partition on filtered dim.
- https://druid.apache.org/docs/latest/ingestion/native-batch (SUMM) - partitionsSpec types, pruning, rollup.
- https://druid.apache.org/docs/latest/ingestion/ingestion-spec (RAW) - indexSpec, front coding, longEncoding, granularitySpec, projections.
- https://druid.apache.org/docs/latest/data-management/compaction (SUMM) - compaction semantics.
- https://druid.apache.org/docs/latest/data-management/automatic-compaction (SUMM) - config, MSQ limits.
- https://druid.apache.org/docs/latest/querying/nested-columns (RAW) - auto optimisation, numeric indexes only for nested.
- https://druid.apache.org/docs/latest/querying/multi-value-dimensions (SUMM)
- https://druid.apache.org/docs/latest/querying/filters (RAW) - bitmap indexes only on string/auto columns.
- https://druid.apache.org/docs/latest/querying/query-execution (SUMM) - time pruning; no bitmap detail.
- https://druid.apache.org/docs/latest/querying/groupbyquery (RAW) - memory, spill, dictionaries.
- https://druid.apache.org/docs/latest/querying/topnquery (SUMM) - approximate topN.
- https://druid.apache.org/docs/latest/querying/sql-scalar (RAW) - IPV4_MATCH etc.
- http://static.druid.io/docs/druid.pdf (RAW via pypdf) - 2014 SIGMOD paper.
- https://arxiv.org/pdf/1402.6407 (RAW via pypdf) and https://arxiv.org/abs/1402.6407 (SUMM) - Roaring paper abstract (v10, 2016, Software: Practice and Experience 46(5)).
- https://docs.imply.io/2026.04/druid/querying/enhanced-ip (SUMM) - Imply-only IP types.
- https://api.github.com/repos/apache/druid/releases/latest - latest release tag druid-39.0.0.
- WebSearch results (titles only, pages not opened): github.com/apache/druid/pull/9548, groups.google.com/g/druid-development/c/_kw2jncIlp0, github.com/apache/druid/pull/8197.

Failed / empty:
- https://dl.acm.org/doi/10.1145/2588555.2595631 : HTTP 403.
- https://druid.apache.org/docs/latest/misc/math-expr : HTTP 404 (not at that path).
- https://docs.imply.io/latest/druid/querying/enhanced-ip : empty via curl and WebFetch (JS-rendered); used the /2026.04/ URL instead.
- WebFetch on http://static.druid.io/docs/druid.pdf : ECONNRESET (curl worked).
- GitHub code search (gh search code) : HTTP 401, so Druid source files were not read.
- Not attempted: https://druid.apache.org/docs/latest/data-management/compaction raw HTML; Imply blog posts (search found none).
