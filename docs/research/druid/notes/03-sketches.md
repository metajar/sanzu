# 03 - Sketches (Apache DataSketches, Druid defaults, ClickHouse equivalents)

Quotes come from WebFetch summaries of each page (the tool returns short quotes/paraphrase, so some quotes are fragments). "Own arithmetic" is labelled. "not verified" = not found in a source I could load.

## 1. HLL, CPC, Theta: error, size, merge, set ops

### HLL
- RSE vs lgK and max serialized bytes. https://datasketches.apache.org/docs/HLL/HllMaxSizeAndErrorTable.html (RSE column = 1 std dev, 68.3%)

| lgK | RSE (1 SD) | HLL_4 max B | HLL_6 max B | HLL_8 max B |
|---|---|---|---|---|
| 10 | 3.243% | 616 | 809 | 1,064 |
| 11 | 2.296% | 1,128 | 1,577 | 2,088 |
| 12 | 1.619% | 2,216 | 3,113 | 4,136 |
| 13 | 1.148% | 4,264 | 6,185 | 8,232 |
| 14 | 0.812% | 8,488 | 12,329 | 16,424 |
| 15 | 0.574% | 16,936 | 24,617 | 32,808 |
| 16 | 0.406% | 33,832 | 49,193 | 65,576 |
| 17 | 0.287% | 67,624 | 98,345 | 131,112 |
| 18 | 0.203% | 135,208 | 196,649 | 262,184 |
| 21 | 0.072% | 1,081,384 | 1,572,905 | 2,097,192 |
  (lgK 4-9 and 19-20 also exist on the page.) 95% bound = 2 SD (own arithmetic: lgK12 ~3.2%); the Theta error page confirms the 1/2/3 SD = 68.27/95.45/99.73% mapping (https://datasketches.apache.org/docs/Theta/ThetaErrorTable.html).
- HLL page: "The base Relative Standard Error (RSE) for this sketch (at LgK = 14) is 0.0065 = 0.8326 / sqrt(2^14)" (page renders 2^14 as "214") and "Above the transition point the HLL_4 sketch has a 16X size advantage over the Theta sketch." https://datasketches.apache.org/docs/HLL/HllSketches.html
  NOTE: 0.0065 (HIP-style, no merge) differs from table's 0.812% at lgK14 (1.04/sqrt(K) = 0.0081). Both are on datasketches pages; I did not resolve which estimator each refers to. Not verified.
- Merge vs solo. https://datasketches.apache.org/docs/DistinctCountMeritComparisons.html (lgK 12 "12wrap", CPC lgK 11):
  | Metric | HLL4 | HLL6 | HLL8 | CPC-11 |
  | Solo Error RSE | 0.013008666 | same | same | 0.013008666 |
  | Merge Error RSE | 0.016233778 | same | same | 0.015316534 |
  | Size Bytes | 2095 | 3113 | 4136 | 1229 |
  Quotes: "The different TgtHllTypes are isomorphic with respect to accuracy"; "For a single sketch (no merging) all the sketch types are virtually identical in error."; "With Merging the CPC sketch is about 5.7% better than the HLL sketches."; "Here the CPC sketch is the big winner. It is 41% smaller than the HLL4 sketch". So merging raises HLL error from the solo (HIP) figure ~1.30% to ~1.62% (the "merge-estimator" RSE, equal to the lgK12 table value), i.e. a fixed penalty, not growth with number of merges. https://datasketches.apache.org/docs/DistinctCountFeaturesMatrix.html gives the coefficient: error coefficient C: HLL 1.04, CPC 0.69; HIP ("Not Merging"): HLL 0.83, CPC 0.59; "Space Accuracy Merit = b * C^2".
- Merge-count stress test (Druid's old HLL vs DS HLL, 100 trials merging 8192 sketches): DS HLL "Normalized RMS Error: 0.021226565654784535 (better than the RSE Specification)"; Druid HyperLogLogCollector "0.16058739888244847 (7 times the RSE Specification)", "Mean estimate ... (16 percent low)", "mostly due to bias". https://datasketches.apache.org/docs/HLL/HllSketchVsDruidHyperLogLogCollector.html (K=2048 chosen "to approximately match the size of Druid HyperLogLogCollector").
- Set ops: Union only for HLL/CPC. "Intersection | Y | Y | (HLL, CPC blank)", same for Difference and "Enables full set expressions". https://datasketches.apache.org/docs/DistinctCountFeaturesMatrix.html. "Merge different LgK | Y | Y | Y | Y".

### CPC
- "The stored CPC sketch can consume about 40% less space than an HLL sketch of comparable accuracy." https://datasketches.apache.org/docs/CPC/CpcSketches.html ; "The CPC sketch has better accuracy for a given stored size then HLL". Union only (matrix above). Merge time in the comparison table: 5,459 ns vs HLL4 11,545 ns; deserialize 11,638 ns vs HLL4 150 ns (https://datasketches.apache.org/docs/DistinctCountMeritComparisons.html) - CPC is slower to (de)serialize, relevant if a query merges 720 stored states.
- The CPC performance page had only unlabeled images (no text numbers): https://datasketches.apache.org/docs/CPC/CpcSketches.html comparisons are images.

### Theta
- RSE: "RSE_union = 1 / sqrt(k - 1)" https://datasketches.apache.org/docs/Theta/ThetaSketchSetOpsAccuracy.html ; ThetaAccuracy page: error normalizes to "< 1/sqrt(k-1)" (rendering ambiguous) https://datasketches.apache.org/docs/Theta/ThetaAccuracy.html.
- Table (QuickSelect, default), 1/2/3 SD: K=1,024: 3.127%/6.253%/9.380%; K=16,384: 0.781%/1.563%/2.344%. Table spans LgK 4..26. https://datasketches.apache.org/docs/Theta/ThetaErrorTable.html (full table not retrieved verbatim). K=4096 => 1/sqrt(4095)=1.5626% (own arithmetic), consistent with ClickHouse uniqTheta "3.125% (95% confidence)".
- Size: "a sketch entry = 8 bytes." Compact QuickSelect: after rebuild k*8+24; estimating average k*12+24; max k*15+24 bytes. K=4,096: 32,792 / 49,176 / 61,464 B; K=16,384 not in my extract (formula: ~196,632 / 245,784 B own arithmetic). Empty = 8 B. https://datasketches.apache.org/docs/Theta/ThetaSize.html
- Union: "the accuracy of the resulting Union sketch will have the same Relative Standard Error (RSE) as determined by the Nominal Entries or k value" and this "remains true no matter how many sketches are unioned together." Different k: result driven by smaller k; "conservative estimate would be to use the above equations substituting k with the smallest". https://datasketches.apache.org/docs/Theta/ThetaSketchSetOpsAccuracy.html
- Intersection / AnotB: "Mixed set expressions can produce an error distribution that is larger that of a standard sketch." Formula: F = union size / intersection size; "RSE_intersection = sqrt(F) * (RSE of input Sketches)"; example "RSE_intersection = sqrt(4M/4K) * 1/sqrt(4K) = 31.63 * 0.016 = 0.5 = 50%." "it was the theta (sampling rate) of the sketch of the larger population that caused the increase in error." Different k: "even more complex and difficult to predict mathematically." Same URL.
- Mergeability general: "The sketch data structures are 'additive' and embarrassingly parallelizable. Sketches can be merged without losing accuracy." https://datasketches.apache.org/docs/Architecture/LargeScale.html
- Merge cost: Theta 64 entropy bits/slot, error coeff 1, vs HLL 4 bits/slot (DistinctCountFeaturesMatrix). HLL_4 "16X size advantage over the Theta sketch" (HllSketches.html).
- Posterior bounds: "All sketches have a posteriori error bounds methods." https://datasketches.apache.org/docs/Architecture/SketchFeaturesMatrix.html

## 2. KLL
- Default k=200: "The default K of 200 was chosen to yield approximately the same normalized rank error (1.65%)." https://datasketches.apache.org/docs/KLL/KLLSketch.html . Table at https://datasketches.apache.org/docs/KLL/KLLAccuracyAndSize.html : K=200 single-sided 1.33%, double-sided 1.65% ("KLLSketch.getNormalizedRankError(int k, false/true)").
- Druid KLL: k defaults to 200, "Must be from 8 to 65535." https://druid.apache.org/docs/latest/development/extensions-core/datasketches-kll . Druid classic Quantiles sketch: k default 128, power of 2 from 2 to 32768, maxStreamLength default 1000000000. https://druid.apache.org/docs/latest/development/extensions-core/datasketches-quantiles
- Size (K=200): KllDoubles 2,840 B at N=1,024; 5,024 B at N=1,048,576; KllFloats 1,436 / 2,548 B. KllAccuracyAndSize page.
- Mergeable: "KLL uses a merge method rather than a union object." KLLSketch.html.
- Rank error vs value: "The mathematical error bounds of the Classic, KLL and REQ sketches are specified with respect to rank"; quantile-domain interval "may not be meaningful" and "is not constrained by the defined rank error of the sketch." Classic/KLL: additive error, "99% confidence interval" for rank bounds. T-Digest: "is empirical and has no mathematical basis for estimating its error." https://datasketches.apache.org/docs/QuantilesAll/QuantilesOverview.html
- Implication (own): p99 of latency-like heavy-tailed bytes: 1.65% rank error at p99 means returned value could be the true p97.4..p100.6; value error unbounded.
- ClickHouse: quantile = "reservoir sampling with a reservoir size up to 8192", "The result is non-deterministic." https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/quantile ; quantileTDigest: "Memory consumption is log(n)", "The result depends on the order of running the query, and is nondeterministic", no numeric bound. https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/quantiletdigest ; quantileDD: "relative-error guarantees", `relative_accuracy` "recommended value is 0.001 or higher", memory "log(max_value/min_value)/relative_accuracy" (merge statement not on page). https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/quantileddsketch

## 3. Frequent items
- "(UB- LB) <= W * epsilon", "e = Epsilon = 3.5/M" (M = maxMapSize, power of 2), W/N = total weight; "T = Threshold = (N < 0.75 * M)? 0 : e * N". "The error in getEstimate(item) is guaranteed to be at most T." https://datasketches.apache.org/docs/Frequency/FrequentItemsOverview.html and https://datasketches.apache.org/docs/Frequency/FrequentItemsErrorTable.html
- NO_FALSE_POSITIVES: only items definitely above threshold (may miss some, "False Negatives"); guarantees "no items with frequency less than T" and all items > 2*T returned. NO_FALSE_NEGATIVES: all items that might be above threshold; may include false positives; guarantees all items > T. (Overview + ErrorTable pages.)
- Bound is worst-case and absolute (linear in total weight W, shrinks with M); typical error usually much smaller. Merge: "Merge itself with another sketch object created from the same class." Effect of merge on error bound: not verified (page silent).
- Druid has no frequent-items extension in the datasketches-extension list (Theta, Tuple, Quantiles, KLL, HLL). https://druid.apache.org/docs/latest/development/extensions-core/datasketches-extension
- ClickHouse topK: "Implements the Filtered Space-Saving algorithm"; "This function does not provide a guaranteed result."; "In certain situations, errors might occur"; "it might return frequent values that aren't the most frequent values."; "If uniq(column) > N * load_factor, result of topK function will be approximate." N max 65536, load_factor default 3. https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/topk

## 4. Tuple sketches
- "associate a Summary Object with each hash value"; summaries typically numeric/boolean (impressions, clicks); dividing a summary column's total by theta gives an unbiased estimate of the population total; developers choose "how they should be combined during updates or during set operations"; can support approximate joins. https://datasketches.apache.org/docs/Tuple/TupleSketches.html
- Druid: `arrayOfDoublesSketch` aggregator, nominalEntries default 16384, numberOfValues, `metricColumns`; post-aggs include `arrayOfDoublesSketchToMetricsSumEstimate` ("estimates the sum for each set of values across the keys"), set op UNION/INTERSECT/NOT, mean, variance, quantiles, t-test. https://druid.apache.org/docs/latest/development/extensions-core/datasketches-tuple
- For Sanzu (own inference): distinct src IPs with bytes/packets summed per IP-key and sum-estimate over the set; error numbers for tuple sums: not verified (page gives none).

## 5. Druid defaults
- COUNT(DISTINCT) approximate by default: "By default, using DISTINCT serves as an alias for APPROX_COUNT_DISTINCT (useApproximateCountDistinct=true)." https://druid.apache.org/docs/latest/querying/sql-aggregations ; context default true: https://druid.apache.org/docs/latest/querying/sql-query-context . Exact: "Druid SQL will switch to exact distinct counts if you set useApproximateCountDistinct to false" https://druid.apache.org/docs/latest/querying/sql-translation ; "In exact mode, only one distinct count per query is permitted unless useGroupingSetForExactDistinct is enabled."
- Which sketch: "The specific algorithm depends on the value of druid.sql.approxCountDistinct.function"; default "APPROX_COUNT_DISTINCT_BUILTIN" (the legacy hyperUnique-style collector). https://druid.apache.org/docs/latest/configuration/ . The DataSketches page says Druid's built-in collector has ~7x RSE after merging 8192 sketches and 16% low bias (HllSketchVsDruidHyperLogLogCollector). Legacy docs: "The HyperLogLog algorithm generates decimal estimates with some error." no %, https://druid.apache.org/docs/latest/querying/hll-old
- Sketch module defaults: HLL lgK default 12 (range 4-21), tgtHllType default HLL_4, `round` default false; error bounds via numStdDev "defaults to 1" (68.3/95.4/99.7%); post-aggs Estimate, Estimate with bounds, Union. Theta size default 16384 (power of 2; "recommended for the majority of use cases"); post-aggs thetaSketchSetOp UNION|INTERSECT|NOT, thetaSketchEstimate. Aggregators at ingest: HLLSketchBuild/HLLSketchMerge (HLL), thetaSketch (ingest creates sketches stored in segments); "Sketches can be ingested from the outside of Druid or built from raw data at ingestion time... stored in Druid segments as additive metrics." https://druid.apache.org/docs/latest/development/extensions-core/datasketches-hll , -theta , -extension. Theta page "Sketch algorithms are approximate." Error bounds post-agg for theta not described (links to DataSketches).
- Druid rollup-with-sketches: "work with rolled up data and merge the sketches over various time intervals." https://druid.apache.org/docs/latest/tutorials/tutorial-sketches-theta
- TopN: "The current TopN algorithm is an approximate algorithm."; each process returns top K = "max(1000, threshold)"; `minTopNThreshold` in context; "ONLY APPLY WHEN THERE ARE MORE THAN 1000 DIM VALUES"; below that "accurate in rank and accurate in aggregates"; otherwise "potentially going to get aggregates back that are missing data" and a value may not appear at exact rank; exact: "issue a groupBy query and sort the results themselves." https://druid.apache.org/docs/latest/querying/topnquery
- SQL: single-column GROUP BY + ORDER BY + LIMIT is run as TopN by default; `useApproximateTopN` default true; set false for exact GroupBy (https://druid.apache.org/docs/latest/querying/sql-translation ; sql-query-context; configuration `druid.sql.planner.useApproximateTopN` default true).
- APPROX_QUANTILE (fixed-buckets) deprecated in favour of APPROX_QUANTILE_DS; "If not provided, the default resolution is 50." sql-aggregations. APPROX_COUNT_DISTINCT_DS_HLL / _DS_THETA are "always approximate" and default lgK/size not stated on sql-aggregations page.

## 6. ClickHouse equivalents (-State/-Merge)
- -State/-Merge: "-State ... does not return the resulting value but an intermediate state ... an AggregateFunction(...) that can be used for further processing or stored in a table"; "-Merge ... takes the intermediate aggregation state ... combines the states"; -MergeState merges states into a state (use for tier-to-tier rollups). https://clickhouse.com/docs/sql-reference/aggregate-functions/combinators . AggregatingMergeTree: `uniqState(UserID) AS Users`, read with `uniqMerge(Users)`; "incremental data aggregation, including for aggregated materialized views." https://clickhouse.com/docs/engines/table-engines/mergetree-family/aggregatingmergetree
- uniq: "adaptive sampling algorithm"; "sample of element hash values up to 65536"; accurate "within about 1%" at very large cardinalities; no general error bound; determinism not stated. https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniq
- uniqCombined: array -> hash table -> HLL with error-correction; HLL_precision default 17 (range 12-20), "effectively 96 KiB"; "It provides the result deterministically (it does not depend on the query processing order)."; high error beyond UINT_MAX (32-bit hash) -> uniqCombined64. https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniqcombined
- uniqHLL12: state "slightly more than 2.5 KB"; "up to ~10% error for small data sets (<10K elements)"; "maximum error of ~1.6%" for 10K-100M; "Provides a determinate result". https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniqhll12
- uniqTheta: "uses the KMV algorithm", "using the Theta Sketch Framework" (links to DataSketches; page does not literally say "Apache DataSketches"); "The relative error is 3.125% (95% confidence)"; state "about 41 KB", "4096(2^12) 64-bit sketch"; determinism not stated. https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniqthetasketch . Set ops on uniqTheta states (uniqThetaIntersect/Union/Not) exist in ClickHouse but I did not load that page: not verified.
- uniqExact: "the size of the state has unbounded growth as the number of different values increases." https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/uniqexact
- Mergeability across tiers: -State/-Merge/-MergeState is the generic mechanism; the pages give no per-function statement of error growth over repeated merges. uniq/uniqCombined/uniqHLL12 merge by set-union of hashes/registers (own inference; not verified on the docs). Non-deterministic: quantile, quantileTDigest (order-dependent).

## 7. Worked example (own arithmetic from source numbers)
Per-hour distinct src IPs per (exporter, interface), 1 year = 8,760 sketches per key.
- DataSketches HLL lgK=12, HLL_4: max serialized 2,216 B/sketch (HllMaxSizeAndErrorTable); lgK=14: 8,488 B. Per key-year at lgK12 <= 8,760 x 2,216 = 19.4 MB (upper bound; small hours serialize smaller - sizing for sparse mode not verified). lgK=14: 74.4 MB.
- Theta k=4096 compact: <= 61,464 B -> 538 MB per key-year (8,760 x 61,464), ~28x HLL4 lgK12.
- ClickHouse uniqHLL12 ~2.5 KB state (21.9 MB per key-year); uniqCombined default precision 17 up to 96 KiB (HLL regime only; smaller sets use array/hash table so smaller states, size not verified); uniqTheta ~41 KB (359 MB per key-year).
- 30-day distinct from 720 merged hourly HLL lgK12 sketches: sources say merged error is the table RSE, not growing with count (8192-way merge test stayed within spec; Theta page: "remains true no matter how many sketches are unioned together"). So RSE ~1.6% (merge RSE 0.0162 in merit table; table 1.619%), ~3.2% at 95% (own: 2x). lgK=14: 0.812% (1 SD), ~1.6% at 95% (own). Cardinality relative error is relative to the union's true distinct count, not per-hour.
- Intersection (e.g. IPs seen both days A and B) needs Theta/Tuple; HLL/CPC cannot (matrix). Intersection RSE = sqrt(F) x input RSE where F = union/intersection; with k=4096 and a 1,000:1 ratio about 50% (their example). So set ops on small overlaps are unreliable.
- Sketch merge count: a 1-year query would merge 8,760 sketches per key; cost not benchmarked in sources except per-sketch merge ns (HLL4 11,545 ns, HLL8 4,399 ns, CPC 5,459 ns).

## Sources read (OK)
- https://datasketches.apache.org/docs/HLL/HllSketches.html (RSE at lgK14, 16X vs Theta)
- https://datasketches.apache.org/docs/HLL/HllMaxSizeAndErrorTable.html (table)
- https://datasketches.apache.org/docs/HLL/HllSketchVsDruidHyperLogLogCollector.html
- https://datasketches.apache.org/docs/DistinctCountMeritComparisons.html, DistinctCountFeaturesMatrix.html
- https://datasketches.apache.org/docs/CPC/CpcSketches.html
- https://datasketches.apache.org/docs/Theta/ThetaSketches.html, ThetaAccuracy.html, ThetaErrorTable.html (partial rows only), ThetaSketchSetOpsAccuracy.html, ThetaSize.html
- https://datasketches.apache.org/docs/Tuple/TupleSketches.html
- https://datasketches.apache.org/docs/KLL/KLLSketch.html, KLL/KLLAccuracyAndSize.html
- https://datasketches.apache.org/docs/QuantilesAll/QuantilesOverview.html
- https://datasketches.apache.org/docs/Frequency/FrequencySketches.html, FrequentItemsOverview.html, FrequentItemsErrorTable.html
- https://datasketches.apache.org/docs/Architecture/SketchFeaturesMatrix.html, KeyFeatures.html, LargeScale.html; Background/SketchOrigins.html (no merge content); SystemIntegrations/ApacheDruidIntegration.html (stub)
- Druid: datasketches-extension, -hll, -theta, -tuple, -kll, -quantiles, querying/sql-aggregations, sql-translation, sql-query-context, topnquery, hll-old, configuration (offset 200000), tutorials/tutorial-sketches-theta
- ClickHouse: uniq, uniqcombined, uniqhll12, uniqthetasketch, uniqexact, topk, quantile, quantiletdigest, quantileddsketch, combinators, aggregatingmergetree

## Failed / not found
- 404: https://datasketches.apache.org/docs/HLL/HLL.html ; /docs/Theta/ThetaSketchFramework.html ; /docs/CPC/CPC.html ; /docs/Tuple/TupleOverview.html (not tried after restructure; new page is TupleSketches.html) ; /docs/HLL/HllErrorTable.html ; /docs/CPC/CpcPerformance.html ; /docs/Theta/ThetaHllComparison.html (docs site was restructured; I used the new equivalents above).
- Not loaded: Theta/ThetaAccuracy full error table rows beyond the 4 cited; Imply blogs (WebSearch returned none; no Imply measured numbers: not verified); ClickHouse uniqTheta set-op functions page; REQ page; "Unions with different k" page.
- WebFetch returns condensed summaries, so quotes may be fragments and the 0.0065 vs 0.812% HLL discrepancy is unresolved.
