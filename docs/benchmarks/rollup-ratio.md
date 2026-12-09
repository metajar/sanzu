# T8: rollup rows per raw row, per dimension (early publication; full study follows)

> Status: first table, published early for the enricher-rollup unit (T-ENR). Method, the
> distinct-count runs, extrapolation and the cross-check are added below when finished.

Data: `LOADTEST_CARDINALITY=zipf LOADTEST_ENRICHERS=1 LOADTEST_RATE=20000 LOADTEST_DURATION=150`
(zipf defaults, 3,000,000 rows stored, netbox_device + netbox_interface + customer enrichers on).
Script: `loadtest/study/rollup_ratio.py` over `sanzu.flows_local` of that run (loaded with
`loadtest/study/dataset.sh --into sanzu_study.enr_raw <dump>`); raw output
`docs/benchmarks/results/20261209T121432Z-T8-enr-defaults-15k.txt`.
"rows per raw row" = `uniqExact(rollup key)` / N for the first N rows of a random order, i.e. the
rollup rows one bucket holding N flows produces (the time bucket is not part of the count: flows are
iid, so only N = flows/s x bucket seconds matters). Adding a column to the key multiplies the row
count by `(+x row) / (full key row)`.

**Reading the enricher result (T-ENR):** every enricher output column of the bench fleet
(exporter_nb_*, in/out_if_nb_*, src/dst_customer_*) adds **+0.00 %** rows at every N: each is a
function of columns already in the key (exporter_address, in/out_if_index, the own prefix). Their
distinct counts are 2-241. The columns that add rows are the per-flow ones (ports, addresses,
prefixes): +3.9 % to +4.4 % at N = 3M and growing with N.

### Per-dimension: rows per raw row with a key column removed (first chunk of N rows)

Columns that are functions of other key columns (interface attributes of the interface index, own-prefix attributes of the prefix, AS pairs of each other in the generator) show no change when removed alone; the group rows below remove them together.

| column | distinct values (all rows) | N=1e5 | N=1e6 | N=3e6 | change at N=3e6 |
|---|---|---|---|---|---|
| (full key) | | 0.9978 | 0.9813 | 0.9575 | |
| -{AS pair (src_as+dst_as)} | | 0.8486 | 0.5562 | 0.3795 | -60.37 % |
| -{countries (src+dst)} | | 0.9944 | 0.9533 | 0.8980 | -6.22 % |
| -{AS pair + countries} | | 0.6303 | 0.2055 | 0.1115 | -88.35 % |
| -{own-prefix attrs src (net_name/site/role/tenant)} | | 0.9968 | 0.9729 | 0.9405 | -1.78 % |
| -{own-prefix attrs src+dst} | | 0.9959 | 0.9659 | 0.9260 | -3.28 % |
| -{all geo/AS/prefix (AS pair, countries, net_*)} | | 0.1820 | 0.0183 | 0.0061 | -99.36 % |
| -{interface attrs (names, descriptions, boundary, speed)} | | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -{interface indexes + attrs} | | 0.9146 | 0.7864 | 0.7046 | -26.42 % |
| -{exporter attrs (name/site/role)} | | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -{header fields (proto, tcp_flags, tos, fwd status, ip_version, flow_type, sampling_rate)} | | 0.9976 | 0.9800 | 0.9553 | -0.22 % |
| -src_country | 20 | 0.9965 | 0.9702 | 0.9337 | -2.48 % |
| -dst_country | 20 | 0.9966 | 0.9714 | 0.9364 | -2.20 % |
| -in_if_index | 1294 | 0.9977 | 0.9803 | 0.9558 | -0.18 % |
| -out_if_index | 1331 | 0.9976 | 0.9804 | 0.9559 | -0.17 % |
| -exporter_address | 260 | 0.9978 | 0.9811 | 0.9571 | -0.04 % |
| -sampling_rate | 1 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -flow_type | 1 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -exporter_name | 241 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -exporter_site | 31 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -exporter_role | 5 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -in_if_name | 51 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -in_if_description | 150 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -in_if_boundary | 3 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -out_if_name | 51 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -out_if_description | 150 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -out_if_boundary | 3 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -in_if_speed | 4 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -out_if_speed | 4 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -src_as | 20000 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -dst_as | 20000 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -src_net_name | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -src_net_site | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -src_net_role | 5 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -src_net_tenant | 6 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -dst_net_name | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -dst_net_site | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -dst_net_role | 5 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -dst_net_tenant | 6 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -ip_version | 2 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -proto | 2 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -tcp_flags | 2 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -ip_tos | 1 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| -forwarding_status | 1 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |

### Per-dimension: rows per raw row with a candidate column added to the key

`+x` multiplies the 1h/5m/1m row count by the shown factor for the same N. Enricher output columns are listed when present in the source (run with LOADTEST_ENRICHERS=1).

| column | distinct values (all rows) | N=1e5 | N=1e6 | N=3e6 | change at N=3e6 |
|---|---|---|---|---|---|
| +src_customer_id | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +src_customer_name | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +dst_customer_id | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +dst_customer_name | 13 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +exporter_nb_name | 241 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +exporter_nb_site | 31 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +exporter_nb_role | 5 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +exporter_nb_tenant | 2 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +exporter_nb_platform | 2 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +in_if_nb_name | 51 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +in_if_nb_description | 150 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +in_if_nb_speed | 4 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +in_if_nb_type | 2 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +out_if_nb_name | 51 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +out_if_nb_description | 150 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +out_if_nb_speed | 4 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +out_if_nb_type | 2 | 0.9978 | 0.9813 | 0.9575 | +0.00 % |
| +src_prefix_24_48 |  | 0.9999 | 0.9984 | 0.9952 | +3.94 % |
| +dst_prefix_24_48 |  | 1.0000 | 0.9989 | 0.9969 | +4.11 % |
| +src_addr | 98624 | 0.9999 | 0.9993 | 0.9979 | +4.22 % |
| +dst_addr | 98563 | 1.0000 | 0.9993 | 0.9982 | +4.25 % |
| +dst_port | 500 | 1.0000 | 0.9995 | 0.9984 | +4.27 % |
| +src_port | 20000 | 1.0000 | 0.9998 | 0.9993 | +4.37 % |

