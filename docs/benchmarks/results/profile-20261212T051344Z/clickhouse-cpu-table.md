| | eo-8000 | eo-50000 | alo-8000 | alo-50000 |
|---|---:|---:|---:|---:|
| INSERTs by the sink (includes the five view pushes) | 35.1 s (139 us/row) | 36.7 s (105 us/row) | 23.8 s (91 us/row) | 22.9 s (65 us/row) |
| &nbsp;&nbsp;of which `flows_1m_mv`+`flows_5m_mv`+`flows_1h_mv` | 19.5 s | 17.8 s | 13.2 s | 10.1 s |
| &nbsp;&nbsp;of which `flows_distinct_5m_mv`+`flows_distinct_1h_mv` | 4.1 s | 4.1 s | 2.3 s | 2.0 s |
| merges of `flows_local` (raw) | 9.2 s (37 us/row) | 21.9 s (63 us/row) | 12.9 s (50 us/row) | 17.9 s (51 us/row) |
| merges of the rollup tables (1m, 5m, 1h, distinct) | 32.5 s (129 us/row) | 21.2 s (61 us/row) | 32.5 s (125 us/row) | 37.7 s (108 us/row) |
| merges of system log tables | 3.1 s (12 us/row) | 5.0 s (14 us/row) | 3.2 s (12 us/row) | 1.8 s (5 us/row) |
| sink lookups / Detail selects | 0.6 s (2 us/row) | 4.8 s (14 us/row) | 0.0 s (0 us/row) | 0.0 s (0 us/row) |
| other queries (monitoring, harness) | 0.4 s (2 us/row) | 0.4 s (1 us/row) | 0.3 s (1 us/row) | 0.2 s (1 us/row) |
| the rest (cgroup minus attributed; includes replication fetches, whose CPU part_log does not record) | 90.2 s (358 us/row) | 88.6 s (254 us/row) | 28.2 s (108 us/row) | 33.3 s (95 us/row) |
| **ClickHouse cgroup CPU, both replicas** | 171.2 s (680 us/row) | 178.5 s (511 us/row) | 100.8 s (388 us/row) | 114.0 s (325 us/row) |
| Keeper cgroup CPU | 10.9 s (43 us/row) | 11.0 s (31 us/row) | 9.2 s (35 us/row) | 9.6 s (27 us/row) |
| rows stored in the window | 251933 | 349357 | 259796 | 350532 |
| ClickHouse cores (cgroup CPU / window) | 5.25 | 5.11 | 3.09 | 3.46 |
