# Kafka lag drill

`tests/lag_drill.sh` makes Connect fall behind, stops it until Kafka deletes records nobody read, restarts it, and checks what the ops rules and alerts ([operations runbook](../operations-runbook.md)) said at each step. It takes about an hour, **deletes data** on purpose: it first removes this checkout's Docker stack with its volumes (`down -v`, like `make down`), runs its own, and removes that at the end, and is not part of the test suite.

## Method

- Docker stack with the load-test overlay: one loader writing 2,000 flows/s into `flows-raw`, one Connect.
- Topic `retention.ms` 1,500,000 (25 min) and `segment.ms` 60,000; the drill's own copy of the retention recording rule says 1500 s; broker retention check every 15 s (`tests/lag_drill/`).
- Alert thresholds and hold times are the shipped ones. Only the retention is scaled down.

| Phase | What happens | Ends when |
|---|---|---|
| warmup | normal running, 15 min | time |
| throttle | Connect limited to 0.4 CPU | `FallingBehind` and `LagTimeHigh` have fired |
| stopped | Connect stopped | `FlowsDeletedUnread` is firing |
| recover | retention back to 48 h, Connect started with 4 CPUs | oldest unread record at most 60 s old and the lag alerts resolved |

`tests/lag_drill/assert_timeline.py` then judges the recording and exits 1 if an alert never fired, fired during warmup or out of order, did not resolve, if Prometheus and the broker disagree about deleted records, or if the age estimate is more than 30 s from the real record timestamp.

The 15-minute warmup matters. The upper age bound needs Prometheus history reaching back to the next ladder step above the age: 30 minutes once the age passes 15 minutes.

## Run of 2026-12-08, 21:40–22:40 UTC (passed)

Code at `f10da21`. Shared 16-CPU, 30 GiB host with other work running. `uptime` load averages (1, 5, 15 min) at the start of each phase:

| warmup | throttle | stopped | recover | end |
|---|---|---|---|---|
| 13.89 16.76 18.09 | 17.07 17.26 17.08 | 8.64 9.68 13.02 | 35.82 24.57 16.87 | 15.37 24.44 24.53 |

### Alert timeline

Times are seconds from the start of the drill, sampled every 10 s. "Age" is `sanzu:kafka_lag_seconds:max`.

| Time | Event | Age |
|---|---|---|
| 0–906 | warmup: none of the five drill alerts | 13–18 s |
| 906 | Connect limited to 0.4 CPU; it then consumed about 900–1,300 flows/s | 18 s |
| 1546 | `SanzuKafkaConsumerFallingBehind` fires | 406 s |
| 1636 | `SanzuKafkaConsumerLagHigh` (the older message-count alert) fires | 484 s |
| 1696 | `SanzuKafkaLagTimeHigh` fires | 519 s |
| 1698 | Connect stopped | |
| 2028 | `SanzuKafkaConsumerGroupEmpty` fires | 847 s |
| 2098 | `SanzuKafkaRetentionHeadroomLow` fires | 922 s |
| 2158 | `SanzuKafkaRetentionHeadroomCritical` fires | 982 s |
| 2548 | `SanzuKafkaPartitionStalled` fires | 1373 s |
| 2748 | `SanzuKafkaFlowsDeletedUnread` fires | 1568 s |
| 2756 | deleted unread: Prometheus 11,443, broker (log start − committed) 11,443, on 1 partition | |
| 2777 | retention restored, Connect started | |
| 2807 | `ConsumerGroupEmpty` resolves | 1628 s |
| 2847 | `PartitionStalled` resolves | |
| 2927 | `FallingBehind` resolves | 1629 s |
| 3537 | `HeadroomCritical` resolves | 799 s |
| 3557 | `HeadroomLow` resolves | 575 s |
| 3587 | `LagTimeHigh` and `ConsumerLagHigh` resolve | 148 s |
| 3597 | caught up | 15 s |

`SanzuKafkaFlowsDeletedUnread` was still firing at the end. That is intended: it holds for 1 h so that a loss is not missed. The drill does not wait to see it resolve.

`FallingBehind` resolving only means the backlog stopped growing. At that moment the oldest unread record was still 27 minutes old.

The headroom alerts use the upper bound, which moves in ladder steps. With 1,500 s retention it jumped from 913 s to 1,813 s, so `HeadroomCritical` (75 % = 1,125 s) fired at an age of 982 s. It errs early.

### Age estimate against the real record

At 18 points the drill read the record at the committed offset of the oldest partition with `kafka-console-consumer.sh` and compared its timestamp with the rule's value. Ages ran from 65 s to 1,635 s. The largest error was **1.0 s**, and the true age was always inside the lower/upper bounds (2 s tolerance). The bounds themselves are wide (for example 913–1,813 s).

The load was steady, which suits the straight-line interpolation. Bursty traffic was not tested; there only the bounds should be relied on.

### Catch-up estimate

Connect needed **820 s** to catch up (consuming about 3,700–7,900 flows/s after the first minute, while 2,000 flows/s kept arriving).

| Since restart | Estimate | Time it really took from then |
|---|---|---|
| 0–120 s | +Inf | 820–700 s |
| 180 s | 4,936 s | 640 s |
| 240 s | 1,647 s | 580 s |
| 300 s | 895 s | 520 s |
| 360 s | 707 s | 460 s |
| 420 s | 662 s | 400 s |
| 480 s | 570 s | 340 s |
| 540 s | 449 s | 280 s |
| 610 s | 290 s | 210 s |
| 670 s | 186 s | 150 s |
| 730 s | 103 s | 90 s |
| 800 s | 28 s | 20 s |

The estimate is pessimistic after a restart. It uses 5-minute rates, so for about 5 minutes it still includes the time Connect was stopped. It stayed high after that while the consume rate was rising (an inference from the rates, not tested separately).

## An earlier run that failed (same day, 20:52–21:39 UTC)

Code at `ed7ab05`, with an 8-minute warmup. The alerts fired and resolved in the right order, but one age check failed: the true age was 964 s and the estimate 914 s. The bounds showed no upper value, so the estimate had fallen back to the lower bound. The cause, inferred from the recording and the rules: Prometheus then held about 28 minutes of history, less than the 30-minute ladder step. `HeadroomCritical` fired at an age of about 1,160 s, later than in the run above. The other 14 age checks were within 0.5 s. The fix was the longer warmup; no threshold or tolerance changed.

The same limit applies in production: after a new Prometheus or a lost volume, ages can be understated until the history is long enough.

In that run catch-up took 540 s (consuming about 7,000–8,400 flows/s), and the estimate was within 15 s of the real remaining time from 300 s after the restart (estimate 253 s, real 240 s; 194/180; 122/120; 58/60). So how close the estimate gets depends on how steady the consume rate is.

## What the drill does not show

- Real hold times against a 48 h retention: only the scaled-down 25 minutes ran here. The long ladder steps are covered by the `promtool` tests only.
- Several Connect replicas, a Kafka broker failure, or uneven or bursty traffic over time.
- The JMX, Keeper and ClickHouse ops alerts: the drill does not depend on them.

## Run it

```
tests/lag_drill.sh            # results in tests/lag_drill/results/<timestamp>/
python3 tests/lag_drill/assert_timeline.py tests/lag_drill/results/<timestamp>/samples.jsonl
```

Knobs: `DRILL_RATE` (2000), `DRILL_CPUS` (0.4), `DRILL_WARMUP_S` (900), `DRILL_KEEP=1` to leave the stack up. The stack is removed with `down -v` otherwise. A slow or loaded host changes the times. If Connect cannot catch up at all, the drill fails on its recover timeout.
