AGREE

# Sign-off, round 2 · 2026-12-08

**Scope.** I re-checked findings 1–12 of `signoff.md` against the revised `comparison.md`
(rewritten), `migration-guide.md` and `recommendations.md`. I did not rely on `final-r2-done.md`'s
account; I read the deliverables themselves. I also spot-checked every claim the rewrite added.
- Repo citations: read-only at v0.1.1 `32d325a`.
- New external claims: fetched live on 2026-12-08.
- No deliverable was edited.

**Verdict.** No remaining statement is false, overstated, or presents unreleased work as released.
The v0.1.1 double-counting behaviour is now described honestly:
- crash **and** rebalance;
- the unpinned batch path;
- the unresolved conflict over async-insert dedup;
- the DLQ-replay windows;
- the narrow scope of the 0.67% measurement.

The four nits below should be fixed before publishing. None blocks sign-off.

## Findings 1–12: status

| # | Finding | Status | Where checked |
|---|---|---|---|
| 1 | Runbooks presented as shipped | **Fixed.** Only alert rules are said to ship; the runbook is marked unreleased; the Ops row says v0.1.1 has no runbook or duty list | comparison.md:39–41, :117; recommendations.md:41 |
| 2 | Double counting described as crash-only | **Fixed.** Crash or any rebalance (scaling, HPA switch, rolling restart for enrichment, upgrade). The graceful-rebalance window is marked not measured. Step 4 warns about the restart. A0 adds a graceful-rebalance test, attributed to the sign-off | comparison.md:63–65, :107, :109, :122–130; migration-guide.md:100–102, :162; recommendations.md:23, :45–55, :85–86 |
| 3 | Insert settings and the async default | **Fixed.** Pinned paths and the unpinned batch path are cited to the correct lines (I re-checked `pipeline.yaml:243,269–271` and `dlq/replay.yaml:137`). The 26.2 default is now cited to the ClickHouse guide. The guide-vs-branch conflict is stated as unresolved | comparison.md:133–149; recommendations.md:58–66, :137–146 |
| 4 | Measurement scope and DLQ windows | **Fixed.** Raw only, rollups not checked, acks=all marker producer bypassing UDP and goflow2, not an end-to-end or production figure. DLQ hard-kill and timeout resends, include flags, and filtered-run advance are all included. I verified `docs/dlq-replay.md:40,110–114,120–137,145` | comparison.md:150–167; migration-guide.md:162; recommendations.md:67–76 |
| 5 | "One server type" and the pod count | **Fixed.** Now "ClickHouse and ClickHouse Keeper", and "[estimate] 15 / 17 + two operators", with a citation | comparison.md:43–49, :88–90 |
| 6 | Sampled values called exact | **Fixed.** Scaled values are estimates; rate 0 under-counts; it is flagged in raw only; there is a panel and an alert | comparison.md:56, :111 |
| 7 | "Took seven weeks" | **Fixed.** Now "Release cadence, which is not upgrade effort" | comparison.md:107 |
| 8 | Imply citations | **Fixed.** Clarity is cited to lifecycle-policy; Polaris options are by engine plus the cube page; only IPv6 is said to be beta | comparison.md:103, :111, :114 |
| 9 | Druid citations | **Fixed.** Bitmaps are cited to ingestion-spec and filters; Router "if used" to the tutorial; deep-storage queries now state MSQ async and the schema condition; Druid rollback of unpublished data is included | comparison.md:73–76, :103, :109, :115 |
| 10 | Small errors | **Fixed.** "33 dimension columns" plus the time bucket; importer wording; R1 "[inference]" label; exact query-cache quote; Imply column now includes the collector and stream source | comparison.md:103, :112; migration-guide.md:20, :32, :79; recommendations.md:148–150, :246 |
| 11 | "Reflected above" was false | **Fixed.** New "Operating signatures, both sides" section (items 22, 23); items 2, 14 and 17 applied; the reflected-items list now says where each item appears | comparison.md:177–214, :234–240 |
| 12 | Missing disagreement rows | **Fixed.** Rows added for item 4 (label only) and the item 5 async-dedup sub-question, with both sources | comparison.md:244–245 |

## New claims added by the rewrite, spot-checked

| Claim | Result |
|---|---|
| Issue #11414: opened 2021 against 0.21; "still an issue on Druid 27.0.0"; open | ✓ |
| Issue #18560: HLLSketchBuild OOM, 33.0.0, closed "not planned" 2026 after going stale | ✓ (closed by the stale bot on 2026-07-29) |
| GroupBy `maxOnDiskStorage` defaults to 0, so a large group-by fails rather than spills | ✓ (page: queries exceeding the limits "will fail with a 'Resource limit exceeded' error") |
| `useCache` / `populateCache` default to false in 39.0.0 `CacheConfig.java` | ✓ |
| The nano-quickstart Historical config sets both to true | ✓ |
| Raw-topic retention defaults to 48 h (`values.yaml:51`) | ✓ |
| The Helm README names scaling, the HPA switch and pod loss as rebalance causes (`README:155–164,182`) | ✓ |
| A Connect restart is needed for enrichment (`enrichment.md:64`) | ✓ |
| `values.yaml:11` pins `clickhouse-server:26.8.55.16`; v0.1.1 sets no `compatibility` setting | ✓ (grep finds none) |
| Backup restore preconditions (`README:220–221`); hot partition (`README:172`); sysctl plus restart (`README:251`) | ✓ |
| The item 18 row now reports my polaris/billing-plans check correctly | ✓ |

## Remaining nits (fix before publishing; not blocking)

1. **One number has no citation where it appears.** comparison.md:132 and recommendations.md:57
   give "10,000 blocks or 1 hour" without a source in that bullet.
   - **Fix:** cite `docs/dlq-replay.md:127–130` (ClickHouse 26.8 defaults) or
     https://clickhouse.com/docs/integrations/clickpipes/kafka/best-practices ("the most recent
     10,000 insert blocks by default", "one hour by default").
2. **The nano-quickstart cache is still marked unchecked.** comparison.md:196–197 says it "was not
   re-checked". I have now verified it: the Apache nano-quickstart `historical/runtime.properties`
   (master and the `druid-39.0.0` tag) sets `druid.historical.cache.useCache=true` and
   `populateCache=true`.
   - **Fix:** drop "not re-checked" and cite
     https://github.com/apache/druid/blob/master/examples/conf/druid/single-server/nano-quickstart/historical/runtime.properties.
3. **An unchecked source in public docs.** comparison.md:189–190 still cites the Druid Summit talk
   as "**not re-checked**". The talk is the only source for that bullet.
   - **Fix:** before publishing, either confirm the talk's content and give a timestamp, or drop
     the bullet.
4. **The kill list is incomplete.** comparison.md:166 says "The run killed Connect, Kafka,
   ClickHouse and Keeper pods one at a time". `deploy/helm/README.md:266` also kills goflow2 (a
   graceful kill only).
   - **Fix:** add "and goflow2 (gracefully)".
