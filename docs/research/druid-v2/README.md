# Sanzu for people leaving Apache Druid (study v2, 2026-12-08)

A second study of Apache Druid and Imply, focused on what it takes to run them and on what a Druid
user gains, loses and must do when moving to Sanzu. It was written as a debate between two models,
then checked by an independent reviewer:

1. Codex (gpt-6.2-astra) researched Druid and Imply from primary sources without reading the first
   study ([../druid/](../druid/)), then challenged it: [debate/codex-r1-findings.md](debate/codex-r1-findings.md),
   [debate/codex-r1-challenges.md](debate/codex-r1-challenges.md) (23 items), and a separate note on Kafka
   double counting: [debate/codex-flag-kafka-publication.md](debate/codex-flag-kafka-publication.md).
2. Claude, the author of the first study, answered every challenge (conceded, defended or left open):
   [debate/claude-r2-response.md](debate/claude-r2-response.md).
3. Claude wrote the deliverables below. A Codex reply round was skipped (usage limits); every
   challenge not conceded is listed with both sides' evidence in comparison.md, "Where we still disagree".
4. An independent Claude Opus reviewer checked 48 claims against their sources: first DISAGREE with
   12 findings ([debate/signoff.md](debate/signoff.md)), then AGREE after the fixes
   ([debate/signoff-r2.md](debate/signoff-r2.md)).

## Deliverables
- [comparison.md](comparison.md): Druid (self-hosted) vs Imply vs Sanzu v0.1.1, including how Sanzu
  can double count today and what Druid still does better.
- [migration-guide.md](migration-guide.md): concept map and step-by-step move of a Druid NetFlow setup.
- [recommendations.md](recommendations.md): A0 (prevent double counting), R1-R13 mapped to the first
  study's T1-T15, and D1-D5 for Druid users.

Work on unreleased branches is labelled as such wherever it is cited.
