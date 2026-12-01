# M4.5 — Targeted Outbox optimization: baseline and revised scope

## Baseline (30 November 2026)

Runtime HEAD recorded for both retained measurements: `5f07e833d1fea611f352d2eb5d5ec018ab3168c0`.
Both used the existing 60-second k6 workloads, 2 or 5 offered registration iterations per second (one participant POST and one registration POST per iteration). These are not HTTP requests per second or measured sustainable business throughput.

| Metric | BEFORE-2RPS-01 | BEFORE-5RPS-01-RETRY02 |
| --- | ---: | ---: |
| Accepted / confirmed | 121 / 121 | 300 / 300 |
| Pending / rejected after drain | 0 / 0 | 0 / 0 |
| Capacity / reserved | 250 / 121 | 500 / 300 |
| SQL business invariants | PASS | PASS |
| Registration outbox published / Allocation inbox processed / result published / Analytics published and applied | 121 each | 300 each |
| k6 thresholds / exit | PASS / 0 | PASS / 0 |
| HTTP failures / dropped iterations | 0 / 0 | 0 / 0 |
| Registration POST mean (ms) | 60.49 | 21.34 |
| Registration POST P95 (ms) | 133.04 | 30.79 |
| Registration POST P99 (ms) | 226.66 | 44.31 |
| SQL finalization samples | 121 | 300 |
| SQL finalization mean (s, approximate) | 9.8 | 17.5 |
| SQL finalization P95 (s, approximate) | 12.6 | 26.6 |
| Sampled peak Registration outbox rows (approximate) | 11 | 47 |
| Final sampled outbox backlog | 0 | 0 |
| First observed full catch-up after k6 (s) | Not recorded | 40.6 |

Evidence: original k6 output and metadata in the local evidence directory; SQL checks and Grafana screenshots supplied by the developer. SQL timing values above are rounded visual transcriptions, not exact exports. Use the existing E2 SQL query on matched BEFORE/AFTER session IDs to retrieve exact stage and finalization percentiles for the final comparison. The Grafana one-hour captures include earlier runs; rolling histogram percentiles and cumulative totals are not session-specific. Backlog peaks are sampled, approximate observations, not true maxima. The 40.6 s is the observation of completion, not the exact completion instant.

Two excluded 5/s attempts remain in the evidence directory: `BEFORE-5RPS-01` (incorrect session ID, 301 registration POST failures, 301 participants created); `BEFORE-5RPS-01-RETRY01` (301 accepted but missing Allocation inventory, later seeded and all 301 confirmed/processed). The second illustrates durable inbox recovery without resubmitting messages; it is not a valid latency baseline. Database growth and different warm state are potential confounders; no database reset is proposed.

## Revised experiment scope (supersedes repetition requirements in M4_5_OPTIMIZATION_DESIGN.md and M4_5_BASELINE_RUNBOOK.md)

Developer agreed to one valid BEFORE and one valid AFTER run per rate. Do not repeat the four remaining planned BEFORE runs. Perform one AFTER at 2/s and one at 5/s, using the same workload, capacity, preflight, local configuration and 60 s warm-up idle interval. Keep raw logs, metadata and session SQL results. Use the existing E2 timing query for matched-rate comparison and retain concise operational evidence (not repeated dashboard screenshots unless needed). D1/D2 labels in E2 must be mapped to BEFORE/AFTER when comparing two sessions of the same rate. Compare exact SQL per-session percentiles, not a median of three runs. No new repetition unless needed to resolve ambiguous or contradictory results; preserve all invalid attempts.

Keep the original exploratory improvement target of at least 30% for D2 SQL finalization P95 and D2 creation-to-RabbitMQ-publication P95; use the retained fresh baseline, not the historical M4.4 result. Preserve the existing D1 finalization guardrail (no increase greater than max(20%, 1 s)), HTTP guardrail (no increase greater than max(20%, 10 ms) per profile), business invariants and error-free workload. Evaluate backlog and retry/quarantine signals. These are exploratory decision criteria, not statistical guarantees or production SLOs. If a target is missed, report it and consider whether a second measurement or investigation is warranted. No claims of maximum sustainable throughput or production performance.

## Implementation (M4.5C)

Only Registration RabbitMQ Outbox scheduling changes. The batch limit remains 20 and idle/partial/error delay remains five seconds. The method returns a fetched count and a publication-failure flag only after normal completion; a full batch with no publishing failure skips the delay. Durably quarantined invalid payloads count as handled, but any send failure forces the normal delay. Cycle exceptions retain logging and connection reset before delay. Host cancellation exits the loop, and each cycle has a fresh DI scope. Existing eligibility filters, confirmations, retry scheduling, durable state, trace context and metrics are preserved. No schema or configuration changes.

The implementation is based on the archived M4.3C3B publisher (Git blob `1a001cda1455dd48d3f3da92d55366c7c565d742`); verify the local file identity before replacing it. Six unit theory cases exercise the scheduling decision. They do not prove live broker behavior. Build, targeted tests and existing integration/regression tests must be run locally; do not treat the supplied source as already validated. M4.5D covers those checks and any focused integration coverage needed. M4.5E is the two AFTER tests, M4.5F/G the concise report and PR/CI. M4.6 and M5 remain unchanged.
