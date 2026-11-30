# ConferenceProFlow — M4.4 Performance Baseline & Validation Report

**Date:** 2026-11-30  
**Branch:** `feature/k6-performance-baseline`  
**Status:** SQL performance investigation complete; all five local Debug test projects passed (Analytics passed on rerun). Developer reports the local build, publisher source verification and pre-commit Git review are in order; detailed command output was not supplied. PR and CI pending.  
**Scope:** local, zero-cost performance baseline and bottleneck diagnosis; no production throughput or SLO claim.

## 1. Deliverables and evidence

- Local pinned k6 Docker image and `/health` smoke test.
- Bounded business-aware workloads, fresh synthetic sessions and Allocation inventory, non-destructive SQL validation; 1/s repeatability procedure and controlled 2/s and 5/s profiles.
- Session-specific persisted SQL results and separate Prometheus/Grafana operational signals; corrected pending gauge unit and dashboard rate windows.
- Read-only E1 comparison and E2 stage timing, including full 121/301 timestamp coverage. The E2 CTE syntax correction (`StageStatistics`) was successfully executed on the local SQL Server.

Detailed evidence: [measurement ledger](M4_4_MEASUREMENTS_TO_DATE.md), [E1](M4_4_E1_BOTTLENECK_ANALYSIS.md), [E2](M4_4_E2_STAGE_DIAGNOSTICS.md), [D1](M4_4_D1_RESULTS_TEMPLATE.md), [D2](M4_4_D2_RESULTS_TEMPLATE.md).

## 2. Controlled load outcomes

Both profiles were configured for a 60-second constant-arrival-rate workload, with one participant POST plus one registration POST per iteration. The offered iteration rates are not measured HTTP RPS or sustained finalization throughput. D1 capacity 250, D2 capacity 500; both had sufficient capacity for observed registrations. The D1 evidence is from the instrumented run, with the three application processes and local Docker SQL Server/RabbitMQ/Kafka, Prometheus/Grafana. See the runbooks for exact configured flags and generator commands.

| SQL / operational indicator | D1 — offered 2/s | D2 — offered 5/s |
| --- | ---: | ---: |
| Registration total / confirmed | 121 / 121 | 301 / 301 |
| Pending / rejected | 0 / 0 | 0 / 0 |
| Allocation capacity / reserved | 250 / 121 | 500 / 301 |
| Capacity invariant | PASS | PASS |
| Analytics confirmed / processed events | 121 / 121 | 301 / 301 |
| SQL finalization mean (s) | 7.831 | 23.836 |
| SQL finalization P50 (s) | 8.910 | 24.555 |
| SQL finalization P95 (s) | 10.655 | 35.879 |
| SQL finalization P99 (s) | 10.850 | 38.320 |
| SQL finalization max (s) | 10.921 | 38.759 |
| Sampled Outbox backlog peak | ~5 | ~55 |
| Sampled oldest pending age | ~2–2.5 s | ~11 s |
| Backlog at last observation | 0 | 0 |

SQL finalization = finalized Registration `UpdatedAtUtc - CreatedAtUtc`, not HTTP acceptance latency. Mean grew ~3.04× and P95 ~3.37× while configured offered load grew 2.5×. Grafana's bucket-interpolated P95 and 10-minute rate window are operational estimates, not session-specific quantiles.

## 3. Bottleneck diagnosis and decision

The first leg dominates growth: creation-to-Allocation-Inbox-receipt mean grows ~2.7 s → ~15.1 s, about 77% of the total additional mean finalization time. Outbox publication and Inbox receipt P95 both rise from ~4.9 s to ~27.2 s. Stage 03 also worsens; post-finalization Kafka cannot explain this delay. Full samples in every stage; do not sum stage percentiles or double-count overlapping stages 01 and 02.

Archived M4.3C3B source shows one batch of up to 20 rows per loop followed by a fixed 5 s delay, sequential confirmed publication and per-message persistence. Under continuous backlog, one healthy publisher instance would have an idealized ceiling of 4 attempted rows/s before processing overhead. This matches the direction of D1/D2 observations and motivates a focused M4.5 experiment. The developer subsequently reported the local verification step was in order; exact source-search output was not supplied for independent review. Causal before/after validation remains pending.

## 4. Explicit evidence gaps

- Raw D1/D2 k6 output (actual iterations, dropped iterations, accepted counter, HTTP POST percentiles and errors) was not retained in the supplied evidence; no claim of zero errors or `MatchesK6Accepted` PASS. C2 individual numerical runs are unavailable.
- E2 stage numbers are rounded screenshot transcriptions. Session SQL is a retrospective timestamp proxy, not a distributed trace or causal CPU profile. No exact per-run resource utilization or complete environment fingerprint was recorded.
- Two short local profiles do not establish maximum sustained throughput, production capacity, or SLO compliance. Business consistency is supported for these particular persisted sessions; duplicate/restart correctness is covered separately by regression tests, not proven by these counts alone.
- M4.5 must capture a fresh like-for-like reference with raw k6 summaries and environment metadata before comparing optimizations. If old raw outputs are recovered, record them rather than guessing.

## 5. Local regression results and remaining validation gates

- [x] E2 query executes and all six stage sample counts match both finalized counts.
- [x] Record baseline, localized delay and evidence limits; no application tuning in M4.4.
- [x] Local source verification against the archived `OutboxPublisherService.cs` scheduling/batch behavior reported complete by the developer; exact command output not supplied.
- [x] Local restore/Release build and warning review reported in order by the developer; raw build output and exact warning count not supplied.
- [x] All five local Debug test projects passed independently (developer-confirmed; Analytics required a rerun); integration projects run with `--parallel none` per `TESTING_RESOURCE_CONSTRAINED.md`. See the regression record below.
- [x] Pre-commit Git review and SQL placeholder check reported in order by the developer; raw Git output not supplied. Recheck staged files and `git diff --cached --check` after this final report update; exclude secrets/logs and local run artifacts.
- [ ] Review M4.4 issue scope, explicitly note missing raw k6 evidence and deferred controlled reference. Confirm issue/PR linkage and merge only after CI passes.

### Regression record — 2026-11-30

| Test project / run | Outcome | Evidence |
| --- | --- | --- |
| Registration UnitTests | PASS | Developer report; exact count not supplied |
| Allocation UnitTests | PASS | Developer report; exact count not supplied |
| Allocation IntegrationTests | PASS | Developer report; exact count not supplied |
| Registration IntegrationTests | PASS | Developer report; exact count not supplied |
| Analytics IntegrationTests — initial run | FAIL (77/78 passed, 1 failed) | Terminal screenshot, exit code 2 |
| Analytics — isolated failing method | PASS (1 selected test) | Developer confirmation of filtered rerun |
| Analytics IntegrationTests — full rerun | PASS (all 78 expected tests) | Developer confirmation of full rerun; raw output not retained |

No code or assertion changes were made between these test runs according to the reported workflow. This is a successful local regression rerun, not a clean first-pass suite or a CI result. Restore/Release build and warning review are recorded above as developer-reported; the raw output is unavailable.

### Open reliability follow-up — Kafka replay coordinator

The initial Analytics run failed in `MissingRetainedRecord_ResumeRefusesToDeclareCompleteOrSkipTheGap`. The assertion expected `System.InvalidOperationException`, but a `Confluent.Kafka.KafkaException` with `Broker: Not coordinator` was raised during `KafkaAnalyticsReplayRunner.GetCommittedOffsets()`. The isolated method and the complete Analytics suite subsequently passed. This pattern is consistent with a possible intermittent coordinator/readiness issue; the root cause has not been established. A recurrence was also reported during the earlier M4.3 validation. Do not treat successful reruns as proof that the underlying issue is resolved.

Track this separately from M4.5 throughput optimization and investigate before closing M4: inspect consumer-group readiness and offset-query behavior, reproduce with a bounded test, distinguish test-fixture startup from runtime transient failures, and preserve the missing-record safety assertion and replay completion/offset invariants. Introduce a targeted readiness or bounded retry/backoff change only if supported by evidence; do not mask failures with unconditional sleeps or weakened assertions. CI failures must be reviewed before merging.

## 6. Next milestone steps

M4.5 — Evidence-backed optimization: verify source, capture instrumented pre-change baseline, implement one bounded scheduling improvement with tests (preserve durable publication, publisher confirms, retry/quarantine semantics, cancellation, idempotency), repeat matching workloads on fresh sessions, compare latency/backlog/HTTP and business invariants. Evaluate remaining bottlenecks only after this experiment. M4.6 — end-to-end validation, documentation and CI. Kubernetes remains a separate milestone (M5).
