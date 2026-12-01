# ConferenceProFlow — M4.5 Evidence-Based Outbox Optimization

**Status:** Proposed design; implementation and performance validation pending.  
**Branch:** `feature/adaptive-outbox-polling`  
**Predecessor:** M4.4 (issue #49; merge reported by developer).  
**Scope:** Registration RabbitMQ Outbox publisher, one local publisher instance; no paid services.

## 1. Motivation and evidence

The M4.4 SQL and operational observations support investigating the Registration Outbox first:

| Indicator | D1 — 2 offered iterations/s | D2 — 5 offered iterations/s |
| --- | ---: | ---: |
| Finalized / confirmed registrations | 121 | 301 |
| SQL finalization mean | 7.831 s | 23.836 s |
| SQL finalization P95 | 10.655 s | 35.879 s |
| SQL creation-to-Outbox-publication P95 | ~4.9 s | ~27.2 s |
| Sampled peak Registration Outbox backlog | ~5 | ~55 |
| Pending after catch-up | 0 | 0 |

The creation-to-Allocation-Inbox-receipt mean accounts for about 77% of the increase in end-to-end mean. The two initial timing stages overlap; their percentiles must not be added. M4.4 lacked retained raw k6 output, so its measurements are historical context, not the formal before/after reference.

The archived M4.3C3B `OutboxPublisherService.cs` selects up to 20 due, unpublished, non-quarantined rows, processes them serially, and then waits five seconds even if more work is due. It uses a fresh DI scope per call, bounded RabbitMQ attempts, publisher confirmations, persistent messages, and per-message SQL state persistence. The developer reported local source verification in M4.4; recheck the merged source before implementing.

Under healthy continuous backlog, with a single instance, this schedule has an idealized ceiling of 20 / 5 = 4 attempted rows per second, before the time spent querying, publishing and persisting. It is not a measured broker or overall service capacity. The current evidence localizes a delay, but a controlled experiment is needed to verify the scheduling contribution.

## 2. Hypothesis and design decision

When an entire batch has been handled without a transient publication failure, immediately check for the next eligible batch rather than unconditionally sleeping five seconds. Keep the existing five-second delay for an empty or partial batch, and for failures. Keep the batch size at 20. This isolates the scheduling change and retains the current low-traffic polling behavior.

| Outcome of one cycle | Next action |
| --- | --- |
| Full batch, all rows successfully published or durably quarantined | Immediately query the next batch with a fresh scope |
| Partial or empty batch | Cancellation-aware delay of five seconds |
| Any retryable publication failure in a batch | Preserve per-message retry schedule; delay five seconds before another batch |
| Unhandled cycle exception (e.g. database failure) | Preserve logging and connection reset; delay before retry |
| Host cancellation | Exit promptly and clean up connections; do not record shutdown as a publication failure |

A full batch is a signal that more work may be available, not proof. One extra empty query at the end of a full batch is expected. Under sustained work, each cycle must perform real awaited I/O and check cancellation. Never bypass NextAttemptAtUtc, quarantine, or the batch limit. Do not retry uncertain publications in a tight loop. A failed or cancelled SQL persistence must not be treated as a successful completed cycle.

Suggested implementation (to be reviewed against the current source in M4.5C): return an internal batch outcome (fetched count and whether a transient publishing failure occurred) from `PublishPendingMessagesAsync`; derive the next scheduling decision in a small testable policy. The outcome is produced only after the method returns normally. Leave exception and cancellation handling explicit in `ExecuteAsync`. No new user configuration, parallel publishers, timer changes, or dependencies in this first experiment.

## 3. Reliability and architecture boundaries

Preserve existing behavior:

- Transactional creation of Registration and its integration event; service database ownership remains unchanged.
- Due-row filtering, ordering, batch size, sequential sends, stable message IDs and persistent RabbitMQ messages.
- Awaited broker confirmation with timeout, then durable `PublishedAtUtc`; never mark a failed or uncertain send as published.
- Existing per-message retry, `NextAttemptAtUtc`, quarantine and connection reset. An uncertain send can be delivered twice; at-least-once semantics and idempotent downstream processing remain necessary.
- Existing trace context, metric names, units and dispositions; no ID-bearing labels.
- Fresh DbContext scope per batch; no concurrent use of a channel or DbContext.
- Cancellation and graceful shutdown. No schema migration, distributed transaction, multi-instance coordination, Allocation/Kafka tuning, or new production SLA in this work item.

More frequent queries under backlog are an intentional trade-off. Observe query/publish cost, CPU/memory, error/retry signals and backlog drain. Multi-instance publisher scaling and fairness across tenants are separate design questions, not established by this experiment.

## 4. Controlled experiment (M4.5B before M4.5C)

Reuse `scripts/performance/registration-load-5rps.js` and the M4.4 D2 setup/seed/check scripts, plus the corresponding D1 workload and runbooks. Use the same pinned `grafana/k6:2.4.0` and the original scripts unchanged. Capture a fresh baseline on the merged, unchanged implementation; record its commit SHA and working-tree state. The design-only changes on the new branch must not affect runtime. Record the optimized SHA later.

- Profiles: 2 and 5 offered registration iterations/s, 60 s each, each iteration creates one participant then one registration; these are not HTTP RPS or finalized throughput. Keep original duration, VUs, timeouts, thresholds and respective capacities (250/500).
- Plan three independent runs per profile per version, six before and six after. If interrupted or a run is invalid, retain its evidence and reason; use a fresh session for replacement. Do not silently discard unfavorable valid runs.
- Same host, SDK, build/run configuration, Docker image versions, service flags, telemetry and scrape configuration; record actual values. Same startup/warm-up and run sequence. No parallel integration tests or unrelated heavy work. Record background load and dataset growth as confounders; no database reset. Start each measured run with a fresh session, no unrelated due backlog, and previous processing drained.
- Preserve raw k6 terminal output and exit status, machine/environment notes, session SQL results and Grafana capture/time ranges outside Git. Keep run artifacts free of credentials and personal information. Save run label, UTC timestamps, session GUID, actual accepted counter, completed/dropped iterations, HTTP failures, HTTP registration mean/P50/P95/P99, SQL finalization sample count/mean/P50/P95/P99/max, Outbox publication P95, sampled backlog/age and observed catch-up time. Save component errors/retry/quarantine observations. M4.5B will provide the concrete capture procedure and ledger.
- Use the actual accepted k6 count in SQL checks. Registration total = confirmed = Allocation reserved = Analytics confirmed/processed for capacity-sufficient runs; Pending and Rejected = 0 after catch-up. Check capacity and no unexpected retry/quarantine or duplicate business effects; distinguish missing data from zero. Treat a failed threshold or incomplete catch-up as an unsuccessful run, retain it and investigate.
- Use the existing E2 timing query for matched before/after sessions; its D1/D2 labels are historical names and must be relabeled in the ledger if reused for before/after comparisons. Only compare matching offered rates. SQL timestamp proxies and sampled metrics have different boundaries; do not add percentiles. Use a fixed catch-up observation budget of 180 seconds after k6 finishes for both versions, recording elapsed observation time and polling cadence (planned 5 s; manual observations are approximate). If still pending, retain the result and continue non-destructive checks separately.

## 5. Proposed experiment acceptance criteria (not production SLOs)

Freeze the criteria before baseline collection. These thresholds are engineering decision criteria, not claims about measured behavior or external commitments.

| Gate | Proposed criterion |
| --- | --- |
| Correctness and reliability | All compared runs satisfy SQL invariants and k6 thresholds; no new unexpected publish errors/quarantines, no loss, no duplicate business effects; relevant automated tests pass |
| D2 business latency | Median of three per-run SQL P95 values improves by at least 30% relative to fresh before median |
| D2 Outbox latency | Median of three per-run creation-to-publication P95 values improves by at least 30% |
| D2 backlog | Sampled peak and catch-up time evaluated across all runs; expect a reduction in peak, no material worsening in drain behavior; report sampling limitations |
| D1 guardrail | Median SQL finalization P95 does not increase by more than max(20% of before, 1 s) |
| HTTP guardrail | Per-profile median registration POST P95 does not increase by more than max(20% of before, 10 ms); no dropped iterations or unexpected HTTP errors |
| Resource and operational review | Report observed query/load effects and existing error signals; investigate meaningful deterioration before recommending merge |

Report each run and range, and median of per-run percentiles (not a pooled percentile). Percentage improvement = (before - after) / before × 100 for nonzero before. Do not use the historical 35.879 s as the formal denominator. If the results are noisy, fail a guardrail, or cannot be reproduced, report inconclusive or unsuccessful; do not change targets after seeing the optimized results. Review whether to retain or revise the change in M4.5F. No claims of maximum sustainable throughput from 60 s runs.

## 6. Test plan (M4.5D)

- Scheduling policy: full healthy batch, full batch with retryable failure, partial batch, empty batch; explicit cycle exception and cancellation behavior where testable without wall-clock sleeps.
- Real SQL/RabbitMQ integration: more than one batch of due rows drains without an unconditional inter-batch idle delay; use a deterministic scheduling seam or event synchronization, generous bounded deadlines and avoid fragile millisecond thresholds. Verify published state and downstream invariants.
- Existing failure/recovery cases: future retries not sent early, invalid payload quarantined, failure/timeout not marked published, cancellation, at-least-once/idempotent processing, trace and metric regression. Prefer reuse of existing integration fixtures.
- Release build and all five existing test projects; run integration projects independently with `--parallel none` locally as documented in `TESTING_RESOURCE_CONSTRAINED.md`. CI uses its regular checks.
- Kafka replay `Broker: Not coordinator` remains a separate reliability follow-up from M4.4. Investigate before closing M4; do not weaken the missing-retained-record test or hide failures with reruns.

## 7. Delivery sequence

| Step | Deliverable |
| --- | --- |
| M4.5A | Design, acceptance criteria, issue and dedicated feature branch |
| M4.5B | Raw pre-change baselines and environment/run ledger |
| M4.5C | Focused Registration Outbox scheduling implementation |
| M4.5D | Targeted and full regression tests |
| M4.5E | Matched post-change measurements and comparison |
| M4.5F | Evaluate remaining bottlenecks; decide retain/revise, without speculative tuning |
| M4.5G | Final report, PR, CI and merge |

M4.6 remains final end-to-end observability/performance validation and documentation; M5 remains Kubernetes. Do not close M4 at the M4.5 merge.

## References

- `M4_4_VALIDATION_REPORT.md`
- `M4_4_E1_BOTTLENECK_ANALYSIS.md`
- `M4_4_E2_STAGE_DIAGNOSTICS.md` and `M4_4_E2_STAGE_TIMING.sql`
- `M4_4_D2_LOAD_VALIDATION.md`, `M4_4_D2_LOAD_CHECKS.sql`
- `OBSERVABILITY_PERFORMANCE_DESIGN.md`, section 8
