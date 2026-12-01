# M4.6 — Observability and performance: milestone review

**Review date:** 1 December 2026  
**Scope:** M4 closure documentation; no new runtime behavior or performance run.  
**Delivery gate:** review and merge this documentation PR before closing M4.

## What the milestone demonstrates

| Phase | Outcome and evidence |
| --- | --- |
| M4.1 | [Design and measurement definitions](OBSERVABILITY_PERFORMANCE_DESIGN.md): distinguish HTTP acknowledgement, business completion and downstream analytics. |
| M4.2 | [Distributed tracing](OBSERVABILITY_M4_2_VALIDATION_REPORT.md): local Jaeger export from the three .NET services and a demonstrated asynchronous business workflow. Trace context is persisted and propagated across messaging boundaries. Individual cross-trace links were not independently captured in the validation report. |
| M4.3 | [Metrics and dashboards](M4_3_VALIDATION_REPORT.md): OpenTelemetry application metrics, local Prometheus/Grafana, publication/processing outcomes, sampled backlog and age, and low-volume counters. |
| M4.4 | [Performance diagnosis](M4_4_VALIDATION_REPORT.md): bounded k6 workloads, persisted SQL timings, stage correlation and a scheduling hypothesis. The first asynchronous leg explained most of the additional mean latency in that experiment. |
| M4.5 | [Targeted optimization and validation](M4_5_FINAL_VALIDATION_REPORT.md): adaptive Registration Outbox batch polling, policy tests, regression suites and paired local measurements. [PR #52](https://github.com/AlanRacic/ConferenceProFlow/pull/52) merged on 1 December 2026. |

## Reviewer path (local, zero paid services)

Start with the root README and [local development guide](LOCAL_DEVELOPMENT.md). Use existing .env and User Secrets setup, apply the existing migrations on a new database, and keep the development endpoints loopback-bound. Do not commit credentials or local evidence.

- To reproduce distributed traces: [Jaeger setup](OBSERVABILITY_LOCAL_JAEGER.md) and [business demonstration](OBSERVABILITY_E2E_RUNBOOK.md). Inspect spans in each of the three services; asynchronous links may connect distinct traces.
- To reproduce metrics: [Prometheus/Grafana setup](M4_3_PROMETHEUS_GRAFANA_LOCAL.md) and [application metrics E2E](M4_3_APPLICATION_METRICS_E2E_VALIDATION.md). Check business counters, pending rows and oldest age; Prometheus self-scrape alone does not prove application ingestion.
- To reproduce load measurements if needed: [baseline runbook](M4_5_BASELINE_RUNBOOK.md) and [final report](M4_5_FINAL_VALIDATION_REPORT.md). Use a new synthetic session, provision Allocation inventory, verify preflight PASS, then validate SQL after processing drains. Existing runbooks' extra repetition requirements are superseded by the reduced M4.5 scope.

The capacity-two demo checks two confirmed and one rejected registration. SQL is the authority for business state; telemetry is best-effort and sampled. Existing reports retain their original historical status fields; this document summarizes later reported outcomes and does not retroactively fabricate logs or trace IDs.

## Optimization outcome

| Metric | Before 5 registrations/s | After 5 registrations/s |
| --- | ---: | ---: |
| Sampled peak Registration Outbox rows | ~47 | ~6 |
| Sampled oldest pending age | ~10 s | ~1.1 s |
| SQL business finalization P95 | ~26.5 s | ~25–26 s |
| Accepted / confirmed | 300 / 300 | 301 / 301 |
| HTTP errors / dropped iterations | 0 / 0 | 0 / 0 |

The measured backlog signal decreased by approximately 87%; this is not an 87% reduction in end-to-end latency. The original 30% finalization P95 target was not reached, and the final paired runs did not measure the stage-specific publication percentile. All four retained runs passed their SQL business checks. Keep the narrowly scoped scheduling optimization; do not extend the experiment solely to obtain a better number.

One run per implementation/rate, a machine restart, differing warm state and accumulated database data limit comparability. Dashboard gauge maxima are sampled observations, not exact peaks. No production capacity, high availability or latency SLO is asserted. See the M4.5 report for methodology and evidence boundaries.

## Validation and outstanding work

- M4.5 local Release build and all five unit/integration suites passed, as reported by the developer. Six new scheduling policy cases passed. No separate deterministic multi-batch integration test was added.
- PR #52: the first CI run reported 411 of 412 tests passing; Registration integration tests had one failure. The developer reported a successful rerun and merged the PR. The exact failing assertion was not captured in the supplied evidence; a Kafka readiness warning and an injected SQL persistence failure are not sufficient to establish its root cause. The public PR summary may still retain the initial check status; review the actual Actions attempts if investigating.
- Earlier Analytics replay tests intermittently failed with Kafka `Broker: Not coordinator` and passed on rerun. See the M4.4 report for the exact test and failure context. Do not consider either intermittent issue fixed merely because reruns passed.
- During a separate excluded M4.5 run, 301 messages remained in the durable Allocation Inbox because inventory was missing; processing resumed after local inventory provisioning and all 301 registrations and Analytics events ultimately completed. This is a recovery observation, not a latency baseline or general proof of fault tolerance.

Carry the unresolved intermittent CI/test reliability items into M6 Delivery & Final Review (readiness, isolation, bounded timeouts, coordinator behavior, deterministic multi-batch coverage and CI stability). Preserve safety assertions; avoid blind retries or skipped tests. Investigate sooner if failures become reproducible or block delivery. No new full regression or load run is required locally for this documentation-only change; the normal PR CI remains the delivery gate.

## M5 handoff — local Kubernetes

Preserve service ownership, database migrations, durable messaging, local-only infrastructure and independent telemetry configuration. Introduce container images/manifests, configuration and secret injection, health probes, resource sizing, controlled rollouts and end-to-end smoke verification incrementally. Use one active replica for workers/publishers until distributed coordination and multi-replica behavior are established; Kubernetes deployment alone does not make the processing horizontally safe. Do not introduce paid cloud services or claim production readiness.
