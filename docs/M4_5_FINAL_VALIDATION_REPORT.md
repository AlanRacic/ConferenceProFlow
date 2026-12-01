# M4.5 — Adaptive Outbox Polling: final validation report

**Experiment:** 30 November–1 December 2026  
**Disposition:** retain the scoped scheduling change; business checks and regression tests pass. The local measurements suggest less sampled Registration Outbox accumulation at 5 registrations/s, but do not establish the targeted end-to-end latency improvement.

## 1. Change and hypothesis

M4.4 identified waiting in the asynchronous path as a potential throughput constraint. The Registration RabbitMQ Outbox publisher previously waited five seconds after each cycle, including a full batch. With a batch limit of 20, that implies a theoretical ceiling of four messages/s if processing time is ignored. The new policy immediately rechecks eligible work after a full batch without a publication failure. Empty/partial batches and publication failures retain the five-second delay. A fresh DI scope and cancellation checks are retained; there is no new parallel publication, schema change, or batch-size increase. Existing confirmation, retry, quarantine and observability paths remain in place. Only this publisher's scheduling is changed.

## 2. Results

One valid 60-second run per rate and implementation. Each offered iteration creates a participant and submits a registration (two HTTP requests); the offered rate is not a measured sustainable throughput limit.

| Metric | BEFORE 2/s | AFTER 2/s | BEFORE 5/s | AFTER 5/s |
| --- | ---: | ---: | ---: | ---: |
| Accepted / confirmed | 121 / 121 | 120 / 120 | 300 / 300 | 301 / 301 |
| Pending / rejected after drain | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| Capacity / reserved | 250 / 121 | 250 / 120 | 500 / 300 | 500 / 301 |
| SQL business invariants | PASS | PASS | PASS | PASS |
| Registration Outbox published / Allocation Inbox processed / Allocation Result published / Analytics Outbox published / Analytics events applied | 121 each | 120 each | 300 each | 301 each |
| k6 thresholds / exit code | PASS / 0 | PASS / 0 | PASS / 0 | PASS / 0 |
| HTTP failures / dropped iterations | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| Registration POST mean (ms) | 60.49 | 27.62 | 21.34 | 23.89 |
| Registration POST P50 (ms) | 41.10 | 24.19 | 19.93 | 22.18 |
| Registration POST P95 (ms) | 133.04 | 36.61 | 30.79 | 33.73 |
| Registration POST P99 (ms) | 226.66 | 58.35 | 44.31 | 43.02 |
| SQL finalization samples | 121 | 120 | 300 | 301 |
| SQL finalization mean (s, approx.) | 9.3 | 7.4 | 17.5 | 16.7 |
| SQL finalization P95 (s, approx.) | 12.7 | 12.7 | 26.5 | 25–26 |
| Sampled peak Registration Outbox backlog (approx. rows) | 11 | 6 | 47 | 6 |
| Sampled oldest Registration Outbox age (approx. s) | 5.2 | 2.9 | 10 | 1.1 |
| Final sampled backlog | 0 | 0 | 0 | 0 |
| First recorded catch-up observation after k6 (s) | Not recorded | 60 | 40.6 | 55.6 |

SQL timing values are rounded visual transcriptions, not exact exports. The earlier baseline summary's 2/s mean (~9.8 s) was a transcription error: reinspection of the original SQL screenshot and E2 result supports ~9.3 s. The finalization P95 values are intentionally rounded because of screenshot resolution. The 5/s BEFORE P95 is approximately 26.5 s, not the earlier rough 26.6 s. The catch-up times describe when completion was observed, not when it actually occurred.

## 3. Interpretation and original exploratory criteria

- **Primary operational signal:** sampled peak Registration Outbox backlog at 5/s decreased from approximately 47 to 6 rows (~87% lower); sampled oldest age also decreased. These are sparse dashboard observations, not true maxima or proof of a causal effect.
- **Business finalization:** P95 at 2/s stayed approximately unchanged and at 5/s showed only a small apparent decrease. The original 30% D2 finalization P95 reduction target was **not met**. The D1 finalization guardrail (no increase greater than max of 20% or 1 s) was met in the observed runs.
- **Stage-level target:** the original 30% D2 creation-to-RabbitMQ-publication P95 reduction was **not evaluated** in the final matched runs. The backlog and age graphs are not substitutes for this stage percentile. Additional E2 diagnostics are deferred under the reduced experiment scope.
- **HTTP guardrail:** observed Registration POST P95 stayed within the permitted increase of max(20%, 10 ms) at both rates. At 2/s it decreased substantially, but the asynchronous scheduling change is not established as its cause. At 5/s it increased slightly (30.79 to 33.73 ms).
- **Correctness:** all retained workloads drained; SQL matched accepted counts, capacity and reservation invariants, published/processed counts and Analytics projection. Local Release build, six new polling-policy unit cases, Registration and Allocation unit suites, and Registration, Allocation and Analytics integration suites passed per developer confirmation. No separate deterministic multi-batch integration test was added. Retry/quarantine rates during the final runs were not independently quantified.

## 4. Decision and limitations

Retain the narrowly scoped change based on the observed queueing signal, unchanged business outcomes and passing regression suites. Do not claim that end-to-end latency improved by 87%, that the original improvement target was achieved, or that 5/s is a sustainable production throughput. Remaining delay may reside in other asynchronous stages; their relative contributions were not measured in the final comparison.

The intentionally shortened experiment uses a single run per configuration/rate, on a local development machine, across a PC restart and different warm state, with a growing database. Resource utilization and effective runtime settings were not independently controlled. Grafana captures use rolling windows and sampled gauges, not run-isolated exact peaks; SQL is the authority for per-session finalization. More repetitions and stage measurements would be necessary for a production performance or SLO claim. No further load runs are required for this portfolio milestone.

Two excluded BEFORE 5/s attempts: wrong session GUID (HTTP registration failures), and missing Allocation inventory (301 accepted and later recovered after seeding, without resubmission). The latter is a useful recovery observation, not a latency baseline.

## 5. Reproduction and evidence

Use existing D1/D2 HTTP setup, seed, `M4_5_PREFLIGHT_CHECKS.sql`, k6 workloads, and `M4_4_D1_LOAD_CHECKS.sql` / `M4_4_D2_LOAD_CHECKS.sql`. Create a fresh session per run, verify the correct inventory/capacity and preflight PASS before k6, retain raw output/metadata, and check SQL and Grafana after drain. See `M4_5_BASELINE_RUNBOOK.md` and `M4_5_BASELINE_AND_ADAPTIVE_POLLING.md` for setup and design; this final report supersedes their repetition and E2 requirements for this completed experiment.

Local evidence labels: `BEFORE-2RPS-01`, `BEFORE-5RPS-01-RETRY02`, `AFTER-2RPS-01`, `AFTER-5RPS-01`. The raw k6 and metadata files are saved in the developer's separate evidence directory. SQL/Grafana screenshots were supplied for review; do not commit local evidence, session IDs or raw environment data by default.

All four retained runs recorded HEAD `5f07e833d1fea611f352d2eb5d5ec018ab3168c0`; the AFTER runs recorded the modified publisher blob `78961d57aad550b0ed2709e277dfbec6a50a6ee1`. HEAD alone does not identify the uncommitted optimized runtime. BEFORE metadata did not record publisher or workload hashes; the exact effective runtime configuration was not independently verified.

**Status:** M4.5E/F local validation complete; M4.5G awaits PR/CI. M4.6 final observability validation and M5 Kubernetes remain separate.
