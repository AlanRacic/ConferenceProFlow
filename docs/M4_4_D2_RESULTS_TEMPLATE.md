# M4.4D2 — Controlled 5/s Load: Verified SQL & Grafana Results

**Updated:** 2026-11-30 after E1 read-only session comparison. Source for exact SQL values: user's Visual Studio SQL Server Object Explorer screenshot of `M4_4_E1_COMPARE_SESSIONS.sql` (2026-11-30). Histogram / backlog descriptions are transcribed from the earlier Grafana screenshots. **The original k6 stdout is still not available**; do not infer `dropped_iterations` or HTTP latency from database or counter totals.

## Workload setup

- Offered load: **5 registration iterations/s × 60 s**, k6 `constant-arrival-rate`; roughly 300 planned starts.
- Each iteration: Participant POST + Registration POST. No finalization polling during arrival-rate iteration.
- Session capacity: **500**; session-specific SQL now confirms that value.
- Local infrastructure: SQL Server, RabbitMQ, Kafka, three .NET services; OTLP metrics enabled in all three for the instrumented run.
- Date: 2026-11-30 (Grafana snapshots around 13:35–13:40, Europe/Zagreb).

## Authoritative SQL business results (E1 comparison)

| Measure | D1 — 2/s | D2 — 5/s |
| --- | ---: | ---: |
| SQL Registration total | **121** | **301** |
| SQL Pending / Confirmed / Rejected | **0 / 121 / 0** | **0 / 301 / 0** |
| Session capacity | **250** | **500** |
| Allocation ReservedCount | **121** | **301** |
| AllocationInvariant | **PASS** | **PASS** |
| Analytics Confirmed / Rejected | **121 / 0** | **301 / 0** |
| Analytics Processed Events | **121** | **301** |

SQL confirms that this **particular** D2 session reached eventual business consistency without overselling. Registration totals happen to match the Grafana counters displayed at the end of the run, but **SQL and Grafana counters are different kinds of evidence**.

## SQL finalization latency — session-specific, milliseconds

Identical SQL definition in both profiles: `Registrations.UpdatedAtUtc - Registrations.CreatedAtUtc`, for final statuses. These timings **do not equal HTTP POST latency**.

| Metric | D1 — 2/s (121 samples) | D2 — 5/s (301 samples) | D2 / D1 |
| --- | ---: | ---: | ---: |
| Mean | **7,831.49 ms** | **23,835.81 ms** | **3.04×** |
| P50 | **8,910.00 ms** | **24,555.00 ms** | **2.76×** |
| P95 | **10,655.00 ms** | **35,879.00 ms** | **3.37×** |
| P99 | **10,849.80 ms** | **38,320.00 ms** | **3.53×** |
| Max | **10,921.00 ms** | **38,759.00 ms** | **3.55×** |

**Transcription:** decimal values above were read from the user's SQL screenshot. Values should be double-checked against the original SQL results grid before inclusion in an external portfolio claim. The dominant conclusion (P95 approximately 10.7 s vs 35.9 s) is robust to small transcription errors.

## Grafana observations (samples / estimates, not SQL truth)

| Operational signal | D1 | D2 | Interpretation |
| --- | ---: | ---: | --- |
| Pending SQL Outbox backlog, highest *displayed sampled value* | ~5 | ~55 | Increased temporary queueing under higher offered load |
| Oldest pending Outbox row age, highest *displayed sampled value* | ~2–2.5 s | ~11 s | Older pending messages in sampled snapshots |
| Backlog after catch-up | 0 | 0 | Visible monitored pipelines drained later |
| Prometheus histogram P95 estimate, 10-minute rate window | ~19.95 s | ~48.8 s | Coarse bucket interpolation; **not** per-session SQL P95 |
| Grafana raw Registration / messaging / Analytics counters | 121 | 301 | **Process-level counters**, not session identifiers |

All key metric groups became visible after fixing the pending Gauge unit naming and Grafana rate query windows.

## Missing generator evidence (do not guess)

- k6 `iterations`, `dropped_iterations`, `http_req_failed` and `checks` from the D2 run.
- k6 accepted-registration metric for D2. **SQL total 301 does not prove that k6 reported 301 accepted, or that no scheduled iterations were dropped.**
- Registration POST mean/P50/P95/P99 from k6; these cannot be read from `http_server_request_duration` aggregate panels without a clearly matching route/time window.
- Per-run CPU, memory, SQL wait stats, and broker queue-depth history.
- The read-only E1 comparison does not expose a `MatchesK6Accepted` flag; use the original k6 accepted count for that specific check.

## Findings and next action

- At 2.5× higher offered arrival rate (2/s to 5/s), **SQL P95 business finalization rose by ~3.37×**, and sampled Outbox backlog grew markedly.
- This is evidence of **load-sensitive queueing / longer asynchronous completion**, but does not yet isolate the component or prove a steady-state throughput limit.
- Next: **M4.4E2 — stage-specific read-only timestamp analysis** using the already persisted events. No rerun or application changes until stage contribution is understood.

**Data provenance:** SQL comparison and Grafana screenshots, shared in this conversation. No GUIDs, user identifiers or connection details stored.
