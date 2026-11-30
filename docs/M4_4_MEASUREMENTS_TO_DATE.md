# M4.4 — Measurement Evidence Ledger (updated 2026-11-30, E1 comparison and E2 stage diagnostics verified)

## Evidence rules

Keep **session-specific SQL**, **k6 results**, **process-level Prometheus metrics**, and **user completion reports** distinct. Local tests are not production benchmarks. Absence of an original k6 terminal summary is an explicit evidence gap, not evidence of zero failures or dropped iterations.

| Phase | Profile | Evidence | Established | Missing |
| --- | --- | --- | --- | --- |
| M4.4A | k6 `/health` smoke | User confirmed three successful requests | Docker k6 → Registration API at HTTP 5048 | No benchmark intended |
| M4.4B1 | 1 VU × 5 registr., capacity 3 | User confirmed checks passed | 3 Confirmed, 2 Rejected, reserved 3 (user report) | Exact timings not supplied |
| M4.4B2 | 2 VUs × 5, capacity 6 | User confirmed checks passed | 6 Confirmed, 4 Rejected, reserved 6 (user report) | Exact timings not supplied |
| M4.4C1 | 1 attempted iteration/s × 60 s | User confirmed successful run | Initial open-model baseline performed | Detailed SQL / k6 values not supplied |
| M4.4C2 | Three 1/s baseline runs | User confirmed repeatability steps passed | Repeatability procedure completed | Three sets of numbers not supplied |
| **M4.4D1** | 2 attempted iterations/s × 60 s | **Session SQL + Grafana** | **121 Confirmed / Pending 0 / reserved 121 / Analytics processed 121; SQL Mean 7,831.49 ms; P95 10,655 ms** | k6 original stdout; accepted-count equality check against k6 |
| **M4.4D2** | 5 attempted iterations/s × 60 s | **Session SQL + Grafana** | **301 Confirmed / Pending 0 / reserved 301 / Analytics processed 301; SQL Mean 23,835.81 ms; P95 ~35,879 ms** | k6 original stdout; accepted-count equality check against k6 |

## D1 vs D2: same SQL finalization definition

`DATEDIFF_BIG(millisecond, Registration.CreatedAtUtc, Registration.UpdatedAtUtc)` for finalized registration rows. `PERCENTILE_CONT` on the per-session sample set; **not** k6 HTTP response time and **not** `histogram_quantile`.

| Metric | D1 — offered 2/s | D2 — offered 5/s | D2/D1 |
| --- | ---: | ---: | ---: |
| Finalized samples | 121 | 301 | — |
| SQL Mean | 7,831.49 ms | 23,835.81 ms | 3.04× |
| SQL P50 | 8,910.00 ms | 24,555.00 ms | 2.76× |
| **SQL P95** | **10,655.00 ms** | **35,879.00 ms** | **3.37×** |
| SQL P99 | 10,849.80 ms | 38,320.00 ms | 3.53× |
| SQL Max | 10,921.00 ms | 38,759.00 ms | 3.55× |
| SQL Pending | 0 | 0 | — |
| AllocationInvariant | PASS | PASS | — |
| Analytics events processed | 121 | 301 | — |

**Precision note:** D2 decimals transcribed from a screenshot and should be checked against the SQL grid for an external-facing report. The broad performance trend is clear.

## Cross-source observability evidence

| Grafana observation | D1 | D2 |
| --- | ---: | ---: |
| Approximate sampled highest pending Outbox rows | ~5 | ~55 |
| Approximate sampled oldest pending row age | ~2–2.5 s | ~11 s |
| Pending Outbox at last visible snapshot | 0 | 0 |
| Prometheus/Grafana histogram P95 estimate | ~19.95 s | ~48.8 s |

These are **sampled operational values / histogram estimates**, not exact maxima, not session-specific quantiles, and not replacements for SQL. The 10-minute `rate()` setting smooths activity after the 60-second run.

## Observability fixes completed during M4.4

- OTLP metrics exporter enabled in each application process before the measured run.
- Corrected `conferenceproflow.outbox.backlog.pending` OTLP Gauge unit so Prometheus exports `conferenceproflow_outbox_backlog_pending` rather than the unexpected `_ratio` metric; verified three pipeline time series.
- Updated seven Grafana `rate()` query windows to 10 minutes for the actual metrics export frequency; preserved knowledge that 10-minute rates are smoothing windows, not instantaneous throughput.
- Validated Registration, Allocation and Analytics metrics, pending backlog / oldest age, and Registration histogram P95 in Prometheus/Grafana.

## Evidence-supported conclusions

1. Both D1 and D2 **eventually reached consistent business state** for their own SessionIds; neither shows overselling or unresolved Pending registrations in the SQL comparison.
2. Higher offered load (2/s → 5/s; **2.5×**) corresponded to a **~3.37×** increase in SQL P95 finalization time, and larger sampled pending Outbox backlog.
3. E2 localizes most additional mean waiting before Allocation Inbox receipt; Registration Outbox publication is the primary investigation target. Polling/batch scheduling is a strongly supported candidate mechanism, not a fully isolated root cause.
4. A single 60-second local run per profile cannot establish steady-state sustainable throughput, maximum RPS, SLA/SLO compliance or a production performance guarantee.

## Evidence still missing

- Original k6 summaries: actual offered/started iterations, dropped iterations, accepted count, HTTP POST percentiles and failures for D1/D2.
- Individual C2 run-by-run 1/s numerical results for quantitative repeatability.
- Exact machine-readable E2 stage grids (screenshots supplied; full sample coverage and rounded stage durations recorded).

**Next:** M4.4F validation and Git review. M4.5 will capture a fresh raw k6 reference and evaluate evidence-backed optimization against it.

## M4.4E2 — localized delay

The corrected read-only script succeeded; every one of six stages has 121 D1 / 301 D2 samples. The creation-to-Allocation-Inbox-receipt mean increased from about 2.7 s to 15.1 s, representing approximately 12.4 s of the total mean increase of 16.0 s. Its P95 and the Registration RabbitMQ Outbox publication P95 both rose from roughly 4.9 s to 27.2 s. Stage 03 also worsened (mean ~1.3 to ~3.9 s). See `M4_4_E2_STAGE_DIAGNOSTICS.md` for rounded stage results and limitations. The historical M4.3C3B publisher source supports a scheduling constraint hypothesis; the live working tree still needs verification. No application optimization or new load run was made in E2.
