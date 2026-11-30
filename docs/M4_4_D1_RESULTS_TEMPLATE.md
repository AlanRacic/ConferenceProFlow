# M4.4D1 — Local Controlled Load Result Record (2 attempted registrations/s)

**Status (updated 2026-11-30):** SQL business results and Grafana observations recorded from local screenshots. Individual k6 timing output and the last `MatchesK6Accepted = PASS` result were not supplied in the shared evidence; these cells remain explicitly unverified. Do not equate Grafana cumulative counters with a session-specific SQL or k6 count.

## Profile

- Executor: `constant-arrival-rate`, offered 2 registration iterations/s, 60s, each iteration creating one participant and one registration via separate HTTP POSTs.
- Session capacity: 250; local development environment, Docker SQL Server / RabbitMQ / Kafka, .NET Registration / Allocation / Analytics.
- Monitoring caveat: the initial D1 run did not have complete OTLP metrics. A **subsequent D1 run** was executed with exporters enabled; the observations below refer to that instrumented run.
- Date: 2026-11-30, approximately 12:50 local time (Europe/Zagreb), according to dashboard screenshots.

| Field | C2 1/s baseline (3 runs) | D1 2/s instrumented run |
| --- | --- | --- |
| Offered load, duration | 1 iteration/s × 60s | 2 iterations/s × 60s |
| Session capacity | 100 | **250** |
| k6 `iterations` | Not supplied | Not supplied (do not infer from raw counter) |
| k6 `dropped_iterations` | Not supplied | Not supplied |
| k6 accepted counter | Not supplied | Not supplied directly; **SQL total = 121** |
| HTTP failure rate, Registration POST avg/p50/p95/p99 | Not supplied | Not supplied |
| SQL total / pending / confirmed / rejected | Individual C2 values not supplied | **121 / 0 / 121 / 0** |
| Allocation capacity / reserved count | Individual C2 values not supplied | **250 / 121** |
| SQL finalization samples | Not supplied | **121** |
| SQL finalization mean | Not supplied | **7,831.49 ms** |
| SQL finalization P50 | Not supplied | **8,910.00 ms** |
| SQL finalization P95 | Not supplied | **10,655.00 ms** |
| SQL finalization P99 | Not supplied | **10,849.80 ms** |
| SQL finalization max | Not supplied | **10,921.00 ms** |
| SQL Analytics confirmed / processed events | Not supplied | **121 / 121** |
| Registration → RabbitMQ outbox published | Not supplied | **121** (SQL) |
| Allocation result outbox published | Not supplied | **121** (SQL) |
| Analytics → Kafka outbox published | Not supplied | **121** (SQL) |
| Allocation inbox processed | Not supplied | **121** (SQL) |
| Grafana pending SQL Outbox rows | Historical screenshots not provided for C2 | Brief sampled peak **about 5**, subsequently **0** |
| Grafana oldest pending Outbox age | Not supplied | Brief sampled peak **about 2–2.5 seconds**, subsequently **0** |
| Prometheus estimated finalization P95 | Not supplied | **≈19.95 s** using bucket histogram + 10m `rate()` window |
| Business-consistency invariants | User reported completed; numbers not available | **Confirmed = Reserved = Analytics = 121**, Pending=0 |
| `MatchesK6Accepted` SQL PASS | Not supplied | **Verification not shown**: expected count updated to 121; rerun SQL read-only check |
| Exporters enabled for observed Grafana run | Not established for C2 | **Yes**, Registration, Allocation and Analytics metrics were visible |

## Interpretation and limitations

1. **Business outcome:** SQL screenshots show 121 confirmations, no Pending/Rejected records and matching Allocation and Analytics counts. This supports eventual consistency and the capacity invariant for this session.
2. **Finalization:** session-specific SQL `CreatedAtUtc` → `UpdatedAtUtc` P95 = **10.655 s**. It is not the time taken for the Registration HTTP POST.
3. **Grafana P95:** `histogram_quantile()` estimated ≈19.95 s. This is a bucket-interpolated, time-windowed estimate, **not** the session-specific SQL percentile; they must not be presented as interchangeable measurements.
4. **Backlog:** the plotted gauge reached roughly 5 and drained. These are **sampled values** (cached SQL snapshots), not a precise peak.
5. **10m rate windows:** Grafana rates smooth activity after the actual load stops; they do not measure instantaneous processing throughput.
6. **Missing for strict comparison:** original k6 stdout/summary (acceptance count, dropped iterations, failures, POST P95/P99), C2 run-by-run numerical baseline, exact run configuration and timestamp.

## Gate before using D1 as a strict load comparison

- [x] Session business data reconciles across Registration, Allocation and Analytics (SQL screenshots).
- [x] The corresponding application metrics can be exported and viewed in Prometheus/Grafana.
- [ ] Confirm latest `MatchesK6Accepted = PASS` after setting actual k6 accepted count.
- [ ] Capture original k6 Registration POST P95 and dropped iterations, if available.
- [ ] Bring the C2 1/s measurement numbers into the comparison (do not fabricate).

**Evidence:** locally shared SQL Server Object Explorer screenshots (M4.4D1), Grafana dashboard screenshots on 2026-11-30, Prometheus bucket P95 query. No local GUID or personal machine secrets recorded.


## M4.4E1 update — session-specific SQL comparison (2026-11-30)

The subsequent **read-only E1 comparison** showed that the D1 data still reconcile: **121 Registration rows, 0 Pending, 121 Confirmed, 0 Rejected; Capacity 250, ReservedCount 121, AllocationInvariant PASS; Analytics Confirmed 121, Rejected 0, Processed Events 121.** The SQL P95 remains **10,655.00 ms**. D1 is the reference profile for comparing the SQL-derived business finalization metric at higher offered load.

D2 (5/s) is now independently confirmed from SQL to contain **301** registrations and **301** processed Analytics events, rather than only a Grafana process-level counter. D2 SQL P95 is **35,879.00 ms**, approximately **3.37×** the D1 value. Full comparison and caveats are in `M4_4_MEASUREMENTS_TO_DATE.md` and `M4_4_D2_RESULTS_TEMPLATE.md`.

**Still unavailable:** raw original D1 k6 stdout, including Registration POST p95, dropped iterations, and confirmation that k6's accepted counter was 121. SQL business correctness is validated; the test generator's exact outcome is not inferable from a SQL total alone.
