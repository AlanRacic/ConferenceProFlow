# M4.4C2 — Three-Run Baseline Comparison (fill with ACTUAL results)

**No measured values are prefilled.** Do not commit this template with misleading completed results. Keep any local run GUIDs private if desired.

| Field | Run 1 (C1 or new) | Run 2 | Run 3 |
| --- | --- | --- | --- |
| Local date/time | — | — | — |
| SessionId (local record only) | — | — | — |
| App configuration / Debug vs Release | — | — | — |
| Exporters and dashboards enabled | — | — | — |
| Scheduled target | 1 iteration/s × 60s | 1 iteration/s × 60s | 1 iteration/s × 60s |
| k6 `iterations` | — | — | — |
| k6 `dropped_iterations` | — | — | — |
| k6 `cpf_baseline_registrations_accepted` | — | — | — |
| k6 `http_req_failed` | — | — | — |
| k6 participant/registration POST errors | — | — | — |
| k6 Registration POST avg (ms) | — | — | — |
| k6 Registration POST median (ms) | — | — | — |
| k6 Registration POST p95 (ms) | — | — | — |
| k6 Registration POST p99 (ms) | — | — | — |
| SQL Registration Total / Pending / Confirmed / Rejected | — | — | — |
| SQL Allocation Capacity / ReservedCount | — | — | — |
| SQL Finalization Mean (ms) | — | — | — |
| SQL Finalization P50 (ms) | — | — | — |
| SQL Finalization P95 (ms) | — | — | — |
| SQL Finalization P99 (ms) | — | — | — |
| SQL Finalization Max (ms) | — | — | — |
| SQL Analytics confirmed/rejected and processed events | — | — | — |
| Backlog during run (observed, not guaranteed maximum) | — | — | — |
| Business consistency after catch-up | — | — | — |
| Complete, comparable baseline run? | — | — | — |

## Interpretation (write after filling the table)

- **Variation between runs:** [do not claim a change until supported by measured values]
- **HTTP acceptance vs asynchronous finalization:** [keep latency definitions separate]
- **Backlog / deferred processing:** [reference observed time window and exporter state]
- **Reproducibility caveats:** [cold starts, different logging, Kafka rebalance, resource contention, missing values]
- **Decision for M4.4D:** [ready / investigate, and why]

Keep any machine-specific raw logs outside the source repository. Use this file in Git only if values are supported and sanitized.
