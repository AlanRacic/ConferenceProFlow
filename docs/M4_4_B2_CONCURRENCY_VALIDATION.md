# M4.4B2 — Two-VU Registration Correctness Validation

**Status:** Procedure prepared. Record the observed results below; do not claim a result until the local run is completed.  
**Branch:** `feature/k6-performance-baseline`  
**Purpose:** Exercise the *existing* ConferenceProFlow business workflow with a small amount of concurrent client activity, while preserving all capacity and idempotency guarantees. **This is not a throughput baseline.**

## Why this test exists

M4.4B1 verified one virtual user could complete five sequential registrations. M4.4B2 uses **two k6 virtual users**, each completing **five** iterations with the `per-vu-iterations` executor: **10 distinct participants + 10 registrations** against one **fresh session** with **capacity 6**. Each VU creates participants and submits registration POSTs, then observes final statuses using **GET-only polling** before starting its next iteration. This introduces limited overlap between two clients, but is a **closed-loop** workload: it does not impose a fixed arrival rate or produce a robust capacity measurement.

| Property | M4.4B2 |
| --- | --- |
| Executor | `per-vu-iterations` |
| Virtual users | 2 |
| Iterations per VU | 5 |
| Total expected registrations | 10 |
| Session capacity | 6 |
| Expected final statuses | 6 Confirmed, 4 Rejected, 0 Pending |
| Expected `ReservedCount` | 6 (must be <= Capacity) |
| Poll interval | 2 seconds |
| Per-registration observation timeout | 90 seconds |
| k6 maximum scenario duration | 12 minutes |
| Test data | Synthetic `example.com` participants; local databases only |

## Requirements

- Visual Studio 2026, Docker Desktop, and .NET services already started using the validated M4.4B1 configuration.
- Running: local SQL Server, RabbitMQ, Kafka, Registration API (`http://localhost:5048/health` => `Healthy`), Allocation Worker, Analytics Worker (durable mode).
- Both Registration RabbitMQ/Analytics publishers and result consumer enabled; Allocation consumer/inbox processor/result publisher enabled.
- `grafana/k6:2.4.0` available. All services should be in comparable configurations. A Debug run is fine for correctness but **do not claim Release performance** from Debug timings.
- **New session per execution.** Never reuse the M4.4B1 session or rerun the ten POST iterations after a partial failure.

## Procedure — Visual Studio GUI + one-line commands

1. Open `docs/M4_4_B2_CONCURRENCY_SETUP.http` in **Solution Items**. Send **01** once; ensure **201** and `id`. Send **02** once; ensure **201** and copy the new **session `id`**. Do not use the conference ID.
2. Open **View → SQL Server Object Explorer**; connect to your *local* SQL instance, and select database **ConferenceProFlowAllocation**. Open **New Query**; paste `docs/M4_4_B2_CONCURRENCY_SEED.sql`. Replace `PASTE-FRESH-SESSION-GUID-HERE` with the newly returned session GUID, then **Execute once**. Confirm `Capacity=6`, `ReservedCount=0`.
3. Keep all three application terminals running. In a separate Developer PowerShell terminal at `C:\work\ConferenceProFlow`, set the ID:

   ```powershell
   $env:CPF_M44_B2_SESSION_ID='REPLACE-WITH-FRESH-SESSION-GUID'
   ```

4. Execute the complete command **in one line**:

   ```powershell
   Get-Content .\scripts\performance\registration-concurrency-smoke.js -Raw | docker run --rm -i -e "BASE_URL=http://host.docker.internal:5048" -e "SESSION_ID=$env:CPF_M44_B2_SESSION_ID" grafana/k6:2.4.0 run -
   ```

5. Review the k6 end summary. Expected: **10 accepted**, **10 finalizations observed**, `cpf_registration_accept_success`=100%, `cpf_registration_finalized_within_timeout`=100%, `http_req_failed`=0%, `checks`=100%, **6 Confirmed** and **4 Rejected** observed. `http_reqs` should be **greater than 20**, because final-state polling uses GET requests. Virtual-user completion does not prove SQL or Kafka state; verify separately.
6. In SQL Server Object Explorer, open `docs/M4_4_B2_CONCURRENCY_CHECKS.sql`, replace its GUID placeholder with the **same session GUID**, and execute the read-only script. Inspect Registration `Total=10 / Pending=0 / Confirmed=6 / Rejected=4`, Allocation `Capacity=6 / ReservedCount=6`, and Analytics `ConfirmedCount=6 / RejectedCount=4 / ProcessedEvents=10` **eventually**. Some outbox publication states / Analytics projections may lag; re-run the **read-only** checks, not POST requests.
7. Optional: inspect M4.3 Grafana / Prometheus dashboard. Backlogs can be zero after the ten requests complete; counters can include other work processed by the same running service, so **do not compare global counters to 10 directly**.

### Important: don't repeat destructive work

Creating the conference/session, seeding inventory, and k6 registration POSTs **write data**. Do not re-execute them to fix a read-only query or refresh a dashboard. If any iteration fails or times out, preserve the current results and investigate. To run a **new** comparison trial, create a **new session** and perform a **new seed**, so one test's data cannot alter another's outcomes.

## Result recording template

Fill the actual values in your local notes before advancing to baseline measurement:

| Observation | Actual | Expected |
| --- | --- | --- |
| Local execution date/time | — | record exact |
| k6 version | — | 2.4.0 |
| .NET configuration | — | record Debug or Release |
| VUs / completed iterations | — | 2 / 10 |
| Accepted registrations | — | 10 |
| Finalized registrations observed by GET | — | 10 |
| Confirmed / Rejected by SQL | — | 6 / 4 |
| Pending by SQL | — | 0 |
| Allocation ReservedCount / Capacity | — | 6 / 6 |
| Analytics ConfirmedCount / RejectedCount | — | 6 / 4 |
| Analytics processed-event count | — | 10 |
| HTTP requests / request failures | — | >20 / 0 |
| `cpf_registration_post_duration_ms` | — | measured, not a target |
| `cpf_registration_finalization_observed_ms` | — | measured, not a target |
| Error messages | — | none expected |

## Metric semantics and next milestone

- `http_req_duration` includes **all** participant POSTs, registration POSTs and polling GETs. It must **not** be reported as "registration acceptance latency".
- `cpf_registration_post_duration_ms` isolates registration POST HTTP duration, from the client's perspective.
- `cpf_registration_finalization_observed_ms` spans registration submission through first successful polling GET that shows final status. This **includes polling granularity**, so compare with server-side finalization duration as different metrics.
- Ten samples do not justify strong p95/p99 conclusions. This step checks the workload and business invariants under limited concurrency, **not system capacity**.
- Subsequent **M4.4C** will define controlled workloads with clearly labeled pacing / concurrency, a stable environment and systematic baseline capture, rather than optimizing based on a single short run.
