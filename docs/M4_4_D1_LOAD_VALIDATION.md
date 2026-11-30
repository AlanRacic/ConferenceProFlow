# M4.4D1 — Controlled Low-Load Profile: 2 Registration Arrivals/Second

## Purpose

Compare a **bounded 2/s open-model offered load** with three completed **1/s, 60s** baseline runs from M4.4C2, without changing application code or infrastructure settings. This is a local learning/diagnostic workload, **not** a production throughput rating or SLO validation. Do not invent baseline values: transcribe actual C2 outputs.

## Profile

| Field | M4.4C2 baseline | M4.4D1 low load |
| --- | ---: | ---: |
| Offered iterations/s | 1 | **2** |
| Duration | 60 s | **60 s** |
| Planned starts | ~60 | **~120** |
| Requests per completed iteration | 2 POSTs | **2 POSTs** |
| Planned HTTP POSTs | ~120 | **~240** |
| Session capacity | 100 | **250** |
| Pre-allocated VUs | 8 | **12** |
| Maximum VUs | 12 | **20** |
| GET polling in load iteration | No | **No** |

**Important:** offered 2 iterations/s does not mean 2 HTTP requests/s. Each iteration sends Participant POST and Registration POST. These sequential POSTs compete for shared resources. Registration API, Allocation Worker and Analytics Worker remain separate processes.

## Prerequisites and invariants

- Use only a **local** API endpoint and local SQL/RabbitMQ/Kafka. Never run on a public/shared/production service.
- Branch: `feature/k6-performance-baseline`. Do not modify previous C1/C2 scripts.
- SQL Server, RabbitMQ, Kafka, Registration API, Allocation Worker and Analytics Worker are running; `http://localhost:5048/health` returns `Healthy`.
- Keep same application binaries/configuration, process counts and observability exporters as C2 when comparing timing. **Do not run integration tests concurrently.** Record changes/cold starts explicitly.
- Monitoring (Prometheus + Grafana) is recommended if its OTLP export is configured in the three application processes, as validated during M4.3.
- Each run uses a **new conference and session**, with exactly one fresh `SessionInventories` row, `Capacity=250`, `ReservedCount=0`. Do not repeat POSTs on a used SessionId.
- Stop/diagnose if services are unhealthy, disk thrashing, unexpected broker failures or large backlog occur. 2/s is an exploratory increment, not a requirement to push the laptop.

## Execution

1. Open `docs/M4_4_D1_LOAD_SETUP.http` in Visual Studio. Send HTTP request 01 (Create Conference) and 02 (Create Session) once each, in order. Copy the new SessionId from HTTP 02.
2. In **View → SQL Server Object Explorer**, open the local `ConferenceProFlowAllocation` database and **New Query**. Copy `docs/M4_4_D1_LOAD_SEED.sql`, replace `PASTE-FRESH-SESSION-GUID-HERE` with the new SessionId, execute once. Confirm `Capacity=250`, `ReservedCount=0`.
3. In another **Developer PowerShell** terminal at `C:\work\ConferenceProFlow`, set the SessionId:

   ```powershell
   $env:CPF_M44_D1_SESSION_ID='PASTE-FRESH-SESSION-GUID-HERE'
   ```

4. Execute the following **single-line** command while all business services remain running:

   ```powershell
   Get-Content .\scripts\performance\registration-load-2rps.js -Raw | docker run --rm -i -e "BASE_URL=http://host.docker.internal:5048" -e "SESSION_ID=$env:CPF_M44_D1_SESSION_ID" grafana/k6:2.4.0 run -
   ```

5. Preserve actual terminal summary. `iterations` should be approximately 120; `cpf_m44d1_registrations_accepted` should match successfully created registrations. The script has data-quality thresholds including `dropped_iterations count==0`, 100% checks/iteration success and `http_req_failed rate==0`. A red threshold means **do not claim a clean baseline**, not that all business data were rolled back.
6. Run `docs/M4_4_D1_LOAD_CHECKS.sql` in SQL Server Object Explorer. Replace the SessionId and change `@ExpectedAccepted` to **actual** `cpf_m44d1_registrations_accepted` if different from 120. Verify that accepted count equals Registration Total and, after catch-up, Confirmed, ReservedCount and Analytics counts. Repeat read-only SELECTs, never load POSTs against this session.
7. In Grafana `ConferenceProFlow | M4.3 Metrics Overview`, select a range including the test and catch-up period. Observe Registration Finalization Duration, Outbox backlog/oldest pending age, RabbitMQ/Kafka publishing outcomes, Allocation processing and Kafka consumer/offset commits. Distinguish scrape snapshots from true peak backlog; note any missing exporter series.
8. Complete `docs/M4_4_D1_RESULTS_TEMPLATE.md`. Compare D1 actual outcomes to **C2 median/range of three 1/s runs** with configuration caveats. Only advance to the next load profile after analysis of measurements.

## Performance interpretation

- **k6 registration POST latency** = HTTP acceptance time on the request. k6 reports `cpf_m44d1_registration_post_duration_ms` (avg/median/p95/p99). It does not include downstream Allocation/Analytics.
- **SQL finalization latency** = persisted `Registrations.CreatedAtUtc` → `UpdatedAtUtc` for a final status. This measures asynchronous business finalization, not HTTP latency. Compare to C2 SQL p50/p95.
- **Analytics catch-up** may finish later than finalization. Record if/when it does, but do not infer a maximum throughput from the sample.
- **`dropped_iterations`** indicates the load generator could not start every planned iteration, potentially due to insufficient available VUs or slowing system response. Do not interpret planned arrivals as achieved arrivals without checking it.
- **P99 from 60–120 samples** is sensitive to individual outliers; compare patterns, not formal SLO compliance.
- No automatic destructive cleanup; test data remain available for verification. No code change, EF migrations, or paid cloud services.

## Decision gate before M4.4D2

- [ ] k6 iteration count and accepted count reconcile; `dropped_iterations=0` for a clean comparison.
- [ ] No uninvestigated HTTP, validation, Kafka, RabbitMQ or SQL errors.
- [ ] After catch-up: Pending=0, Confirmed=Accepted, Rejected=0, ReservedCount=Confirmed<=250.
- [ ] Analytics ConfirmedCount and ProcessedAnalyticsEvents reconcile with accepted count.
- [ ] Actual HTTP avg/p95, SQL finalization p50/p95, and Grafana backlog observations recorded.
- [ ] Hardware/resource settings unchanged or explicitly documented.

If any item fails, preserve evidence and investigate; do not jump to 5/s or overwrite the session.
