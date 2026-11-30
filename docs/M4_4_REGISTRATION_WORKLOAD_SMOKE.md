# M4.4B1 — Reproducible business-aware registration smoke

**Project:** ConferenceProFlow  
**Branch:** `feature/k6-performance-baseline`  
**Mode:** Local development / correctness smoke only (**NOT** throughput or performance baseline).

## Purpose and safety boundaries

This workload verifies that k6 can execute the business flow against a **fresh, intentionally seeded** conference session and observe final business decisions. The script creates **five distinct synthetic participants and five registrations**, using a **single VU** and a **single fresh session** with **capacity 3**. The expected final state is **3 Confirmed, 2 Rejected, 0 Pending**. The precise participants who are confirmed are not specified.

This test is deliberately low-traffic: timings cannot establish HTTP capacity, message throughput, production SLOs, or meaningful p99 latency. Those measurements belong to subsequent M4.4 stages.

Never point the script at production. The k6 script rejects any `BASE_URL` except local `http://host.docker.internal:<port>`, `http://localhost:<port>`, or `http://127.0.0.1:<port>` and refuses to start without a valid explicit `SESSION_ID` GUID. **It does make real SQL writes through the API.** It contains no cleanup or reset function; use a **new conference session for every execution**.

## Project files

- `docs/M4_4_WORKLOAD_SETUP.http` — create a fresh conference and session via Registration API.
- `docs/M4_4_WORKLOAD_SEED.sql` — deliberately seed one fresh Allocation `SessionInventories` row with capacity 3.
- `scripts/performance/registration-workload-smoke.js` — k6 five-iteration business workflow, 1 VU.
- `docs/M4_4_WORKLOAD_CHECKS.sql` — read-only human diagnostics across all three local databases.

## Prerequisites

- Docker Desktop running. Core infrastructure (SQL, RabbitMQ, Kafka) started using the existing Compose file and `.env`.
- Registration API responds `Healthy` at `http://localhost:5048/health`.
- Registration Outbox Publisher, Allocation Result Consumer and Kafka Analytics Publisher enabled. Allocation Worker consumer/processor/publisher and Analytics durable Kafka Consumer running.
- Test uses **local** databases and synthetic `example.com` emails only. Never reuse a previous M4.2/M4.3 E2E session.
- `grafana/k6:2.4.0` Docker image already confirmed via M4.4A.

### Start/verify business services (each .NET process in a separate terminal)

**Terminal A, Registration API.** If the API is still running from the health smoke with unclear feature flags, stop that instance with Ctrl+C and restart this same service with explicit business worker flags:

```powershell
docker compose --env-file .env -f infrastructure/compose.yaml --profile kafka up -d
```

```powershell
$env:ASPNETCORE_ENVIRONMENT='Development'; $env:OutboxPublisher__Enabled='true'; $env:AllocationResultConsumer__Enabled='true'; $env:KafkaAnalyticsPublisher__Enabled='true'; $env:Kafka__BootstrapServers='127.0.0.1:9092'; dotnet run --project src/ConferenceProFlow.Registration.Api/ConferenceProFlow.Registration.Api.csproj
```

**Terminal B, Allocation Worker:**

```powershell
$env:DOTNET_ENVIRONMENT='Development'; $env:RabbitMqConsumer__Enabled='true'; $env:AllocationInboxProcessor__Enabled='true'; $env:AllocationOutboxPublisher__Enabled='true'; dotnet run --project src/ConferenceProFlow.Allocation.Worker/ConferenceProFlow.Allocation.Worker.csproj
```

**Terminal C, Analytics Worker (durable mode, replay disabled):**

```powershell
$env:DOTNET_ENVIRONMENT='Development'; $env:AnalyticsReplay__Enabled='false'; $env:AnalyticsKafkaConsumer__Enabled='true'; $env:AnalyticsKafkaConsumer__ObserveOnly='false'; $env:AnalyticsKafkaConsumer__GroupId='conferenceproflow.analytics.v1'; $env:AnalyticsKafkaConsumer__BootstrapServers='127.0.0.1:9092'; dotnet run --project src/ConferenceProFlow.Analytics.Worker/ConferenceProFlow.Analytics.Worker.csproj
```

If those three are already running with the same effective settings, they do not need to be restarted. Keep them running; open **Terminal D** for k6.

## Manual execution (Visual Studio 2026)

1. Open `docs/M4_4_WORKLOAD_SETUP.http` in Solution Items (if not shown yet: Solution Items → Add → Existing Item). Click **Send Request** for `01` once. Verify the response is **201** and contains an `id`.
2. Click **Send Request** for `02` once; verify response **201**, and copy its **session `id` GUID**. If the editor says `No response yet`, inspect the previous response or use its returned conference GUID directly in the Session POST URL rather than creating duplicate records.
3. In **View → SQL Server Object Explorer**, connect to local `127.0.0.1,14333`, open **New Query** on `ConferenceProFlowAllocation` and paste `docs/M4_4_WORKLOAD_SEED.sql`. Replace `PASTE-FRESH-SESSION-GUID-HERE` with the new session GUID. Execute **once**. Expected one row: `Capacity=3`, `ReservedCount=0`.
4. Open **Terminal D** in `C:\work\ConferenceProFlow` and set your session GUID (replace the placeholder):

   ```powershell
   $env:CPF_M44_SESSION_ID='PASTE-FRESH-SESSION-GUID-HERE'
   ```

5. Execute the following **single-line** k6 command:

   ```powershell
   Get-Content .\scripts\performance\registration-workload-smoke.js -Raw | docker run --rm -i -e "BASE_URL=http://host.docker.internal:5048" -e "SESSION_ID=$env:CPF_M44_SESSION_ID" grafana/k6:2.4.0 run -
   ```

6. The script makes five unique participant POSTs, five registration POSTs, and repeated **GET-only** status checks for each accepted registration until `Confirmed` or `Rejected` (maximum **90 s per iteration**). Each registration is submitted **once**. The k6 execution scenario is limited to 1 VU / 5 iterations and a 10-minute maximum duration.
7. Expect `cpf_registration_accept_success` and `cpf_registration_finalized_within_timeout` **100%**, `http_req_failed` **0%**, and five accepted registrations. Check output will contain more than ten checks because GET polling can repeat. Do not equate five registrations with five HTTP requests.
8. Open `docs/M4_4_WORKLOAD_CHECKS.sql`, replace its GUID placeholder with the **same SessionId**, execute on the local SQL Server and inspect Registration, Allocation and Analytics. Expected **eventually**: Registration `Total=5, Pending=0, Confirmed=3, Rejected=2`; Allocation `Capacity=3, ReservedCount=3`; Analytics projection `ConfirmedCount=3, RejectedCount=2` and five processed events. SQL reads may initially show Analytics lag; run the read-only script again rather than re-running POSTs.

## What the numbers mean

- `http_req_duration` — all k6 HTTP requests together (participant POST, registration POST, and polling GET). **Not** the registration acceptance latency by itself.
- `cpf_registration_post_duration_ms` — client-measured HTTP duration of **registration POST only**.
- `cpf_registration_finalization_observed_ms` — client-observed duration from just before Registration POST to first polling GET showing a final status. Includes polling granularity, client networking and SQL/messaging processing; compare with **server** `conferenceproflow.registration.finalization.duration` in Prometheus separately.
- `cpf_registrations_accepted` — k6 counted HTTP **201** registration responses (not finalizations).
- `cpf_registrations_confirmed_observed` / `cpf_registrations_rejected_observed` — final outcomes seen by polling, not durable business totals. **SQL remains the source of truth**.
- `cpf_registration_pending_timeouts` — bounded polling ran out. This is not a permanent business failure; check worker logs and database state. Do **not** retry the POST.
- Custom thresholds check only correctness (100% acceptance/finalization, no failed requests), **not arbitrary latency SLOs**.

## Troubleshooting

| Problem | Next action |
| --- | --- |
| `SessionId` invalid | Copy the GUID from **new session** HTTP response 02 into SQL and `CPF_M44_SESSION_ID`; do not use a conference ID. |
| SQL seed says inventory already exists | **Stop** and create a new session. Do not delete/reset the old row. |
| Registration POST returns `404` | Participant/session ID invalid or mismatched; verify HTTP 01–02 and session GUID. |
| Registration POST returns `409` | Duplicate participant/session attempt; do not retry POST, use a fresh session for a new run. |
| k6 returns `connection refused` | Registration API not running or port mismatch; verify `http://localhost:5048/health`. |
| Registrations stay Pending | Check that Registration Outbox Publisher, Allocation Consumer/Processor/Result Publisher, Registration Result Consumer are enabled. Verify RabbitMQ and SQL state, **without re-POSTing**. |
| Analytics projection lag | Confirm Analytics Kafka publisher/consumer settings, wait and rerun **read-only SQL** checks. |
| k6 passes but SQL counts do not | Treat as a validation failure; inspect actual DB rows. k6 polling and SQL snapshots measure distinct boundaries. |

## Record results / next steps

Record local timestamp, .NET build/configuration, k6 `2.4.0`, Docker image versions, session GUID (local notes, not PR text), capacities, exactly which services were enabled, number of requests/checks, accepted/finalized counts, SQL results and any errors. Keep raw machine-specific output outside Git unless intentionally sanitized. This stage validates the **workload**, not a performance baseline. Controlled load profiles, steady-state measurement windows and meaningful sample sizes will follow in **M4.4C/D**.
