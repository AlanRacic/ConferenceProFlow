# M4.4C1 — Controlled, open-model Registration Acceptance Baseline

**Project:** ConferenceProFlow  
**Branch:** `feature/k6-performance-baseline`  
**Purpose:** first *measured local baseline*, not production capacity or a service-level objective.  
**Validation status:** script syntax checked; Docker/k6/.NET/SQL execution must be verified locally. **No measured results are claimed in this document.**

## Why a new workload after M4.4B2?

M4.4B1 (1 VU, five sequential iterations) and M4.4B2 (2 VUs, ten iterations) established business correctness and capacity safety. Both poll GET `/api/registrations/{id}` until finalization. That is appropriate for correctness smoke tests, but VU iteration duration then depends on slow asynchronous business processing: when processing slows, the test unintentionally offers fewer new registrations (a *closed-loop* load model).

M4.4C1 therefore uses k6 **`constant-arrival-rate`** to offer **one new registration iteration per second for 60 seconds (~60 scheduled arrivals)**. Each iteration sends one `POST /api/participants` and one `POST /api/registrations`; it does **not** poll during generation. k6 measures **HTTP acceptance**, while SQL and M4.3 metrics measure **eventual business finalization** and downstream Analytics catch-up after the run. This separates the load model from the system's completion rate.

## Configuration and meaning

| Item | M4.4C1 choice |
| --- | --- |
| API | Local Registration API, confirmed `http://localhost:5048` |
| k6 image | `grafana/k6:2.4.0` (from existing M4.4A) |
| Executor | `constant-arrival-rate` (open model) |
| Offered load | 1 iteration/s for 60 s (~60 scheduled attempts) |
| VUs | `preAllocatedVUs: 8`, `maxVUs: 12` |
| Session | **New** HTTP-created session for this run |
| Capacity | 100 (deliberately above planned ~60, no deliberate rejections) |
| k6 HTTP requests | Normally 2 per completed iteration; ~120 total, **NOT** 120 registrations |
| k6 poll requests | None during the load phase |
| Business expectation | All successfully accepted registrations eventually `Confirmed`; 0 `Rejected` if count <= 100 |
| Finalization metric | SQL timestamps + M4.3 Registration histogram; *not* `http_req_duration` |
| Persistence | Synthetic records remain in local development databases; do not delete, truncate or reset volumes |

**Important:** exactly 60 accepted registrations is a target, **not an assumption**. Read `iterations`, `dropped_iterations`, `cpf_baseline_registrations_accepted`, participant/registration error counters and exit code. Any dropped/failed iterations invalidate the intended fully achieved load profile; document instead of silently reporting a successful baseline.

## Preparation

1. Ensure Docker Desktop and local SQL Server/RabbitMQ/Kafka are running. For development infra: `docker compose --env-file .env -f infrastructure/compose.yaml --profile kafka up -d`.
2. Start all **three** application services in separate terminals, with the same business enable flags as during M4.4B2. Check Registration API `http://localhost:5048/health` -> `Healthy`. No need to rerun M4.4B2.
3. For **live M4.3 Grafana charts**, also run `docker compose -f infrastructure/compose.metrics.yaml up -d`, and ensure all application processes were started with their M4.3 Metrics OTLP exporter enabled, targeting `http://127.0.0.1:9090/api/v1/otlp/v1/metrics`. Starting the containers alone does not turn on the exporters in already-running app processes.
4. Capture environment: .NET configuration (`Debug`/`Release`), service replica counts (normally 1 each), metrics/traces/console exporter settings, SQL/RabbitMQ/Kafka images, k6 image and whether Grafana/Jaeger are on. Keep configuration unchanged for comparable repeats.
5. In `docs/M4_4_C1_BASELINE_SETUP.http`, click **01** (conference POST) once, then **02** (session POST) once. Copy returned **SessionId**. Do not retry POST if a response was successful.
6. In SQL Server Object Explorer open LOCAL `ConferenceProFlowAllocation` -> **New Query**. Copy `docs/M4_4_C1_BASELINE_SEED.sql`, replace `PASTE-FRESH-SESSION-GUID-HERE` with the exact ID, execute **once**. Expected **Capacity=100; ReservedCount=0**.
7. Optional before baseline: open Grafana `http://127.0.0.1:3000` (Last 15m), and observe initial Outbox backlog; copy a screenshot of starting conditions.

## Run (Developer PowerShell from `C:\work\ConferenceProFlow`)

```powershell
$env:CPF_M44_C1_SESSION_ID='PASTE-FRESH-SESSION-GUID-HERE'
```

Replace the placeholder with your *new* SessionId. Then run one line:

```powershell
Get-Content .\scripts\performance\registration-baseline-arrival.js -Raw | docker run --rm -i -e "BASE_URL=http://host.docker.internal:5048" -e "SESSION_ID=$env:CPF_M44_C1_SESSION_ID" grafana/k6:2.4.0 run -
```

**Do not run twice against the same SessionId.** A repeat run needs a fresh session and fresh seed. This protects result isolation and avoids changing the meaning of the capacity test. Do not mix this run with integration tests/other load generators.

## Record results (actual numbers only)

| Field | Observation / fill in |
| --- | --- |
| Date/time & machine | __________ |
| Runtime and tracing/metrics flags | __________ |
| SessionId (local record only; do not publish personal data) | __________ |
| Duration and target offered rate | 60s / 1 iteration/s |
| `iterations` | __________ |
| `dropped_iterations` | __________ (desired 0) |
| `cpf_baseline_participants_created` | __________ |
| `cpf_baseline_registrations_accepted` | __________ |
| `cpf_baseline_participant_post_errors` | __________ |
| `cpf_baseline_registration_post_errors` | __________ |
| `cpf_baseline_iteration_success` | __________ |
| `http_req_failed` | __________ |
| `cpf_baseline_registration_post_duration_ms`: avg / med / p95 / p99 | __________ ms |
| SQL Registration total / Pending / Confirmed / Rejected | __________ |
| SQL Allocation Capacity / ReservedCount | __________ |
| SQL finalization latency: count / p50 / p95 / p99 / max | __________ ms |
| SQL Analytics confirmed/rejected and processed events | __________ |
| Grafana: Outbox backlog and oldest age during/after run | __________ |
| Docker stats / unusual resource contention | __________ |
| Does SQL match k6 accepted count? | YES / NO |
| Was finalization/Analytics completed within bounded wait? | YES / NO |

**Report different denominators separately**: scheduled iterations, actually started iterations, successfully created participants, HTTP-accepted registrations, SQL-finalized registrations, Analytics-processed events. Do not describe `http_reqs` as registrations/sec: one successful iteration makes **two** POST requests.

## Validate eventual finalization

1. After k6 exits, use **the same SessionId** in `docs/M4_4_C1_BASELINE_CHECKS.sql` via **SQL Server Object Explorer**. Keep script read-only.
2. If the k6 accepted count is not exactly 60, change `@ExpectedAccepted = 60` to the actual `cpf_baseline_registrations_accepted` value for comparison; *also record* that target scheduling/acceptance was not achieved.
3. Verify `Registration.Total` = k6 accepted; after workers catch up, `Pending=0`, `Rejected=0`, `Confirmed=accepted` (capacity=100). Allocation `ReservedCount=Confirmed` and `<=100`. Confirm durable outbox/inbox and Analytics projection/event counts after catch-up.
4. SQL calculates server-persisted end-to-end status latency from `CreatedAtUtc` to `UpdatedAtUtc` (milliseconds): sample count, mean, p50, p95, p99, max. Never conflate this with k6's POST response duration. Interpret p99 cautiously with ~60 samples.
5. Compare Grafana's `conferenceproflow.registration.finalization.duration` and backlog trends. A Gauge snapshot is not the peak backlog unless sampling actually caught that peak; snapshots and peak observations must be labeled accordingly.
6. If SQL or Analytics is still catching up, repeat **SELECTs only** after a short interval (e.g. 10–15s), bounded to a few minutes. If incomplete, record it as incomplete and investigate. Do **not** rerun k6 POSTS for the same SessionId.

## Interpretation and boundaries

- This profile is a **low-rate local baseline**, not a maximum throughput test or evidence of cloud production capacity. It is intentionally modest so that the measurements are trustworthy before adding higher profiles.
- End-to-end finalization timing includes poll/publish/consume scheduling and is derived from persisted server timestamps. The SQL metric is accurate to its data field semantics; measurement precision and infrastructure clock assumptions must be documented.
- If Prometheus/Grafana is disabled or not exporting, SQL + k6 can still give a basic baseline, but mark pipeline telemetry as **not measured** rather than present it as verified.
- Baseline latency can change with Debug vs Release, logging level, cold starts, Docker resource pressure, metrics/traces/console exporters, old test data and disk activity. Standardize and record before comparing runs.
- The next controlled-load phase (M4.4D) can use additional arrival rates/replicates on **new sessions**, preserving everything else, to assess scaling and backlog.

## Primary technical references

- Grafana k6 `constant-arrival-rate`: https://grafana.com/docs/k6/latest/using-k6/scenarios/executors/constant-arrival-rate/
- Grafana k6 open/closed models: https://grafana.com/docs/k6/latest/using-k6/scenarios/concepts/open-vs-closed/
- Grafana k6 `dropped_iterations`: https://grafana.com/docs/k6/latest/using-k6/metrics/reference/
- `docs/M4_4_PERFORMANCE_TEST_PLAN.md`, `docs/M4_4_B2_CONCURRENCY_VALIDATION.md`, `docs/M4_3_APPLICATION_METRICS_E2E_VALIDATION.md`
