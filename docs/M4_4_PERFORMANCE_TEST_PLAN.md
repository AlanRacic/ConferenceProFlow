# M4.4 — Performance Testing: Scope, Methodology and Safe First Steps

**Project:** ConferenceProFlow  
**Milestone:** M4 — Observability & Performance  
**Phase:** M4.4A — k6 setup and measurement design  
**Status:** Plan and non-destructive connectivity smoke test; **NO load-test baseline has been measured yet**.

## Goal

Establish repeatable, evidence-based local performance experiments for the Registration → Allocation → Analytics workflow. The focus is both **HTTP acceptance latency** and **asynchronous business finalization latency**. Measure before optimizing (M4.5); never describe localhost numbers as production capacity or SLOs.

This plan is aligned with `docs/OBSERVABILITY_PERFORMANCE_DESIGN.md` and `docs/PROJECT_CHARTER.md` (NFR-003, NFR-006).

## Workload boundaries

| Workload | What it measures | What it does *not* prove |
| --- | --- | --- |
| **A. Connectivity smoke** (`scripts/performance/health-smoke.js`) | k6 can reach a running API; three GET `/health` checks pass | Business readiness, database/messaging health, throughput, registration latency |
| **B. Registration acceptance** (next implementation) | POST `/api/registrations` HTTP status/latency and accepted requests per second, with prepared unique participants | A `201 Created` response is **not** `Confirmed` |
| **C. Business finalization** (next implementation) | Bounded GET polling to final status, completion/failure/timeout and client-observed finalization latency | Polling time is not an exact server-side processing duration |
| **D. Pipeline health** (next implementation) | Outbox pending/oldest age, publisher outcomes, Allocation and Analytics metrics, plus SQL source-of-truth | k6 HTTP metrics alone do not measure broker or database work |
| **E. Controlled comparison** (subsequent run) | Repeated, like-for-like workload with a documented environment and telemetry settings | Unqualified performance claims across different hardware |

## Workload design for later M4.4B/C

- **Preparation:** a fresh conference/session per run; provision new Allocation inventory through a validated local-only seed step. Do not truncate tables, overwrite old session data, reset Kafka offsets or remove volumes.
- **Identity:** unique synthetic participant for every POST; the Registration API enforces uniqueness for `(ParticipantId, SessionId)`. Never benchmark repeated POSTs with the same participant as if they were valid accepted traffic.
- **Capacity:** choose capacity consciously, including (a) capacity comfortably above planned accepted requests to study throughput and (b) a constrained-capacity experiment that must demonstrate `Confirmed <= Capacity` and expected rejection behavior. Record submitted, HTTP-accepted, eventually finalized and timed-out counts separately.
- **Rate/concurrency:** later use bounded deterministic arrival-rate stages, sufficient preallocated VUs and a fixed maximum run duration. Record achieved vs configured request rates and `dropped_iterations`; avoid overwhelming the load generator before assessing the server.
- **Finalization:** bounded polling intervals and deadline; mark still-`Pending` cases as incomplete, never silently count them as success. Distinguish application-reported status, observed polling latency and persisted SQL timestamp difference.
- **Analytics:** after Registration finalization, allow bounded time for downstream Analytics catch-up and query SQL projections; no arbitrary claims of eventual completion without verification.
- **Integrity:** confirm all accepted registration IDs are unique, no overbooking, no duplication from retries, and reconcile durable SQL records. `POST 201` alone cannot establish this.
- **Safety:** run only against a local, explicitly named development/test instance. Never target public APIs or production systems; no real participant data or secrets in source/results.

## Measurements / reporting

Report per workload, with time window, sample count and units:
- k6 requests: `http_req_duration` p50/p95/p99 (where sample size makes percentiles meaningful), request/s, `http_req_failed`, status distribution, iterations and `dropped_iterations`.
- Server: `http.server.request.duration` from Prometheus (separate from client-side k6 metrics).
- Business: Registration finalization duration, finalization outcomes per second, percent still Pending after bounded observation.
- Messaging: Outbox backlog pending and oldest age, publication retries, Allocation/Analytics processing outcomes, Kafka commit attempts.
- Resources: Windows CPU/RAM, Docker container CPU/RAM, SQL/RabbitMQ/Kafka process state, disk activity. Note if the load generator runs on the same host as the system.

Record the exact .NET SDK, runtime mode (Debug/Release), Docker image versions, k6 version, environment variables or **non-secret** feature flags, number of worker instances, dataset size, session capacity, warm-up, workload duration, telemetry configuration, and whether Jaeger console tracing was enabled.

**Important:** p99 from a tiny smoke/E2E run has no meaningful capacity interpretation. Do not invent latency thresholds before baselines. When comparing with/without telemetry, change only that variable.

## M4.4A deliverable: a non-destructive k6 connectivity smoke

Run using Windows Visual Studio Developer PowerShell (from `C:\work\ConferenceProFlow`) after the Registration API is running on its normal local HTTP port:

```powershell
# Docker image version: pinned for repeatability
 docker run --rm grafana/k6:2.4.0 version
```

```powershell
# Pipe the script via stdin (no extra local binary installation or volume mount)
Get-Content .\scripts\performance\health-smoke.js -Raw | docker run --rm -i -e BASE_URL=http://host.docker.internal:5048 grafana/k6:2.4.0 run -
```

A successful run reports three HTTP iterations, six successful checks and no failed HTTP requests. It does **not** create any participants or registrations. Docker Desktop's `host.docker.internal` may need network troubleshooting if the host service is bound to an inaccessible interface. In that case run k6 natively on Windows instead; do **not** change application binding to a public interface just to make the smoke test pass.

Windows-native fallback (official installation): `winget install k6 --source winget`; open a new PowerShell terminal after installation, then run:

```powershell
k6 version
$env:BASE_URL='http://127.0.0.1:5048'; k6 run .\scripts\performance\health-smoke.js
```

Stop on any connection failure, check the exact API listener and distinguish network addressing from a service defect.

## Acceptance criteria for M4.4A

- [ ] Issue created and associated with the existing M4 milestone.
- [ ] Feature branch created from current `master`.
- [ ] Pinned, free local k6 binary/container verified.
- [ ] Three read-only health requests and checks complete successfully.
- [ ] k6 connectivity result explicitly labeled **smoke only**, not baseline.
- [ ] Methodology documented for business-aware workloads in subsequent steps.
- [ ] No changes to application business logic, migrations or persistent data.

## Next: M4.4B

Design and implement a safe, repeatable **business-aware** k6 workload. It must create valid unique test participants, use a fresh pre-seeded session, accept registrations, poll their final states, verify capacity and Analytics separately, and collect metadata/measurements without destructive cleanup. Do not launch an arbitrary high-volume POST storm against existing demo sessions.

## References

- `docs/OBSERVABILITY_PERFORMANCE_DESIGN.md` (section 6C and M4.4 delivery plan)
- `docs/PROJECT_CHARTER.md` (NFR-003, NFR-006)
- `docs/OBSERVABILITY_E2E_DEMO.http` and `docs/OBSERVABILITY_E2E_SEED.sql`
- `docs/M4_3_APPLICATION_METRICS_E2E_VALIDATION.md`
- Grafana k6 documentation: https://grafana.com/docs/k6/latest/get-started/running-k6/
- Grafana k6 scenarios: https://grafana.com/docs/k6/latest/using-k6/scenarios/
