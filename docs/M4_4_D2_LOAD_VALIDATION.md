# M4.4D2 — Controlled 5/s Load Validation

## Scope

Measure a bounded, local, repeatable 5 registration iterations/s workload for 60 s (~300 arrivals) using the existing ConferenceProFlow workflow. Establish behavior compared with the completed 1/s baseline and D1 2/s run; no business or infrastructure source changes, no paid dependencies, no deployment, no distributed load generation. This does **not** establish sustainable throughput or production capacity.

## Hard safeguards

1. `BASE_URL` must match loopback or `host.docker.internal` over HTTP. Script refuses other hosts.
2. Script requires a GUID `SESSION_ID`. Use a brand-NEW test session, not a previous one.
3. SQL seed is insert-once, `Capacity=500`, initially zero reservations; no delete or reset.
4. Runtime is 60 s; 5 attempted starts/s; 20 initial VUs, at most 32 VUs, 30 s gracefulStop.
5. Each iteration sends exactly one participant POST then (if it succeeded) one registration POST; no GET polling, no retries, no SQL writes except seed.
6. Never run simultaneously with Testcontainers integration projects; they can create many SQL Server containers on this machine.
7. On an error, keep the current run data for investigation. For a retry, create a **new conference/session**, never reuse the same session.

## Preparation

- From Visual Studio 2026 on `feature/k6-performance-baseline`, keep SQL Server, RabbitMQ, Kafka, Prometheus and Grafana running. All three .NET processes need business consumers/publishers enabled and metrics OTLP export enabled **before** the test. Verify `http://localhost:5048/health` is Healthy.
- Verify previous D1 processing has finished and SQL Outbox backlog has drained. Do not start a new run during old backlog.
- Use `M4_4_D2_LOAD_SETUP.http` requests 01 and then 02 once each; copy the returned SessionId.
- In **View → SQL Server Object Explorer**, select `ConferenceProFlowAllocation` and run `M4_4_D2_LOAD_SEED.sql` with new GUID, once. Expected `Capacity=500`, `ReservedCount=0`.

## Load command (Developer PowerShell, one line)

First set your real ID: `$env:CPF_M44_D2_SESSION_ID='REPLACE-WITH-FRESH-SESSION-GUID'`

```powershell
Get-Content .\scripts\performance\registration-load-5rps.js -Raw | docker run --rm -i -e "BASE_URL=http://host.docker.internal:5048" -e "SESSION_ID=$env:CPF_M44_D2_SESSION_ID" grafana/k6:2.4.0 run -
```

The offered rate is starts of iterations (1 participant POST + 1 registration POST), not throughput of completed finalizations; a few more/fewer than 300 starts are possible in practice. k6 returns nonzero if thresholds are crossed, but the backend may still have persisted accepted registrations. Record actual accepted count.

## Evaluation and correctness checks

- Save `iterations`, `dropped_iterations`, D2 accepted counter, participant/registration POST error counters, `checks` and `http_req_failed`; record avg/p50/p95/p99 for `cpf_m44d2_registration_post_duration_ms`.
- Read actual `cpf_m44d2_registrations_accepted` and set `@ExpectedAccepted` to that value in `M4_4_D2_LOAD_CHECKS.sql` (guard supports 0..500, not a fixed limit of 300).
- Execute read-only checks in SQL Server Object Explorer and compare: Registration Total = Accepted, Pending = 0 after catch-up, Confirmed = Accepted, Rejected = 0, Allocation ReservedCount = Confirmed, Capacity = 500, Analytics confirmed + processed event count = Accepted. If the pipeline is still completing, repeat **only** the SQL SELECT checks, not the k6 run.
- SQL Finalization Mean/P50/P95/P99/Max uses persisted `CreatedAtUtc` → `UpdatedAtUtc` timestamps for this session; it is not k6 HTTP latency and not identical to Prometheus's histogram bucket estimate.
- In Grafana `ConferenceProFlow | M4.3 Metrics Overview`, select a time range that includes the test and aftermath. Capture Registration Finalizations, backlog pending rows, oldest age, publisher rate/duration, Allocation Inbox, Analytics and Kafka Offset Commit panels. 10m rates are smoothed; do not infer instantaneous throughput or precise queue peaks from them.
- Compare D2 with the actual prior 1/s and 2/s values in `M4_4_D2_RESULTS_TEMPLATE.md`. If D1 HTTP P95 wasn't captured, leave blank rather than inventing.

## Stop / investigate criteria

- Any HTTP errors, `dropped_iterations>0`, SQL `CHECK/FAIL`, still-pending registrations, missing Analytics events after reasonable catch-up, anomalous growing backlog, extreme host disk contention, or repeated broker warnings should be recorded and investigated before moving to 10/s or optimization.
- `http_req_failed` should be interpreted alongside business counters and SQL; errors during POST can still have persisted effects.
- This is a bounded diagnostic run, not a published performance guarantee, service-level objective or production benchmark.

## Expected files

- `scripts/performance/registration-load-5rps.js`
- `docs/M4_4_D2_LOAD_SETUP.http`
- `docs/M4_4_D2_LOAD_SEED.sql`
- `docs/M4_4_D2_LOAD_CHECKS.sql`
- `docs/M4_4_D2_RESULTS_TEMPLATE.md`
- `docs/M4_4_D2_LOAD_VALIDATION.md`
