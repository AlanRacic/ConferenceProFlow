# M4.4C2 — Baseline Repeatability and Measurement Quality

**Project:** ConferenceProFlow  
**Branch:** `feature/k6-performance-baseline`  
**Scope:** repeat the validated M4.4C1 *unchanged* at **1 new registration iteration/second for 60 seconds**. Collect three comparable runs before increasing load.  
**Status:** procedure prepared; actual k6/SQL measurements are to be supplied from local execution.

## Why repeat the same baseline?

A successful 60-second run demonstrates functionality, but one observation cannot establish stable latency or capacity. We will compare an initial M4.4C1 run with two further runs (or three new runs if the original SessionId/results are unavailable). **Never make up or backfill missing measurements.** This is a practical repeatability check, not a statistically significant load-capacity estimate.

## What must remain constant?

- Same k6 JS: `scripts/performance/registration-baseline-arrival.js` (do not change rate, VUs, duration, request flow or thresholds).
- Same `grafana/k6:2.4.0` image and local API at `http://localhost:5048`.
- Same count of API/Worker instances (normally one of each), same configuration (`Development` vs `Release`, OTLP metrics/traces, Console Exporter, logging) and no application restart between repeated runs unless documented.
- Same SQL/RabbitMQ/Kafka Docker environment and monitoring settings. Keep Prometheus/Grafana running if they were running for Run 1. Monitor for unusual CPU, memory or disk pressure; no need to reduce the normal stack.
- Same warm-up methodology and test-data type; **new conference and session for every run**. Each new session has capacity 100 and starts with `ReservedCount=0`.
- No other performance workload or concurrent integration-test suite while measurements run.

## Procedure — each additional run

1. Keep Registration API, Allocation Worker, Analytics Worker and local SQL/RabbitMQ/Kafka online. Verify `http://localhost:5048/health` returns `Healthy`.
2. In `docs/M4_4_C1_BASELINE_SETUP.http`, issue **01 — Create Conference** and then **02 — Create Session**. These are POSTs; send each once per run. Copy the *new* SessionId from HTTP 02.
3. In **Visual Studio > SQL Server Object Explorer**, run a copy of `docs/M4_4_C1_BASELINE_SEED.sql` with the new SessionId. Check `Capacity=100`, `ReservedCount=0`. **Never seed the same SessionId twice.**
4. Open a separate Visual Studio Developer PowerShell terminal in `C:\work\ConferenceProFlow`; assign the new SessionId:

   ```powershell
   $env:CPF_M44_C1_SESSION_ID='PASTE-NEW-SESSION-GUID-HERE'
   ```

5. Run exactly the same one-line load command:

   ```powershell
   Get-Content .\scripts\performance\registration-baseline-arrival.js -Raw | docker run --rm -i -e "BASE_URL=http://host.docker.internal:5048" -e "SESSION_ID=$env:CPF_M44_C1_SESSION_ID" grafana/k6:2.4.0 run -
   ```

6. After k6 exits, **save its actual terminal summary** outside Git or copy it to your measurement notes. Record `iterations`, `dropped_iterations` (if omitted, do not assert 0 without checking), `cpf_baseline_registrations_accepted`, participant/registration POST error counters, `http_req_failed`, and `cpf_baseline_registration_post_duration_ms` (avg/med/p95/p99). Also record the local start/end time and application settings.
7. Run `docs/M4_4_C1_BASELINE_CHECKS.sql` using the matching SessionId. Change its `@ExpectedAccepted` to the actual accepted count, if not 60. Allow a bounded catch-up interval for asynchronous finalization/Analytics: repeat **SELECTs only**. Never repeat k6 POSTs against this session. Capture SQL Total/Pending/Confirmed/Rejected, ReservedCount and Mean/P50/P95/P99/Max latency.
8. Record Grafana backlog and oldest-pending-message *observations* (if telemetry was enabled); do not claim a true peak based on sparse gauge snapshots.
9. Repeat steps 1–8 once more with **another fresh session**.
10. In `docs/M4_4_C2_COMPARE_RUNS.sql`, fill the three *distinct* SessionIds and execute in SQL Server Object Explorer. The first result set checks business consistency and Analytics catch-up; the second compares finalization timing by run. Transcribe k6 HTTP latency and dropped iterations into `docs/M4_4_C2_RESULTS_TEMPLATE.md` or your local results note.

## Minimum data-quality gate before higher rates

- The offered profile actually ran: approx. 60 scheduled arrivals/run, `dropped_iterations = 0`, no unexpected HTTP failures and accepted count matches SQL Registration total. If any gate fails, mark that run **incomplete** and diagnose rather than silently treating it as representative.
- `Pending=0`, `Rejected=0`, `Confirmed=accepted` (capacity 100) and `ReservedCount=Confirmed<=100` after catch-up. Analytics totals/events agree after catch-up.
- SQL finalization sample count matches finalized registrations. Record finalization distribution and HTTP POST distribution **separately**.
- For comparison of performance, describe variation in median and p95 across three runs. With roughly 60 observations per run, especially p99 is noisy; do not make formal SLO claims or extrapolate maximum throughput.
- If one run is a cold start or exporters/logging changed, **mark it as a different configuration**; do not compare its latency as if conditions were identical.
- Preserve the original output and note any anomalous Kafka coordinator errors or retry spikes. Investigate reproducible anomalies before scaling load.

## Reporting

Use `docs/M4_4_C2_RESULTS_TEMPLATE.md` to record numbers. Keep the unredacted raw run results outside Git if they contain machine paths or private local details. Repository documentation can contain anonymized environment information and aggregate metrics.

**Next:** M4.4D — controlled increasing offered rates, only after the comparison is understood.
