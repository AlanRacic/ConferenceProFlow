# ConferenceProFlow — M4.5B controlled before/after measurement runbook

**Status:** protocol prepared; measurements not yet collected.  
**Branch:** `feature/adaptive-outbox-polling`  
**Design:** [M4_5_OPTIMIZATION_DESIGN.md](M4_5_OPTIMIZATION_DESIGN.md).

## 1. Freeze the experiment

Use the existing M4.4 D1 and D2 JS workloads unchanged. D1 = 2 offered registration iterations/s, 60 s, capacity 250, preallocated/max VUs 12/20. D2 = 5/s, 60 s, capacity 500, preallocated/max VUs 20/32. Both use `constant-arrival-rate`, a 30 s graceful stop, 15 s HTTP timeout, one participant POST and one registration POST per successful iteration, no client retries or status polling. Use `grafana/k6:2.4.0`. This is not a measurement of HTTP requests/s or maximum sustained throughput.

Measure in order BEFORE-2RPS-01, BEFORE-5RPS-01, BEFORE-2RPS-02, BEFORE-5RPS-02, BEFORE-2RPS-03, BEFORE-5RPS-03. Repeat the same sequence with AFTER labels after M4.5C/D. First validate capture on the first pair; keep both as formal samples if the protocol and gates are satisfied. Do not select only favorable runs. Stop on unexpected error, save evidence and diagnose; any replacement uses a new session and a distinct label (e.g. BEFORE-2RPS-01-R1). Record invalid runs and why. Never rerun load on an existing session.

Keep the same laptop, SDK, Docker images, runtime configuration, service flags, logging/tracing/metrics settings, one instance of each app and warm-up protocol. No integration tests or heavy unrelated workloads during measurement. Preserve local databases/volumes; dataset growth is a confounder to record, not a reason to delete data. No C# changes until the BEFORE series is complete.

## 2. Capture environment and source identity (once per version)

In Visual Studio Developer PowerShell, from `C:\work\ConferenceProFlow`:

```powershell
$evidence = 'C:\work\ConferenceProFlow-M4.5-evidence'; New-Item -ItemType Directory -Force -Path $evidence | Out-Null; $phase = 'BEFORE'
```

The evidence folder is **outside** the repository. Create a version-specific environment record (do not overwrite a prior record; use a new suffix if restarting the experiment):

```powershell
$environmentFile = Join-Path $evidence ('environment-' + $phase + '-' + (Get-Date -Format 'yyyyMMdd-HHmmss') + '.txt'); & { 'UTC'; [DateTimeOffset]::UtcNow.ToString('o'); 'HEAD'; git rev-parse HEAD; 'MASTER'; git rev-parse master; 'STATUS'; git status --short --branch --untracked-files=all; 'RUNTIME DIFF FROM MASTER'; git --no-pager diff --stat master -- src tests scripts infrastructure; 'SDK'; dotnet --info; 'HOST'; Get-CimInstance Win32_Processor | Select-Object Name,NumberOfCores,NumberOfLogicalProcessors; Get-CimInstance Win32_ComputerSystem | Select-Object TotalPhysicalMemory; Get-CimInstance Win32_OperatingSystem | Select-Object Caption,Version; 'DOCKER'; docker version; docker compose version; docker context show; 'WORKLOAD HASHES'; Get-FileHash .\scripts\performance\registration-load-2rps.js, .\scripts\performance\registration-load-5rps.js -Algorithm SHA256 } | Out-String -Width 240 | Tee-Object -FilePath $environmentFile
```

For BEFORE, HEAD must point to the merged M4.4 baseline (or an explicitly documented docs-only descendant), and no runtime changes may exist. Inspect untracked files too; the diff stat alone does not include them. Recheck the publisher constants and the unconditional delay in `src/ConferenceProFlow.Registration.Api/Infrastructure/Outbox/OutboxPublisherService.cs`. No application settings or secrets should be dumped. For AFTER, record the new SHA and review the intended runtime diff.

## 3. Start the same local stack

Start Docker Desktop. In a Developer PowerShell terminal at the repository root:

```powershell
docker compose --env-file .env -f infrastructure/compose.yaml --profile kafka up -d
```

```powershell
docker compose -f infrastructure/compose.metrics.yaml up -d
```

```powershell
docker pull grafana/k6:2.4.0
```

Pull the pinned tag before the measured run, not during it. Retain the same image IDs for AFTER (do not pull newer images then). Verify the existing k6 image identity and infrastructure image names/IDs; append to the environment record:

```powershell
& { docker compose --env-file .env -f infrastructure/compose.yaml --profile kafka images; docker compose -f infrastructure/compose.metrics.yaml images; docker image inspect grafana/k6:2.4.0 --format '{{.Id}}'; docker run --rm grafana/k6:2.4.0 version } | Out-String -Width 240 | Tee-Object -FilePath $environmentFile -Append
```

Start one instance of each app in three **separate** VS Developer PowerShell terminals. Use the same Development/default `dotnet run` launch configuration as M4.4 D2 for both versions. Existing valid User Secrets are assumed. These commands mirror the M4.4 D2 runbook.

Registration API:

```powershell
$env:ASPNETCORE_ENVIRONMENT='Development'; $env:Observability__Metrics__Enabled='true'; $env:Observability__Metrics__Otlp__Enabled='true'; $env:Observability__Metrics__Otlp__Endpoint='http://127.0.0.1:9090/api/v1/otlp/v1/metrics'; $env:OutboxPublisher__Enabled='true'; $env:AllocationResultConsumer__Enabled='true'; $env:KafkaAnalyticsPublisher__Enabled='true'; $env:Kafka__BootstrapServers='127.0.0.1:9092'; dotnet run --project src/ConferenceProFlow.Registration.Api/ConferenceProFlow.Registration.Api.csproj
```

Allocation Worker:

```powershell
$env:DOTNET_ENVIRONMENT='Development'; $env:Observability__Metrics__Enabled='true'; $env:Observability__Metrics__Otlp__Enabled='true'; $env:Observability__Metrics__Otlp__Endpoint='http://127.0.0.1:9090/api/v1/otlp/v1/metrics'; $env:RabbitMqConsumer__Enabled='true'; $env:AllocationInboxProcessor__Enabled='true'; $env:AllocationOutboxPublisher__Enabled='true'; dotnet run --project src/ConferenceProFlow.Allocation.Worker/ConferenceProFlow.Allocation.Worker.csproj
```

Analytics Worker:

```powershell
$env:DOTNET_ENVIRONMENT='Development'; $env:Observability__Metrics__Enabled='true'; $env:Observability__Metrics__Otlp__Enabled='true'; $env:Observability__Metrics__Otlp__Endpoint='http://127.0.0.1:9090/api/v1/otlp/v1/metrics'; $env:AnalyticsReplay__Enabled='false'; $env:AnalyticsKafkaConsumer__Enabled='true'; $env:AnalyticsKafkaConsumer__ObserveOnly='false'; $env:AnalyticsKafkaConsumer__BootstrapServers='127.0.0.1:9092'; $env:AnalyticsKafkaConsumer__GroupId='conferenceproflow.analytics.v1'; dotnet run --project src/ConferenceProFlow.Analytics.Worker/ConferenceProFlow.Analytics.Worker.csproj
```

Health: `http://localhost:5048/health` -> Healthy. Prometheus: `http://127.0.0.1:9090/-/ready`. Grafana: `http://127.0.0.1:3000`, dashboard `ConferenceProFlow | M4.3 Metrics Overview`. Verify worker startup and no unexpected errors; API health alone does not establish distributed readiness. Use the same effective tracing settings in both versions; no extra Jaeger stack is required by this metrics-only workload, but record any running exporter/collector and effective settings. Verify no unrelated due backlog and no other traffic; investigate any nonzero or unavailable gauge before assuming a clean starting state.

In a **fourth** Developer PowerShell terminal (measurement terminal), set `$evidence` again (terminal variables are not shared). Before each run, execute the existing read-only health smoke script, confirm exit code zero, then allow 60 s of quiet time after the new session is seeded and prior processing has drained. This is a fixed health/idle warm-up, not a full business-path warm-up; first-run effects remain possible. Keep the three app processes running between runs and reproduce this startup/run sequence for AFTER. Record deviations and background load.

```powershell
Get-Content .\scripts\performance\health-smoke.js -Raw | docker run --rm -i -e 'BASE_URL=http://host.docker.internal:5048' grafana/k6:2.4.0 run -
```

```powershell
$LASTEXITCODE
```

## 4. Create a fresh session per run

| Profile | HTTP setup | Allocation seed | Post-run checks | Workload |
| --- | --- | --- | --- | --- |
| 2/s | `M4_4_D1_LOAD_SETUP.http` | `M4_4_D1_LOAD_SEED.sql` | `M4_4_D1_LOAD_CHECKS.sql` | `registration-load-2rps.js` |
| 5/s | `M4_4_D2_LOAD_SETUP.http` | `M4_4_D2_LOAD_SEED.sql` | `M4_4_D2_LOAD_CHECKS.sql` | `registration-load-5rps.js` |

In VS open the appropriate `docs/*.http`; Send Request 01 and then 02 exactly once. Use the `id` of the session returned by request 02 (not `conferenceId`). To avoid transcription errors, capture the ID once in the measurement terminal. Run the following single line, adapting only label and rate for each run. After the prompt appears, copy the exact session ID from the HTTP response, paste into the prompt, and press Enter. Do not read the ID from a screenshot.

```powershell
$evidence = 'C:\work\ConferenceProFlow-M4.5-evidence'; $label = 'BEFORE-2RPS-01'; $rate = 2; $session = $null; $session = ([guid]((Read-Host 'Paste session id from HTTP response 02').Trim())).ToString(); Write-Host "SessionId=$session"
```

If conversion fails, stop and capture the ID again. Generate a temporary copy of the appropriate existing seed query in the clipboard, using that same `$session`:

```powershell
if (-not $session -or $rate -notin @(2,5)) { throw 'Set the fresh session and rate first.' }; $profile = if ($rate -eq 2) { 'D1' } else { 'D2' }; Set-Clipboard -Value ((Get-Content ".\docs\M4_4_${profile}_LOAD_SEED.sql" -Raw -ErrorAction Stop).Replace('PASTE-FRESH-SESSION-GUID-HERE', $session))
```

In SQL Server Object Explorer -> local `ConferenceProFlowAllocation` -> New Query, immediately paste the clipboard query, verify the ID and expected capacity, then execute once. This is the existing intentional INSERT for a new session. Do not copy anything else to the clipboard before pasting. Do not edit the tracked seed file. Confirm capacity 250 or 500 and ReservedCount=0.

Next, generate the read-only preflight query with the identical session and rate:

```powershell
if (-not $session -or $rate -notin @(2,5)) { throw 'Set the fresh session and rate first.' }; Set-Clipboard -Value ((Get-Content .\docs\M4_5_PREFLIGHT_CHECKS.sql -Raw -ErrorAction Stop).Replace('PASTE-FRESH-SESSION-GUID-HERE', $session).Replace('DECLARE @Rate int = 0;', "DECLARE @Rate int = $rate;"))
```

In SQL Server Object Explorer -> local `ConferenceProFlowRegistration` -> New Query, paste the clipboard query and execute. Require `PreflightResult=PASS`, one Registration session, one matching inventory, correct capacity, zero reserved and zero registrations. Save the result with run evidence. Stop on failure; never launch k6 with a failing preflight. A PASS is not proof of broker or worker readiness, nor does it allow reusing a previously attempted session. Keep the existing health smoke, drained-backlog and 60 s quiet interval checks before k6. Do not generate other traffic. Save the session ID in the local record before starting k6. The clipboard approach does not edit any project source files or execute SQL itself.

## 5. Capture k6 output and exact exit status

Keep `$label`, `$rate` and `$session` from section 4 in the same measurement terminal. Do not overwrite them with placeholders. A unique timestamped folder prevents overwriting previous evidence. Execute the following only after successful preflight, once per attempt.

```powershell
if (-not $session -or $rate -notin @(2,5)) { throw 'Set the fresh session and rate first.' }; $session = ([guid]$session).ToString(); $script = ".\scripts\performance\registration-load-${rate}rps.js"; $runDir = Join-Path $evidence ($label + '-' + (Get-Date -Format 'yyyyMMdd-HHmmss')); New-Item -ItemType Directory -Path $runDir -ErrorAction Stop | Out-Null; Copy-Item .\docs\M4_5_RUN_RECORD_TEMPLATE.md (Join-Path $runDir 'run-record.md'); @("Label=$label", "Rate=$rate", "SessionId=$session", "HEAD=$(git rev-parse HEAD)") | Set-Content (Join-Path $runDir 'run-metadata.txt')
```

Run the following single line only when the session is seeded and the quiet interval has elapsed. It preserves the original workload and captures combined stdout/stderr. Native command exit code is read immediately after the pipeline; do not run another native command first. If interrupted, retain partial log and mark the run interrupted. Terminal display escape sequences may remain in the text log.

```powershell
$started = [DateTimeOffset]::UtcNow; "StartedUtc=$($started.ToString('o'))" | Add-Content (Join-Path $runDir 'run-metadata.txt'); Get-Content $script -Raw | docker run --rm -i -e 'BASE_URL=http://host.docker.internal:5048' -e "SESSION_ID=$session" grafana/k6:2.4.0 run - 2>&1 | Tee-Object -FilePath (Join-Path $runDir 'k6-output.txt'); $k6Exit = $LASTEXITCODE; $ended = [DateTimeOffset]::UtcNow; @("EndedUtc=$($ended.ToString('o'))", "ExitCode=$k6Exit") | Add-Content (Join-Path $runDir 'run-metadata.txt'); Write-Host "k6 exit=$k6Exit; evidence=$runDir"
```

Save the actual `iterations`, `dropped_iterations`, `cpf_m44d1_registrations_accepted` or `cpf_m44d2_registrations_accepted`, `http_req_failed`, iteration success, participant/registration errors and registration POST trend (avg, med, p95, p99, count). k6 displays duration with units; normalize to ms in the record. A metric not printed must be explicitly noted as not emitted; rely on threshold status only for its actual meaning, not invented counts. Nonzero exit or failed threshold = unsuccessful run; preserve evidence and investigate before continuing. Record any mismatch between started/completed/accepted; 120/300 are targets, not forced counts.

## 6. Observe catch-up (fixed 180 s budget)

Immediately after k6 finishes, read the accepted counter. In SQL Server Object Explorer -> `ConferenceProFlowRegistration` -> New Query, paste the matching existing `M4_4_D1_LOAD_CHECKS.sql` or `M4_4_D2_LOAD_CHECKS.sql`. Set the GUID and `@ExpectedAccepted` to the actual k6 accepted count in the query editor. Execute immediately and repeat approximately every 5 s until the full checks pass or 180 s from `EndedUtc` has elapsed. Keep track of actual observation timestamps; manual cadence is approximate. Never repeat the load or seed. Do not reset data.

Required: total=confirmed=accepted; Pending=Rejected=0; capacity correct; ReservedCount=confirmed; all four messaging total/published or processed counts match accepted; Analytics stats and processed count match accepted; all finalized sample counts match accepted. Review logs and Grafana for unexpected retry, quarantine, failures or duplicate business effects. Save each run's final SQL results (screenshots or exported result tables) and first observation at which business and Analytics checks pass. Record elapsed seconds since k6 end, not a claimed exact completion timestamp. If first observation occurs after 180 s, the deadline was not demonstrated even if final data are correct. If budget exceeded, mark unsuccessful/unknown and continue read-only investigation separately. All backlogs must drain before the next test.

For a quick record of the observation time in the fourth terminal, after confirming all checks:

```powershell
$observed = [DateTimeOffset]::UtcNow; @("CatchUpObservedUtc=$($observed.ToString('o'))", "CatchUpObservedSeconds=$([math]::Round(($observed-$ended).TotalSeconds,1))") | Add-Content (Join-Path $runDir 'run-metadata.txt')
```

If recording time is delayed, document the delay and actual observation; do not fabricate precision.

## 7. Capture Grafana and environment observations

Use an absolute dashboard range from the recorded start to the catch-up observation plus a fixed 60 s tail to allow metric export. If catch-up is not observed within budget, use the 180 s deadline for the measured window and save later recovery separately. Capture the pending rows and oldest age panels per pipeline, finalization and HTTP panels, publisher outcomes/duration, Allocation and Analytics/Kafka signals. Identify the Registration RabbitMQ series in the legend. Record sampled peak, oldest age and final backlog, not an instantaneous maximum. A missing series is not zero. Preserve screenshots with time range and units visible. Existing 10-minute rate/histogram windows overlap nearby runs; treat them as operational context only, not isolated per-session quantiles. SQL and k6 are primary sources for comparative percentiles. Note Task Manager CPU/memory and Docker Desktop resource observations, if available; these are sampled observations, not a continuous profile. Record exporter/worker warnings and any background workload. No new measured run until the current run is drained and captures are complete.

## 8. Stage timings for each matched pair

After the first 2/s and 5/s runs finish, open `docs/M4_4_E2_STAGE_TIMING.sql` in a Registration New Query editor. Set `@D1Text` to the fresh 2/s session and `@D2Text` to the fresh 5/s session. Execute the previously corrected read-only script. Save both result grids in the evidence folders; repeat for pair 02 and pair 03. The `D1 - 2/s` and `D2 - 5/s` labels refer to offered load, not version; identify each actual run in the record. Check coverage and per-stage sample counts, and record stage 01 creation-to-RabbitMQ-publication P95 and all stage distributions. Do not combine overlapping stages or add percentiles. SQL durations are ms. Use SQL load-check script for finalization P99 (E2 has no P99). Missing/negative intervals must be investigated, not replaced with zeros.

## 9. Review gate

Fill the per-run record locally. Provide first pair evidence for capture review before collecting pairs 02 and 03. After all six valid BEFORE runs, produce a sanitized aggregate report in a later step, with individual runs, medians of per-run P95s and ranges. Freeze before values before coding the optimization. Compare with the acceptance criteria in the design; do not use old M4.4 as formal denominator. AFTER must repeat the same protocol and retain raw evidence. If baseline runs fail gates or are noisy, investigate before implementation; document all attempts. No secrets, local raw evidence folder, SQL GUID substitutions, or build outputs in Git. No schema changes and no source modifications in M4.5B.
