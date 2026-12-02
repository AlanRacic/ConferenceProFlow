# M5.5A — Kubernetes end-to-end business validation

**Status:** runbook, execution pending. The M5.4 migration, rollout, SQL schema and API smoke checks were reported successful. This is a bounded functional experiment, not load testing, resilience qualification or a production readiness claim.

## Preconditions

- Docker Desktop Kubernetes context `docker-desktop`, namespace `conferenceproflow`, single replica per Deployment. Keep Kubernetes infrastructure and apps running; Compose and host .NET processes stopped.
- Terminal 1 maintains SQL port-forward `127.0.0.1:15433` to service/sqlserver:1433. Terminal 3 maintains API port-forward `127.0.0.1:18080` to service/registration:8080. Terminal 2 is the command terminal. Do not use the old Compose SQL connection at 14333.
- Check `kubectl --context docker-desktop -n conferenceproflow get deployments,statefulsets,pods` and `Invoke-RestMethod http://127.0.0.1:18080/health`. Healthy is process-level only.
- M5.3 and M5.4 can be merged as their configuration/startup gate; this runbook is a separate M5.5 work item.

## Execution

1. Open [M5_5A_K8S_E2E.http](M5_5A_K8S_E2E.http) in Visual Studio. Set a new alphanumeric runTag before each new attempt; names and email addresses are synthetic. Send 01 and 02 once, verify HTTP 201 and a valid returned ID each time. Keep the same HTTP editor/session for named-response references. Copy the session ID returned by 02. Do not use an older ID.
2. In SQL Server Object Explorer, explicitly select `127.0.0.1,15433` → `ConferenceProFlowAllocation` → New Query. Copy [M5_5A_K8S_E2E_SEED.sql](M5_5A_K8S_E2E_SEED.sql) into that query and replace the placeholder with the ID from step 1. Do not save the modified query over the template. Execute once; require Capacity=2, ReservedCount=0 and PreflightResult=PASS. The script checks the Registration session exists on the same SQL instance and refuses existing inventory or registrations. This manual cross-database diagnostic is not an application runtime dependency. Inventory provisioning remains development-only.
3. Send requests 03–08 individually in order. Verify each returns 201 and an ID; stop on unexpected results. Do not blindly retry POSTs (even after timeout); inspect state first. Keep the same session ID. Requests 06–08 acknowledge acceptance, not confirmation.
4. After the asynchronous pipeline catches up, send GET requests 09–11. Expect two confirmed and one rejected in any order; do not assume the order of allocation decisions from POST order. Repeat GETs only if needed.
5. In SQL Server Object Explorer, choose `127.0.0.1,15433` → `ConferenceProFlowRegistration` → New Query. Copy [M5_5A_K8S_E2E_CHECKS.sql](M5_5A_K8S_E2E_CHECKS.sql), replace the same session ID, and execute. The read-only script returns per-registration status, 20 expected/actual checks and an overall result. If not yet PASS, repeat SELECTs after a short interval (allow up to 120 seconds for this diagnostic; not an SLO). Stop for investigation if still inconsistent. Capture the final results, avoiding credentials. Do not reset inventory, purge brokers, or delete PVCs.

## Expected steady state

Three registrations: 2 Confirmed, 1 Rejected, 0 Pending; 2 seats reserved of 2. Three durable allocation decisions and matching published/processed outbox and inbox counts. Three Analytics processed events, projection 2 confirmed / 1 rejected. These are scoped counts for the fresh session, not a proof of exactly-once transport or exhaustive idempotence. The SQL checks read separate databases without a distributed snapshot, so intermediate differences are expected.

## Evidence and follow-up

Retain the session ID locally for subsequent M5.5B validation, plus HTTP outcomes and SQL PASS evidence. Do not commit credentials or filled local SQL queries. Record actual observed results in the subsequent validation report. Keep all applications, StatefulSets and both tunnels running. M5.5B will exercise a controlled interruption/recovery and single-replica rollout; multi-replica behavior remains unqualified. No repeated k6, full local regression, or observability deployment is required for M5.5A. CI remains a separate PR gate.
