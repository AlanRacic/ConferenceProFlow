# M5.4 — Local Kubernetes application deployment

**Status:** implementation package; runtime verification pending. M5.3 data infrastructure has been reported operational. Use Docker Desktop context only. No application source changes, no new migrations, no new packages.

## Design

The three application images created in M5.2 are consumed with `imagePullPolicy: Never`. Each service has one replica, a Recreate strategy, non-root security context, a disabled service account token, a 60-second termination grace period, and initial CPU/memory requests and limits. These are development defaults, not measured capacity. Recreate avoids normal rolling-update overlap but does not guarantee distributed fencing (e.g. forced deletion). Do not scale background consumers/publishers to multiple replicas yet.

Registration uses a ClusterIP service at `registration:8080`. All applications use `sqlserver:1433`; Registration and Allocation use `rabbitmq:5672` and vhost `conferenceproflow`; Registration and Analytics use `kafka:19092`, topic `conferenceproflow.registration-finalized.v1`. The live Analytics group is `conferenceproflow.analytics.v1` on the separate Kubernetes broker. Replay stays disabled. Optional telemetry exporters stay out of this deployment; metrics are disabled. The API `/health` is a basic process/HTTP signal, not a SQL or broker readiness guarantee. Workers currently have no HTTP health endpoints; their Kubernetes Ready status only indicates container startup. Business readiness is validated separately in M5.5.

The runtime Secret contains three connection strings, referenced individually by the respective deployment. RabbitMQ credentials reference the M5.3 infrastructure Secret. SQL `sa` and trusted local server certificates are development-only compromises; no external access or production-grade secret storage/authorization is claimed.

## 1. Preconditions

Keep M5.3 StatefulSets running, Compose services and host .NET applications stopped. Use the existing `feature/k8s-data-infrastructure` branch for the combined M5.3–M5.4 PR. Create a separate M5.4 issue. Check `kubectl --context docker-desktop -n conferenceproflow get statefulsets,pods,pvc,job`, ensure all three statefulsets are 1/1, PVCs Bound and topic job Complete. Check local images with `docker image ls conferenceproflow/*`.

## 2. Migration access (terminal 1)

```powershell
kubectl --context docker-desktop -n conferenceproflow port-forward --address 127.0.0.1 service/sqlserver 15433:1433
```

Keep this terminal open; verify `Forwarding from 127.0.0.1:15433 -> 1433`. Stop if it cannot bind. The Compose server uses a different port (14333); never point this operation there.

## 3. Apply existing migrations (fresh terminal 2)

Run from the repository root. Do not edit User Secrets or paste actual passwords. Use only a newly opened, disposable PowerShell terminal. The following retrieves the existing Kubernetes Secret without printing it and prepares temporary environment variables for EF design-time configuration. Run the entire line once.

```powershell
$encoded = kubectl --context docker-desktop -n conferenceproflow get secret conferenceproflow-infrastructure -o 'jsonpath={.data.MSSQL_SA_PASSWORD}'; if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($encoded)) { throw 'Infrastructure Secret unavailable' }; $password = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($encoded)); $b = [System.Data.Common.DbConnectionStringBuilder]::new(); $b['Server']='127.0.0.1,15433'; $b['User ID']='sa'; $b['Password']=$password; $b['Encrypt']='True'; $b['TrustServerCertificate']='True'; $b['Database']='ConferenceProFlowRegistration'; $env:ConnectionStrings__RegistrationDb=$b.ConnectionString; $b['Database']='ConferenceProFlowAllocation'; $env:ConnectionStrings__AllocationDb=$b.ConnectionString; $b['Database']='ConferenceProFlowAnalytics'; $env:ConnectionStrings__AnalyticsDb=$b.ConnectionString; $env:ASPNETCORE_ENVIRONMENT='Production'; $env:DOTNET_ENVIRONMENT='Production'; $env:AnalyticsReplay__Enabled='false'; $env:AnalyticsKafkaConsumer__Enabled='false'; $env:OutboxPublisher__Enabled='false'; $env:AllocationResultConsumer__Enabled='false'; $env:KafkaAnalyticsPublisher__Enabled='false'; $env:RabbitMqConsumer__Enabled='false'; $env:AllocationInboxProcessor__Enabled='false'; $env:AllocationOutboxPublisher__Enabled='false'; Remove-Variable encoded,password,b; Write-Host 'Temporary Kubernetes migration configuration ready (15433).'
```

```powershell
dotnet tool restore
```

Run one command at a time. **Before each database update**, `dbcontext info` must show data source `127.0.0.1,15433` and the matching database name. If it does not, STOP; do not execute the update or override guards. Each update must succeed before the next.

### Registration

```powershell
dotnet ef dbcontext info --project src/ConferenceProFlow.Registration.Api --startup-project src/ConferenceProFlow.Registration.Api --context RegistrationDbContext --configuration Release
```

```powershell
dotnet ef database update --project src/ConferenceProFlow.Registration.Api --startup-project src/ConferenceProFlow.Registration.Api --context RegistrationDbContext --configuration Release
```

### Allocation

```powershell
dotnet ef dbcontext info --project src/ConferenceProFlow.Allocation.Worker --startup-project src/ConferenceProFlow.Allocation.Worker --context AllocationDbContext --configuration Release
```

```powershell
dotnet ef database update --project src/ConferenceProFlow.Allocation.Worker --startup-project src/ConferenceProFlow.Allocation.Worker --context AllocationDbContext --configuration Release
```

### Analytics

```powershell
dotnet ef dbcontext info --project src/ConferenceProFlow.Analytics.Worker --startup-project src/ConferenceProFlow.Analytics.Worker --context AnalyticsDbContext --configuration Release
```

```powershell
dotnet ef database update --project src/ConferenceProFlow.Analytics.Worker --startup-project src/ConferenceProFlow.Analytics.Worker --context AnalyticsDbContext --configuration Release
```

The existing Analytics design-time factory reads environment variables after User Secrets; replay mode must be false. Do not provision replay in this live deployment. No `migrations add`, `database drop` or automatic startup migrations.

After migrations, remove the temporary connection strings and close terminal 2 (all other environment overrides are then discarded):

```powershell
Remove-Item Env:ConnectionStrings__RegistrationDb,Env:ConnectionStrings__AllocationDb,Env:ConnectionStrings__AnalyticsDb -ErrorAction SilentlyContinue; Write-Host 'Temporary connection strings removed; close this terminal.'
```

## 4. SQL verification (Visual Studio SQL Server Object Explorer)

While terminal 1 is forwarding, connect to `127.0.0.1,15433` using SQL Server authentication, `sa`, the local M5.3 password, and Trust Server Certificate. Do not change the existing Compose connection at `14333`. Open New Query on master and run [M5_4_SCHEMA_CHECKS.sql](M5_4_SCHEMA_CHECKS.sql). Confirm the three databases ONLINE, relevant tables (Registration: Registrations, OutboxMessages, AllocationResultInboxMessages, AnalyticsOutboxMessages; Allocation: SessionInventories, InboxMessages, Allocations, AllocationOutboxMessages; Analytics: ProcessedAnalyticsEvents, SessionRegistrationStats, QuarantinedAnalyticsEvents), and non-empty migration histories. Save no credentials or secret output. Leave the SQL tunnel open for M5.5 if desired.

## 5. Runtime Secret (fresh terminal)

Create once, after successful migrations. This uses internal service DNS rather than the temporary host tunnel; connection strings are safely constructed, not assembled by raw password interpolation. No secrets written to files or passed as command arguments. If the Secret already exists, stop and check its provenance without displaying values; do not overwrite blindly.

```powershell
$encoded=$null; $password=$null; $b=$null; $secret=$null; try { $encoded=kubectl --context docker-desktop -n conferenceproflow get secret conferenceproflow-infrastructure -o 'jsonpath={.data.MSSQL_SA_PASSWORD}'; if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($encoded)) { throw 'Infrastructure Secret unavailable' }; $password=[Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($encoded)); $b=[System.Data.Common.DbConnectionStringBuilder]::new(); $b['Server']='sqlserver,1433'; $b['User ID']='sa'; $b['Password']=$password; $b['Encrypt']='True'; $b['TrustServerCertificate']='True'; $secret=@{apiVersion='v1';kind='Secret';metadata=@{name='conferenceproflow-app-databases';namespace='conferenceproflow'};type='Opaque';data=@{}}; foreach ($pair in @(@{Key='RegistrationDb';Db='ConferenceProFlowRegistration'},@{Key='AllocationDb';Db='ConferenceProFlowAllocation'},@{Key='AnalyticsDb';Db='ConferenceProFlowAnalytics'})) { $b['Database']=$pair.Db; $secret.data[$pair.Key]=[Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($b.ConnectionString)) }; $secret | ConvertTo-Json -Depth 6 -Compress | kubectl --context docker-desktop create -f -; if ($LASTEXITCODE -ne 0) { throw 'App Secret creation failed; do not overwrite existing credentials' } } finally { Remove-Variable encoded,password,b,secret,pair -ErrorAction SilentlyContinue }
```

```powershell
kubectl --context docker-desktop -n conferenceproflow get secret conferenceproflow-app-databases
```

Expect Opaque with 3 data keys.

## 6. Deploy applications

```powershell
kubectl --context docker-desktop apply --dry-run=server -f infrastructure/k8s/apps
```

```powershell
kubectl --context docker-desktop apply -f infrastructure/k8s/apps
```

```powershell
kubectl --context docker-desktop -n conferenceproflow rollout status deployment/registration --timeout=180s
```

```powershell
kubectl --context docker-desktop -n conferenceproflow rollout status deployment/allocation --timeout=180s
```

```powershell
kubectl --context docker-desktop -n conferenceproflow rollout status deployment/analytics --timeout=180s
```

```powershell
kubectl --context docker-desktop -n conferenceproflow get deployments,pods,svc
```

Expect 1/1 each and no repeated restarts. Inspect startup logs separately, and check errors, broker connectivity and enabled background services (not merely pod Running):

```powershell
kubectl --context docker-desktop -n conferenceproflow logs deployment/registration --tail=50
```

```powershell
kubectl --context docker-desktop -n conferenceproflow logs deployment/allocation --tail=50
```

```powershell
kubectl --context docker-desktop -n conferenceproflow logs deployment/analytics --tail=50
```

If rollout fails, use `kubectl --context docker-desktop -n conferenceproflow get pods` then `describe pod <actual-name>` and logs. Do not dump Secrets or delete PVCs.

## 7. API smoke and database access (separate terminal)

```powershell
kubectl --context docker-desktop -n conferenceproflow port-forward --address 127.0.0.1 service/registration 18080:8080
```

Keep terminal open. From a different terminal:

```powershell
Invoke-RestMethod http://127.0.0.1:18080/health
```

```powershell
Invoke-RestMethod http://127.0.0.1:18080/api/conferences
```

Health should be Healthy; GET should succeed (may be empty). Health alone is not proof of SQL access; GET is a basic Registration database read, not a complete business flow. The deployment uses Production, so OpenAPI is not exposed and HTTP is local-only. M5.5 will run the capacity-2 end-to-end business scenario and examine the actual outcome, plus safe restart/rollout behavior. Do not seed or create registration requests yet.

## 8. Review

`git diff --check` and `git status --short --branch --untracked-files=all`. Commit only declarative manifests and documentation; no secret values or generated credentials. M5.3/M5.4 combined PR after validation. Keep deployments and infrastructure running for the next step. Do not repeat previous load tests or local full regression solely for these configuration changes. GitHub CI remains a separate gate.

References: [Kubernetes port forwarding](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_port-forward/), [EF Core migrations](https://learn.microsoft.com/en-us/ef/core/managing-schemas/migrations/applying), [existing local development guide](LOCAL_DEVELOPMENT.md).
