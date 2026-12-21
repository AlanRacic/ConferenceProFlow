# ConferenceProFlow

[![.NET CI](https://github.com/AlanRacic/ConferenceProFlow/actions/workflows/dotnet-ci.yml/badge.svg?branch=master)](https://github.com/AlanRacic/ConferenceProFlow/actions/workflows/dotnet-ci.yml)

**What happens when 100 people request the last 10 seats?** ConferenceProFlow accepts registrations asynchronously, protects session capacity in SQL Server and delivers a final decision to each applicant through the registration API.

**[Explore the interactive simulation](https://alanracic.github.io/ConferenceProFlow/)** · [Run the local demo](#run-the-local-demo) · [Inspect the concurrency test](tests/ConferenceProFlow.Allocation.IntegrationTests/Processing/AllocationConcurrencyIntegrationTests.cs#L153) · [Technical walkthrough](docs/PORTFOLIO_TECHNICAL_OVERVIEW.md)

The browser simulation illustrates six scenarios with sample data. Try **Worker offline** to see a request wait in RabbitMQ, then select **Resume worker**. In **Kafka offline**, the registration is already final while analytics waits. The simulation runs entirely in the browser. The local demo below exercises the actual .NET services.

## Architecture

Three .NET 10 microservices each own a separate SQL Server database. RabbitMQ carries seat requests and decisions. Kafka lets Analytics consume and replay finalized registrations independently.

```mermaid
flowchart LR
    R[Registration API] -->|Request| Q[RabbitMQ]
    Q -->|Deliver request| A[Allocation Worker]
    A -->|Decision| Q
    Q -->|Return decision| R
    R -->|Finalized registration| K[Apache Kafka]
    K --> W[Analytics Worker]
    R --- RD[(Registration DB)]
    A --- AD[(Allocation DB)]
    W --- WD[(Analytics DB)]
```

1. **Accept a request.** The [Registration API](src/ConferenceProFlow.Registration.Api/Features/Registrations/RegistrationEndpoints.cs) saves a `Pending` registration and an outbox message in the same transaction. HTTP `201 Created` confirms receipt. The client can retrieve the decision with `GET /api/registrations/{id}`.
2. **Reserve a seat.** Allocation persists each request in a [SQL inbox](src/ConferenceProFlow.Allocation.Worker/Messaging/Consumers/RegistrationRequestConsumerService.cs) before acknowledging delivery. The [processor](src/ConferenceProFlow.Allocation.Worker/Processing/AllocationProcessingService.cs) commits the inventory change, decision, inbox state and outgoing event together. A stale row version triggers a bounded retry of the decision.
3. **Reconcile the result.** [Registration](src/ConferenceProFlow.Registration.Api/Infrastructure/Inbox/AllocationResultReconciliationService.cs) records the incoming decision, sets the status to `Confirmed` or `Rejected` and writes the analytics outbox event atomically.
4. **Update analytics.** The [Analytics Worker](src/ConferenceProFlow.Analytics.Worker/Application/Processing/AnalyticsEventProcessingService.cs) deduplicates events and updates its SQL projection before the consumer commits Kafka offsets.

Delivery is **at least once**. Idempotent processing and local transactions allow the services to converge without a distributed transaction.

## What the tests and measurements show

| Scenario | Observed result | Evidence |
|---|---|---|
| Limited capacity | 100 inbox requests, up to 8 concurrent processors, 10 confirmations and 90 rejections | [SQL concurrency test](tests/ConferenceProFlow.Allocation.IntegrationTests/Processing/AllocationConcurrencyIntegrationTests.cs#L153) |
| Duplicate delivery | Repeated delivery of the same message creates one inbox record | [Inbox tests](tests/ConferenceProFlow.Allocation.IntegrationTests/Persistence/InboxReceiveIntegrationTests.cs) |
| Allocation outage | A fourth request stayed pending and was rejected after recovery without resubmission | [Local Kubernetes validation](docs/M5_5_KUBERNETES_VALIDATION_REPORT.md) |
| Kafka outage | The publisher recorded the failure and retried the same event after restart | [Outbox integration tests](tests/ConferenceProFlow.Registration.IntegrationTests/Messaging/KafkaAnalyticsOutboxPublisherIntegrationTests.cs) |
| Regression suite | 424 tests passed across five test projects, with no failures or skips at commit `5d7fa0f` | [GitHub Actions run 73](https://github.com/AlanRacic/ConferenceProFlow/actions/runs/50279644639) |

**Performance investigation.** At five offered registrations per second, the sampled peak Registration Outbox backlog fell from about 47 rows to 6 after the publisher began polling immediately after successful full batches. End-to-end finalization P95 moved only from roughly 26.5 s to 25–26 s, short of the 30% target. The [local k6 experiment](docs/M4_5_FINAL_VALIDATION_REPORT.md) retained one run per configuration and rate. These observations do not establish production throughput.

## Run the local demo

The [PowerShell script](scripts/demo/Invoke-AllocationDemo.ps1) creates a conference, a two-seat session and three participants. It provisions the session inventory, submits three registrations, polls their status and verifies the reserved count in SQL Server.

### First-time setup

Use .NET 10 SDK, PowerShell 7.3 or later and Docker Desktop with Linux containers. Run commands from the repository root in separate terminals as indicated. The basic demo uses SQL Server and RabbitMQ. Kafka, Analytics and Kubernetes are optional.

1. Follow [local setup](docs/LOCAL_DEVELOPMENT.md) to create a private `.env` from `.env.example` and configure User Secrets for Registration and Allocation. Use only local development databases. Trust the ASP.NET Core development certificate for localhost.
2. Start the default infrastructure and wait for SQL Server and RabbitMQ to accept connections.

   ```powershell
   docker compose --env-file .env -f infrastructure/compose.yaml up -d
   ```

3. Apply the existing EF Core migrations for both databases using the [development guide](docs/LOCAL_DEVELOPMENT.md). Enable the five hosted services listed in the [allocation walkthrough](docs/ALLOCATION_E2E_DEMO.md). The script replaces the manual HTTP and SQL seed steps.

### Start the services

**Terminal 1 — Registration API**

```powershell
dotnet run --project src/ConferenceProFlow.Registration.Api --launch-profile https
```

**Terminal 2 — Allocation Worker**

```powershell
dotnet run --project src/ConferenceProFlow.Allocation.Worker
```

**Terminal 3 — Check connectivity**

```powershell
pwsh -NoProfile -File ./scripts/demo/Invoke-AllocationDemo.ps1
```

The check verifies the SQL tables, the RabbitMQ node and API health at `https://localhost:7217/health`. The next command verifies worker processing.

**Run once after the checks pass**

```powershell
pwsh -NoProfile -File ./scripts/demo/Invoke-AllocationDemo.ps1 -Run
```

Expected output:

```text
PASS: 2 confirmed, 1 rejected, 0 pending. SQL inventory: 2/2 reserved.
```

Any of the three participants may receive the rejection. Each run creates new records and leaves them in place, including after partial failure. On timeout, check the printed registration URLs and worker logs before starting another run.

Stop both .NET processes with `Ctrl+C`. To stop the infrastructure while keeping the data, run

```powershell
docker compose --env-file .env -f infrastructure/compose.yaml stop
```

## Build and test

The xUnit integration tests use isolated Testcontainers. Docker must be running. The demo services can stay stopped. To limit simultaneous containers, use the [per-project test commands](docs/TESTING_RESOURCE_CONSTRAINED.md).

```powershell
dotnet tool restore
dotnet restore ConferenceProFlow.slnx
dotnet build ConferenceProFlow.slnx --configuration Release --no-restore
dotnet test ConferenceProFlow.slnx --configuration Release --no-build --verbosity normal
```

[.NET CI](.github/workflows/dotnet-ci.yml) audits dependencies and retains test reports. A [separate Pages workflow](.github/workflows/demo-pages.yml) validates the [standalone simulation](demo/index.html) and publishes only its HTML file from `master`.

## Explore further

| Area | Guides |
|---|---|
| Service boundaries and design decisions | [Architecture](docs/ARCHITECTURE.md) · [Messaging](docs/MESSAGING_DESIGN.md) · [Code map](docs/PORTFOLIO_TECHNICAL_OVERVIEW.md) |
| Kafka and analytics | [Local Kafka](docs/KAFKA_LOCAL_DEVELOPMENT.md) · [Live projection](docs/ANALYTICS_E2E_DEMO.md) · [Isolated replay](docs/KAFKA_REPLAY_E2E_DEMO.md) |
| Observability | [OpenTelemetry and Jaeger](docs/OBSERVABILITY_E2E_RUNBOOK.md) · [Prometheus and Grafana](docs/M4_3_PROMETHEUS_GRAFANA_LOCAL.md) |
| Local Kubernetes | [Deployment runbook](docs/M5_6_KUBERNETES_RUNBOOK.md) · [Recovery checks](docs/M5_5B_KUBERNETES_RECOVERY_AND_ROLLOUT.md) |
| Delivery | [Configuration review](docs/M6_3_SECURITY_CONFIGURATION_DEPENDENCY_REVIEW.md) · [Reproducibility](docs/M6_4_DELIVERY_REPRODUCIBILITY.md) · [Release validation](docs/M6_6_FINAL_RELEASE_VALIDATION.md) |

## Scope and limitations

- The backend runs in a trusted local environment. Keep it private. Public deployment would require authentication, authorization, managed secrets and production TLS.
- The demo seeds inventory explicitly. A missing inventory record leaves the request waiting for provisioning.
- Local SQL databases share one server. Kubernetes validation used one replica per application with `Recreate`. High availability and horizontal scaling remain unverified.
- Replay uses the Analytics Worker with a separate database and consumer group. Snapshots cover only retained Kafka records.

[MIT license](LICENSE.txt)
