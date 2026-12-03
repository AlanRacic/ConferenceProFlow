# ConferenceProFlow

[![.NET CI](https://github.com/AlanRacic/ConferenceProFlow/actions/workflows/dotnet-ci.yml/badge.svg?branch=master)](https://github.com/AlanRacic/ConferenceProFlow/actions/workflows/dotnet-ci.yml)

### Distributed conference registration and seat allocation in .NET 10

ConferenceProFlow is a production-aware backend portfolio project built around a real conference-management problem: accepting registrations asynchronously, allocating limited seats without overbooking, and maintaining an independent analytics projection even when services or brokers are temporarily unavailable.

Three independently deployed .NET applications communicate through RabbitMQ and Apache Kafka, with service-owned SQL databases, durable messaging, distributed observability, automated tests and local Kubernetes orchestration. The project is designed to run locally without paid cloud services; it is not a publicly secured production service.

**Start here:** [Architecture](#architecture) · [Engineering highlights](#engineering-highlights) · [Validation results](#validation-results) · [Run locally](#run-locally) · [Technical walkthrough](docs/PORTFOLIO_TECHNICAL_OVERVIEW.md)

## Engineering highlights

| Engineering problem | Implemented approach |
|---|---|
| Reliable asynchronous work | Transactional Outbox, durable SQL Inbox, RabbitMQ publisher confirmations and manual acknowledgements |
| Concurrent seat allocation | Local SQL transaction, `RowVersion` optimistic concurrency, bounded retries and database uniqueness constraints |
| Duplicate or conflicting deliveries | Stable event identity, idempotent handlers, durable receipts and parking/quarantine paths |
| Independent analytics | Kafka finalization events, SQL projection and deduplication ledger; offsets committed after durable SQL handling |
| Replay and recovery | Isolated bounded Kafka replay, per-partition snapshot, explicit resume and retention-gap refusal; bounded transient offset-read retries |
| Operational visibility | OpenTelemetry, Jaeger, Prometheus, Grafana and SQL stage diagnostics |
| Evidence-based optimization | Adaptive Outbox polling after successful full batches, retaining the idle/failure delay |
| Delivery quality | xUnit/Testcontainers, GitHub Actions, TRX artifacts, NuGet advisory gate, non-root images and local Kubernetes |

## Architecture

```mermaid
flowchart TD
    Client[HTTP client] -->|Submit registration / read status| R[Registration API]
    R <-->|Registration state and outboxes| RDB[(Registration DB)]
    R -->|registration.requested.v1| RMQ[RabbitMQ]
    RMQ -->|Request delivery| A[Allocation Worker]
    A <-->|Inventory, inbox, decisions and outbox| ADB[(Allocation DB)]
    A -->|allocation.decided.v1| RMQ
    RMQ -->|Result delivery| R
    R -->|RegistrationFinalizedV1 via analytics outbox| K[Apache Kafka]
    K -->|Live consumer group| AN[Analytics Worker]
    AN <-->|Deduplication ledger and projection| ANDB[(Analytics DB)]
    K -.->|Separate replay group| RP[Analytics Worker: isolated replay mode]
    RP --> REPLAY[(Replay DB)]
```

The diagram shows logical ownership and event flow, not a physical infrastructure topology. The optional replay mode is not a fourth independently deployed application; it uses the Analytics Worker with a separate database and consumer group. Local SQL databases share a SQL Server instance. See the [technical walkthrough](docs/PORTFOLIO_TECHNICAL_OVERVIEW.md) for transaction boundaries and source-code entry points.

### Business workflow

1. Registration API accepts a request as `Pending` and atomically persists the registration and its request Outbox event.
2. The Outbox publisher sends the request to RabbitMQ. Allocation records the request durably before acknowledging delivery, then decides whether a seat is available.
3. Allocation persists its decision, inventory change, Inbox state and result Outbox within its own SQL transaction. Registration reconciles the result to `Confirmed` or `Rejected`.
4. Registration persists the finalized state and corresponding analytics event atomically. Kafka delivers finalization events to the Analytics Worker, which updates its own SQL projection and commits offsets after durable handling.

This is **at-least-once delivery with idempotent processing and eventual consistency**, not a distributed SQL transaction or a global exactly-once guarantee.

## Validation results

| Evidence | Observed result |
|---|---|
| Automated regression | **424/424 passing tests**, zero failed or skipped; five TRX reports in [CI run #68](https://github.com/AlanRacic/ConferenceProFlow/actions/runs/47165080471) |
| Business correctness | Two seats, three requests: two confirmed and one rejected; no overbooking ([E2E guide](docs/ALLOCATION_E2E_DEMO.md)) |
| Kubernetes recovery | Fourth registration stays pending while Allocation is stopped and is rejected after recovery without resubmission; 21/21 SQL checks after API pod restart ([validation report](docs/M5_5_KUBERNETES_VALIDATION_REPORT.md)) |
| Performance diagnosis | At five offered registrations/s, sampled peak Registration Outbox backlog fell from about 47 to 6 rows (~87% lower); all accepted registrations finalized ([experiment report](docs/M4_5_FINAL_VALIDATION_REPORT.md)) |
| CI reliability | Targeted fixes based on actual failing CI logs: metrics isolation, deterministic recovery observation, Kafka coordinator readiness and bounded offset reads ([reliability review](docs/M6_2C_CI_AND_REPLAY_RELIABILITY.md)) |
| Dependency security | Direct/transitive NuGet audit reported no known vulnerable packages across eight solution projects on 3 December 2026; ongoing CI advisory gate ([security review](docs/M6_3_SECURITY_CONFIGURATION_DEPENDENCY_REVIEW.md)) |
| Build and operations | Clean checkout restore/build, three application image builds, Kubernetes pause/resume and access to prior conference data validated locally ([delivery review](docs/M6_4_DELIVERY_REPRODUCIBILITY.md)) |

Performance results are exploratory local observations from one retained run per configuration/rate, not production throughput or SLO measurements. End-to-end finalization P95 improved only slightly at 5/s (about 26.5 s to 25–26 s); the original 30% target was not reached. Kubernetes validation is local and single-replica. Local observations and hosted CI evidence are distinguished in the linked reports.

## Technology stack

| Area | Technologies |
|---|---|
| Backend | C#, .NET 10, ASP.NET Core Minimal API, .NET Generic Host |
| Data | SQL Server 2022, EF Core 10, migrations, relational constraints, optimistic concurrency |
| Messaging | RabbitMQ (`RabbitMQ.Client` 7.x), Apache Kafka 4.4.0 (`Confluent.Kafka`) |
| Observability | OpenTelemetry, W3C trace context, OTLP, Jaeger, Prometheus, Grafana |
| Testing & performance | xUnit v3, Microsoft.Testing.Platform, Testcontainers, k6 |
| Delivery | Docker Compose, multi-stage non-root application images, Docker Desktop Kubernetes, GitHub Actions |

## Run locally

Choose the smallest path that matches your goal. Kubernetes, observability and Kafka replay are optional for a basic source review or Registration/Allocation demo.

### 1. Build and automated tests

Prerequisites: Git and .NET 10 SDK. Docker Desktop with Linux containers (or a compatible Docker environment) is required for the Testcontainers integration tests; Kubernetes is not required. Run from a new checkout in PowerShell:

```powershell
git clone https://github.com/AlanRacic/ConferenceProFlow.git
```

```powershell
cd ConferenceProFlow
```

```powershell
dotnet tool restore
```

```powershell
dotnet restore ConferenceProFlow.slnx -p:NuGetAudit=true -p:NuGetAuditMode=all -p:NuGetAuditLevel=low '-warnaserror:NU1900,NU1903,NU1904,NU1905'
```

```powershell
dotnet build ConferenceProFlow.slnx --configuration Release --no-restore
```

```powershell
dotnet test ConferenceProFlow.slnx --configuration Release --no-build --verbosity normal
```

The suite uses isolated Testcontainers, not your configured operational databases. On a resource-constrained machine, follow the [per-project test guide](docs/TESTING_RESOURCE_CONSTRAINED.md) instead of running all integration projects concurrently. See [delivery and reproducibility](docs/M6_4_DELIVERY_REPRODUCIBILITY.md) for environment boundaries and the clean-checkout evidence.

### 2. Smallest business demo: Registration + Allocation

Use [Local Development](docs/LOCAL_DEVELOPMENT.md) for exact configuration and migration commands and [Allocation E2E](docs/ALLOCATION_E2E_DEMO.md) for the demonstration. The following is the startup order, not a one-command installer.

1. Create a private `.env` from `.env.example`, choose local credentials, and configure both applications' User Secrets as documented. Never commit credentials.
2. Start the default Docker Compose infrastructure from the repository root and verify SQL Server/RabbitMQ readiness.

   ```powershell
   docker compose --env-file .env -f infrastructure/compose.yaml up -d
   ```

3. Apply the existing Registration and Allocation EF Core migrations after SQL Server is ready. Ensure the Development environment and the correct database settings are active; do not generate new initial migrations.
4. Enable the documented messaging flags and start Registration API and Allocation Worker. Registration's Development HTTPS endpoint is `https://localhost:7217`; the basic health endpoint is `/health`, and OpenAPI JSON is `/openapi/v1.json` (interactive Swagger UI is not configured).
5. Create one new conference/session using [HTTP examples](docs/ALLOCATION_E2E.http), then use the [guarded local-only inventory seed](docs/ALLOCATION_E2E_SEED.sql) for that session. Submit three registrations and verify two confirmed, one rejected and two reserved seats after processing drains.

The inventory seed is a **required manual step for the demo**, not automated production inventory synchronization. Stop local application processes before changing deployment mode. Do not mix Compose with Kubernetes data stores or delete persistent volumes to restart the demo.

### 3. Explore additional capabilities

| Path | Start here |
|---|---|
| Kafka publication and live Analytics | [Kafka setup](docs/KAFKA_LOCAL_DEVELOPMENT.md) → [Publisher](docs/KAFKA_PUBLISHING.md) → [Analytics Worker](docs/ANALYTICS_WORKER.md) → [Analytics E2E](docs/ANALYTICS_E2E_DEMO.md) |
| Isolated Kafka replay | [Replay setup](docs/KAFKA_REPLAY_SETUP.md) → [Replay demonstration](docs/KAFKA_REPLAY_E2E_DEMO.md) |
| Distributed tracing and metrics | [Jaeger](docs/OBSERVABILITY_LOCAL_JAEGER.md) → [Trace runbook](docs/OBSERVABILITY_E2E_RUNBOOK.md) → [Prometheus/Grafana](docs/M4_3_PROMETHEUS_GRAFANA_LOCAL.md) |
| Performance investigation | [Baseline runbook](docs/M4_5_BASELINE_RUNBOOK.md) → [Results](docs/M4_5_FINAL_VALIDATION_REPORT.md) |
| Local Kubernetes | [Deployment and operations runbook](docs/M5_6_KUBERNETES_RUNBOOK.md) → [E2E/recovery results](docs/M5_5_KUBERNETES_VALIDATION_REPORT.md) → [M6.4 resume validation](docs/M6_4_DELIVERY_REPRODUCIBILITY.md) |

Replay requires a separate migrated replay database, unused replay group for a fresh run, and the documented snapshot safeguards. Never reset live consumer offsets to demonstrate replay. Kubernetes uses separate local stores and existing migrations before application startup; it is not required for Compose or Testcontainers.

## Engineering trade-offs and current boundaries

- **Correctness before availability:** SQL ownership is separate; an accepted registration is not yet a reserved seat. Duplicate delivery is expected, and durable idempotency is enforced at the relevant business boundaries.
- **Single active replicas:** local Kubernetes intentionally uses one application replica per service and the `Recreate` strategy. Arbitrary concurrent publisher/inbox replicas, HPA, rolling zero-downtime upgrades and HA are not qualified.
- **Replay scope:** bounded per-partition snapshots only cover retained records; expired events cannot be reconstructed by this mechanism. Local snapshot storage is not replicated.
- **Security scope:** trusted local operation only. Authentication, authorization, production TLS/managed secrets, comprehensive image and Git-history scanning, and production inventory provisioning remain future work.
- **Operational scope:** basic process health is not end-to-end readiness. Parking/quarantine remediation, alerting, production telemetry, SLOs and disaster recovery require additional work.
- **Evidence scope:** clean-checkout builds and resume of an existing configured environment are validated; independent fresh-machine runtime installation, immutable image reproducibility and production capacity are not claimed. Successful CI reduces uncertainty but cannot establish absence of all intermittent failures.

## Documentation and project status

The [technical walkthrough](docs/PORTFOLIO_TECHNICAL_OVERVIEW.md) provides the code map, evidence index and more detailed architectural decisions. The milestone documents retain the original investigation context and point-in-time results.

| Milestone | Scope | Status |
|---|---|---|
| M1 | Registration API | Complete |
| M2 | RabbitMQ and distributed Allocation | Complete |
| M3 | Kafka Analytics and isolated replay | Complete |
| M4 | Observability and performance | Complete |
| M5 | Local Kubernetes | Complete |
| M6 | Delivery and final review | M6.1–M6.5 complete; M6.6 final release review documented |

See the [Project Charter](docs/PROJECT_CHARTER.md), [architecture](docs/ARCHITECTURE.md), [release readiness review](docs/M6_1_RELEASE_READINESS_REVIEW.md) and [delivery review](docs/M6_4_DELIVERY_REPRODUCIBILITY.md). The [final release validation](docs/M6_6_FINAL_RELEASE_VALIDATION.md) records requirement coverage, evidence and accepted limitations. The `v1.0.0` release identifies the defined local portfolio scope, not production certification. See [GitHub Releases](https://github.com/AlanRacic/ConferenceProFlow/releases) for published versions and their final CI evidence.

## License

See [LICENSE.txt](LICENSE.txt).
