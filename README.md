# ConferenceProFlow

[![.NET CI](https://github.com/AlanRacic/ConferenceProFlow/actions/workflows/dotnet-ci.yml/badge.svg?branch=master)](https://github.com/AlanRacic/ConferenceProFlow/actions/workflows/dotnet-ci.yml)

### Enterprise-style distributed conference management in .NET 10

ConferenceProFlow is an incremental, production-aware backend portfolio project demonstrating **asynchronous messaging, data consistency, concurrency-safe resource allocation, distributed observability, evidence-based performance optimization, local Kubernetes deployment and automated integration tests**.

It is intentionally designed to run on a developer machine with Docker and .NET **without paid cloud services**. The platform is **not yet a production-ready public service**; implementation boundaries and remaining work are documented explicitly.

**Project at a glance:** three .NET applications, independently owned SQL databases, RabbitMQ operational messaging, Kafka Analytics and isolated replay, OpenTelemetry/Jaeger tracing, Prometheus/Grafana metrics, k6 workloads, local Kubernetes orchestration and GitHub Actions CI.

**Selected engineering result:** in a local 5 registrations/s comparison, adaptive Registration Outbox polling reduced the sampled peak pending rows from approximately 47 to 6 (~87% lower). All accepted registrations completed in both runs; end-to-end P95 improved only slightly. See the [M4 performance results](#observability-and-performance-m4) for evidence and limitations.

**Kubernetes result:** a capacity-two business scenario passed 20/20 SQL checks; a fourth registration remained Pending during an Allocation Worker interruption and was finalized after recovery. After restarting the Registration Deployment, 21/21 checks passed. See [Kubernetes deployment and validation](#kubernetes-deployment-and-validation-m5).

## Implemented Architecture (operational and analytics workflow)

```text
Registration API (.NET 10)
  |-- RegistrationDb (SQL Server)
  |     |-- Registrations (Pending -> Confirmed / Rejected)
  |     |-- OutboxMessages (registration-request events)
  |     +-- AllocationResultInboxMessages (result-event receipts)
  |-- OutboxPublisherService
  |-- AllocationResultConsumerService
  |     +-- AllocationResultReconciliationService
  |            +-- Registration status + result Inbox committed together
  |
  | registration.requested.v1             ^ allocation.decided.v1
  v                                       |
RabbitMQ (durable topic exchange and service-owned queues)
  |                                       ^
  v                                       |
Allocation Worker (.NET 10 Generic Host)  |
  |-- RegistrationRequestConsumerService  |
  |     +-- durable SQL Inbox + ACK        |
  |-- AllocationInboxProcessorService     |
  |     +-- AllocationProcessingService   |
  |           +-- capacity-safe Confirmed / Rejected decision
  |           +-- inventory + allocation + Inbox + result Outbox atomically
  |-- Allocation result Outbox publisher (BackgroundService)
  |     +-- publish allocation.decided.v1 after commit
  +---------------------------------------+

AllocationDb (separately owned SQL Server database)
  |-- SessionInventories (Capacity / ReservedCount / RowVersion)
  |-- InboxMessages
  |-- Allocations
  +-- Allocation result Outbox (durable events)
```

**Additional M3.3 analytics publication path (independent of RabbitMQ):**

```text
Registration API: Allocation Result reconciliation (Pending -> final)
  +-- Registration SQL transaction
       |-- Registration status + AllocationResultInboxMessage
       +-- AnalyticsOutboxMessage (RegistrationFinalizedV1)
                |
                v
       KafkaAnalyticsOutboxPublisherService
                |
                v
       Apache Kafka (conferenceproflow.registration-finalized.v1)

Analytics Worker (.NET 10 Generic Host; implemented M3.4)
  |-- KafkaAnalyticsConsumerService (durable consumer group)
  |-- KafkaAnalyticsRecordHandler (validate event and session key)
  |-- AnalyticsEventProcessingService (SQL transaction + deduplication)
  |-- AnalyticsQuarantineService (invalid/conflicting records)
  +-- Analytics SQL database: ConferenceProFlowAnalytics
       |-- ProcessedAnalyticsEvents (MessageId PK; RegistrationId unique)
       |-- SessionRegistrationStats (confirmed/rejected by session)
       +-- QuarantinedAnalyticsEvents (Topic, Partition, Offset PK)

Analytics Kafka offsets are committed explicitly AFTER durable SQL handling;
SQL and Kafka offset commits are not one distributed transaction.
```

**Additional M3.5 replay path (separate mode of the Analytics Worker):**
```text
Apache Kafka: conferenceproflow.registration-finalized.v1
  |-- Live group: conferenceproflow.analytics.v1 -> ConferenceProFlowAnalytics
  +-- Isolated replay group: conferenceproflow.analytics.replay.<run-id>
        -> KafkaAnalyticsReplayRunner (bounded partition snapshot)
        -> existing durable record handler / SQL idempotency / quarantine
        -> ConferenceProFlowAnalyticsReplay (separate SQL database)
```
Replay does not reset live offsets or write to the live Analytics database. A fresh run requires an **empty migrated replay database** and an **unused replay group**. Replays reconstruct only events still retained by Kafka.

The Registration API and Allocation Worker **own separate operational databases** and communicate using versioned RabbitMQ integration events. Analytics Worker has a **third independently owned SQL database** and reads Kafka events; it does not query operational databases. No distributed SQL transaction spans these service-owned databases. Registrations are initially `Pending` and are later reconciled to `Confirmed` or `Rejected` (eventual consistency). Delivery is **at least once**, not exactly once; SQL constraints and idempotent handlers protect against repeated business processing. Publisher confirmation, consumer ACK and final business outcome mean different things.

### Currently implemented

- ASP.NET Core Minimal API for conferences, sessions, participants and registrations.
- SQL Server / EF Core 10 with migrations, relational constraints and unique indexes.
- Registration-side Transactional Outbox for `RegistrationRequestedV1` and Allocation-side Transactional Outbox for `AllocationDecidedV1`.
- RabbitMQ direct client integration (`RabbitMQ.Client` 7.x) with durable topology, persistent messages, publisher confirmations, manual consumer ACKs and recovery handling.
- Durable SQL Inbox processing on both sides, duplicate/conflict detection, and service-owned parking queues for invalid/conflicting deliveries.
- Capacity-aware Allocation decisions with SQL transaction consistency, `RowVersion` optimistic concurrency and bounded retries.
- A background Allocation Inbox processor and an Allocation result Outbox publisher.
- Registration-side result consumer and reconciliation service that atomically persist the final status and result Inbox receipt.
- Automated xUnit v3 unit tests and SQL Server/RabbitMQ Testcontainers integration tests, including recovery and concurrency scenarios.
- Local Docker Compose for SQL Server 2022, RabbitMQ, and optional Apache Kafka 4.4.0 (KRaft); reproducible Kafka topic initialization.
- Registration-owned Analytics Transactional Outbox with `RegistrationFinalizedV1`, independently enabled Kafka publisher, Kafka acknowledgement-based publication state, retries/recovery, and SQL/Kafka Testcontainers integration tests.
- Independent Analytics Worker (.NET 10 Generic Host) with `Confluent.Kafka` manual commits, `AnalyticsDbContext` and `InitialAnalyticsPersistence` EF Core migration.
- Durable SQL idempotency ledger keyed by `MessageId` and unique `RegistrationId`; SQL-atomic per-session `ConfirmedCount` / `RejectedCount` projections with transaction-scoped `sp_getapplock` coordination.
- SQL quarantine of malformed, invalid-key or conflicting events; offsets committed only after successful SQL processing, recognized duplicate or successful quarantine persistence.
- Analytics xUnit/SQL Server/Kafka Testcontainers integration tests and a manual end-to-end demonstration of stop/restart catch-up and duplicate redelivery.
- Guarded, one-shot, **bounded Kafka replay (M3.5)** using a dedicated consumer group, per-partition low/high watermarks, local snapshot manifest, explicit offset commits after durable replay SQL handling, and explicit resume.
- A fourth *logical* SQL database, `ConferenceProFlowAnalyticsReplay`, on the **same** local SQL Server container, populated using the existing `AnalyticsDbContext`/migration; the live Analytics database remains independent.
- SQL/Kafka Testcontainers replay integration tests for empty/multiple partitions, duplicates, quarantine, late records, SQL failure/resume, completed-run guard and loss of retained records.
- GitHub Actions build/test workflow.
- M3.6 local hardening: persistent per-user replay snapshot directory (configurable absolute path) and structured Kafka Analytics Outbox failure diagnostics with threshold-based log alerts, without changing delivery/retry semantics.
- OpenTelemetry distributed tracing across Registration, Allocation and Analytics, including persisted W3C trace context through durable Outbox/Inbox work and RabbitMQ/Kafka headers; optional local Jaeger backend.
- OpenTelemetry application metrics, local Prometheus and Grafana dashboards for business completion, publication/processing outcomes, sampled Outbox backlog and oldest pending age.
- Repeatable local k6 workloads, read-only SQL business checks and asynchronous stage timing diagnostics.
- Adaptive Registration RabbitMQ Outbox polling: immediately recheck eligible work after a full batch without publication failures; retain the five-second delay for empty/partial batches and publication failures. Existing publication, retry and quarantine safeguards remain in place.
- Local Kubernetes: three non-root application images, single-replica Deployments, internal Services, ConfigMaps/Secrets, SQL Server/RabbitMQ/Kafka StatefulSets and PVCs, topic initialization Job, and local port forwarding. Controlled recovery and application pod replacement were validated in M5.5.

**M2.6 verified locally:** A session with capacity 2 received three registrations; two became `Confirmed`, one `Rejected`, and Registration/Allocation databases agreed on the results. A separate recovery exercise showed a registration remained `Pending` while the Allocation Worker was stopped and completed after the Worker restarted. This is a targeted manual demonstration, not exhaustive failure testing.

**M3.3 locally verified:** Kafka publisher delivers actual finalization events (2 confirmed / 1 rejected in the capacity-2 demonstration), updates the dedicated SQL Analytics Outbox, and recovers from temporary Kafka unavailability. The Kafka publisher Testcontainers suite includes **four** scenarios, including a Kafka-ACK/SQL-update failure that deliberately produces an at-least-once redelivery with a stable logical event identity. M3.3 was merged after regression/CI validation; its publication behavior continues to be exercised by the M3.4 end-to-end demonstration.

**M3.4 locally verified:** A fresh capacity-2 session produces 2 Confirmed / 1 Rejected both in the authoritative operational workflow and in Analytics SQL; stopping Analytics Worker while a fourth registration is rejected leaves a temporary 2/1 projection, then restarting with the same consumer group catches up to 2/2. Re-publishing the original Kafka event (`MessageId` unchanged) is recognized as a duplicate without incrementing counts. Local Release build, regression tests, and the M3.4 Pull Request CI were reported successful.

**M3.5 locally and CI validated (merged):** A fresh capacity-2 session reached 2 Confirmed / 1 Rejected in both live and replay Analytics SQL; the three finalized events matched by identity, and live consumer-group offsets stayed unchanged across the bounded replay. Six new Kafka + SQL Server Testcontainers replay test cases also passed locally, including injected SQL failure and explicit resume, and retention-gap refusal. Full Analytics regression, the complete solution Release build and the full solution regression suite passed locally on 24 November 2026; the M3.5 Pull Request subsequently passed CI and was merged.

**M3.6 local validation:** Architecture, resilience, configuration/security and clean-clone reproducibility reviews were completed. A fresh clone restored tools and packages and built successfully. Kafka Replay snapshots now default to per-user LocalApplicationData (with an optional absolute `SnapshotDirectory`), and repeated Kafka Analytics Outbox failures have diagnostic categories and configurable structured-log escalation (default threshold: 5 failed attempts). Focused unit/integration regressions and a full Release build/full-solution test run passed locally on 25 November 2026. This is **not** a claim of production-grade monitoring or high availability.

## Technology Stack

| Area | Implemented |
|---|---|
| Backend | C#, .NET 10 LTS, ASP.NET Core Minimal API, .NET Generic Host |
| Persistence | SQL Server 2022, EF Core 10, migrations and relational constraints |
| Messaging | RabbitMQ / `RabbitMQ.Client` 7.x for operational work; Apache Kafka 4.4.0 and `Confluent.Kafka` for publishing and durable Analytics consumption |
| Consistency | Local SQL transactions, idempotent processing, optimistic concurrency (`RowVersion`); Analytics transaction-scoped SQL locks and explicit post-SQL Kafka offset commits |
| Testing | xUnit v3, Testcontainers for .NET, SQL Server / RabbitMQ / Kafka integration tests |
| Development | Docker Compose, User Secrets, Visual Studio, GitHub Actions CI |
| Observability | OpenTelemetry, W3C trace context, OTLP, Jaeger, Prometheus, Grafana |
| Performance | k6 constant-arrival-rate workloads, SQL stage timing diagnostics, adaptive Outbox batch polling |
| Container orchestration | Docker multi-stage builds, Docker Desktop Kubernetes, kubectl, Deployments, StatefulSets, Services, PVCs, ConfigMaps, Secrets, Jobs |

Kafka publishing, durable Analytics processing, isolated bounded replay and M3.6 local hardening are implemented. M4 adds distributed observability and local performance diagnosis and optimization. M5 adds local Kubernetes deployment and functional recovery validation. Production capacity qualification remains later work. MassTransit is **not used** by the implemented RabbitMQ pipeline.

## Quick Start (Local)

**Prerequisites:** .NET 10 SDK, Docker Desktop (Linux containers), Git and a compatible development environment. See the detailed [Local Development Guide](docs/LOCAL_DEVELOPMENT.md) for safe configuration and migrations.

1. Copy `.env.example` to `.env`, setting local SQL Server and RabbitMQ credentials. The private `.env` must never be committed.
2. Configure separate Registration and Allocation SQL connection strings and RabbitMQ settings through each project's **User Secrets**.
3. **Start Docker infrastructure before applying migrations**, from the repository root:

   ```powershell
   docker compose --env-file .env -f infrastructure/compose.yaml up -d
   ```

4. Run `dotnet tool restore`, then **apply the existing** Registration and Allocation EF Core migrations (only if not already applied). SQL Server must be ready and the appropriate Development/User Secrets configuration present; use the exact commands in [Local Development](docs/LOCAL_DEVELOPMENT.md). Do not create new initial migrations.
5. Run the Registration API (HTTPS profile) and Allocation Worker (Development profile) in two terminals or through Visual Studio. In Registration API User Secrets enable `OutboxPublisher:Enabled` and `AllocationResultConsumer:Enabled`; in Allocation Worker User Secrets enable `RabbitMqConsumer:Enabled`, `AllocationInboxProcessor:Enabled` and `AllocationOutboxPublisher:Enabled`.
6. Follow the [end-to-end allocation demo](docs/ALLOCATION_E2E_DEMO.md): create a conference and session, provision **development-only** inventory, submit three registrations, then verify final statuses in the API and both databases.

The Registration API HTTPS development endpoint is `https://localhost:7217`. Its example requests are in [`docs/REGISTRATION_API.http`](docs/REGISTRATION_API.http). The OpenAPI JSON is exposed in Development at `/openapi/v1.json`; interactive Swagger UI is not configured.

### Optional Kafka Publishing, Analytics and Replay (M3.3–M3.5)

Follow [Kafka Local Development](docs/KAFKA_LOCAL_DEVELOPMENT.md) to start the optional Kafka Compose profile and initialize topics. Then follow the **[Kafka Publishing (M3.3) guide](docs/KAFKA_PUBLISHING.md)** to configure `KafkaAnalyticsPublisher:Enabled` and Kafka bootstrap/topic settings in Registration API User Secrets, run a finalization demonstration, inspect `AnalyticsOutboxMessages`, read broker events, and test Kafka-outage recovery.

To **consume** these finalized events and build SQL projections, configure the independent `ConferenceProFlow.Analytics.Worker` as documented in [Analytics Worker (M3.4)](docs/ANALYTICS_WORKER.md). Apply the existing `InitialAnalyticsPersistence` EF Core migration in a new development environment, keep its own `ConnectionStrings:AnalyticsDb` in User Secrets, then opt into durable consumption with `AnalyticsKafkaConsumer:Enabled=true`, `ObserveOnly=false` and `GroupId=conferenceproflow.analytics.v1`. The [Analytics E2E guide](docs/ANALYTICS_E2E_DEMO.md) demonstrates a fresh-session 2/1 projection, catch-up after restart to 2/2, and duplicate safety.

For a **separate, bounded projection rebuild**, see [Kafka Replay Design](docs/KAFKA_REPLAY_DESIGN.md), [Replay Setup](docs/KAFKA_REPLAY_SETUP.md), [Replay Runner](docs/KAFKA_REPLAY_RUNNER.md), and [Replay E2E Demonstration](docs/KAFKA_REPLAY_E2E_DEMO.md). Use a distinct `AnalyticsReplay:GroupId` prefixed `conferenceproflow.analytics.replay.`, `ConnectionStrings:AnalyticsReplayDb` targeting `ConferenceProFlowAnalyticsReplay`, and `AnalyticsKafkaConsumer:Enabled=false` while `AnalyticsReplay:Enabled=true`. Never run replay against the live Analytics database or reset the live group's offsets. After M3.6E1, snapshots default to `%LOCALAPPDATA%\ConferenceProFlow\ReplaySnapshots` on Windows; see [Snapshot Storage](docs/REPLAY_SNAPSHOT_STORAGE.md) before resuming an older interrupted run.

Kafka remains **optional for the M2 RabbitMQ registration/allocation workflow**. When an Analytics Worker is disabled, Registration finalization is unaffected and Kafka events are retained only for the configured topic retention period.

### End-to-End Demo

The [end-to-end demo guide](docs/ALLOCATION_E2E_DEMO.md) uses two seats and three registration requests, then verifies **two Confirmed and one Rejected Registration**, corresponding Allocation decisions, and no overbooking. The [HTTP requests](docs/ALLOCATION_E2E.http) reference IDs from prior responses, reducing manual GUID entry; a [guarded SQL seed](docs/ALLOCATION_E2E_SEED.sql) provisions inventory for the demo. The final Registration GET responses and SQL verification illustrate eventual consistency.

The SQL seed is **for local development only**. Automated production synchronization of session inventory does not yet exist.

### Optional Observability and Performance (M4)

After configuring the existing services and optional Kafka workflow, the local telemetry backends can be started independently from the repository root:

```powershell
docker compose -f infrastructure/compose.observability.yaml up -d
```

```powershell
docker compose -f infrastructure/compose.metrics.yaml up -d
```

Jaeger UI: `http://127.0.0.1:16686`; Prometheus: `http://127.0.0.1:9090`; Grafana: `http://127.0.0.1:3000`.

Starting the backends alone does not enable application telemetry. Follow the [Jaeger setup](docs/OBSERVABILITY_LOCAL_JAEGER.md), [tracing E2E runbook](docs/OBSERVABILITY_E2E_RUNBOOK.md), [Prometheus/Grafana setup](docs/M4_3_PROMETHEUS_GRAFANA_LOCAL.md) and [metrics E2E validation](docs/M4_3_APPLICATION_METRICS_E2E_VALIDATION.md) for the application settings and business demonstration. Use the existing [performance runbook](docs/M4_5_BASELINE_RUNBOOK.md) for bounded load experiments and the [final M4.5 report](docs/M4_5_FINAL_VALIDATION_REPORT.md) for the reduced experiment scope and evidence. Use fresh synthetic sessions, seed the required Allocation inventory, verify preflight PASS and check final SQL state after processing drains.

### Alternative: Local Kubernetes (M5)

For the containerized workflow, use the [Kubernetes deployment and operations runbook](docs/M5_6_KUBERNETES_RUNBOOK.md). It covers first-time setup, local images, credentials, migration ordering, port forwarding, safe shutdown/resume and the validated business demo. Do not mix the Compose databases/brokers with the separate Kubernetes data stores. Docker Desktop Kubernetes with the local `docker-desktop` context, a default StorageClass and a compatible local image store is the reference environment.

## Build and Test

From the repository root, with Docker Desktop running for Testcontainers integration tests:

```powershell
dotnet restore ConferenceProFlow.slnx
```

```powershell
dotnet build ConferenceProFlow.slnx --configuration Release --no-restore
```

```powershell
dotnet test ConferenceProFlow.slnx --configuration Release --no-build --verbosity normal
```

The current GitHub Actions workflow runs restore, Release build, Docker availability check and the solution test command on PRs targeting `master` and pushes to `master`. A green workflow means the configured tests succeeded; it does not prove every imaginable infrastructure-failure scenario.

## API Endpoints

| Method | Path | Function |
|---|---|---|
| POST | `/api/conferences` | Create a conference |
| GET | `/api/conferences` | List conferences |
| GET | `/api/conferences/{id}` | Get conference |
| POST | `/api/conferences/{id}/sessions` | Create a session |
| GET | `/api/conferences/{id}/sessions` | List sessions |
| GET | `/api/conferences/{id}/sessions/{sessionId}` | Get session |
| POST | `/api/participants` | Create a participant |
| GET | `/api/participants/{id}` | Get participant |
| POST | `/api/registrations` | Create a Pending registration |
| GET | `/api/registrations/{id}` | Get the Registration-side status |

## Documentation

- [Project Charter](docs/PROJECT_CHARTER.md)
- [Architecture](docs/ARCHITECTURE.md)
- [Domain Model](docs/DOMAIN_MODEL.md)
- [Messaging Design and Reliability](docs/MESSAGING_DESIGN.md)
- [Local Development Guide](docs/LOCAL_DEVELOPMENT.md)
- [M2.6 End-to-End Allocation and Reconciliation Demo](docs/ALLOCATION_E2E_DEMO.md)
- [Registration API HTTP Examples](docs/REGISTRATION_API.http)
- [Kafka Analytics Architecture (M3.1)](docs/KAFKA_ANALYTICS_DESIGN.md)
- [Kafka Local Development (M3.2)](docs/KAFKA_LOCAL_DEVELOPMENT.md)
- [Kafka Publishing & Reliability Demo (M3.3)](docs/KAFKA_PUBLISHING.md)
- [Analytics Worker Architecture and Operations (M3.4)](docs/ANALYTICS_WORKER.md)
- [Analytics End-to-End and Restart/Duplicate Demo (M3.4F)](docs/ANALYTICS_E2E_DEMO.md)
- [Analytics SQL Verification (M3.4E)](docs/ANALYTICS_SQL_VERIFICATION.md)
- [Kafka Replay Design (M3.5)](docs/KAFKA_REPLAY_DESIGN.md)
- [Replay Setup and Safety (M3.5B)](docs/KAFKA_REPLAY_SETUP.md)
- [Bounded Kafka Replay Runner (M3.5C)](docs/KAFKA_REPLAY_RUNNER.md)
- [Replay E2E Demo and Cross-DB Comparison (M3.5D)](docs/KAFKA_REPLAY_E2E_DEMO.md)
- [Replay Automated Integration Tests (M3.5E)](docs/KAFKA_REPLAY_INTEGRATION_TESTS.md)

- [Enterprise Integration Audit (M3.6A)](docs/ENTERPRISE_INTEGRATION_REVIEW.md)
- [Resilience Review (M3.6B)](docs/ENTERPRISE_RESILIENCE_REVIEW.md)
- [Configuration and Security Review (M3.6C)](docs/CONFIGURATION_SECURITY_REVIEW.md)
- [Local Reproducibility Review (M3.6D)](docs/LOCAL_REPRODUCIBILITY_REVIEW.md)
- [Durable Replay Snapshot Storage (M3.6E1)](docs/REPLAY_SNAPSHOT_STORAGE.md)
- [Kafka Outbox Operational Visibility (M3.6E2)](docs/KAFKA_OUTBOX_OPERATIONAL_VISIBILITY.md)
- [M3 Milestone Validation & Limitations (M3.6F)](docs/M3_MILESTONE_VALIDATION.md)

- [Observability & Performance Design (M4.1)](docs/OBSERVABILITY_PERFORMANCE_DESIGN.md)
- [Distributed Tracing Validation (M4.2)](docs/OBSERVABILITY_M4_2_VALIDATION_REPORT.md)
- [Local Jaeger Setup](docs/OBSERVABILITY_LOCAL_JAEGER.md)
- [Distributed Tracing E2E Runbook](docs/OBSERVABILITY_E2E_RUNBOOK.md)
- [Prometheus/Grafana Setup (M4.3)](docs/M4_3_PROMETHEUS_GRAFANA_LOCAL.md)
- [Metrics Validation (M4.3)](docs/M4_3_VALIDATION_REPORT.md)
- [Performance Baseline & Diagnosis (M4.4)](docs/M4_4_VALIDATION_REPORT.md)
- [Adaptive Outbox Polling Design (M4.5)](docs/M4_5_BASELINE_AND_ADAPTIVE_POLLING.md)
- [Adaptive Polling Performance Results (M4.5)](docs/M4_5_FINAL_VALIDATION_REPORT.md)
- [M4 Milestone Validation & Reviewer Path (M4.6)](docs/M4_MILESTONE_VALIDATION.md)

- [Kubernetes Foundation (M5.1)](docs/M5_1_KUBERNETES_FOUNDATION.md)
- [Application Images (M5.2)](docs/M5_2_APPLICATION_IMAGES.md)
- [Stateful Data Infrastructure (M5.3)](docs/M5_3_KUBERNETES_DATA_INFRASTRUCTURE.md)
- [Application Deployment and Migrations (M5.4)](docs/M5_4_KUBERNETES_APPLICATION_DEPLOYMENT.md)
- [End-to-End Business Validation (M5.5A)](docs/M5_5A_KUBERNETES_E2E_VALIDATION.md)
- [Recovery and Rollout (M5.5B)](docs/M5_5B_KUBERNETES_RECOVERY_AND_ROLLOUT.md)
- [Kubernetes Validation Results (M5.5)](docs/M5_5_KUBERNETES_VALIDATION_REPORT.md)
- [Kubernetes Deployment and Operations Runbook (M5.6)](docs/M5_6_KUBERNETES_RUNBOOK.md)

## Observability and Performance (M4)

OpenTelemetry traces and application metrics provide visibility across the asynchronous workflow without conflating HTTP acknowledgement, business finalization and Analytics processing. Local Jaeger displays traces from the three .NET applications; persisted trace context and messaging headers support causal correlation across asynchronous boundaries. Prometheus and Grafana expose publication outcomes, processing counters and sampled pending work. Individual cross-trace links were not independently captured in the M4.2 validation report; no single uninterrupted trace is asserted.

### Evidence-based optimization

M4.4 SQL stage diagnostics indicated waiting before Allocation Inbox receipt as a major contributor to the increase in business finalization latency. The previous Registration Outbox schedule allowed a batch of up to 20 followed by a fixed five-second wait. M4.5 removes that wait after a successful full batch while preserving the existing reliability mechanisms and waiting when work is sparse or publication fails. No parallel publisher, schema or batch-size change was introduced.

| Local measurement | Before 2/s | After 2/s | Before 5/s | After 5/s |
|---|---:|---:|---:|---:|
| Accepted / confirmed registrations | 121 / 121 | 120 / 120 | 300 / 300 | 301 / 301 |
| Registration POST P95 (ms) | 133.04 | 36.61 | 30.79 | 33.73 |
| SQL business finalization P95 (approx. s) | 12.7 | 12.7 | 26.5 | 25–26 |
| Sampled peak Registration Outbox backlog (approx. rows) | 11 | 6 | 47 | 6 |
| HTTP failures / dropped iterations | 0 / 0 | 0 / 0 | 0 / 0 |
| SQL business invariants | PASS | PASS | PASS | PASS |

Each retained workload offered registrations for 60 seconds; one iteration creates a participant and submits a registration. All retained runs drained with no pending registrations or sampled Outbox backlog, and matching reservation, publication and Analytics processing counts. Local regression suites passed, including six new polling-policy test cases. The M4.5 PR was merged after a successful CI rerun.

The main observed improvement is lower sampled Registration Outbox accumulation at 5/s (~87% lower), not an equivalent decrease in business latency. The original 30% end-to-end P95 improvement target was not reached; the stage-specific publication P95 target was not remeasured. One run per rate/version, changing warm state, a PC restart and accumulated SQL data limit comparability. Sampled gauge maxima are not exact peaks. This is an exploratory local experiment, not evidence of sustainable production throughput, high availability or SLO compliance. See [M4.5 final results](docs/M4_5_FINAL_VALIDATION_REPORT.md) and the [M4 milestone review](docs/M4_MILESTONE_VALIDATION.md) for full evidence, exclusions and unresolved CI reliability items.

## Kubernetes Deployment and Validation (M5)

```text
Docker Desktop Kubernetes — conferenceproflow namespace
  Registration API (Deployment, 1 replica, Recreate) <- local API tunnel :18080
  Allocation Worker (Deployment, 1 replica, Recreate)
  Analytics Worker (Deployment, 1 replica, Recreate)
      | internal DNS, configuration and locally created Secrets
      +-- SQL Server (StatefulSet + PVC, sqlserver:1433)
      +-- RabbitMQ (StatefulSet + PVC, rabbitmq:5672)
      +-- Kafka (StatefulSet + PVC, kafka:19092)
  Kafka topic initialization Job; internal ClusterIP Services
```

The three application databases are logically service-owned on one local SQL Server instance. The existing Compose environment remains independent. The Kubernetes deployment uses existing EF Core migrations applied explicitly before workloads start. It uses local image tags (`m5-local`), not a hosted registry. The API has basic HTTP startup/readiness/liveness probes; worker readiness does not establish downstream business readiness.

| Local scenario (same capacity-two session) | Initial | Allocation stopped | After recovery | After API restart |
|---|---:|---:|---:|---:|
| Total registrations | 3 | 4 | 4 | 4 |
| Confirmed / Rejected / Pending | 2 / 1 / 0 | 2 / 1 / 1 | 2 / 2 / 0 | 2 / 2 / 0 |
| Reserved seats | 2 | 2 | 2 | 2 |
| Analytics processed events | 3 | 3 | 4 | 4 |
| SQL checks | 20/20 | 21/21 | 21/21 | 21/21 |

The fourth request was accepted while Allocation was scaled to zero; after restoring one replica it was rejected because capacity was full, without another POST. The final state survived replacement of the Registration application pod. All PVCs were Bound in the final evidence. Intermediate recovery was reported by the developer; final results were captured in screenshots. See the [validation report](docs/M5_5_KUBERNETES_VALIDATION_REPORT.md) for exclusions and evidence boundaries.

Recreate intentionally avoids ordinary update overlap at the expense of downtime. This is not a demonstration of safe multi-replica processing, a new-version rollout/rollback, broker/node failover or storage-loss recovery. Telemetry and load experiments were performed in the earlier local Compose workflow, not qualified inside Kubernetes. See the [operations runbook](docs/M5_6_KUBERNETES_RUNBOOK.md) for setup and resume instructions. Full fresh-cluster reproduction is not independently established by the M5.5 scenarios.

## Project Status and Next Steps

| Milestone | Scope | Status |
|---|---|---|
| M1 | Core Registration API | Implemented |
| M2 | RabbitMQ messaging and distributed Allocation | Implemented |
| M3 | Kafka Analytics, bounded replay and targeted hardening | Implemented |
| M4 | Observability, performance diagnosis and adaptive Outbox polling | Implemented, validated and closed |
| M5 | Local Kubernetes orchestration | M5.1–M5.5 implemented and validated; M5.6 runbook/closure review |
| M6 | Delivery and final review, including test/CI reliability | Planned |

Next: complete the M5.6 operational review and CI, then M6 delivery and final review, including test-suite and CI reliability. Automatic session inventory provisioning, production authentication, distributed publisher coordination and production operational monitoring remain separate future work.

### Explicit Current Limitations

- No automated provisioning of `SessionInventory` when a new Registration session is created; the local demo uses a guarded SQL script against AllocationDb. **This is for development only.**
- Authentication and authorization are not implemented; some unpublished-session requests are accepted for development/testing.
- RabbitMQ delivery is **at least once**, not exactly once; duplicate deliveries are handled by the current idempotency logic. Parking queues require trusted manual investigation; there is no audited replay interface or complete operational alerting.
- Kafka publication is also **at least once**. Kafka producer idempotence does not prevent SQL/Kafka acknowledgement-gap redelivery. The M3.4 Analytics Consumer uses SQL deduplication and durable quarantine, but SQL and Kafka offset acknowledgement are not atomic. Earlier M3.2 smoke records may still be retained and can be quarantined.
- Outbox publishers (including the M3.3 Kafka publisher) and the SQL Inbox processor are not designed to coordinate arbitrary numbers of active replicas via durable claims or leases. The Allocation processor's transient failure cooldown is in memory; Kafka publishing does not implement automatic poison-event quarantine.
- The Analytics Worker is locally validated as a **single active instance**. Consumer rebalance/rolling-deployment behavior and multi-replica operational safety are not comprehensively qualified. Poison/quarantined data requires manual investigation; there is no automated remediation/replay dashboard.
- M3.5 replay rebuilds an **isolated projection only from Kafka records retained at snapshot time**. It cannot reconstruct already-expired records or certify a complete historical rebuild of the live database. The snapshot is a local file and replay has one-process/local-lock semantics, not multi-node coordination.
- The current design does not provide global distributed transactions, guaranteed FIFO business decisions across services, or comprehensive automated full-system E2E and chaos tests.
- Local tracing, metrics and dashboards are implemented, but comprehensive operational alerting, telemetry retention and production observability qualification remain future work. The bounded local performance tests do not establish production capacity or latency SLOs.
- Intermittent Registration and Analytics integration-test failures have passed on rerun; their root causes are not confirmed. Test/CI reliability review is deferred to M6 unless the failures become reproducible or block delivery.
- Kubernetes is local, single-node and single-replica. No safe concurrent-replica qualification, HA, HPA, versioned rollout/rollback, cluster-loss recovery or Kubernetes-specific observability/performance qualification is claimed. Local SQL `sa`, trusted local certificates, mutable image tags and locally created Kubernetes Secrets are development choices, not production release/security controls. Full fresh-cluster reproduction is not independently validated.

The focus is **production-aware engineering with explicit tradeoffs**, not a claim that this incremental portfolio platform is production-ready.
