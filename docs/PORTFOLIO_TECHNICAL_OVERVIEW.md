# ConferenceProFlow — Technical walkthrough and evidence index

This companion to the [README](../README.md) is intended for backend developers, engineering managers and reviewers who want to inspect implementation choices rather than just a technology list. It records the current engineering scope without claiming production certification. The milestone reports are historical evidence; a status marked pending in an older report reflects its original preparation date, not necessarily the current merge status.

## 1. Where to start in the code

| Question | Code / design entry point |
|---|---|
| How does a registration request become a durable event? | [Registration API](../src/ConferenceProFlow.Registration.Api/), [Outbox publisher](../src/ConferenceProFlow.Registration.Api/Infrastructure/Outbox/OutboxPublisherService.cs), [messaging design](MESSAGING_DESIGN.md) |
| How is delivery acknowledged safely? | [Registration request consumer](../src/ConferenceProFlow.Allocation.Worker/Messaging/Consumers/RegistrationRequestConsumerService.cs), [Allocation inbox processor](../src/ConferenceProFlow.Allocation.Worker/Processing/AllocationInboxProcessorService.cs) |
| How is overbooking prevented? | [Allocation processing service](../src/ConferenceProFlow.Allocation.Worker/Processing/AllocationProcessingService.cs), [Allocation integration tests](../tests/ConferenceProFlow.Allocation.IntegrationTests/Processing/AllocationProcessingServiceIntegrationTests.cs), [concurrency validation](M4_4_B2_CONCURRENCY_VALIDATION.md) |
| How does the final status reach Registration? | [Allocation result publisher](../src/ConferenceProFlow.Allocation.Worker/Messaging/Outbox/AllocationOutboxPublisherService.cs), [result consumer](../src/ConferenceProFlow.Registration.Api/Messaging/Consumers/AllocationResultConsumerService.cs), [reconciliation service](../src/ConferenceProFlow.Registration.Api/Infrastructure/Inbox/AllocationResultReconciliationService.cs) |
| Why can Analytics operate independently? | [Kafka Analytics Outbox publisher](../src/ConferenceProFlow.Registration.Api/Infrastructure/Outbox/KafkaAnalyticsOutboxPublisherService.cs), [Analytics event processing](../src/ConferenceProFlow.Analytics.Worker/Application/Processing/AnalyticsEventProcessingService.cs), [quarantine service](../src/ConferenceProFlow.Analytics.Worker/Application/Processing/AnalyticsQuarantineService.cs) |
| How does bounded replay work? | [Replay runner](../src/ConferenceProFlow.Analytics.Worker/Replay/KafkaAnalyticsReplayRunner.cs), [offset reader](../src/ConferenceProFlow.Analytics.Worker/Replay/KafkaReplayOffsetReader.cs), [replay integration tests](../tests/ConferenceProFlow.Analytics.IntegrationTests/Replay/KafkaReplayRunnerIntegrationTests.cs) |
| How are changes checked automatically? | [GitHub Actions workflow](../.github/workflows/dotnet-ci.yml), [test projects](../tests/), [reliability review](M6_2C_CI_AND_REPLAY_RELIABILITY.md) |
| How are applications delivered? | [Dockerfiles](../infrastructure/docker/), [Kubernetes manifests](../infrastructure/k8s/), [Kubernetes runbook](M5_6_KUBERNETES_RUNBOOK.md) |

## 2. Transaction and acknowledgement boundaries

| Boundary | Durable state and action | Failure behavior / trade-off |
|---|---|---|
| Registration request | Registration and `RegistrationRequestedV1` Outbox record committed to Registration SQL together. | A successful HTTP response accepts work; it does not guarantee final allocation. Publisher confirms precede publication-state updates, so acknowledgement-gap redelivery is possible. |
| Allocation receive | Persist request in the durable Inbox before RabbitMQ acknowledgement. | Acknowledgement does not mean a seat has been allocated. Idempotency and conflict checks protect repeat delivery. |
| Allocation decision | Inventory, Allocation decision, processed Inbox state and `AllocationDecidedV1` Outbox committed together. | Optimistic concurrency and bounded retries protect capacity; independent database ownership avoids cross-service SQL transactions. |
| Registration reconciliation | Final status, result Inbox receipt and Analytics Outbox committed together for a new finalization. | Repeat results are recognized without creating another logical finalization. Conflicting results are handled through the defined conflict/parking path. |
| Kafka publication | Registration publishes `RegistrationFinalizedV1` using the dedicated Analytics Outbox. | Broker acknowledgement and SQL publication state are not atomic. A retry can deliver the same logical event again. |
| Analytics | SQL ledger (`MessageId`, unique `RegistrationId`) and session counts updated in one transaction; session coordination uses a transaction-scoped SQL application lock. | Commit Kafka offsets only after durable handling, recognized duplicates or successful quarantine persistence. SQL commit and offset commit are not a distributed transaction. |
| Replay | Separate consumer group, snapshot, and migrated replay database; partition-specific bounds with explicit resume. | Reuses the durable handler and deduplication logic. Refuses unsafe completion when retained records are missing; bounded retries read offsets only. A replay is not a complete historical reconstruction or a live-group reset. |

The RabbitMQ pipeline uses the direct .NET client, not MassTransit. RabbitMQ serves operational requests and decisions; Kafka is the retained stream of finalized registrations for independent Analytics and replay. Kafka is optional for the basic operational demo. Three live databases are logically service-owned; the fourth database is only for optional isolated replay. All can share one local SQL Server instance.

## 3. Follow a reviewer path

The recommended first path is to inspect the README, build the source and review the automated tests. The operational path is intentionally separate because it needs local credentials, database migrations, the guarded inventory seed and working infrastructure. See [M6.4 delivery review](M6_4_DELIVERY_REPRODUCIBILITY.md).

| Goal | Evidence and reproduction |
|---|---|
| Domain and HTTP API | [Domain model](DOMAIN_MODEL.md), [API requests](REGISTRATION_API.http), [local setup](LOCAL_DEVELOPMENT.md) |
| End-to-end allocation | [M2.6 demo](ALLOCATION_E2E_DEMO.md), [HTTP scenario](ALLOCATION_E2E.http), [guarded inventory seed](ALLOCATION_E2E_SEED.sql) |
| Kafka Analytics | [Design](KAFKA_ANALYTICS_DESIGN.md), [local Kafka](KAFKA_LOCAL_DEVELOPMENT.md), [publication](KAFKA_PUBLISHING.md), [consumer](ANALYTICS_WORKER.md), [live demo](ANALYTICS_E2E_DEMO.md), [SQL verification](ANALYTICS_SQL_VERIFICATION.md) |
| Bounded replay | [Design](KAFKA_REPLAY_DESIGN.md), [safety/setup](KAFKA_REPLAY_SETUP.md), [runner](KAFKA_REPLAY_RUNNER.md), [E2E demonstration](KAFKA_REPLAY_E2E_DEMO.md), [tests](KAFKA_REPLAY_INTEGRATION_TESTS.md), [snapshot storage](REPLAY_SNAPSHOT_STORAGE.md) |
| Observability | [Design](OBSERVABILITY_PERFORMANCE_DESIGN.md), [Jaeger setup](OBSERVABILITY_LOCAL_JAEGER.md), [tracing runbook](OBSERVABILITY_E2E_RUNBOOK.md), [tracing results](OBSERVABILITY_M4_2_VALIDATION_REPORT.md), [Prometheus/Grafana setup](M4_3_PROMETHEUS_GRAFANA_LOCAL.md), [metrics results](M4_3_VALIDATION_REPORT.md), [metrics E2E validation](M4_3_APPLICATION_METRICS_E2E_VALIDATION.md) |
| Performance | [Baseline results](M4_4_VALIDATION_REPORT.md), [adaptive polling design](M4_5_BASELINE_AND_ADAPTIVE_POLLING.md), [baseline runbook](M4_5_BASELINE_RUNBOOK.md), [final results](M4_5_FINAL_VALIDATION_REPORT.md) |
| Kubernetes | [Foundation](M5_1_KUBERNETES_FOUNDATION.md), [images](M5_2_APPLICATION_IMAGES.md), [data infrastructure](M5_3_KUBERNETES_DATA_INFRASTRUCTURE.md), [application deployment](M5_4_KUBERNETES_APPLICATION_DEPLOYMENT.md), [E2E validation](M5_5A_KUBERNETES_E2E_VALIDATION.md), [recovery](M5_5B_KUBERNETES_RECOVERY_AND_ROLLOUT.md), [results](M5_5_KUBERNETES_VALIDATION_REPORT.md), [operations](M5_6_KUBERNETES_RUNBOOK.md) |

### Implemented HTTP endpoints

| Method | Path |
|---|---|
| POST / GET | `/api/conferences` |
| GET | `/api/conferences/{id}` |
| POST / GET | `/api/conferences/{id}/sessions` |
| GET | `/api/conferences/{id}/sessions/{sessionId}` |
| POST | `/api/participants` |
| GET | `/api/participants/{id}` |
| POST | `/api/registrations` |
| GET | `/api/registrations/{id}` |
| GET | `/health` (basic process/application health) |
| GET | `/openapi/v1.json` (Development only) |

Registration API uses ASP.NET Core Minimal API. The Development HTTPS endpoint is `https://localhost:7217`. Kubernetes exposes the API through a local port-forward to `http://127.0.0.1:18080` using the runbook. Do not point the local-only inventory seed at a production or unintended database.

## 4. Selected evidence and interpretation

### Automated tests and CI

The M6.4 pull request [CI run #66](https://github.com/AlanRacic/ConferenceProFlow/actions/runs/47157726696) completed successfully, with 424 tests passing, zero failures or skips and five TRX reports. Earlier M6.2 and M6.3 runs provide independent regression evidence after targeted reliability and security changes. The test count is an execution result, not a code-coverage percentage or guarantee of exhaustive coverage.

| Test project | Tests |
|---|---:|
| Registration.UnitTests | 128 |
| Allocation.UnitTests | 98 |
| Registration.IntegrationTests | 53 |
| Allocation.IntegrationTests | 55 |
| Analytics.IntegrationTests | 90 |
| Total | 424 |

M6.2 addressed three actual CI failure paths using the original logs: a metrics count mismatch, timeout observing a broken-SQL RabbitMQ consumer, and a Kafka coordinator failure in the replay runner. The resulting changes isolated process-wide metrics, replaced transient queue-state observation, improved coordinator readiness/offset reads and added 12 cases for bounded offset-read behavior. Historical causes inferred from log symptoms are distinguished from confirmed stack traces. Automatic whole-test retries were not added. The CI retains normal parallelism, native TRX reports and artifacts; the [resource-constrained test guide](TESTING_RESOURCE_CONSTRAINED.md) covers local execution separately.

### Performance optimization

The former Registration RabbitMQ Outbox loop waited five seconds after each batch, even when the batch was full. The new policy immediately rechecks after a successful full batch and retains the wait after empty/partial batches or publication failures. This preserves existing acknowledgement and retry behavior.

| Local metric | Before 5/s | After 5/s |
|---|---:|---:|
| Accepted / confirmed | 300 / 300 | 301 / 301 |
| Sampled peak pending Registration Outbox rows | ~47 | ~6 |
| Sampled oldest pending age | ~10 s | ~1.1 s |
| SQL business finalization P95 | ~26.5 s | ~25–26 s |
| HTTP failures / dropped iterations | 0 / 0 | 0 / 0 |
| SQL invariants | PASS | PASS |

Each retained workload ran for 60 seconds; one offered iteration creates a participant and submits a registration. The sampled backlog reduction is about 87%, not an 87% reduction in latency. The original 30% finalization P95 goal was not reached and the targeted publication-stage P95 was not remeasured. One run per rate/version, varying warm state, database accumulation and sampled gauges limit inference. See the [full experiment report](M4_5_FINAL_VALIDATION_REPORT.md) for the 2/s comparisons and excluded attempts.

### Kubernetes and recovery

| Same capacity-two session | Initial | Allocation stopped | After recovery | After API restart |
|---|---:|---:|---:|---:|
| Confirmed / Rejected / Pending | 2 / 1 / 0 | 2 / 1 / 1 | 2 / 2 / 0 | 2 / 2 / 0 |
| Reserved seats | 2 | 2 | 2 | 2 |
| Analytics processed events | 3 | 3 | 4 | 4 |
| SQL checks | 20/20 | 21/21 | 21/21 | 21/21 |

The fourth request completes without another POST. The M5.5 report documents the invalid first attempt and database guard correction, and distinguishes developer-reported recovery from screenshot-backed final results. M6.4 additionally exercised the scale-to-zero pause and resume of existing infrastructure, rebuilt three images and accessed prior conference records. This supports local persistence and recovery, not proof of broker/node failover, retention of every broker message or offset, or independent clean-room deployment. No multi-replica safety or zero-downtime claim is made.

## 5. Risk and design decisions

| Decision | Rationale / remaining work |
|---|---|
| Asynchronous acceptance | Keeps HTTP acceptance separate from seat allocation; clients must poll for the eventual outcome. HTTP-level idempotency and automatic inventory provisioning remain deferred. |
| SQL transactions per service | Avoids distributed SQL transaction coordination; requires explicit messaging, retries, deduplication and recovery. No global FIFO or exactly-once guarantee. |
| Single active publisher/processor assumptions | Limits overlap in local deployments. A production multi-replica design would require durable claims/leases and tested coordination; the Allocation cooldown is in memory. |
| Independent Analytics and replay | Prevents Analytics from querying operational databases and keeps replay separate from live offsets and data. Local snapshot storage and retention bounds constrain recovery. |
| Bounded retries | Retry specifically recognized transient offset-read failures within the existing budget; fail safely on permanent/incomplete/exhausted reads. Do not retry entire replay runs or non-idempotent operations blindly. |
| Local infrastructure | Avoids paid services while exercising realistic tooling. Mutable image/base tags, local credentials, single-node storage and loopback port forwarding are development choices. |
| Security and operations | Point-in-time NuGet audit plus CI advisory gate and checkout hardening; no production auth, comprehensive scanning, full monitoring, HA or automated quarantine remediation. |

## 6. Review history

| Topic | Documents |
|---|---|
| Initial requirements and architecture | [Project Charter](PROJECT_CHARTER.md), [Architecture](ARCHITECTURE.md), [M1 review](M1_ARCHITECTURE_REVIEW.md) |
| Enterprise messaging and M3 closure | [Integration review](ENTERPRISE_INTEGRATION_REVIEW.md), [Resilience review](ENTERPRISE_RESILIENCE_REVIEW.md), [Configuration/security](CONFIGURATION_SECURITY_REVIEW.md), [Local reproducibility](LOCAL_REPRODUCIBILITY_REVIEW.md), [Kafka Outbox diagnostics](KAFKA_OUTBOX_OPERATIONAL_VISIBILITY.md), [M3 validation](M3_MILESTONE_VALIDATION.md) |
| M4 closure | [Observability and performance milestone](M4_MILESTONE_VALIDATION.md) |
| M6.1 architecture review | [Release readiness and risks](M6_1_RELEASE_READINESS_REVIEW.md) |
| M6.2 reliability | [Registration](M6_2A_REGISTRATION_TEST_RELIABILITY.md), [Kafka/replay tests](M6_2B_KAFKA_REPLAY_TEST_RELIABILITY.md), [Replay and CI](M6_2C_CI_AND_REPLAY_RELIABILITY.md) |
| M6.3 security | [Security, configuration and dependency review](M6_3_SECURITY_CONFIGURATION_DEPENDENCY_REVIEW.md) |
| M6.4 delivery | [Delivery and reproducibility](M6_4_DELIVERY_REPRODUCIBILITY.md) |
| M6.6 release | [Final release validation and requirement coverage](M6_6_FINAL_RELEASE_VALIDATION.md) |

The portfolio overview consolidates evidence and navigation; it does not replace the implementation or original reports. The final release review records the local portfolio scope and release gates.
