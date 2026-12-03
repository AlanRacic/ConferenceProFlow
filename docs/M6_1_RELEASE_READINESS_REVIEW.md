# ConferenceProFlow — M6.1 Release Readiness Review

**Date:** 2026-12-03  
**Baseline:** `master` at `f57c03d3500ab797334a96815f310d71ec05c758` (M5.6 merge, PR #64)  
**Work item:** [Issue #65](https://github.com/AlanRacic/ConferenceProFlow/issues/65)  
**Status:** Risk-based static review completed; M6.1 documentation PR/CI pending. Final release gates remain open.

## 1. Review scope and evidence

The supplied Git archive contains 372 tracked files and embeds the same commit SHA as the GitHub master revision previously retrieved via the connected repository. The archive was used for local static inspection of the critical business, messaging, SQL, replay, test and configuration paths. This is a targeted architecture and correctness review, not a line-by-line audit of all 372 files, a penetration test or a new runtime qualification. No source code or infrastructure changes are proposed in this work item. No new tests were executed by this review.

The original requirements are in [PROJECT_CHARTER.md](PROJECT_CHARTER.md). Prior evidence is retained in [M3 milestone validation](M3_MILESTONE_VALIDATION.md), [M4 milestone validation](M4_MILESTONE_VALIDATION.md), [M4.5 measurements](M4_5_FINAL_VALIDATION_REPORT.md), [M5.5 validation](M5_5_KUBERNETES_VALIDATION_REPORT.md) and [M5.6 runbook](M5_6_KUBERNETES_RUNBOOK.md). A previous passing run is evidence of that run, not proof of deterministic future execution.

## 2. Charter traceability

| Requirement | Source/evidence and disposition |
| --- | --- |
| FR-001 Conference management | `Conference`, `ConferenceSession`, `ConferenceEndpoints` and `ConferenceContracts` maintain identifiers, titles/names and dates. Capacity belongs to Allocation's `SessionInventory`, not the conference response; inventory is seeded manually. **Partial against literal charter**, sufficient for the documented local demo. |
| FR-002 Registration | `RegistrationEndpoints` creates a Pending registration and Outbox row together; existing HTTP integration coverage. Implemented. |
| FR-003 Capacity allocation | `AllocationProcessingService`, `SessionInventory`, `AllocationDbContext`; optimistic concurrency and database constraints. M5.5 and concurrency tests. Implemented within tested scenarios. |
| FR-004 Registration status | GET by registration ID and domain transitions through reconciliation. M5.5 demonstrates all three states. Implemented. |
| FR-005 Reliable messaging | RabbitMQ request/result publishers and consumers, SQL Outbox/Inbox, explicit acknowledgements. Implemented for defined recoverable scenarios. |
| FR-006 Idempotency | Participant/session uniqueness, allocation and result receipt uniqueness, Analytics ledger. Repeated registration POST returns 409, not a replay of the original response; no general client idempotency-key protocol. Duplicate business operations protected within stated boundaries. |
| FR-007 Business events | `RegistrationRequestedV1`, `AllocationDecidedV1`, `RegistrationFinalizedV1` and corresponding receivers; stable durable event IDs. Implemented. |
| FR-008 Analytics | `AnalyticsEventProcessingService`, `KafkaAnalyticsConsumerService` and bounded `KafkaAnalyticsReplayRunner`. Implemented within retained-event and isolation boundaries. |
| FR-009 Monitoring | OpenTelemetry tracing and metrics, local Jaeger/Prometheus/Grafana and basic API health. Implemented locally; downstream readiness and Kubernetes telemetry qualification remain limited. |
| NFR-001 Reliability | SQL-first receipt and projection processing, post-broker-confirmation publication updates; M2/M3/M5 recovery evidence. Defined failures demonstrated, not arbitrary failure recovery. |
| NFR-002 Data consistency | SQL constraints, local transactions, `RowVersion`, retry of complete Allocation decision; Analytics locks and ledger. Existing concurrency regression coverage. |
| NFR-003 Performance | k6 HTTP metrics, SQL timing and sampled backlog comparisons in M4. Measurable; production throughput/SLO not established. |
| NFR-004 Scalability | Kubernetes single-replica Recreate deployments, 1→0→1 recovery and replacement demonstrated. **Partial**: concurrent replica safety not established. |
| NFR-005 Maintainability | Three application projects, feature/domain/processing/persistence separation, five test projects and CI. Risk-based architecture review complete; test reliability gate remains open. |
| NFR-006 Reproducibility | Local Compose/Kubernetes documentation and prior deployment/build evidence. **Partial** pending M6.4 clean-checkout review; no paid services required by documented design. |
| NFR-007 Security | Local config separation and locally created Secrets; no API authentication/authorization. **Partial** pending security/dependency review and explicitly local release boundary. |

## 3. Critical-path source findings

Paths below are relative to the repository. Short class names refer to the corresponding source files in the named project. The test names are existing coverage, not newly executed results.

| Boundary | Static evidence | Existing coverage / conclusion |
| --- | --- | --- |
| Registration API → SQL | Registration.Api `Features/Registrations/RegistrationEndpoints.cs`: existence checks, duplicate check, one `SaveChangesAsync` for Registration + Outbox; unique violation returns Conflict. `RegistrationDbContext` enforces uniqueness. | `CreateRegistration_WithDuplicate_ReturnsConflict`, `SaveDuplicateRegistration_ThrowsDbUpdateException`. No HTTP-to-broker dual write. |
| SQL → RabbitMQ | Registration `OutboxPublisherService` and Allocation `AllocationOutboxPublisherService`: confirmation-enabled channels, persistent messages, mandatory publish and SQL success update after confirmation. Registration adaptive polling uses batch outcome. | `UnroutableMessage_RemainsUnpublishedAndRecordsFailure`, `PreviouslyDeliveredMessage_CanBePublishedAgain`, `BrokerOutage_RetriesStoredEventAfterBrokerRecovery`. ACK/SQL gap can redeliver; no exactly-once claim. |
| RabbitMQ → Allocation Inbox | `RegistrationRequestConsumerService` calls `InboxReceiveService`; SQL receipt precedes ACK. Duplicate message/registration recognized; conflicting payloads use parking path. | `SameMessageDeliveredTwice_ReturnsDuplicateMessage`, `SqlServerUnavailable_MessageIsRetriedAfterRecovery`, `ConflictingRegistration_IsMovedToParkingQueue`. |
| Allocation decision | `Processing/AllocationProcessingService.cs`: one SaveChanges for inventory, allocation, Inbox and result Outbox; retry whole decision with cleared EF tracker on recognized concurrency failure. `AllocationDbContext` enforces RowVersion and capacity constraints. | `StaleInventoryVersion_RollsBackAllocationAndInboxUpdate`, `ConcurrentProcessingOfSameMessage_CreatesOnlyOneAllocation`, `HundredConcurrentRequests_ConfirmOnlyTenAvailableSeats`. |
| Missing inventory / failed work | `AllocationInboxProcessorService` filters work without inventory and uses per-message in-memory cooldown; isolated scoped DbContext per work item. | Pending work is not silently rejected or discarded; provisioning and durable operational escalation remain limitations. |
| Allocation decision → Registration | `AllocationResultReconciliationService` checks message and logical decision identities, rejects conflicting state, writes status, result Inbox and Analytics Outbox in one SaveChanges. Consumer ACK follows durable outcome or confirmed parking. | `DuplicateMessageAndDecision_DoNotDuplicateAnalyticsOutbox`, `Conflict_DoesNotChangeStatusOrCreateAnalyticsEvent`, `SqlUnavailable_DeliveryIsRedeliveredAfterConsumerRestart`. |
| Registration → Kafka | `KafkaAnalyticsOutboxPublisherService` validates durable payload and identity, sends with session key, awaits broker acknowledgement before SQL publication state. Failure keeps work pending. | `KafkaAcknowledged_ButSqlPublicationUpdateFails_RetryUsesSameMessageId`, `KafkaUnavailable_PersistsFailure_ThenPublisherRestartRecoversSameEvent`. |
| Kafka → Analytics | `AnalyticsEventProcessingService` uses explicit SQL transaction, ordered transaction-scoped application locks, unique ledger and atomic aggregate update. `KafkaAnalyticsConsumerService` commits offsets after durable handler result; failed processing or commit recreates consumer session. | `ParallelDistinctRegistrations_SameNewSession_HaveNoLostUpdates`, `ProjectionFailure_RollsBackAlreadyInsertedProcessingRecord`, `ValidDuplicateAndMalformedRecords_UpdateSqlExactlyOnce_ThenCommitOffsets`. SQL and Kafka commit remain independent. |
| Replay | `KafkaAnalyticsReplayRunner` captures per-partition boundaries, checks prior committed offsets and current watermarks; `ReplaySnapshot.ValidateIncoming` refuses gaps/out-of-window offsets. Resume relies on committed offsets, not optimistic manifest progress. | `MissingRetainedRecord_ResumeRefusesToDeclareCompleteOrSkipTheGap` and SQL failure/resume tests. No recovery of expired records, no globally atomic snapshot. |

**Assessment:** No new confirmed release-blocking data-loss or capacity defect was identified in the inspected paths. This is not a guarantee of absence of defects. Preserve these safeguards; do not introduce a new architecture layer, message framework, or broad refactor simply for presentation. Runtime reliability and security remain separate release gates.

## 4. Risk register and decisions

| ID | Priority | Finding / evidence | Disposition |
| --- | --- | --- | --- |
| R01 | P1 | Intermittent Kafka/Registration integration failures previously passed on rerun. Replay fixture starts SQL/Kafka containers but has no explicit coordinator readiness probe; `ReadGroupOffset` calls `Committed` directly. This is a concrete investigation lead, not a proven failure cause. | M6.2: recover failing assertions and CI logs, examine actual readiness and transient error handling; targeted fixes only. |
| R02 | P1 | `.github/workflows/dotnet-ci.yml` uses one solution test step with normal verbosity and no explicit test-result artifact upload. Local contention is documented in `TESTING_RESOURCE_CONSTRAINED.md`. | M6.2: improve diagnostic evidence if warranted; distinguish local resource issues from deterministic failures; preserve full CI coverage. |
| R03 | P1 | Registration `Program.cs` maps `/health` with basic `AddHealthChecks`, without SQL/broker readiness checks. API endpoint authorization absent. | M6.3: review config, network exposure and security hygiene; explicitly document liveness vs downstream readiness. Local-only release; do not expose publicly. |
| R04 | P1 | Documented Kubernetes deployment not independently repeated on a clean cluster. | M6.4: verify practical reviewer path, clean-checkout build and critical setup instructions without resetting the existing cluster. |
| R05 | P2 | FR-001 capacity is not returned by conference/session API; Allocation inventory is manually seeded. Session creation leaves `IsPublished=false`, registration only tests session existence. | Accepted local-demo boundary; document literal requirement gap and future provisioning/publication workflow. Do not silently change demo semantics. |
| R06 | P2 | Registration duplicate POST returns 409; no general HTTP idempotency-key protocol or original-response replay. | Document semantic distinction from message/business deduplication; no new API contract required for this release. |
| R07 | P2 | Publisher polling has no durable multi-instance claims/leases; Allocation cooldown is in memory. | Keep one active replica and Recreate; safe concurrent scaling and durable retry scheduling are future work. |
| R08 | P2 | Analytics poison source Outbox record remains pending with diagnostics; parking/quarantine paths require trusted manual investigation. | Document operational boundary; no automatic deletion or unsafe replay. |
| R09 | P2 | Some historical comments describe already-completed phases (e.g. AnalyticsEventProcessingService header says not wired to Kafka yet); code and current README are authoritative. | Minor maintainability cleanup only if touched later; not a separate refactor. |

P1 = assess before final release (not necessarily a confirmed defect). P2 = documented scope/quality decision. These dispositions apply to a local portfolio release, not to production deployment.

## 5. M6.2 handoff: reliability investigation

1. Retrieve actual failed workflow jobs and logs, including earlier reruns where available. Record exact failing test, assertion, exception and execution context. Distinguish intentional fault-injection logs from failures.
2. Start with `tests/ConferenceProFlow.Analytics.IntegrationTests/Replay/KafkaReplayRunnerIntegrationTests.cs` (retention-gap scenario, direct group-offset query, fixture initialization), Registration `KafkaAnalyticsOutboxPublisherIntegrationTests.cs` (ACK/SQL failure path) and associated fixtures. The latter is a candidate, not an identified failed assertion.
3. Assess readiness of SQL, Kafka topic metadata and group coordinator, bounded async waits, cancellation, fixture isolation/cleanup and CI diagnostics. Reproduce narrow failures first; retain business assertions and existing failure semantics. Do not blanket-retry failed tests or merely increase every timeout.
4. Before integration runs, pause normal workloads using the M5.6 runbook, check StatefulSet PVC retention and keep Docker running. No deletion/reset of existing infrastructure or data. Local integration projects run separately using `--parallel none` as in `TESTING_RESOURCE_CONSTRAINED.md`.
5. Record a focused before/after result for any change; report unresolved intermittent failure causes honestly. Require relevant tests and normal CI, and retain final full release gate.

## 6. M6.1 closure and remaining gates

- [x] Record exact current committed snapshot and inspect critical source paths.
- [x] Map all 16 charter requirements and partial dispositions.
- [x] Record findings, risk priorities and scope decisions.
- [x] Identify M6.2 follow-up and retain evidence boundaries.
- [ ] Merge documentation PR after successful CI.

M6.2 test/CI reliability; M6.3 security/config/dependencies; M6.4 delivery/reproducibility; M6.5 portfolio presentation; M6.6 final validation/release. No new runtime results are asserted by this review. A full production-ready release, authentication, public hosting, HA, safe horizontal scale and production capacity certification are not the target of this milestone. The final portfolio release must state these limitations and disclose any unresolved release-relevant findings.
