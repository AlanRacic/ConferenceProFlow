# ConferenceProFlow — M5.5 Kubernetes Validation Report

**Milestone:** M5 — Container Orchestration & Kubernetes  
**Scope:** M5.5A — End-to-End Business Validation; M5.5B — Controlled Recovery and Rollout  
**Validation date:** 2 December 2026  
**Environment:** Local Docker Desktop Kubernetes, namespace `conferenceproflow`, single-replica .NET 10 application deployments; dedicated SQL Server, RabbitMQ and Kafka StatefulSets with persistent volumes.  
**Status:** Local scenarios validated; pull request and CI acceptance pending.

## 1. Objective

Demonstrate that the existing distributed business workflow operates in Kubernetes, preserves capacity constraints during a controlled Allocation Worker outage, resumes processing without resubmitting the registration, and retains business state across a Registration API pod replacement. This is a local functional and recovery demonstration, not a production availability or capacity qualification.

The existing Docker Compose environment is independent of this deployment. The validation used the Kubernetes SQL connection through `127.0.0.1,15433` and the API through `http://127.0.0.1:18080`. No business code, schema, application images or deployment manifests were changed in M5.5.

## 2. Validation results

All values below refer to the same successfully validated capacity-two session, not global database totals.

| Indicator | M5.5A baseline | M5.5B outage | After Allocation recovery | After Registration restart |
| --- | ---: | ---: | ---: | ---: |
| Registrations | 3 | 4 | 4 | 4 |
| Pending | 0 | 1 | 0 | 0 |
| Confirmed | 2 | 2 | 2 | 2 |
| Rejected | 1 | 1 | 2 | 2 |
| Capacity | 2 | 2 | 2 | 2 |
| Reserved count | 2 | 2 | 2 | 2 |
| Registration request Outbox published | 3 | 4 | 4 | 4 |
| Allocation Inbox processed | 3 | 3 | 4 | 4 |
| Allocation decisions | 3 | 3 | 4 | 4 |
| Allocation result Outbox published | 3 | 3 | 4 | 4 |
| Analytics Outbox published | 3 | 3 | 4 | 4 |
| Analytics confirmed | 2 | 2 | 2 | 2 |
| Analytics rejected | 1 | 1 | 2 | 2 |
| Analytics processed events | 3 | 3 | 4 | 4 |
| SQL checks passed | 20/20 | 21/21 | 21/21 | 21/21 |

Evidence: baseline and outage results were supplied as SQL result screenshots. Successful recovery and subsequent rollout were reported by the developer; final post-rollout screenshots show 21/21 PASS, four registrations with statuses 1, 1, 2, 2, the expected Analytics counts, running infrastructure/application pods (visible subset), completed Kafka topic initialization Job, and all three PVCs Bound. The fourth registration identity was checked by the SQL scripts. Raw logs and test identifiers are retained locally if needed, rather than embedded in this report. The reported intermediate recovery result is not a separately archived result export in this report.

## 3. M5.5A — Business workflow

A new conference and session were created, and the guarded development-only Allocation inventory seed provisioned two seats. Three distinct participants submitted registrations to the same session.

The final SQL check covers Registration status, inventory, the operational Outbox and Inbox, Allocation decisions, result publication, and Analytics projection/event counts. All 20 checks passed on the successful retry. The observed workflow is consistent with the expected HTTP → Registration SQL → RabbitMQ → Allocation → RabbitMQ → Registration finalization → Kafka → Analytics SQL processing path.

## 4. M5.5B — Controlled recovery and rollout

1. Scale `deployment/allocation` from one replica to zero and verify its pod is removed.
2. Submit one additional registration to the already full session; verify it is accepted and remains Pending while Allocation is unavailable. The SQL outage check passed 21/21, including publication of the fourth registration request while only three Allocation decisions and Analytics events existed.
3. Scale Allocation back to one replica and wait for its deployment rollout. The fourth registration reaches Rejected, as the two seats are already reserved. The final state is two Confirmed and two Rejected, with no Pending registrations in this session. No new POST was required to complete the fourth registration.
4. Restart `deployment/registration` using the existing image and Recreate strategy. Re-establish the local API port forward if interrupted. Verify application health and the same registration's persisted status; repeat the final SQL check.
5. The final check passes 21/21, with the Analytics projection and capacity state intact.

The observed persistent state is stored in the separate SQL Server workload. Replacing an application pod does not replace the database. All three PVCs were Bound in the final evidence. This does not independently establish durability across deletion of a data StatefulSet, storage failure or cluster loss.

## 5. Execution deviations and safeguards

- The initial M5.5A attempt returned 3/20 checks passed. The reported execution sequence suggests session identity confusion (repeated session creation), but the exact cause was not independently established. A new session and unique participant run tag were used for the successful retry without code changes. The earlier attempt is excluded from successful scenario evidence. Its local records were not reset; global backlog/cleanliness is not inferred from session-scoped checks.
- During M5.5B the final SQL script was initially opened against `master`. The database guard rejected execution with error 51510. Selecting `ConferenceProFlowRegistration` on the Kubernetes connection resolved the execution context issue. This was not a failed business invariant.
- The SQL checks are read-only and can be repeated while the asynchronous workflow converges. POST requests should not be repeated to force catch-up. Local session/registration IDs and unique retry tags should not be committed in reusable templates.
- The development-only inventory seed is not production session provisioning. Verify the actual server/port and database before executing it.

## 6. Scaling and availability boundaries

The tested scaling operation was 1 → 0 → 1 for Allocation. It is not proof of safe concurrent replicas, horizontal autoscaling, zero-downtime rolling updates or exactly-once delivery.

The single-replica Recreate application deployment strategy reduces overlap during ordinary deployment updates, at the cost of temporary downtime. It does not replace application-level distributed claims, leases or other coordination. Multi-replica Outbox/Inbox processing, Kafka consumer rebalance safety and production readiness remain unqualified. The restart reused the existing image; no new-version rollout or rollback was tested.

Registration process health does not prove all downstream dependencies are healthy. Worker startup/availability is not proof of business readiness; the SQL checks provide complementary business evidence. No broker/node failure, PVC recreation, cluster rebuild, sustained load, Kubernetes telemetry stack or production SLO is validated by these scenarios.

## 7. Reproduction references

- [M5.5A validation guide](M5_5A_KUBERNETES_E2E_VALIDATION.md)
- [M5.5A HTTP requests](M5_5A_K8S_E2E.http)
- [Guarded inventory seed](M5_5A_K8S_E2E_SEED.sql)
- [M5.5A SQL checks](M5_5A_K8S_E2E_CHECKS.sql)
- [M5.5B recovery and rollout guide](M5_5B_KUBERNETES_RECOVERY_AND_ROLLOUT.md)
- [Recovery HTTP requests](M5_5B_K8S_RECOVERY.http)
- [Outage SQL checks](M5_5B_K8S_RECOVERY_PENDING_CHECKS.sql)
- [Final SQL checks](M5_5B_K8S_RECOVERY_FINAL_CHECKS.sql)

## 8. Acceptance and next steps

Local M5.5 functional and recovery validation is complete for the tested scenario. Review the reusable templates for local IDs, retry tags and secrets, then merge after the configured GitHub CI checks pass. Existing CI tests are application regression tests, not automatic Kubernetes E2E validation.

M5.6 will consolidate reproducible deployment/startup/shutdown instructions, document remaining Kubernetes limitations, and update the main README before closing M5. A clean-environment reproduction has not been demonstrated by M5.5. Final test-suite and CI reliability review remains planned for M6.
