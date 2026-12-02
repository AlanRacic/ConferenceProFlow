# M5.5B — Kubernetes controlled recovery and single-replica rollout

**Status:** runbook, execution pending. M5.5A was reported successful by the local operator; the actual SQL result set and session identity have not been independently reviewed here.

## Goal and boundaries

Reuse the completed capacity-two session. Suspend the Allocation Deployment, accept one additional registration, observe it durably Pending with its request outbox published, restore Allocation, and verify it becomes Rejected because both seats are already reserved. Then restart the Registration Deployment through a normal Kubernetes rollout and verify the same registration and session totals again. This is a bounded local functional exercise, not a crash, broker outage, database failover, throughput, zero-downtime, or multi-replica qualification test. No image, business code, migration or manifest changes are required.

## Preconditions

- Context `docker-desktop`, namespace `conferenceproflow`, branch `feature/k8s-e2e-validation`. M5.5A result: 20/20 PASS, three finalized registrations (2 confirmed, 1 rejected), capacity/reserved 2/2. If the saved session is uncertain, use the existing M5.5A check script to verify it before proceeding.
- Three application Deployments at one replica; three infrastructure StatefulSets running; PVCs bound. No host application processes or Compose data services running. No concurrent demo or load traffic.
- Terminal 1: SQL forwarding at 15433 (leave running). Terminal 2: commands. Terminal 3: API forwarding at 18080 (restart only after Registration rollout).
- SQL Server Object Explorer must use `127.0.0.1,15433`, `ConferenceProFlowRegistration` for both read-only checks. Do not edit the database, reset inventory or reuse the Compose connection.

## 1. Suspend Allocation and accept one new registration

In terminal 2 (one command per line):

```powershell
kubectl --context docker-desktop -n conferenceproflow get deployments,statefulsets,pods
kubectl --context docker-desktop -n conferenceproflow scale deployment/allocation --current-replicas=1 --replicas=0
kubectl --context docker-desktop -n conferenceproflow wait --for=delete pod -l app.kubernetes.io/name=allocation --timeout=120s
kubectl --context docker-desktop -n conferenceproflow get pods -l app.kubernetes.io/name=allocation
```

If `wait` finds no matching resource, confirm the last command reports no resources; that is the desired state. Do not submit a registration while any Allocation Pod still exists. Do not force delete. If unable to suspend cleanly, restore the replica count and investigate.

Open [M5_5B_K8S_RECOVERY.http](M5_5B_K8S_RECOVERY.http). Set the session ID from M5.5A request 02 and a unique runTag. Send 01 and 02 once, in order; require HTTP 201 and a valid ID for each. Set registrationId to the ID returned by request 02 of THIS file. Send 03 (GET) to observe Pending. HTTP 201 indicates acceptance, not business confirmation. If a POST returns an unexpected result, inspect persisted state rather than retrying. Do not commit the edited local HTTP values; restore placeholders before staging.

Run [M5_5B_K8S_RECOVERY_PENDING_CHECKS.sql](M5_5B_K8S_RECOVERY_PENDING_CHECKS.sql) in a new SQL query after replacing both placeholders, keeping the template unchanged. Wait for 21/21 PASS while Allocation is stopped (up to 120 seconds of diagnostic polling; no SLO). Expected: total 4, Pending 1 (the exact new ID), Confirmed 2, Rejected 1, Registration request Outbox total/published 4, downstream counts unchanged at 3 and Analytics projection still 2/1. PublishedAtUtc is the application's recorded publication marker, not direct inspection of RabbitMQ queue depth. Do not require a fixed backlog metric or elapsed time. Capture the results before restoring Allocation. If interrupted or a check fails, restore Allocation promptly and investigate; do not leave it suspended or blindly repeat the scenario.

## 2. Restore Allocation and verify catch-up

In terminal 2:

```powershell
kubectl --context docker-desktop -n conferenceproflow scale deployment/allocation --replicas=1
kubectl --context docker-desktop -n conferenceproflow rollout status deployment/allocation --timeout=180s
```

Repeat HTTP GET 03 until the same ID is Rejected. In SQL Server Object Explorer execute [M5_5B_K8S_RECOVERY_FINAL_CHECKS.sql](M5_5B_K8S_RECOVERY_FINAL_CHECKS.sql) with the same two IDs (read-only, repeat if needed). Require 21/21 PASS: four total, 2 confirmed, 2 rejected, 0 pending, capacity/reserved 2/2, four published/processed records at each messaging boundary, Analytics projection 2/2 and four processed events. The fourth ID must be Rejected. Capture the evidence. If not converged after up to 120 seconds, inspect application logs and state; do not submit another registration.

## 3. Restart Registration through its Deployment

Only after the recovery result is PASS, in terminal 2:

```powershell
kubectl --context docker-desktop -n conferenceproflow get pods -l app.kubernetes.io/name=registration
kubectl --context docker-desktop -n conferenceproflow rollout restart deployment/registration
kubectl --context docker-desktop -n conferenceproflow rollout status deployment/registration --timeout=180s
kubectl --context docker-desktop -n conferenceproflow get pods -l app.kubernetes.io/name=registration
```

Record the old and new Pod names; they should differ. The existing Recreate strategy remains in effect; this replaces the Pod using the same local image, not a deployment of a new application version. Temporary downtime is acceptable. No force deletion, rollback or replica increase above one is required.

In terminal 3, stop the old forwarding process with Ctrl+C if it has not already exited, then re-establish it:

```powershell
kubectl --context docker-desktop -n conferenceproflow port-forward --address 127.0.0.1 service/registration 18080:8080
```

In terminal 2:

```powershell
Invoke-RestMethod http://127.0.0.1:18080/health
kubectl --context docker-desktop -n conferenceproflow get deployments,statefulsets,pods,pvc
```

Repeat GET 03 and the same final SQL query once. Require unchanged Rejected status and 21/21 PASS. Require three application Deployments back at 1/1 and data StatefulSets 1/1 with PVCs Bound. Leave both tunnels and workloads running for the next stage.

## Architectural interpretation

Manual scaling to zero suspends the worker, not its database or message broker. The request can be accepted durably without immediate allocation. Once the worker returns, asynchronous processing catches up without resubmitting the request. This experiment checks counts and a specific registration ID, not all possible duplicate or loss scenarios. SQL reads span separate databases without a distributed snapshot; only stable end states are compared.

Recreate reduces normal update overlap for the existing single-replica publishers and processors. It is not a distributed lease or a guarantee of single execution under all failures. Multiple active replicas, HPA, shared Outbox claim/lease design, broker failover, and continuous availability remain unqualified. A same-image rollout is not a version upgrade or rollback validation. No Kubernetes PVC deletion, stateful workload restart, or cluster reset is performed.

## Evidence to record after execution

| Check | Expected | Actual |
| --- | --- | --- |
| M5.5A baseline | 20/20 PASS | Pending confirmation of exact evidence |
| Allocation suspended | No Allocation Pods | Not yet measured |
| Fourth registration accepted | 201; Pending | Not yet measured |
| SQL during interruption | 21/21 PASS | Not yet measured |
| Allocation restored | 1/1 | Not yet measured |
| SQL after recovery | 21/21 PASS | Not yet measured |
| Registration rollout | New Pod; rollout complete | Not yet measured |
| HTTP after rollout | Healthy; same ID Rejected | Not yet measured |
| SQL after rollout | 21/21 PASS | Not yet measured |
| Final workload and storage state | All 1/1; PVCs Bound | Not yet measured |

Retain raw results locally, not credentials or edited ID-bearing SQL/HTTP files. Update the validation record with actual results before the M5.5 PR. CI is a separate gate; no repeat of the M4 benchmark is required.

## Kubernetes reference

- [Manual scaling](https://kubernetes.io/docs/tasks/run-application/scale-deployment/)
- [Deployments and rollout status](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)
- [kubectl rollout restart](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_rollout/kubectl_rollout_restart/)
