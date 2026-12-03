# ConferenceProFlow — M5.6 Kubernetes deployment and operations runbook

**Reference environment:** Windows, Docker Desktop Kubernetes (kubeadm), context `docker-desktop`, namespace `conferenceproflow`, .NET 10 SDK. Local-only; no paid registry or cloud services. This guide consolidates the implemented M5.1–M5.5 workflow. It is not a new automated installer or proof of a separate fresh-cluster deployment.

## 1. Choose the correct path

- **First deployment:** follow section 2 in order on a dedicated, empty project namespace. Do not delete an existing namespace to make it empty.
- **Resume an existing deployment:** follow section 3. Do not recreate Secrets, rerun migrations, reinitialize Kafka, rebuild images or reapply manifests merely because the PC restarted.
- **Pause:** follow section 4. Docker Compose remains a separate supported development mode; avoid running duplicate infrastructure unnecessarily.

Use Developer PowerShell from the repository root. Every command below is a single line. Explicit `--context docker-desktop` prevents accidental targeting of another cluster. Stop on errors, investigate first, and never print Secret contents or delete volumes to fix startup failures.

## 2. First deployment — ordered checklist

| Step | Instructions / source | Acceptance gate |
|---|---|---|
| 1. Prerequisites | Clone the repo, install .NET 10 SDK and Docker Desktop (Linux containers); use [local development](LOCAL_DEVELOPMENT.md) for `.env` setup. Stop host .NET processes and any Compose services. Enable local Kubernetes per [M5.1](M5_1_KUBERNETES_FOUNDATION.md). | Node Ready; default StorageClass; compatible local image store. |
| 2. Namespace | `kubectl --context docker-desktop apply -f infrastructure/k8s/namespace.yaml` | `conferenceproflow` Active. |
| 3. Images | Build the three images below; optional isolated startup smoke in [M5.2](M5_2_APPLICATION_IMAGES.md). | Three `m5-local` tags accessible to cluster. Remove disposable smoke pods before the main deploy. |
| 4. Data infrastructure | Follow [M5.3](M5_3_KUBERNETES_DATA_INFRASTRUCTURE.md): create `conferenceproflow-infrastructure` Secret once from local Compose config; server dry-run and apply `infrastructure/k8s/data`; verify service connectivity. | SQL Server, RabbitMQ, Kafka Ready; 3 PVCs Bound. |
| 5. Kafka initialization | Follow M5.3: apply `infrastructure/k8s/jobs/kafka-topic-init.yaml`; wait for Complete; check topic descriptions. | Business topic 3 partitions / RF1 / 7-day retention, smoke topic 1 partition / RF1 / 1-day retention. |
| 6. Database initialization | Follow [M5.4](M5_4_KUBERNETES_APPLICATION_DEPLOYMENT.md), sections 2–4. Forward SQL locally on 15433, set temporary migration configuration in a separate terminal, check each DbContext target, apply existing migrations, verify schemas. | Three correct databases, migration histories and required tables. Close temporary migration terminal. |
| 7. App configuration and workloads | Follow M5.4 sections 5–7: create runtime database Secret once; server dry-run and apply `infrastructure/k8s/apps`; wait for all three rollouts. | One Ready replica each, no repeated crashes; API `/health` and GET conferences succeed. |
| 8. Business demo | [M5.5A](M5_5A_KUBERNETES_E2E_VALIDATION.md) for a fresh capacity-two session; [M5.5B](M5_5B_KUBERNETES_RECOVERY_AND_ROLLOUT.md) for recovery. Use new unique run tags and exact session ID for the guarded seed/checks. | 20/20 baseline; 21/21 outage, recovery and restart for the same session. Do not repeat POSTs on delays. |

Local application builds, executed separately from repository root:

```powershell
docker build -f infrastructure/docker/registration.Dockerfile -t conferenceproflow/registration:m5-local .
docker build -f infrastructure/docker/allocation.Dockerfile -t conferenceproflow/allocation:m5-local .
docker build -f infrastructure/docker/analytics.Dockerfile -t conferenceproflow/analytics:m5-local .
```

Do not recursively apply all of `infrastructure/k8s`: `smoke/` is deliberately isolated and initialization must precede application startup. If any existing resource is discovered during first setup, switch to the resume path or investigate its provenance before altering it. `.env` and locally created Secrets are not included in Git. These instructions reference existing tested stage guides instead of duplicating credential-handling commands. A new clone requires local credential setup; no previously populated databases are shipped.

## 3. Resume existing deployment after a PC restart

Open Docker Desktop, wait for Kubernetes, open the repository in Visual Studio. Use one command terminal:

```powershell
kubectl --context docker-desktop get nodes
kubectl --context docker-desktop -n conferenceproflow get deployments,statefulsets,pods,pvc,job
kubectl --context docker-desktop -n conferenceproflow get secret conferenceproflow-infrastructure conferenceproflow-app-databases
docker image ls conferenceproflow/*
```

Expect the node Ready, three application Deployments and three data StatefulSets 1/1, six long-running pods Ready, three PVCs Bound, topic Job Complete, two Secrets with three data keys each and three local application image tags. The completed Job pod is not expected to be Running. Allow startup convergence; if a resource is absent or repeatedly failing, inspect it rather than recreating the cluster. If explicitly paused at zero replicas, use section 4 to restore desired replicas.

**API access — dedicated terminal, leave open:**

```powershell
kubectl --context docker-desktop -n conferenceproflow port-forward --address 127.0.0.1 service/registration 18080:8080
```

**Command terminal:**

```powershell
Invoke-RestMethod http://127.0.0.1:18080/health
Invoke-RestMethod http://127.0.0.1:18080/api/conferences
```

Expect Healthy and a successful database read; the previously populated environment should retain its existing conference records. A successful GET is not full downstream readiness or proof of all business invariants. No new registrations required for a routine restart check. If the previous M5.5 final session and registration IDs are available, the final read-only SQL check can optionally verify them again; do not generate replacements merely to recover IDs.

**SQL access only when needed — separate terminal:**

```powershell
kubectl --context docker-desktop -n conferenceproflow port-forward --address 127.0.0.1 service/sqlserver 15433:1433
```

Use SQL Server Object Explorer at `127.0.0.1,15433`, not the Compose port 14333. Never run migrations or the inventory seed merely to check a resume. Port-forward processes are temporary and may end on pod replacement or PC shutdown. Start a new tunnel when needed; bind only to loopback. `Ctrl+C` stops the tunnel, not the underlying Service or workload.

## 4. Pause and resume without deleting data

**Normal PC shutdown:** finish the active operation, stop submitting requests, close active tunnels with Ctrl+C, save files, close Visual Studio and quit Docker Desktop normally. Do not reset Kubernetes or prune volumes/images. On restart use section 3. This is a local workflow, not a backup or disaster recovery plan.

**Optional resource-saving pause while keeping Docker Desktop running (e.g. for Testcontainers):** use only when no active scenario is in progress and the infrastructure is healthy. Stop local requests and tunnels. First inspect the actual PVC retention policy:

```powershell
kubectl --context docker-desktop -n conferenceproflow get statefulsets -o 'custom-columns=NAME:.metadata.name,WHEN_SCALED:.spec.persistentVolumeClaimRetentionPolicy.whenScaled,WHEN_DELETED:.spec.persistentVolumeClaimRetentionPolicy.whenDeleted'
```

Continue only if each `whenScaled` is `Retain` or omitted (Kubernetes default Retain). Stop if any is Delete or unexpected. This preserves existing PVCs during normal scale-down, not against storage loss. Then stop application workloads first:

```powershell
kubectl --context docker-desktop -n conferenceproflow scale deployment/registration deployment/allocation deployment/analytics --replicas=0
kubectl --context docker-desktop -n conferenceproflow get pods
```

Wait until all three app pods are gone (do not force delete); then:

```powershell
kubectl --context docker-desktop -n conferenceproflow scale statefulset/sqlserver statefulset/rabbitmq statefulset/kafka --replicas=0
kubectl --context docker-desktop -n conferenceproflow get statefulsets,pods,pvc
```

Wait for all three data pods to terminate; PVCs must remain Bound. The completed Job may remain. Do not delete namespace, PVCs or PVs. This optional pause procedure has not yet been separately runtime-tested as a whole; the normal PC restart path is the primary workflow.

**Resume from an intentional scale-to-zero pause** (not a normal PC restart):

```powershell
kubectl --context docker-desktop -n conferenceproflow scale statefulset/sqlserver statefulset/rabbitmq statefulset/kafka --replicas=1
kubectl --context docker-desktop -n conferenceproflow get pods
kubectl --context docker-desktop -n conferenceproflow wait --for=condition=Ready pod/sqlserver-0 pod/rabbitmq-0 pod/kafka-0 --timeout=480s
```

If pods have not yet appeared, wait for their creation before running the wait command. After readiness, verify SQL, RabbitMQ and Kafka using the M5.3 service checks before enabling applications. Verify the previously initialized topics still exist. Then:

```powershell
kubectl --context docker-desktop -n conferenceproflow scale deployment/registration deployment/allocation deployment/analytics --replicas=1
kubectl --context docker-desktop -n conferenceproflow rollout status deployment/registration --timeout=180s
kubectl --context docker-desktop -n conferenceproflow rollout status deployment/allocation --timeout=180s
kubectl --context docker-desktop -n conferenceproflow rollout status deployment/analytics --timeout=180s
```

Follow section 3 for status and tunnels. No credential regeneration or migrations unless intentionally needed and separately reviewed. Do not reapply manifests while intending to stay paused: their declared replica count is one.

## 5. Troubleshooting and operational boundaries

| Symptom | First action |
|---|---|
| Node NotReady / API unreachable | Check Docker Desktop Kubernetes status; do not reset. |
| ErrImageNeverPull | Check local image store and required tag; use M5.2 build instructions only if missing. |
| Pending PVC | Inspect PVC and default StorageClass; preserve existing volumes. |
| CrashLoopBackOff | Inspect pod description and its logs (including `--previous` if restarted); do not expose credentials. |
| API tunnel terminated | Check Registration pod status and restart local forwarding. |
| Health OK but registration not finalizing | Inspect relevant worker/broker logs and read-only SQL for the same session; do not resubmit POST. |
| SQL guard rejects query | Verify port 15433 and Registration/Allocation database selection. |

The development deployment uses `sa`, local trusted certificates, mutable image tags and Kubernetes Secrets without production-grade secret storage guarantees. Single-node/single-replica only; Recreate reduces ordinary rollout overlap but does not fence concurrent publishers. A bound PVC is not a backup. Worker startup is not comprehensive dependency readiness. No Kubernetes telemetry stack, HPA, HA, broker failover, versioned release/rollback or sustained load benchmark is demonstrated here.

## 6. Milestone evidence and closure gate

M5.1–M5.5 were implemented and validated in stages and merged after CI as reported by the developer. See the [M5.5 validation report](M5_5_KUBERNETES_VALIDATION_REPORT.md) for the actual 20/20 and 21/21 SQL results, failed initial attempt exclusion, and evidence boundaries. No new-version rollout or safe concurrent multi-replica processing was tested. M4 performance measurements remain separate from Kubernetes.

M5.6 closure checks: existing cluster resumes with expected objects and local images, API health and GET succeed; the committed deployment manifests are accepted by server dry-run; documentation links exist; Git diff reviewed and CI passes. Record actual outcomes in the M5.6 PR. These checks do not replace a complete fresh-cluster reproduction, which remains unverified as a single clean-room exercise. Existing application CI is not automated Kubernetes E2E validation. No need to rerun M4 workloads or M5.5 POST requests for this documentation review.

Next: M6 delivery/final review, including intermittent integration-test failures and CI reliability. Root causes of earlier intermittent failures remain unconfirmed; do not weaken safety assertions or hide failures with indiscriminate retries.

References: [StatefulSet PVC retention](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/#persistentvolumeclaim-retention), [port forwarding](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_port-forward/), [Docker Desktop Kubernetes](https://docs.docker.com/desktop/use-desktop/kubernetes/).
