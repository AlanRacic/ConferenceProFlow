# ConferenceProFlow — M6.4 Delivery and Reproducibility

**Status:** Local validation reported successful on 3 December 2026; final M6.4 pull request and CI pending.
**Related issue:** [#71](https://github.com/AlanRacic/ConferenceProFlow/issues/71).
**Reference revision:** `f9ec200373c6e46029d271974779f3a1836ecab0` (M6.3 merge, PR #70).
**Reference environment:** Windows, .NET 10 SDK, Docker Desktop Linux containers, optional Docker Desktop Kubernetes (`docker-desktop`). No paid cloud services are required for the local paths below.

## 1. Choose a reviewer path

| Path | What it demonstrates | Requirements |
|---|---|---|
| Source/build review | Source structure, dependency restore, compilation | Git and .NET 10 SDK |
| Automated tests | Domain behavior, persistence, asynchronous messaging, failure recovery and replay | .NET 10 SDK and Docker for Testcontainers |
| Local operational demo | Registration, capacity-safe allocation and eventual consistency | Docker Compose, local credentials, existing migrations and guarded development inventory seed |
| Extended local demo | Kafka Analytics, isolated replay, tracing, metrics and bounded workloads | Additional configuration from the feature guides |
| Kubernetes demo | Containerized application and stateful infrastructure, controlled recovery | Docker Desktop Kubernetes, local images, configured Secrets and migrated databases |

Start with [the README](../README.md), [architecture](ARCHITECTURE.md) and [the M6.1 release readiness review](M6_1_RELEASE_READINESS_REVIEW.md). The default reviewer path is source/build review; a full Kubernetes cluster is not required to inspect or test the source.

## 2. Clean checkout validation

Create a separate new directory outside the working repository. If the example directory already exists, choose another unused directory rather than deleting it. Keep the existing Compose and Kubernetes data untouched.

```powershell
Test-Path 'C:\work\ConferenceProFlow-release-review'
```

```powershell
git clone --branch master --single-branch https://github.com/AlanRacic/ConferenceProFlow.git C:\work\ConferenceProFlow-release-review
```

```powershell
Set-Location C:\work\ConferenceProFlow-release-review
```

```powershell
git rev-parse HEAD
```

For this review, expect the reference revision above. A later reviewer may use a newer release revision and should record the actual commit. No `.env` or User Secrets need to be copied into this checkout for restore/build. Note that existing User Secrets on the same developer machine can still be associated with the same project IDs; this is a clean source checkout, not a clean machine or account.

```powershell
dotnet tool restore
```

```powershell
dotnet restore ConferenceProFlow.slnx -p:NuGetAudit=true -p:NuGetAuditMode=all -p:NuGetAuditLevel=low '-warnaserror:NU1900,NU1903,NU1904,NU1905'
```

```powershell
dotnet build ConferenceProFlow.slnx --configuration Release --no-restore
```

A reviewer can additionally execute the automated tests with Docker running. For resource-constrained development machines, use the per-project procedure in [the test resource guide](TESTING_RESOURCE_CONSTRAINED.md). For this milestone, the recent complete CI suite is regression evidence; a redundant local full-suite run is not required.

```powershell
dotnet test ConferenceProFlow.slnx --configuration Release --no-build --verbosity normal
```

The local validation does not start Compose, apply migrations or seed data in the clean checkout. Compose has a fixed project name and may reuse existing volumes on the same machine. Do not treat a second checkout as an isolated runtime environment.

## 3. Operational reviewer routes

For the smallest working business demo, use [Local Development](LOCAL_DEVELOPMENT.md) followed by [Allocation E2E](ALLOCATION_E2E_DEMO.md). Set local-only credentials, start infrastructure before migrations, enable the messaging feature flags, create a fresh session and use the guarded development-only inventory seed. The expected capacity-two outcome is two Confirmed and one Rejected registration. No automatic inventory provisioning is claimed.

For the additional analytics path, follow [Kafka Local Development](KAFKA_LOCAL_DEVELOPMENT.md), [Kafka Publishing](KAFKA_PUBLISHING.md), [Analytics Worker](ANALYTICS_WORKER.md) and [Analytics E2E](ANALYTICS_E2E_DEMO.md). Replay is an optional isolated exercise; follow [Replay Setup](KAFKA_REPLAY_SETUP.md) rather than reusing a live group or resetting existing offsets. Observability and performance are optional extensions documented in [the M4 review](M4_MILESTONE_VALIDATION.md).

For a first Kubernetes deployment, follow [the M5.6 Kubernetes runbook](M5_6_KUBERNETES_RUNBOOK.md), including migrations before enabling applications. The following validation is instead a resume of an existing configured environment.

## 4. Build current application images and resume the existing Kubernetes deployment

This section is for the developer's already configured and intentionally paused Kubernetes environment, not a fresh cluster. Verify `docker-desktop`, the `conferenceproflow` namespace, zero replicas for all three Deployments and StatefulSets, and three Bound PVCs before building/resuming. Keep Docker Desktop running. Stop if resources are missing or unexpectedly active. Do not delete the namespace, PVCs or existing Secrets. Do not start Compose at the same time.

```powershell
kubectl --context docker-desktop -n conferenceproflow get deployments,statefulsets,pods,pvc,job
```

From the verified clean checkout, build the existing Dockerfiles using the current source revision. The existing mutable local tags are intentionally refreshed while applications are stopped; this is not a versioned registry release or a rollback exercise. No deployment manifest changes are required.

```powershell
docker build -f infrastructure/docker/registration.Dockerfile -t conferenceproflow/registration:m5-local .
```

```powershell
docker build -f infrastructure/docker/allocation.Dockerfile -t conferenceproflow/allocation:m5-local .
```

```powershell
docker build -f infrastructure/docker/analytics.Dockerfile -t conferenceproflow/analytics:m5-local .
```

```powershell
docker image ls conferenceproflow/*
```

Stop if any image build fails. Return to the original working repository before editing the documentation. Resume in the order documented in the M5.6 runbook: first the data StatefulSets, wait for their pods to exist and become Ready, verify SQL/RabbitMQ/Kafka and the existing topics, then enable the application Deployments. Do not reapply manifests, regenerate credentials, rerun migrations or recreate the topic initialization Job merely to resume.

Use the runbook's API port-forward and check `/health` and `/api/conferences`. Verify that recognizable prior demo conferences remain present. A successful read of prior SQL data and the presence of the existing Kafka topics support persistence and operational recovery, but do not prove all Kafka records, offsets or broker messages survived, or that every business scenario has been revalidated. No new registrations are needed for this check.

## 5. Evidence and release gate

The developer confirmed successful completion of the full M6.4 local procedure (steps 1–9) on 3 December 2026. The outcomes below are developer-reported unless explicitly identified as GitHub-verified. Raw terminal outputs, image IDs and individual PVC identities were not supplied for independent inspection in this phase.

| Check | Outcome | Evidence / boundary |
|---|---|---|
| Clean checkout at reference revision | PASS (reported) | Separate checkout of `master` at the M6.3 reference revision; commit check reported successful. |
| Tool restore, audited dependency restore, Release build | PASS (reported) | All three commands completed successfully under the documented procedure. No separate build log was supplied. |
| All three application image builds | PASS (reported) | Registration, Allocation and Analytics images rebuilt using the existing `m5-local` tags. No immutable digest or running-container image identity comparison was recorded. |
| Scale-to-zero pause | PASS (reported during M6.2) | Workloads stopped without deleting PVCs; resumed in M6.4. |
| Data StatefulSets and service checks after resume | PASS (reported) | SQL connectivity, RabbitMQ vhost, Kafka API and existing topic checks completed successfully. |
| Application Deployments after resume | PASS (reported) | Three application rollouts completed; infrastructure and application workloads returned to the expected ready state and three PVCs remained Bound. |
| API health and existing conference read | PASS (reported) | Health and GET of previously created conferences confirmed; no new business scenario was required. |
| Documentation references | PASS (GitHub-verified) | All 15 relative reference targets in this guide exist in the reference revision's repository tree. |
| Git diff and working-tree review | PASS (reported) | Developer confirmed the final local checks; no application or infrastructure changes planned. |
| Pull request CI | Pending | M6.4 PR must pass the existing audited build/test workflow. |

### Outcome and remaining boundaries

The pause/resume procedure previously documented in M5.6 has now been exercised across M6.2 and M6.4. The successful read of prior conferences supports Registration SQL persistence; broker checks establish availability and the presence of the expected Kafka topics, not a complete audit of retained records, consumer offsets or RabbitMQ message durability. The clean checkout and three image builds establish practical build reproducibility on the existing developer machine, not byte-for-byte identical images or an independent fresh-machine installation. No new migrations, data resets, full business-flow repetitions or local full-suite test run were required for this documentation milestone.

The M6.3 merge revision also passed [master CI Run #65](https://github.com/AlanRacic/ConferenceProFlow/actions/runs/47102564361) (GitHub workflow conclusion verified). The M6.4 PR remains a separate release gate.

The prior M6.2 and M6.3 PR CI runs recorded 424 passing tests and five TRX reports. See [M6.2 reliability](M6_2C_CI_AND_REPLAY_RELIABILITY.md) and [M6.3 security](M6_3_SECURITY_CONFIGURATION_DEPENDENCY_REVIEW.md). This review does not require rerunning every prior E2E, performance or replay scenario. It does not certify fresh-machine onboarding, a clean-room runtime installation, production security, high availability, a hosted deployment, or reproducible image digests. The Dockerfiles use mutable base tags, and the same machine's package/image caches may be reused. Runtime validation is limited to the configured existing Kubernetes environment and the listed smoke checks.
