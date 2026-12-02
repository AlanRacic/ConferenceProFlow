# M5.2 — Application container images

## Scope

Build three local Linux images from the existing .NET 10 projects and verify that the local Docker Desktop kubeadm cluster can start them. No production database, broker, registry, secrets or business workload is involved. Keep the existing Compose workflow unchanged.

## Design

| Image | Runtime base | Process |
| --- | --- | --- |
| `conferenceproflow/registration:m5-local` | `mcr.microsoft.com/dotnet/aspnet:10.0` | Registration API, HTTP 8080 |
| `conferenceproflow/allocation:m5-local` | `mcr.microsoft.com/dotnet/runtime:10.0` | Allocation Worker |
| `conferenceproflow/analytics:m5-local` | `mcr.microsoft.com/dotnet/runtime:10.0` | Analytics Worker |

Each Dockerfile restores packages from its project file before copying source code, publishes Release output in an SDK stage and copies only published artifacts into the final runtime image. The final process uses the official image's numeric non-root `APP_UID` and an exec-form entrypoint. The API listens on unprivileged port 8080; no application port is exposed for either Worker. The three inspected project files have no project-to-project references. Future shared projects or build configuration files may require a Dockerfile/context update.

The root `.dockerignore` excludes unrelated repository content and common local configuration/secret artifacts; do not put credentials in the included source or base `appsettings.json`. Environment-specific settings are deliberately injected at runtime. No host User Secrets are copied. The 10.0 base tags and `m5-local` tags are mutable local-development references, not immutable supply-chain pins. A later release process should use explicit versioned image identities and reviewed base digests.

## Build and validate

Use Developer PowerShell from the repository root, Docker Desktop Linux containers, the `docker-desktop` context, and the existing Active `conferenceproflow` namespace. Keep the previous development applications and Compose services stopped. Run each command separately.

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

All three `m5-local` images must be present. The smoke manifest creates three temporary Pods using `imagePullPolicy: Never`, ensuring that a missing local image fails instead of contacting a registry. Each process runs as non-root, with no service-account token, no actual connection credentials, and business background processing disabled. The loopback SQL placeholders intentionally refer to no database service. Do not use these settings in a real deployment.

```powershell
kubectl --context docker-desktop apply -f infrastructure/k8s/smoke/m5-2-image-smoke.yaml
```

```powershell
kubectl --context docker-desktop -n conferenceproflow wait --for=condition=Ready pod -l app.kubernetes.io/component=m5-2-image-smoke --timeout=120s
```

```powershell
kubectl --context docker-desktop -n conferenceproflow get pods -l app.kubernetes.io/component=m5-2-image-smoke
```

```powershell
kubectl --context docker-desktop -n conferenceproflow logs -l app.kubernetes.io/component=m5-2-image-smoke --all-containers=true --prefix=true --tail=30
```

Expect three Running/Ready Pods; the API readiness probe calls `/health`, and the Workers use their existing idle/foundation hosted services. Check logs for normal startup. Worker readiness without a probe only establishes container startup; it does not validate connectivity or business processing. The foundation log for Analytics may mention the older M3.4A mode: this is expected because the live consumer is intentionally disabled. The API health check is not a database/broker readiness check.

If the wait fails, inspect the affected Pod with `kubectl --context docker-desktop -n conferenceproflow describe pod <pod-name>` and its logs. `ErrImageNeverPull` indicates that Kubernetes cannot resolve the built local tag; check Docker context/image store before changing the pull policy. Do not publish images just to bypass this check.

When startup has been confirmed, remove only these disposable Pods:

```powershell
kubectl --context docker-desktop delete -f infrastructure/k8s/smoke/m5-2-image-smoke.yaml
```

This leaves images and namespace intact. Never recursively apply all of `infrastructure/k8s`; the `smoke/` directory contains disposable validation resources, not the permanent deployment.

## Acceptance and handoff

- Three Release image builds complete successfully.
- Kubernetes starts all three local images without registry pulls.
- API `/health` responds via readiness probe; Worker logs confirm idle startup.
- Smoke Pods are removed after inspection.
- No real database, broker, migrations or business E2E behavior is validated at this stage. M5.3 introduces persistent infrastructure; M5.4 introduces actual Deployments and configuration.

Reference: [Microsoft .NET container guidance](https://learn.microsoft.com/en-us/aspnet/core/host-and-deploy/docker/building-net-docker-images?view=aspnetcore-10.0), [Docker build context](https://docs.docker.com/build/concepts/context/), [Docker Desktop Kubernetes](https://docs.docker.com/desktop/use-desktop/kubernetes/).
