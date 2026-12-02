# M5.1 — Local Kubernetes Foundation

## Purpose

Establish a dedicated local Kubernetes environment for ConferenceProFlow, without changing its existing Docker Compose workflow or requiring paid cloud services. This is the first step of M5, not a complete application deployment.

## Local development choice

Use the single-node Kubernetes cluster built into Docker Desktop on Windows (kubeadm provisioner). Docker Desktop Personal permits personal use; Kubernetes is open source. No AKS, hosted registry or paid subscription is required for this local workflow. Other environments may need different image-loading and storage configuration.

The local cluster is not highly available. The project will initially run one replica of each application workload; concurrent publishers and processors must be reviewed before scaling or allowing overlapping rollout instances. One replica alone does not establish distributed concurrency safety.

The existing Compose databases and broker volumes are retained. The planned Kubernetes demo will use separate local data and configuration, not migrate or overwrite the Compose databases.

## Prerequisites and validation

From the repository root in Developer PowerShell, with .NET application processes stopped, stop the existing Compose infrastructure if running:

```powershell
docker compose --env-file .env -f infrastructure/compose.yaml --profile kafka stop
docker compose -f infrastructure/compose.metrics.yaml stop
```

In Docker Desktop, open the Kubernetes view, create a kubeadm cluster and wait until it is running. On versions with an older settings layout, use Settings > Kubernetes > Enable Kubernetes. Keep the existing Docker image-store configuration unchanged.

Run the following commands separately:

```powershell
kubectl config get-contexts
kubectl --context docker-desktop version
kubectl --context docker-desktop wait --for=condition=Ready node --all --timeout=120s
kubectl --context docker-desktop get nodes
kubectl --context docker-desktop get pods -n kube-system
kubectl --context docker-desktop apply -f infrastructure/k8s/namespace.yaml
kubectl --context docker-desktop get namespace conferenceproflow
```

Acceptance criteria: the local context exists, the node is Ready, core system workloads (including DNS) are healthy, and the `conferenceproflow` namespace is Active. System one-shot jobs may be Completed. No application deployment or business workflow has been validated yet. Record actual Kubernetes version during local validation; this document does not claim that these checks have already passed.

## M5 planned scope

| Phase | Deliverable |
| --- | --- |
| M5.1 | Local cluster and project namespace |
| M5.2 | Build local container images for Registration API, Allocation Worker and Analytics Worker |
| M5.3 | Development-only SQL Server, RabbitMQ and Kafka workloads, Services, persistence and initialization |
| M5.4 | Application Deployments, internal networking, ConfigMaps, Secrets, probes and resource requests/limits |
| M5.5 | End-to-end workflow, observability, controlled rollout/rollback and scaling assessment |
| M5.6 | Reproducible deployment runbook and milestone review |

Use Kubernetes service DNS instead of host-loopback addresses. Kafka advertised listeners must be reachable by its in-cluster clients. Secrets are created locally and are not committed; Kubernetes Secrets alone are not a production secret-management solution. Stateful workloads and volumes are local development resources, not HA broker/database clusters. Apply rolling updates or multiple replicas to application components only after reviewing migration, publisher, and consumer concurrency behavior. Preserve the existing Compose mode as an independent alternative.

## References

- Docker Desktop Kubernetes: https://docs.docker.com/desktop/use-desktop/kubernetes/
- Docker Desktop licensing: https://docs.docker.com/subscription-billing/desktop-license/
- Kubernetes tooling: https://kubernetes.io/docs/tasks/tools/
- Project charter: [PROJECT_CHARTER.md](PROJECT_CHARTER.md)
