# M5.3 — Local Kubernetes data infrastructure

**Status:** implementation manifests prepared; runtime validation pending on Docker Desktop.  
**Scope:** SQL Server, RabbitMQ and Kafka; no application deployment or business schema migration in this step.

## Architecture

| Component | ClusterIP address (same namespace) | Image | PVC request |
|---|---|---|---:|
| SQL Server | `sqlserver:1433` | `mcr.microsoft.com/mssql/server:2022-latest` | 5 GiB |
| RabbitMQ | `rabbitmq:5672` (vhost `conferenceproflow`); management 15672 | `rabbitmq:4.2.9-management` | 2 GiB |
| Kafka | `kafka:19092` | `apache/kafka:4.4.0` | 5 GiB |

Each single-replica StatefulSet uses a separate headless governing Service for stable Pod identity and a ClusterIP Service for clients. A `volumeClaimTemplates` entry requests a distinct dynamically provisioned PVC from the cluster's default StorageClass; a provisioner supplies the PV. `ReadWriteOnce` is not a distributed lock. The Kafka controller uses its stable Pod DNS name; the advertised broker address is intended for same-namespace clients only. RabbitMQ keeps a stable node name to preserve its Mnesia data identity. All services are internal; no NodePort, LoadBalancer or host ports. The existing Compose infrastructure and data are untouched. Do not mix the two deployments.

The image versions match the existing `infrastructure/compose.yaml`; SQL Server retains the existing mutable `2022-latest` tag (not a digest-pinned build). Kafka uses a new, stable cluster ID for this separate local data store. Kafka auto topic creation is disabled. A Job creates missing topics without deleting or changing existing ones. Business schemas, EF migrations, RabbitMQ application topology and application configuration belong to M5.4. No dummy business events are published.

## Resources and probes

| Container | CPU request / limit | Memory request / limit | Startup / readiness |
|---|---|---|---|
| SQL Server | 500m / 2 | 2Gi / 3Gi | Authenticated SELECT 1 (local certificate trusted) |
| RabbitMQ | 200m / 1 | 256Mi / 1Gi | rabbitmq-diagnostics check_running |
| Kafka | 250m / 2 | 512Mi / 1536Mi | TCP broker port, followed by explicit API and topic checks |
| Topic-init Job (temporary) | 100m / 1 | 256Mi / 512Mi | Job completion |

These are initial development sizing choices, not measured production resource requirements. Allow cluster/system overhead and later application workloads. SQL Server internal memory cap 2048 MB; Kafka heap 256–512 MB. SQL uses fsGroup 10001, Kafka fsGroup 1000; RabbitMQ relies on official image entrypoint ownership handling. Volume permissions must be validated on the actual provisioner. No liveness probes yet: avoid restart loops on temporarily slow infrastructure; normal process exits are restarted by Kubernetes. Readiness is not a complete business readiness guarantee.

## Setup

Windows PowerShell from the repository root, Docker Desktop Kubernetes enabled, previous Compose infrastructure stopped. Each command is one line. Do not use any other context. Check default StorageClass and sufficient free capacity. If there is no default class, stop and investigate; do not delete existing storage.

```powershell
git status --short --branch
```

```powershell
kubectl --context docker-desktop get nodes
```

```powershell
kubectl --context docker-desktop get storageclass
```

```powershell
kubectl --context docker-desktop -n conferenceproflow get pods,pvc,secret
```

### Local credentials

Use the existing local Compose credential values for convenience, not its volumes or databases. The following one-time command reads the resolved Compose config into memory, creates an Opaque Secret directly via stdin, and clears temporary variables. It does not write a secret manifest, place literal passwords in shell history or print resolved configuration. It intentionally fails if the Secret already exists; if already created with the correct values, skip creation and only check its name. Do not rotate credentials on a persisted SQL/RabbitMQ store by editing this Secret alone. Kubernetes Secrets are base64 encoded, not inherently encrypted at rest; this is a trusted local environment, not production secret management. Do not run `get secret -o yaml`, commit `.env`, or share credentials.

```powershell
$cfg = $null; $secret = $null; try { $raw = docker compose --env-file .env -f infrastructure/compose.yaml --profile kafka config --format json; if ($LASTEXITCODE -ne 0) { throw 'Compose configuration failed' }; $cfg = ($raw -join "`n") | ConvertFrom-Json; $s = $cfg.services.sqlserver.environment.MSSQL_SA_PASSWORD; $u = $cfg.services.rabbitmq.environment.RABBITMQ_DEFAULT_USER; $p = $cfg.services.rabbitmq.environment.RABBITMQ_DEFAULT_PASS; if ([string]::IsNullOrWhiteSpace($s) -or [string]::IsNullOrWhiteSpace($u) -or [string]::IsNullOrWhiteSpace($p)) { throw 'Missing local credentials' }; $secret = @{apiVersion='v1';kind='Secret';metadata=@{name='conferenceproflow-infrastructure';namespace='conferenceproflow'};type='Opaque';data=@{MSSQL_SA_PASSWORD=[Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($s));RABBITMQ_USER=[Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($u));RABBITMQ_PASSWORD=[Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($p))}}; $secret | ConvertTo-Json -Depth 6 -Compress | kubectl --context docker-desktop create -f -; if ($LASTEXITCODE -ne 0) { throw 'Secret creation failed; do not overwrite existing credentials' } } finally { Remove-Variable cfg,raw,secret,s,u,p -ErrorAction SilentlyContinue }
```

```powershell
kubectl --context docker-desktop -n conferenceproflow get secret conferenceproflow-infrastructure
```

### Deploy infrastructure

```powershell
kubectl --context docker-desktop apply --dry-run=server -f infrastructure/k8s/data
```

```powershell
kubectl --context docker-desktop apply -f infrastructure/k8s/data
```

```powershell
kubectl --context docker-desktop -n conferenceproflow wait --for=condition=Ready pod/sqlserver-0 pod/rabbitmq-0 pod/kafka-0 --timeout=480s
```

```powershell
kubectl --context docker-desktop -n conferenceproflow get statefulsets,pods,pvc,svc
```

Expected: three StatefulSets 1/1, three Pods Ready 1/1, three PVCs Bound (`data-sqlserver-0`, `data-rabbitmq-0`, `data-kafka-0`). If wait reports Pod NotFound just after apply, run `get pods` and repeat wait after the controller creates the Pods. If timeout, inspect events/logs; do not force-delete volumes or change credentials.

### Verify service and broker availability

```powershell
kubectl --context docker-desktop -n conferenceproflow exec sqlserver-0 -- sh -c 'SQLCMDPASSWORD=$MSSQL_SA_PASSWORD /opt/mssql-tools18/bin/sqlcmd -S sqlserver,1433 -U sa -C -b -Q SELECT/**/1'
```

```powershell
kubectl --context docker-desktop -n conferenceproflow exec rabbitmq-0 -- rabbitmqctl list_vhosts
```

```powershell
kubectl --context docker-desktop -n conferenceproflow exec kafka-0 -- /opt/kafka/bin/kafka-cluster.sh api-versions --bootstrap-server kafka:19092
```

```powershell
kubectl --context docker-desktop -n conferenceproflow get endpointslices
```

Expected: SQL returns 1 over the SQL Service, RabbitMQ vhost `conferenceproflow` exists, Kafka API versions are returned through the Kafka Service, client EndpointSlices contain ready Pod endpoints. RabbitMQ check verifies node/vhost, not remote AMQP authentication; the applications will validate that in M5.4. If Kafka is still initializing, wait and retry the Kafka API command once before investigating logs. Do not proceed to topic creation until successful.

### Create and inspect Kafka topics

```powershell
kubectl --context docker-desktop apply -f infrastructure/k8s/jobs/kafka-topic-init.yaml
```

```powershell
kubectl --context docker-desktop -n conferenceproflow wait --for=condition=Complete job/kafka-topic-init --timeout=330s
```

```powershell
kubectl --context docker-desktop -n conferenceproflow logs job/kafka-topic-init
```

Check printed topic descriptions (the Job does not enforce the shape of an already-existing topic):

| Topic | Partitions | Replication factor | retention.ms |
|---|---:|---:|---:|
| `conferenceproflow.registration-finalized.v1` | 3 | 1 | 604800000 |
| `conferenceproflow.kafka-smoke.v1` | 1 | 1 | 86400000 |

If existing settings differ, investigate; do not delete or silently reconfigure topics. The completed Job can remain for its logs. To intentionally repeat initialization, delete only `job/kafka-topic-init` and apply its manifest again; no data deletion.

## Troubleshooting and lifecycle

- `kubectl --context docker-desktop -n conferenceproflow describe pod sqlserver-0` (or relevant Pod) and `kubectl --context docker-desktop -n conferenceproflow get events --sort-by=.lastTimestamp` for scheduling, image pulls, mounts or probes.
- `kubectl --context docker-desktop -n conferenceproflow logs kafka-0 --tail=80` (or relevant Pod); add `--previous` only if restarted. Review locally and redact credentials if necessary.
- If a PVC remains Pending, inspect `kubectl --context docker-desktop -n conferenceproflow describe pvc data-sqlserver-0` (or relevant PVC) and default StorageClass. Never reset the cluster to fix a simple provisioning error.
- Leave workloads running for M5.4. For a deliberate pause, scale these StatefulSets to zero, then reapply the manifests later to restore one replica. By default PVCs are retained on scale-down and StatefulSet deletion; deleting a PVC, namespace or resetting Docker Desktop can destroy data. No claim of backup/HA or verified persistence across Pod recreation yet; test a controlled restart later.
- For a local-only UI, optional `kubectl --context docker-desktop -n conferenceproflow port-forward svc/rabbitmq 15672:15672` binds localhost by default; stop with Ctrl+C. SQL host access and EF migration instructions will follow in M5.4; Kafka advertised address does not support host clients.

## Acceptance (record only after running)

- [ ] Default StorageClass and three Bound PVCs verified.
- [ ] Three StatefulSets Ready and no unexpected restart loops.
- [ ] SQL query, RabbitMQ vhost and Kafka API checks pass.
- [ ] Topic-init Job completed and topic settings match.
- [ ] No credential or unrelated data changes in Git.

## Explicit boundaries

Single-node, single-replica, plaintext RabbitMQ/Kafka traffic, local SQL trusted certificate, no network policy/HA/backup guarantees. SQL Developer Edition is for development/testing. This phase is not a production cluster and does not prove end-to-end business delivery, rolling-update safety, or sustainable throughput. Existing Compose data stays separate. Application Deployments, migration orchestration, business validation and restart/rollout exercises are subsequent work.

## References

- Existing `infrastructure/compose.yaml` and `docs/KAFKA_LOCAL_DEVELOPMENT.md` (image tags and topic contract).
- https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/
- https://learn.microsoft.com/en-us/sql/linux/sql-server-linux-kubernetes-best-practices-statefulsets?view=sql-server-ver16
- https://kafka.apache.org/44/getting-started/docker/
