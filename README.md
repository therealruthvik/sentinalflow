# SentinalFlow

Production-grade multi-tenant observability platform running entirely on a Mac M2 Pro. Zero cloud spend.

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         SentinalFlow — Local Stack                          │
│                                                                             │
│  ┌──────────────┐    ┌─────────────────────────────────────────────────┐   │
│  │   Producers  │    │              Kafka Layer (Redpanda)              │   │
│  │              │    │                                                  │   │
│  │  producer.py ├───►│  tenant-a-metrics  (6 partitions)               │   │
│  │  (tenant-a)  │    │  tenant-b-metrics  (6 partitions)               │   │
│  │  (tenant-b)  ├───►│  tenant-a-logs     (3 partitions)               │   │
│  │              │    │  tenant-b-logs     (3 partitions)               │   │
│  │  --breach    │    │  slo-aggregates    (6 partitions) ◄─────────┐   │   │
│  └──────────────┘    └──────────────────────┬──────────────────────┘   │   │
│                                             │                           │   │
│                                             ▼                           │   │
│  ┌──────────────────────────────────────────────────────────────────┐   │   │
│  │                  Spark Structured Streaming                       │   │   │
│  │                                                                   │   │   │
│  │  spark-master + 2 workers                                         │   │   │
│  │                                                                   │   │   │
│  │  tenant-{a,b}-metrics                                             │   │   │
│  │       │                                                           │   │   │
│  │       ▼                                                           │   │   │
│  │  1-min tumbling window, per tenant+service                        │   │   │
│  │       │                                                           │   │   │
│  │       ├── avg_rps, avg_error_rate, avg_p99_ms                     │   │   │
│  │       └── slo_burn_rate = error_rate / 0.001 ──────────────────┐  │   │   │
│  │                                                                 │  │   │   │
│  │  Sink 1: s3a://sf-slo-aggregates/ (Parquet) ◄──────LocalStack  │  │   │   │
│  │  Sink 2: slo-aggregates topic ──────────────────────────────────┼──┘   │   │
│  └─────────────────────────────────────────────────────────────────┘       │
│                                             │                               │
│                                             ▼                               │
│  ┌──────────────────────────────────────────────────────────────────────┐   │
│  │                    Observability Stack (k3d)                         │   │
│  │                                                                      │   │
│  │  metrics_bridge.py                                                   │   │
│  │  slo-aggregates ──► Pushgateway ──► Prometheus ──► Grafana           │   │
│  │                                         │                            │   │
│  │                                         ▼                            │   │
│  │                                   AlertManager                       │   │
│  │                                         │                            │   │
│  │                          SLOErrorRateBreach (>1%)                    │   │
│  │                          SLOFastBurn (burn>14.4)  ──► rollback_      │   │
│  │                          SLOP99LatencyBreach            webhook.py   │   │
│  │                                                             │        │   │
│  └─────────────────────────────────────────────────────────────┼────────┘   │
│                                                                 │            │
│  ┌──────────────────────────────────────────────────────────────▼────────┐   │
│  │                        GitOps Layer (ArgoCD)                          │   │
│  │                                                                       │   │
│  │  ApplicationSet ──► tenant-a (namespace, RBAC, NetworkPolicy, HPA)   │   │
│  │                ──► tenant-b (namespace, RBAC, NetworkPolicy, HPA)    │   │
│  │                                                                       │   │
│  │  selfHeal: true ── every git push auto-syncs                         │   │
│  │  rollback webhook ── SLO breach → argocd app rollback                │   │
│  └───────────────────────────────────────────────────────────────────────┘   │
│                                                                               │
│  ┌───────────────────────────────────────────────────────────────────────┐   │
│  │                    AWS Emulation (LocalStack :4566)                   │   │
│  │                                                                       │   │
│  │  S3: sf-metrics-tenant-{a,b}  sf-slo-aggregates  sf-spark-chkpts    │   │
│  │  IAM: spark-execution role    tenant-{a,b}-readonly policies         │   │
│  │  CloudWatch: /sentinalflow/{tenant}/app log groups + SLO alarms      │   │
│  └───────────────────────────────────────────────────────────────────────┘   │
└───────────────────────────────────────────────────────────────────────────────┘
```

## Port Map

| Service | Host Port | Notes |
|---|---|---|
| LocalStack | 4566 | AWS API endpoint |
| Redpanda | 19092 | Kafka bootstrap |
| Redpanda Console | 8080 | Kafka UI |
| Redpanda Admin | 9644 | Health / admin |
| Spark Master UI | 8888 | Job dashboard |
| Spark Job UI | 4040 | Active job detail |
| Grafana | 30300 (NodePort) | Tenant dashboards |
| Prometheus | 30900 (NodePort) | Metrics store |
| AlertManager | 30903 (NodePort) | SLO breach alerts |
| ArgoCD | port-forward 8080→80 | GitOps UI |
| Pushgateway | 30091 (NodePort) | Spark→Prometheus bridge |

## Prerequisites

```bash
brew install docker k3d helm terraform argocd awscli
pip install confluent-kafka prometheus-client pytest ruff mypy
```

## Local Setup (Full Stack)

### 1. Docker services

```bash
docker compose up -d --wait
```

Starts: LocalStack, Redpanda, Redpanda Console, Spark (master + 2 workers), bootstrap init containers.

### 2. AWS resources (Terraform → LocalStack)

```bash
cd terraform/aws && terraform init && terraform apply -auto-approve
```

Creates: S3 buckets, IAM roles, CloudWatch log groups + SLO alarms.

### 3. k3d cluster

```bash
bash scripts/k3d-setup.sh
```

### 4. k8s namespaces + RBAC (Terraform → k3d)

```bash
cd terraform/k8s && terraform init && terraform apply -auto-approve
```

Creates: `tenant-a`, `tenant-b` namespaces with RBAC and NetworkPolicies.

### 5. Helm stack (Prometheus + Grafana + ArgoCD)

```bash
bash scripts/helm-install.sh
```

### 6. Kafka producer (simulate tenant streams)

```bash
cd kafka-producers
pip install -r requirements.txt
python producer.py              # normal traffic
python producer.py --breach     # simulate SLO breach
```

### 7. Spark SLO aggregator

```bash
bash scripts/spark-submit-slo.sh
```

First run downloads ~150MB of JARs. Windows appear in console after ~90s.

### 8. Metrics bridge (Kafka → Prometheus)

```bash
cd kafka-producers && python metrics_bridge.py
```

### 9. ArgoCD ApplicationSet

```bash
kubectl apply -f argocd/applicationset.yaml
kubectl get applications -n argocd
```

### 10. Rollback webhook

```bash
python argocd/rollback_webhook.py   # listens :5001
```

## Verify End-to-End

```bash
# Kafka topics
docker exec sf-redpanda rpk topic list --brokers localhost:9092

# S3 buckets
aws --endpoint-url http://localhost:4566 s3 ls

# Spark output in S3
bash scripts/spark-check-s3.sh

# k8s tenant apps
kubectl get pods -n tenant-a
kubectl get pods -n tenant-b

# ArgoCD apps
kubectl get applications -n argocd
```

## Test SLO Breach → Rollback

```bash
# Terminal 1 — trigger breach traffic
python kafka-producers/producer.py --breach --tenant tenant-a

# Terminal 2 — watch AlertManager fire
curl -s http://localhost:30903/api/v2/alerts | jq '.[] | .labels'

# Terminal 3 — watch rollback webhook trigger
python argocd/rollback_webhook.py
```

## Onboard a New Tenant

1. Add entry to `argocd/applicationset.yaml` generators list:
   ```yaml
   - tenant: tenant-c
     replicaCount: "2"
     memoryLimit: "128Mi"
   ```
2. Add `"tenant-c"` to `var.tenants` in `terraform/aws/variables.tf` and `terraform/k8s/variables.tf`
3. `git commit && git push` → ArgoCD auto-deploys, Terraform provisions S3/IAM/CloudWatch on next apply

## Resume Highlights

- **Multi-tenant Kafka topic isolation at scale** — per-tenant topics with separate partition groups, IAM policies enforce cross-tenant S3 isolation
- **Spark Structured Streaming SLO aggregation pipeline** — 1-min tumbling windows, watermark-based late-data handling, dual sink (S3 Parquet + Kafka)
- **GitOps-driven tenant onboarding via ArgoCD ApplicationSet** — add one YAML element to onboard a tenant; ApplicationSet auto-provisions namespace, RBAC, HPA, ServiceMonitor
- **Automated rollback on SLO breach** — AlertManager fires on error_rate >1% or burn_rate >14.4 → webhook calls `argocd app rollback`

## CI/CD

GitHub Actions on every push:
- `lint-python` — ruff + mypy
- `lint-terraform` — fmt check + validate
- `lint-helm` — helm lint + template both tenants
- `test-python` — pytest unit tests
- `deploy` — validates artifacts; ArgoCD self-heals via `selfHeal: true`
