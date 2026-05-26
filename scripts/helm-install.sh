#!/usr/bin/env bash
# Installs Prometheus stack + ArgoCD + Pushgateway on k3d cluster.
# Requires: k3d cluster running (scripts/k3d-setup.sh), helm installed.
# Resume: GitOps-driven tenant onboarding via ArgoCD ApplicationSet
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"

echo "=== Adding Helm repos ==="
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo add argo                  https://argoproj.github.io/argo-helm
helm repo update

echo ""
echo "=== Installing kube-prometheus-stack ==="
helm upgrade --install kube-prometheus-stack \
  prometheus-community/kube-prometheus-stack \
  --namespace monitoring --create-namespace \
  --values "${ROOT}/helm/prometheus/values.yaml" \
  --wait --timeout 10m

echo ""
echo "=== Installing Prometheus Pushgateway ==="
helm upgrade --install prometheus-pushgateway \
  prometheus-community/prometheus-pushgateway \
  --namespace monitoring \
  --set service.type=NodePort \
  --set service.nodePort=30091 \
  --wait

echo ""
echo "=== Creating per-tenant Grafana dashboard ConfigMaps ==="
for tenant in tenant-a tenant-b; do
  kubectl create configmap "${tenant}-slo-dashboard" \
    --namespace monitoring \
    --from-file="dashboard.json=${ROOT}/helm/grafana/dashboards/${tenant}-slo.json" \
    --dry-run=client -o yaml \
  | kubectl label --local -f - grafana_dashboard=1 -o yaml \
  | kubectl apply -f -
done

echo ""
echo "=== Installing ArgoCD ==="
helm upgrade --install argocd argo/argo-cd \
  --namespace argocd --create-namespace \
  --values "${ROOT}/helm/argocd/values.yaml" \
  --wait --timeout 10m

echo ""
echo "=== Done! Service endpoints ==="
echo "Grafana:      http://localhost:30300  (admin / sentinalflow)"
echo "Prometheus:   http://localhost:30900"
echo "AlertManager: http://localhost:30903"
echo "ArgoCD:       http://localhost:30443  (admin / sentinalflow)"
echo "Pushgateway:  http://localhost:30091"
echo ""
echo "Start metrics bridge (in kafka-producers/):"
echo "  pip install -r requirements.txt"
echo "  python metrics_bridge.py"
