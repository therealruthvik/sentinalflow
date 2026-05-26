#!/usr/bin/env bash
# Applies ArgoCD ApplicationSet after repo URL is configured.
# Prerequisites: ArgoCD running (helm-install.sh), GitHub repo URL set in applicationset.yaml
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"

echo "=== Logging into ArgoCD (via port-forward) ==="
echo "Ensure 'kubectl port-forward svc/argocd-server -n argocd 8080:443' is running"
argocd login localhost:8080 \
  --username admin \
  --password sentinalflow \
  --insecure

echo ""
echo "=== Applying ApplicationSet ==="
kubectl apply -f "${ROOT}/argocd/applicationset.yaml"

echo ""
echo "=== Waiting for apps to sync ==="
for tenant in tenant-a tenant-b; do
  echo "Waiting for ${tenant}..."
  argocd app wait "${tenant}" --health --timeout 120 --server localhost:8080 --insecure || true
done

echo ""
echo "=== App status ==="
argocd app list
