#!/usr/bin/env bash
# Applies ArgoCD ApplicationSet after repo URL is configured.
# Prerequisites: ArgoCD running (helm-install.sh), GitHub repo URL set in applicationset.yaml
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"

echo "=== Logging into ArgoCD ==="
argocd login localhost:30443 \
  --username admin \
  --password sentinalflow \
  --insecure --grpc-web

echo ""
echo "=== Applying ApplicationSet ==="
kubectl apply -f "${ROOT}/argocd/applicationset.yaml"

echo ""
echo "=== Waiting for apps to sync ==="
for tenant in tenant-a tenant-b; do
  echo "Waiting for ${tenant}..."
  argocd app wait "${tenant}" --health --timeout 120 || true
done

echo ""
echo "=== App status ==="
argocd app list
