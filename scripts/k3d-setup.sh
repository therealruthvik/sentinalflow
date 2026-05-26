#!/usr/bin/env bash
# Creates k3d cluster for local EKS equivalent.
# Disables traefik (replaced by ingress-nginx via Helm later).
# Flannel CNI is default — NetworkPolicies defined but enforcement requires Calico (Step 5).
set -euo pipefail

CLUSTER="sentinalflow"

if ! command -v k3d &>/dev/null; then
  echo "Installing k3d via Homebrew..."
  brew install k3d
fi

if k3d cluster list 2>/dev/null | grep -q "^${CLUSTER}"; then
  echo "Cluster '${CLUSTER}' already exists — skipping create"
else
  echo "Creating k3d cluster '${CLUSTER}'..."
  k3d cluster create "${CLUSTER}" \
    --agents 2 \
    --port "80:80@loadbalancer" \
    --port "443:443@loadbalancer" \
    --k3s-arg "--disable=traefik@server:0" \
    --wait
  echo "Cluster created."
fi

k3d kubeconfig merge "${CLUSTER}" --kubeconfig-merge-default
kubectl config use-context "k3d-${CLUSTER}"

echo ""
echo "Context: k3d-${CLUSTER}"
kubectl get nodes
