# Resume: GitOps-driven tenant onboarding via ArgoCD ApplicationSet

resource "kubernetes_namespace" "tenant" {
  for_each = toset(var.tenants)

  metadata {
    name = each.key
    labels = {
      "app.kubernetes.io/managed-by" = "terraform"
      "sentinalflow/tenant"          = each.key
    }
  }
}

resource "kubernetes_service_account" "tenant" {
  for_each = toset(var.tenants)

  metadata {
    name      = "${each.key}-sa"
    namespace = kubernetes_namespace.tenant[each.key].metadata[0].name
  }
}

resource "kubernetes_role" "tenant_viewer" {
  for_each = toset(var.tenants)

  metadata {
    name      = "${each.key}-viewer"
    namespace = kubernetes_namespace.tenant[each.key].metadata[0].name
  }

  rule {
    api_groups = ["", "apps"]
    resources  = ["pods", "services", "deployments", "replicasets", "configmaps"]
    verbs      = ["get", "list", "watch"]
  }
}

resource "kubernetes_role_binding" "tenant_viewer" {
  for_each = toset(var.tenants)

  metadata {
    name      = "${each.key}-viewer-binding"
    namespace = kubernetes_namespace.tenant[each.key].metadata[0].name
  }

  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "Role"
    name      = kubernetes_role.tenant_viewer[each.key].metadata[0].name
  }

  subject {
    kind      = "ServiceAccount"
    name      = kubernetes_service_account.tenant[each.key].metadata[0].name
    namespace = kubernetes_namespace.tenant[each.key].metadata[0].name
  }
}

# NetworkPolicy: deny all cross-tenant traffic
# Note: enforcement requires a NetworkPolicy-capable CNI (Calico/Cilium).
# k3d default Flannel will accept these resources but not enforce them.
resource "kubernetes_network_policy" "tenant_isolation" {
  for_each = toset(var.tenants)

  metadata {
    name      = "${each.key}-isolation"
    namespace = kubernetes_namespace.tenant[each.key].metadata[0].name
  }

  spec {
    pod_selector {}
    policy_types = ["Ingress", "Egress"]

    # Allow intra-tenant traffic only
    ingress {
      from {
        namespace_selector {
          match_labels = { "sentinalflow/tenant" = each.key }
        }
      }
    }

    egress {
      to {
        namespace_selector {
          match_labels = { "sentinalflow/tenant" = each.key }
        }
      }
    }

    # Allow egress to kube-system for DNS
    egress {
      to {
        namespace_selector {
          match_labels = { "kubernetes.io/metadata.name" = "kube-system" }
        }
      }
      ports {
        port     = "53"
        protocol = "UDP"
      }
    }
  }
}
