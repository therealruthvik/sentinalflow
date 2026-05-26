variable "project" {
  default = "sf"
}

# Resume: GitOps-driven tenant onboarding via ArgoCD ApplicationSet
# Adding a tenant here + re-applying creates namespace, RBAC, and NetworkPolicy automatically
variable "tenants" {
  type    = list(string)
  default = ["tenant-a", "tenant-b"]
}
