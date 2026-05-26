output "tenant_namespaces" {
  value = { for k, v in kubernetes_namespace.tenant : k => v.metadata[0].name }
}

output "tenant_service_accounts" {
  value = { for k, v in kubernetes_service_account.tenant : k => v.metadata[0].name }
}
