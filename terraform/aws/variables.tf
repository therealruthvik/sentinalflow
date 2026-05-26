variable "aws_region" {
  default = "us-east-1"
}

variable "project" {
  default = "sf"
}

# Resume: GitOps-driven tenant onboarding — add tenant here to provision all resources
variable "tenants" {
  type        = list(string)
  default     = ["tenant-a", "tenant-b"]
  description = "Add a new string here to onboard a tenant; all S3/IAM/CloudWatch resources created automatically"
}
