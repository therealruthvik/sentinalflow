terraform {
  required_version = ">= 1.6"

  required_providers {
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.27"
    }
  }

  backend "local" {
    path = "terraform.tfstate"
  }
}

# Requires k3d cluster running: scripts/k3d-setup.sh
provider "kubernetes" {
  config_path    = "~/.kube/config"
  config_context = "k3d-sentinalflow"
}
