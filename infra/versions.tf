terraform {
  required_version = ">= 1.11" # ephemeral values and write-only arguments keep secrets out of state

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 8.12"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.9"
    }
    time = {
      source  = "hashicorp/time"
      version = "~> 0.13"
    }
  }

  # Bucket is created by `make bootstrap`; it is passed with -backend-config so the code holds no project id.
  backend "gcs" {
    prefix = "coinbase-lakehouse"
  }
}

provider "google" {
  project = var.project_id
  region  = var.region

  # The BigLake catalog IAM API needs a quota project when Terraform runs with user ADC.
  billing_project       = var.project_id
  user_project_override = true

  default_labels = local.labels
}
