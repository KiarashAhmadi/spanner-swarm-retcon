terraform {
  required_version = ">= 1.10.0"

  # Bucket and prefix are supplied at init time via -backend-config so no bucket name is committed.
  backend "gcs" {}

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 8.12"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}
