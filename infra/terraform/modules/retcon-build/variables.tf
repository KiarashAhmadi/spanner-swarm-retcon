variable "project_id" {
  description = "Google Cloud project ID hosting the Artifact Registry repository and Cloud Build staging bucket."
  type        = string
}

variable "region" {
  description = "Google Cloud region for Artifact Registry and the Cloud Build staging bucket."
  type        = string
  default     = "europe-west1"
}

variable "repository_id" {
  description = "Artifact Registry Docker repository ID for Retcon container images."
  type        = string
  default     = "retcon"
}

variable "build_service_account_id" {
  description = "Account ID (prefix before @<project>.iam.gserviceaccount.com) for the dedicated Cloud Build service account."
  type        = string
  default     = "retcon-build"
}

variable "source_bucket_name" {
  description = "Optional Cloud Storage bucket name for Cloud Build source staging. Defaults to '<project_id>-retcon-build-sources'."
  type        = string
  default     = ""
}

variable "source_bucket_retention_days" {
  description = "Lifecycle deletion age (in days) for staged Cloud Build source archives."
  type        = number
  default     = 7

  validation {
    condition     = var.source_bucket_retention_days >= 1
    error_message = "source_bucket_retention_days must be at least 1."
  }
}

variable "force_destroy_bucket" {
  description = "Whether destroying the staging bucket also deletes staged build archives inside it."
  type        = bool
  default     = true
}

variable "enable_apis" {
  description = "Whether this module enables Cloud Build and Artifact Registry APIs on the project."
  type        = bool
  default     = true
}

variable "labels" {
  description = "Labels applied to supported build resources."
  type        = map(string)
  default = {
    managed_by = "terraform"
    component  = "retcon-build"
  }
}
