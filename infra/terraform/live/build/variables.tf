variable "project_id" {
  description = "Google Cloud project ID."
  type        = string
}

variable "region" {
  description = "Google Cloud region."
  type        = string
  default     = "europe-west1"
}

variable "repository_id" {
  description = "Artifact Registry Docker repository ID."
  type        = string
  default     = "retcon"
}

variable "source_bucket_name" {
  description = "Optional Cloud Build staging bucket name (defaults to '<project_id>-retcon-build-sources')."
  type        = string
  default     = ""
}
