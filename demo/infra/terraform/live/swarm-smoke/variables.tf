variable "project_id" {
  description = "Google Cloud project ID hosting the isolated demo swarm smoke stack."
  type        = string
}

variable "region" {
  description = "Google Cloud region for Cloud Run and Cloud Scheduler."
  type        = string
  default     = "europe-west1"
}

variable "spanner_instance" {
  description = "Existing Cloud Spanner Enterprise instance ID hosting the isolated smoke database."
  type        = string
}

variable "spanner_database" {
  description = "Existing isolated run-owned Spanner database ID prepared with demo/schema/support_swarm.sql."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,28}[a-z0-9]$", var.spanner_database)) && var.spanner_database != "support-portal"
    error_message = "spanner_database must be 2-30 lowercase alphanumeric or hyphen characters starting and ending with an alphanumeric character, and must not be 'support-portal'."
  }
}

variable "name_prefix" {
  description = "Unique non-default resource name prefix for the isolated swarm smoke stack (at most 15 chars)."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,14}$", var.name_prefix)) && !contains(["retcon", "portal"], var.name_prefix)
    error_message = "name_prefix must start with a lowercase letter, use only [a-z0-9-], be at most 15 characters, and must not be 'retcon' or 'portal'."
  }
}

variable "controlplane_image" {
  description = "Digest-pinned Retcon controlplane container image."
  type        = string
}

variable "dashboard_image" {
  description = "Digest-pinned Retcon operator dashboard container image."
  type        = string
}

variable "mcp_image" {
  description = "Digest-pinned Retcon MCP container image."
  type        = string
}

variable "coordinator_invokers" {
  description = "IAM members granted roles/run.invoker on coordinator/guard/MCP and roles/iam.serviceAccountTokenCreator on the smoke-demo SA."
  type        = list(string)
  default     = []
}

variable "enable_dashboard_iap" {
  description = "Whether to enable Cloud Run native IAP on the operator dashboard."
  type        = bool
  default     = true
}

variable "dashboard_iap_members" {
  description = "IAM members granted roles/iap.httpsResourceAccessor on the operator dashboard."
  type        = list(string)
  default     = []
}

variable "schedules_paused" {
  description = "Whether Cloud Scheduler jobs (resume and guard) are paused."
  type        = bool
  default     = false
}

variable "ingress" {
  description = "Cloud Run ingress setting."
  type        = string
  default     = "INGRESS_TRAFFIC_ALL"
}

variable "dashboard_ingress" {
  description = "Optional Cloud Run ingress override for the operator dashboard."
  type        = string
  default     = ""
}

variable "mcp_catalog_revision" {
  description = "Optional revision token injected into retcon-mcp to trigger a catalog refresh."
  type        = string
  default     = ""
}

variable "vpc_egress" {
  description = "Optional Direct VPC egress settings."
  type = object({
    network    = optional(string)
    subnetwork = optional(string)
    tags       = optional(list(string), [])
    egress     = optional(string, "PRIVATE_RANGES_ONLY")
  })
  default = null
}
