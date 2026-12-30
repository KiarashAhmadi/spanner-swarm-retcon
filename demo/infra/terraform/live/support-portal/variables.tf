variable "project_id" {
  description = "Google Cloud project ID hosting the isolated Cloud Support Portal stack."
  type        = string
}

variable "region" {
  description = "Google Cloud region for Cloud Run, Cloud Tasks, and Cloud Scheduler."
  type        = string
  default     = "europe-west1"
}

variable "spanner_instance" {
  description = "Existing Cloud Spanner Enterprise instance ID hosting the isolated portal database."
  type        = string
}

variable "spanner_database" {
  description = "Existing isolated Cloud Spanner database ID dedicated to the support portal."
  type        = string
  default     = "support-portal"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,28}[a-z0-9]$", var.spanner_database))
    error_message = "spanner_database must be 2-30 lowercase alphanumeric or hyphen characters starting and ending with an alphanumeric character."
  }
}

variable "name_prefix" {
  description = "Resource name prefix for support portal services, queues, schedules, and service accounts (distinct from default 'retcon')."
  type        = string
  default     = "portal"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,14}$", var.name_prefix))
    error_message = "name_prefix must start with a lowercase letter, use only [a-z0-9-], and be 2-15 characters."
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
  description = "Digest-pinned Retcon Spanner MCP server container image."
  type        = string
}

variable "portal_backend_image" {
  description = "Digest-pinned portal backend container image (controller and worker entrypoints)."
  type        = string
}

variable "portal_web_image" {
  description = "Digest-pinned portal web container image (Go IAP support proxy + support SPA)."
  type        = string
}

variable "enable_iap" {
  description = "Whether to enable Cloud Run native IAP on the portal web service and Retcon operator dashboard."
  type        = bool
  default     = true
}

variable "staff_iap_members" {
  description = "IAM members (user:..., group:..., serviceAccount:..., domain:...) granted roles/iap.httpsResourceAccessor on portal-web."
  type        = list(string)
  default     = []
}

variable "supervisor_emails" {
  description = "Verified staff email addresses granted the 'supervisor' role (rush/VIP/archive controls) by portal-web."
  type        = list(string)
  default     = []
}

variable "operator_iap_members" {
  description = "IAM members granted IAP access on the Retcon operator dashboard. Defaults to staff_iap_members when empty."
  type        = list(string)
  default     = []
}

variable "extra_invokers" {
  description = "Additional IAM members granted roles/run.invoker on the portal's Retcon coordinator and guard job."
  type        = list(string)
  default     = []
}

variable "seed_invokers" {
  description = "IAM members (user:<email> or serviceAccount:<email>) granted roles/run.invoker on the portal controller and allowlisted to invoke POST /internal/seed. Empty fails closed."
  type        = list(string)
  default     = []

  validation {
    condition = alltrue([
      for m in var.seed_invokers :
      can(regex("^(serviceAccount|user):[^\\s:@]+@[^\\s:@]+$", m))
    ])
    error_message = "Every entry in seed_invokers must be a 'serviceAccount:<email>' or 'user:<email>' IAM member (allUsers, allAuthenticatedUsers, groups, and domains are forbidden)."
  }
}

variable "allow_web_impersonation" {
  description = "When true, grants var.extra_invokers roles/iam.serviceAccountTokenCreator on the portal web service account for isolated smoke tests only. Keep false on default/live stacks."
  type        = bool
  default     = false
}

variable "mcp_max_instances" {
  description = "Maximum instance count for the portal retcon-mcp Cloud Run service."
  type        = number
  default     = 5
}

variable "mcp_catalog_revision" {
  description = "Optional opaque revision token passed to retcon-mcp as RETCON_MCP_CATALOG_REVISION to trigger a Cloud Run revision after metadata/catalog changes (empty omits the env var)."
  type        = string
  default     = ""

  validation {
    condition     = var.mcp_catalog_revision == "" || can(regex("^[A-Za-z0-9._:-]{1,128}$", var.mcp_catalog_revision))
    error_message = "mcp_catalog_revision must be empty or 1-128 characters matching [A-Za-z0-9._:-] with no whitespace."
  }
}

variable "worker_max_instances" {
  description = "Maximum instance count for the portal AI agent worker Cloud Run service."
  type        = number
  default     = 20
}

variable "worker_concurrency" {
  description = "Maximum concurrent requests per portal worker instance (2 spreads 20 turns across 10-20 instances)."
  type        = number
  default     = 2
}

variable "work_queue_name" {
  description = "Optional override for the Cloud Tasks queue name (defaults to <name_prefix>-work; useful when recreating within GCP's 7-day queue-name tombstone window)."
  type        = string
  default     = ""
}

variable "max_concurrent_dispatches" {
  description = "Maximum concurrent dispatches configured on the portal Cloud Tasks queue."
  type        = number
  default     = 20
}

variable "daily_budget" {
  description = "UTC daily model-attempt ceiling across the support portal (attempt count, not a currency guarantee)."
  type        = number
  default     = 500
}

variable "rush_budget" {
  description = "Per-rush-run model-attempt ceiling."
  type        = number
  default     = 120
}

variable "vip_budget" {
  description = "Per-VIP-incident-run model-attempt ceiling."
  type        = number
  default     = 40
}

variable "case_budget" {
  description = "Per-case model-attempt ceiling."
  type        = number
  default     = 10
}

variable "rush_duration_seconds" {
  description = "Default duration in seconds for a rush run."
  type        = number
  default     = 300
}

variable "gemini_model" {
  description = "Vertex AI Gemini model ID used by portal workers."
  type        = string
  default     = "gemini-3.8-flash"
}

variable "gemini_location" {
  description = "Vertex AI location for Gemini generation calls."
  type        = string
  default     = "global"
}

variable "embedding_model" {
  description = "Vertex AI embedding model ID used by portal workers."
  type        = string
  default     = "gemini-embedding-001"
}

variable "embedding_location" {
  description = "Vertex AI location for embedding calls."
  type        = string
  default     = "europe-west1"
}

variable "intake_enabled" {
  description = "Whether the portal controller accepts new cases and runs (keep false until bootstrap and seeding succeed)."
  type        = bool
  default     = false
}

variable "schedules_paused" {
  description = "When true, pauses Retcon resume/guard schedules and the portal reconciler schedule."
  type        = bool
  default     = false
}

variable "enable_monitoring_alerts" {
  description = "Whether to create optional Cloud Monitoring alert policies for 5xx errors, queue depth, and budget exhaustion."
  type        = bool
  default     = false
}

variable "notification_channels" {
  description = "Optional Cloud Monitoring notification channel resource names attached to alert policies."
  type        = list(string)
  default     = []
}
