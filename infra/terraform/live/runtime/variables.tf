variable "project_id" {
  description = "Google Cloud project ID."
  type        = string
}

variable "region" {
  description = "Google Cloud region."
  type        = string
  default     = "europe-west1"
}

variable "name_prefix" {
  description = "Resource name prefix for Retcon runtime resources."
  type        = string
  default     = "retcon"
}

variable "controlplane_image" {
  description = "Digest-pinned controlplane container image."
  type        = string
}

variable "dashboard_image" {
  description = "Digest-pinned dashboard container image."
  type        = string
}

variable "enable_mcp" {
  description = "Whether to deploy the Retcon Spanner MCP Cloud Run service."
  type        = bool
  default     = true
}

variable "mcp_image" {
  description = "Digest-pinned Retcon MCP container image (required when enable_mcp is true)."
  type        = string
  default     = ""
}

variable "mcp_database_id" {
  description = "Logical database ID served by retcon-mcp (defaults to the first entry of var.databases)."
  type        = string
  default     = ""
}

variable "mcp_invokers" {
  description = "Principals granted roles/run.invoker on retcon-mcp."
  type        = list(string)
  default     = []
}

variable "databases" {
  description = "Ordered list of Retcon-managed Spanner databases (accepts the JSON array printed by `retcon registry -f retcon.yaml`; index 0 is the default database)."
  type = list(object({
    id                  = string
    project             = optional(string)
    instance            = string
    database            = string
    service_account     = optional(string)
    service_account_id  = optional(string)
    detector_args       = optional(list(string), [])
    detector_env        = optional(map(string), {})
    dispatcher_sink     = optional(string, "log")
    dispatcher_sink_url = optional(string, "")
    dispatcher_args     = optional(list(string), [])
    dispatcher_env      = optional(map(string), {})
    enable_guard        = optional(bool, true)
    guard_schedule      = optional(string, "* * * * *")
    guard_env           = optional(map(string), {})
  }))

  validation {
    condition     = length(var.databases) > 0
    error_message = "At least one database entry is required in var.databases."
  }
}

variable "default_database_id" {
  description = "Optional override for the default database ID (defaults to var.databases[0].id)."
  type        = string
  default     = ""
}

variable "coordinator_invokers" {
  description = "Additional principals granted roles/run.invoker on retcon-coordinator and guard jobs."
  type        = list(string)
  default     = []
}

variable "enable_dashboard_iap" {
  description = "Whether to enable Cloud Run native IAP on retcon-dashboard."
  type        = bool
  default     = true
}

variable "dashboard_iap_members" {
  description = "Principals granted roles/iap.httpsResourceAccessor on retcon-dashboard."
  type        = list(string)
  default     = []
}

variable "worker_instances" {
  description = "Manual instance count for detector and dispatcher worker pools (0 pauses worker billing)."
  type        = number
  default     = 1
}

variable "schedules_paused" {
  description = "Whether Cloud Scheduler jobs (resume and guard) are paused."
  type        = bool
  default     = false
}

variable "create_pubsub_topics" {
  description = "Whether to create Retcon Pub/Sub topics (retcon-actions, retcon-compensations, retcon-quarantine-events)."
  type        = bool
  default     = true
}

variable "alert_webhook_url" {
  description = "Optional alert webhook URL for detector."
  type        = string
  default     = ""
}

variable "ingress" {
  description = "Cloud Run ingress setting."
  type        = string
  default     = "INGRESS_TRAFFIC_ALL"
}

variable "dashboard_ingress" {
  description = "Optional Cloud Run ingress override for retcon-dashboard."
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

variable "psc_google_apis" {
  description = "Optional Private Service Connect endpoint for Google APIs + DNS zone."
  type = object({
    enabled       = bool
    network       = string
    ip_address    = string
    bundle        = optional(string, "vpc-sc")
    endpoint_name = optional(string, "retconpsc")
    dns_zone_name = optional(string, "retcon-googleapis-psc")
    dns_domain    = optional(string, "googleapis.com.")
  })
  default = {
    enabled    = false
    network    = ""
    ip_address = ""
  }
}

variable "vpc_sc_perimeter_name" {
  description = "Optional existing VPC Service Controls perimeter name."
  type        = string
  default     = ""
}

# Smoke-test-only fixtures (disabled by default for customer deployments).
variable "smoke_fixtures" {
  description = "When true, creates test-only fixtures: retcon-smoke-sink Cloud Run service, retcon-sink-token secret, retcon-action-sink Cloud Workflow, and pull subscriptions for the three Pub/Sub topics."
  type        = bool
  default     = false
}

variable "smoke_sink_image" {
  description = "Digest-pinned smoke-sink container image (used when smoke_fixtures is true)."
  type        = string
  default     = ""
}

variable "smoke_sink_token" {
  description = "Non-production bearer token stored in retcon-sink-token when smoke_fixtures is true."
  type        = string
  sensitive   = true
  default     = "retcon-smoke-test-token"
}
