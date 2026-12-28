variable "project_id" {
  description = "Google Cloud project ID hosting the Retcon control plane, dashboard, worker pools, and jobs."
  type        = string
}

variable "region" {
  description = "Google Cloud region for Cloud Run services, worker pools, jobs, and Cloud Scheduler."
  type        = string
  default     = "europe-west1"
}

variable "name_prefix" {
  description = "Resource name prefix for Retcon Cloud Run services, worker pools, jobs, and service accounts."
  type        = string
  default     = "retcon"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,14}$", var.name_prefix))
    error_message = "name_prefix must start with a lowercase letter, use only [a-z0-9-], and be at most 15 characters."
  }
}

variable "enable_apis" {
  description = "Whether this module enables required Google Cloud APIs (Cloud Run, Scheduler, IAP, IAM Credentials, Resource Manager, and optional Pub/Sub, Compute, DNS)."
  type        = bool
  default     = true
}

variable "controlplane_image" {
  description = "Versioned container image reference (preferably digest-pinned) for the Retcon controlplane image containing coordinator, dispatcher, detector, guard, and retcon."
  type        = string
}

variable "dashboard_image" {
  description = "Versioned container image reference (preferably digest-pinned) for the Retcon IAP dashboard image."
  type        = string
}

variable "mcp_image" {
  description = "Versioned container image reference (preferably digest-pinned) for the Retcon Spanner MCP server, the only path agents have to Spanner (D29)."
  type        = string

  validation {
    condition     = trimspace(var.mcp_image) != ""
    error_message = "mcp_image must be non-empty: retcon-mcp is always deployed."
  }
}

variable "mcp_database_id" {
  description = "Logical database ID from var.databases served by retcon-mcp. Defaults to default_database_id."
  type        = string
  default     = ""
}

variable "mcp_invokers" {
  description = "IAM members (e.g. user:..., serviceAccount:...) granted roles/run.invoker on retcon-mcp."
  type        = list(string)
  default     = []

  validation {
    condition = alltrue([
      for m in var.mcp_invokers :
      !contains(["allusers", "allauthenticatedusers"], lower(trimspace(m)))
    ])
    error_message = "mcp_invokers must not include allUsers or allAuthenticatedUsers because retcon-mcp trusts Cloud Run IAM-validated ID tokens."
  }
}

variable "mcp_agent_bindings" {
  description = "IAM member -> agent IDs (and optional step kinds) it may act as through retcon-mcp. Each key is also granted roles/run.invoker. Keys must be serviceAccount:<email> or user:<email>."
  type = map(object({
    agents = list(string)
    kinds  = optional(list(string), ["AGENT"])
  }))
  default = {}

  validation {
    condition = alltrue([
      for k, _ in var.mcp_agent_bindings :
      can(regex("^(serviceAccount|user):[^\\s:@]+@[^\\s:@]+$", k))
    ])
    error_message = "Every key in mcp_agent_bindings must be a 'serviceAccount:<email>' or 'user:<email>' IAM member."
  }

  validation {
    condition = length(distinct([
      for k, _ in var.mcp_agent_bindings :
      lower(replace(k, "/^(serviceAccount|user):/", ""))
    ])) == length(var.mcp_agent_bindings)
    error_message = "mcp_agent_bindings must not contain duplicate emails after stripping the serviceAccount:/user: prefix and lowercasing."
  }

  validation {
    condition = alltrue([
      for _, v in var.mcp_agent_bindings :
      length(v.agents) > 0 && alltrue([for a in v.agents : trimspace(a) != ""])
    ])
    error_message = "Every mcp_agent_bindings entry must specify at least one non-empty agent ID pattern."
  }

  validation {
    condition = alltrue([
      for _, v in var.mcp_agent_bindings :
      length(coalesce(v.kinds, ["AGENT"])) > 0 && alltrue([
        for kind in coalesce(v.kinds, ["AGENT"]) :
        contains(["AGENT", "HUMAN", "IMPORT"], upper(trimspace(kind)))
      ])
    ])
    error_message = "mcp_agent_bindings kinds may only contain AGENT, HUMAN, or IMPORT (RETCON is forbidden)."
  }
}

variable "databases" {
  description = "Map of existing Spanner databases managed by Retcon, keyed by logical database ID. This module never creates Spanner instances or databases and never runs DDL."
  type = map(object({
    project             = optional(string)
    instance            = string
    database            = string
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
    error_message = "At least one database entry must be provided in var.databases."
  }
}

variable "default_database_id" {
  description = "Logical database ID placed first in RETCON_REGISTRY (used for unprefixed /v1/... requests). Defaults to the first key in alphabetical order."
  type        = string
  default     = ""
}

variable "coordinator_invokers" {
  description = "Additional IAM members (e.g. user:..., serviceAccount:...) granted roles/run.invoker on retcon-coordinator and guard jobs."
  type        = list(string)
  default     = []
}

variable "enable_dashboard_iap" {
  description = "Whether to enable Cloud Run native Identity-Aware Proxy (IAP) on retcon-dashboard."
  type        = bool
  default     = true
}

variable "dashboard_iap_members" {
  description = "IAM members (user:..., group:..., serviceAccount:..., domain:...) granted roles/iap.httpsResourceAccessor on retcon-dashboard."
  type        = list(string)
  default     = []
}

variable "worker_instances" {
  description = "Manual instance count for every detector and dispatcher worker pool (set to 0 to pause worker billing)."
  type        = number
  default     = 1

  validation {
    condition     = var.worker_instances >= 0 && floor(var.worker_instances) == var.worker_instances
    error_message = "worker_instances must be a non-negative integer."
  }
}

variable "worker_cpu" {
  description = "CPU limit for detector and dispatcher worker pool containers."
  type        = string
  default     = "1"
}

variable "worker_memory" {
  description = "Memory limit for detector and dispatcher worker pool containers."
  type        = string
  default     = "512Mi"
}

variable "coordinator_min_instances" {
  description = "Minimum instance count for retcon-coordinator (default 0 scales to zero)."
  type        = number
  default     = 0
}

variable "coordinator_max_instances" {
  description = "Maximum instance count for retcon-coordinator."
  type        = number
  default     = 2
}

variable "coordinator_cpu" {
  description = "CPU limit for retcon-coordinator."
  type        = string
  default     = "1"
}

variable "coordinator_memory" {
  description = "Memory limit for retcon-coordinator."
  type        = string
  default     = "512Mi"
}

variable "dashboard_max_instances" {
  description = "Maximum instance count for retcon-dashboard."
  type        = number
  default     = 2
}

variable "mcp_max_instances" {
  description = "Maximum instance count for retcon-mcp."
  type        = number
  default     = 2
}

variable "schedules_paused" {
  description = "When true, pauses the coordinator resume schedule and all guard job schedules."
  type        = bool
  default     = false
}

variable "resume_schedule" {
  description = "Cron schedule for the coordinator /v1/resume Cloud Scheduler job."
  type        = string
  default     = "* * * * *"
}

variable "create_pubsub_topics" {
  description = "Whether to create the Retcon Pub/Sub topics (actions, compensations, quarantine events) and grant publisher IAM to per-database runtime SAs."
  type        = bool
  default     = true
}

variable "pubsub_topic_names" {
  description = "Names of the Pub/Sub topics created when create_pubsub_topics is true."
  type = object({
    actions           = optional(string, "retcon-actions")
    compensations     = optional(string, "retcon-compensations")
    quarantine_events = optional(string, "retcon-quarantine-events")
  })
  default = {}
}

variable "quarantine_events_topic" {
  description = "Optional existing Pub/Sub topic ID passed to detector -notify-topic when create_pubsub_topics is false."
  type        = string
  default     = ""
}

variable "alert_webhook_url" {
  description = "Optional webhook URL passed to detector -alert-webhook for quarantine/drift alerts."
  type        = string
  default     = ""
}

variable "ingress" {
  description = "Cloud Run ingress setting for coordinator, mcp, and (unless overridden) dashboard."
  type        = string
  default     = "INGRESS_TRAFFIC_ALL"

  validation {
    condition = contains([
      "INGRESS_TRAFFIC_ALL",
      "INGRESS_TRAFFIC_INTERNAL_ONLY",
      "INGRESS_TRAFFIC_INTERNAL_LOAD_BALANCER",
    ], var.ingress)
    error_message = "ingress must be INGRESS_TRAFFIC_ALL, INGRESS_TRAFFIC_INTERNAL_ONLY, or INGRESS_TRAFFIC_INTERNAL_LOAD_BALANCER."
  }
}

variable "dashboard_ingress" {
  description = "Optional Cloud Run ingress override for retcon-dashboard. Defaults to var.ingress."
  type        = string
  default     = ""

  validation {
    condition = var.dashboard_ingress == "" || contains([
      "INGRESS_TRAFFIC_ALL",
      "INGRESS_TRAFFIC_INTERNAL_ONLY",
      "INGRESS_TRAFFIC_INTERNAL_LOAD_BALANCER",
    ], var.dashboard_ingress)
    error_message = "dashboard_ingress must be empty or a valid Cloud Run INGRESS_TRAFFIC_* value."
  }
}

variable "vpc_egress" {
  description = "Optional Direct VPC egress settings attached to Cloud Run services, worker pools, and guard jobs."
  type = object({
    network    = optional(string)
    subnetwork = optional(string)
    tags       = optional(list(string), [])
    egress     = optional(string, "PRIVATE_RANGES_ONLY")
  })
  default = null

  validation {
    condition = var.vpc_egress == null ? true : contains([
      "PRIVATE_RANGES_ONLY",
      "ALL_TRAFFIC",
    ], var.vpc_egress.egress)
    error_message = "vpc_egress.egress must be PRIVATE_RANGES_ONLY or ALL_TRAFFIC."
  }
}

variable "psc_google_apis" {
  description = "Optional Private Service Connect endpoint for Google APIs (vpc-sc or all-apis) and private Cloud DNS zone."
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

  validation {
    condition     = !var.psc_google_apis.enabled ? true : (var.psc_google_apis.network != "" && var.psc_google_apis.ip_address != "")
    error_message = "When psc_google_apis.enabled is true, network and ip_address must be non-empty."
  }

  validation {
    condition     = !var.psc_google_apis.enabled ? true : contains(["vpc-sc", "all-apis"], var.psc_google_apis.bundle)
    error_message = "psc_google_apis.bundle must be 'vpc-sc' or 'all-apis'."
  }

  validation {
    condition     = !var.psc_google_apis.enabled ? true : can(regex("^[a-z][a-z0-9]{0,19}$", var.psc_google_apis.endpoint_name))
    error_message = "psc_google_apis.endpoint_name must be 1-20 lowercase alphanumeric characters starting with a letter."
  }
}

variable "vpc_sc_perimeter_name" {
  description = "Optional existing VPC Service Controls perimeter resource name (accessPolicies/<id>/servicePerimeters/<name>) to attach this project to."
  type        = string
  default     = ""
}

variable "labels" {
  description = "Labels applied to supported Retcon resources."
  type        = map(string)
  default = {
    managed_by = "terraform"
    component  = "retcon"
  }
}
