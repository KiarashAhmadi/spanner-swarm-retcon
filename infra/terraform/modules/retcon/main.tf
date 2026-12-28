data "google_project" "current" {
  project_id = var.project_id
}

locals {
  database_ids_sorted = sort(keys(var.databases))
  default_db_id       = var.default_database_id != "" ? var.default_database_id : local.database_ids_sorted[0]
  ordered_db_ids = concat(
    [local.default_db_id],
    [for id in local.database_ids_sorted : id if id != local.default_db_id],
  )

  mcp_db_id        = var.mcp_database_id != "" ? var.mcp_database_id : local.default_db_id
  mcp_all_invokers = setunion(toset(var.mcp_invokers), toset(keys(var.mcp_agent_bindings)))
  mcp_agent_bindings_json = jsonencode({
    for k, v in var.mcp_agent_bindings :
    lower(replace(k, "/^(serviceAccount|user):/", "")) => {
      agents = v.agents
      kinds  = [for kind in coalesce(v.kinds, ["AGENT"]) : upper(trimspace(kind))]
    }
  })

  guard_databases = {
    for k, v in var.databases : k => v if v.enable_guard
  }

  db_service_account_ids = {
    for k, v in var.databases : k => (
      v.service_account_id != null && v.service_account_id != ""
      ? v.service_account_id
      : trim(substr("${var.name_prefix}-db-${lower(replace(k, "_", "-"))}", 0, 30), "-")
    )
  }

  registry_entries = [
    for id in local.ordered_db_ids : {
      id              = id
      project         = coalesce(var.databases[id].project, var.project_id)
      instance        = var.databases[id].instance
      database        = var.databases[id].database
      service_account = google_service_account.db_runtime[id].email
    }
  ]

  dashboard_service_name = "${var.name_prefix}-dashboard"
  dashboard_iap_audience = "/projects/${data.google_project.current.number}/locations/${var.region}/services/${local.dashboard_service_name}"
  dashboard_ingress      = var.dashboard_ingress != "" ? var.dashboard_ingress : var.ingress
  iap_service_agent      = "service-${data.google_project.current.number}@gcp-sa-iap.iam.gserviceaccount.com"

  pubsub_topics_map = var.create_pubsub_topics ? {
    actions           = var.pubsub_topic_names.actions
    compensations     = var.pubsub_topic_names.compensations
    quarantine_events = var.pubsub_topic_names.quarantine_events
  } : {}

  detector_notify_topic = var.create_pubsub_topics ? var.pubsub_topic_names.quarantine_events : var.quarantine_events_topic

  db_pubsub_publisher_pairs = merge([
    for db_id, _ in var.databases : {
      for tkey, _ in local.pubsub_topics_map : "${db_id}:${tkey}" => {
        db_id = db_id
        tkey  = tkey
      }
    }
  ]...)

  base_apis = [
    "run.googleapis.com",
    "cloudscheduler.googleapis.com",
    "iap.googleapis.com",
    "cloudresourcemanager.googleapis.com",
    "iamcredentials.googleapis.com",
  ]
  optional_pubsub_apis = var.create_pubsub_topics ? ["pubsub.googleapis.com"] : []
  optional_psc_apis    = var.psc_google_apis.enabled ? ["compute.googleapis.com", "dns.googleapis.com"] : []
  required_apis        = var.enable_apis ? toset(concat(local.base_apis, local.optional_pubsub_apis, local.optional_psc_apis)) : toset([])
}

resource "google_project_service" "runtime_apis" {
  for_each = local.required_apis

  project                    = var.project_id
  service                    = each.value
  disable_on_destroy         = false
  disable_dependent_services = false
}

resource "google_pubsub_topic" "retcon" {
  for_each = local.pubsub_topics_map

  project = var.project_id
  name    = each.value
  labels  = var.labels

  depends_on = [google_project_service.runtime_apis]
}
