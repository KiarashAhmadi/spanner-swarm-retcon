# Dedicated least-privilege service accounts and non-authoritative IAM bindings.

resource "google_service_account" "coordinator" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-coordinator"
  display_name = "Retcon Recovery Coordinator"
}

resource "google_service_account" "db_runtime" {
  for_each = var.databases

  project      = var.project_id
  account_id   = local.db_service_account_ids[each.key]
  display_name = "Retcon Runtime (${each.key})"
}

resource "google_service_account" "scheduler" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-scheduler"
  display_name = "Retcon Cloud Scheduler"
}

resource "google_service_account" "dashboard" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-dashboard"
  display_name = "Retcon Dashboard Proxy"
}

resource "google_service_account" "mcp" {
  count = var.enable_mcp ? 1 : 0

  project      = var.project_id
  account_id   = "${var.name_prefix}-mcp"
  display_name = "Retcon Spanner MCP Server"
}

resource "google_service_account" "guard" {
  count = length(local.guard_databases) > 0 ? 1 : 0

  project      = var.project_id
  account_id   = "${var.name_prefix}-guard"
  display_name = "Retcon Guard Evaluator"
}

# Per-database Spanner databaseUser isolation: each database runtime SA can access ONLY its own database.
resource "google_spanner_database_iam_member" "db_runtime_user" {
  for_each = var.databases

  project  = coalesce(each.value.project, var.project_id)
  instance = each.value.instance
  database = each.value.database
  role     = "roles/spanner.databaseUser"
  member   = "serviceAccount:${google_service_account.db_runtime[each.key].email}"
}

# Coordinator has zero direct Spanner IAM; it impersonates each per-database runtime SA via IAM Credentials API.
resource "google_service_account_iam_member" "coordinator_impersonate_db" {
  for_each = var.databases

  service_account_id = google_service_account.db_runtime[each.key].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:${google_service_account.coordinator.email}"
}

# Per-database runtime SAs publish escrow actions, compensations, and quarantine notifications.
resource "google_pubsub_topic_iam_member" "db_runtime_publisher" {
  for_each = local.db_pubsub_publisher_pairs

  project = var.project_id
  topic   = google_pubsub_topic.retcon[each.value.tkey].name
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:${google_service_account.db_runtime[each.value.db_id].email}"
}

# Guard SA evaluates GuardRules and updates LastRunAt on each guard-enabled database.
resource "google_spanner_database_iam_member" "guard_db_user" {
  for_each = local.guard_databases

  project  = coalesce(each.value.project, var.project_id)
  instance = each.value.instance
  database = each.value.database
  role     = "roles/spanner.databaseUser"
  member   = "serviceAccount:${google_service_account.guard[0].email}"
}

# MCP SA accesses only its configured target database.
resource "google_spanner_database_iam_member" "mcp_db_user" {
  count = var.enable_mcp ? 1 : 0

  project  = coalesce(var.databases[local.mcp_db_id].project, var.project_id)
  instance = var.databases[local.mcp_db_id].instance
  database = var.databases[local.mcp_db_id].database
  role     = "roles/spanner.databaseUser"
  member   = "serviceAccount:${google_service_account.mcp[0].email}"

  lifecycle {
    precondition {
      condition     = contains(keys(var.databases), local.mcp_db_id)
      error_message = "mcp_database_id must reference a key in var.databases."
    }
  }
}

# Coordinator invokers: scheduler, dashboard proxy, guard job SA, and configured principals.
resource "google_cloud_run_v2_service_iam_member" "coordinator_scheduler_invoker" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.coordinator.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.scheduler.email}"
}

resource "google_cloud_run_v2_service_iam_member" "coordinator_dashboard_invoker" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.coordinator.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.dashboard.email}"
}

resource "google_cloud_run_v2_service_iam_member" "coordinator_guard_invoker" {
  count = length(local.guard_databases) > 0 ? 1 : 0

  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.coordinator.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.guard[0].email}"
}

resource "google_cloud_run_v2_service_iam_member" "coordinator_extra_invokers" {
  for_each = toset(var.coordinator_invokers)

  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.coordinator.name
  role     = "roles/run.invoker"
  member   = each.value
}

# Dashboard IAP access: IAP service agent invokes Cloud Run; operators hold IAP accessor role.
resource "google_cloud_run_v2_service_iam_member" "dashboard_iap_invoker" {
  count = var.enable_dashboard_iap ? 1 : 0

  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.dashboard.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${local.iap_service_agent}"
}

resource "google_iap_web_cloud_run_service_iam_member" "dashboard_users" {
  for_each = var.enable_dashboard_iap ? toset(var.dashboard_iap_members) : toset([])

  project                = var.project_id
  location               = var.region
  cloud_run_service_name = google_cloud_run_v2_service.dashboard.name
  role                   = "roles/iap.httpsResourceAccessor"
  member                 = each.value
}

# MCP invokers (explicit invokers plus principals bound in mcp_agent_bindings; zero Spanner IAM granted).
resource "google_cloud_run_v2_service_iam_member" "mcp_invokers" {
  for_each = var.enable_mcp ? local.mcp_all_invokers : toset([])

  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.mcp[0].name
  role     = "roles/run.invoker"
  member   = each.value
}

# Guard job invokers: scheduler + operator/smoke principals.
resource "google_cloud_run_v2_job_iam_member" "guard_scheduler_invoker" {
  for_each = local.guard_databases

  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_job.guard[each.key].name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.scheduler.email}"
}

locals {
  guard_operator_invoker_pairs = merge([
    for db_id, _ in local.guard_databases : {
      for member in var.coordinator_invokers : "${db_id}:${member}" => {
        db_id  = db_id
        member = member
      }
    }
  ]...)
}

resource "google_cloud_run_v2_job_iam_member" "guard_operator_invokers" {
  for_each = local.guard_operator_invoker_pairs

  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_job.guard[each.value.db_id].name
  role     = "roles/run.invoker"
  member   = each.value.member
}
