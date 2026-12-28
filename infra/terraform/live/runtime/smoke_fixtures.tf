# Optional smoke-test fixtures (gated by var.smoke_fixtures = true):
# - Secret Manager, Cloud Workflows, and Workflow Executions APIs
# - Pull subscriptions on retcon-actions, retcon-compensations, retcon-quarantine-events
# - Secret retcon-sink-token (with accessor IAM for per-database runtime SAs)
# - Cloud Workflow retcon-action-sink (with invoker IAM for per-database runtime SAs)
# - Cloud Run service retcon-smoke-sink (scales 0..1 so POST + GET /requests share one instance)
# - Spanner-less service account retcon-smoke-agent (when enable_mcp is true, bound to mcp-smoke-*)

locals {
  smoke_apis = var.smoke_fixtures ? toset([
    "secretmanager.googleapis.com",
    "workflows.googleapis.com",
    "workflowexecutions.googleapis.com",
  ]) : toset([])

  smoke_db_ids = var.smoke_fixtures ? toset([for db in var.databases : db.id]) : toset([])

  smoke_subscriptions = var.smoke_fixtures && var.create_pubsub_topics ? {
    actions           = "retcon-actions-smoke"
    compensations     = "retcon-compensations-smoke"
    quarantine_events = "retcon-quarantine-events-smoke"
  } : {}

  smoke_subscription_subscriber_pairs = merge([
    for sub_key, _ in local.smoke_subscriptions : {
      for member in var.coordinator_invokers : "${sub_key}:${member}" => {
        sub_key = sub_key
        member  = member
      }
    }
  ]...)

  smoke_sink_enabled  = var.smoke_fixtures && var.smoke_sink_image != ""
  smoke_agent_enabled = var.smoke_fixtures && var.enable_mcp
  # Deterministic plan-time email so module.retcon's for_each on mcp_invokers is known during plan.
  smoke_agent_email = "${var.name_prefix}-smoke-agent@${var.project_id}.iam.gserviceaccount.com"
}

resource "google_project_service" "smoke_apis" {
  for_each = local.smoke_apis

  project                    = var.project_id
  service                    = each.value
  disable_on_destroy         = false
  disable_dependent_services = false
}

# Pull subscriptions for deployed smoke tests.
resource "google_pubsub_subscription" "smoke" {
  for_each = local.smoke_subscriptions

  project                    = var.project_id
  name                       = each.value
  topic                      = "projects/${var.project_id}/topics/${module.retcon.pubsub_topics[each.key]}"
  ack_deadline_seconds       = 20
  message_retention_duration = "3600s"

  expiration_policy {
    ttl = ""
  }
}

resource "google_pubsub_subscription_iam_member" "smoke_subscribers" {
  for_each = local.smoke_subscription_subscriber_pairs

  project      = var.project_id
  subscription = google_pubsub_subscription.smoke[each.value.sub_key].name
  role         = "roles/pubsub.subscriber"
  member       = each.value.member
}

# Secret Manager fixture for HTTP bearer-secret escrow sink verification.
resource "google_secret_manager_secret" "smoke_sink_token" {
  count = var.smoke_fixtures ? 1 : 0

  project             = var.project_id
  secret_id           = "${var.name_prefix}-sink-token"
  deletion_protection = false

  replication {
    auto {}
  }

  depends_on = [google_project_service.smoke_apis]
}

resource "google_secret_manager_secret_version" "smoke_sink_token" {
  count = var.smoke_fixtures ? 1 : 0

  secret      = google_secret_manager_secret.smoke_sink_token[0].id
  secret_data = var.smoke_sink_token
}

resource "google_secret_manager_secret_iam_member" "smoke_sink_token_accessor" {
  for_each = local.smoke_db_ids

  project   = var.project_id
  secret_id = google_secret_manager_secret.smoke_sink_token[0].secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${module.retcon.database_service_account_emails[each.key]}"
}

# Cloud Workflow fixture for Workflows escrow sink verification.
resource "google_service_account" "smoke_workflow" {
  count = var.smoke_fixtures ? 1 : 0

  project      = var.project_id
  account_id   = "${var.name_prefix}-smoke-workflow"
  display_name = "Retcon Smoke Action Workflow"
}

resource "google_project_iam_member" "smoke_workflow_log_writer" {
  count = var.smoke_fixtures ? 1 : 0

  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.smoke_workflow[0].email}"
}

resource "google_workflows_workflow" "smoke_action_sink" {
  count = var.smoke_fixtures ? 1 : 0

  project             = var.project_id
  region              = var.region
  name                = "${var.name_prefix}-action-sink"
  description         = "Retcon smoke-test Cloud Workflow escrow sink"
  service_account     = google_service_account.smoke_workflow[0].id
  deletion_protection = false
  source_contents     = <<-YAML
    main:
      params: [args]
      steps:
        - done:
            return:
              status: "accepted"
              action_id: $${default(map.get(args, "action_id"), "")}
  YAML

  depends_on = [
    google_project_service.smoke_apis,
    google_project_iam_member.smoke_workflow_log_writer,
  ]
}

resource "google_project_iam_member" "smoke_workflow_invoker_db" {
  for_each = local.smoke_db_ids

  project = var.project_id
  role    = "roles/workflows.invoker"
  member  = "serviceAccount:${module.retcon.database_service_account_emails[each.key]}"
}

resource "google_project_iam_member" "smoke_workflow_viewer_operator" {
  for_each = var.smoke_fixtures ? toset(var.coordinator_invokers) : toset([])

  project = var.project_id
  role    = "roles/workflows.viewer"
  member  = each.value
}

# Cloud Run HTTP sink stub (scales 0..1 so POST and GET /requests share one instance).
resource "google_service_account" "smoke_sink" {
  count = local.smoke_sink_enabled ? 1 : 0

  project      = var.project_id
  account_id   = "${var.name_prefix}-smoke-sink"
  display_name = "Retcon Smoke HTTP Sink"
}

resource "google_cloud_run_v2_service" "smoke_sink" {
  count = local.smoke_sink_enabled ? 1 : 0

  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-smoke-sink"
  ingress             = var.ingress
  deletion_protection = false

  template {
    service_account = google_service_account.smoke_sink[0].email

    scaling {
      min_instance_count = 0
      max_instance_count = 1
    }

    containers {
      image = var.smoke_sink_image

      ports {
        container_port = 8080
      }

      resources {
        cpu_idle = true
        limits = {
          cpu    = "1"
          memory = "256Mi"
        }
      }

      startup_probe {
        initial_delay_seconds = 1
        period_seconds        = 5
        timeout_seconds       = 3
        failure_threshold     = 6
        http_get {
          path = "/health"
          port = 8080
        }
      }

      liveness_probe {
        period_seconds    = 30
        timeout_seconds   = 5
        failure_threshold = 3
        http_get {
          path = "/health"
          port = 8080
        }
      }
    }
  }

  depends_on = [module.retcon]
}

resource "google_cloud_run_v2_service_iam_member" "smoke_sink_db_invokers" {
  for_each = local.smoke_sink_enabled ? local.smoke_db_ids : toset([])

  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.smoke_sink[0].name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${module.retcon.database_service_account_emails[each.key]}"
}

resource "google_cloud_run_v2_service_iam_member" "smoke_sink_operator_invokers" {
  for_each = local.smoke_sink_enabled ? toset(var.coordinator_invokers) : toset([])

  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.smoke_sink[0].name
  role     = "roles/run.invoker"
  member   = each.value
}

# Spanner-less MCP smoke-test agent service account (bound to mcp-smoke-* in main.tf; zero Spanner IAM).
resource "google_service_account" "smoke_agent" {
  count = local.smoke_agent_enabled ? 1 : 0

  project      = var.project_id
  account_id   = "${var.name_prefix}-smoke-agent"
  display_name = "Retcon Smoke MCP Agent (No Spanner IAM)"
}

resource "google_service_account_iam_member" "smoke_agent_token_creator" {
  for_each = local.smoke_agent_enabled ? toset(var.coordinator_invokers) : toset([])

  service_account_id = google_service_account.smoke_agent[0].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = each.value
}
