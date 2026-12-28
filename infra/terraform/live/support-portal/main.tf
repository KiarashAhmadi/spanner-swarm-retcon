# Isolated Cloud Support Portal Terraform root (M10, D33).
# Wraps infra/terraform/modules/retcon with distinct names, service accounts, and
# Pub/Sub topics so it never collides with or alters infra/terraform/live/runtime.
# Never creates, drops, or runs DDL against any Cloud Spanner database.

data "google_project" "current" {
  project_id = var.project_id
}

locals {
  labels = {
    managed_by = "terraform"
    component  = "retcon-support-portal"
  }

  portal_apis = toset(concat(
    [
      "cloudtasks.googleapis.com",
      "aiplatform.googleapis.com",
    ],
    var.enable_monitoring_alerts ? [
      "monitoring.googleapis.com",
      "logging.googleapis.com",
    ] : [],
  ))

  # Deterministic plan-time email so module.retcon's for_each on mcp_invokers is known during plan.
  worker_sa_email = "${var.name_prefix}-worker@${var.project_id}.iam.gserviceaccount.com"

  # Deterministic Cloud Run v2 URL breaks the controller <-> worker env dependency cycle.
  worker_service_name = "${var.name_prefix}-worker"
  worker_service_url  = "https://${local.worker_service_name}-${data.google_project.current.number}.${var.region}.run.app"

  web_service_name     = "${var.name_prefix}-web"
  web_iap_audience     = "/projects/${data.google_project.current.number}/locations/${var.region}/services/${local.web_service_name}"
  iap_service_agent    = "service-${data.google_project.current.number}@gcp-sa-iap.iam.gserviceaccount.com"
  operator_iap_members = length(var.operator_iap_members) > 0 ? var.operator_iap_members : var.staff_iap_members

  queue_full_name         = "projects/${var.project_id}/locations/${var.region}/queues/${google_cloud_tasks_queue.work.name}"
  budget_metric_name      = "${replace(var.name_prefix, "-", "_")}_budget_exhausted"
  portal_service_id_regex = "${var.name_prefix}-(controller|worker|sink|web)"
}

resource "google_project_service" "portal_apis" {
  for_each = local.portal_apis

  project                    = var.project_id
  service                    = each.value
  disable_on_destroy         = false
  disable_dependent_services = false
}

# Dedicated least-privilege service accounts (all 6-30 chars).

resource "google_service_account" "portal_web" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-web"
  display_name = "Support Portal Web Proxy (No Spanner IAM)"
}

resource "google_service_account" "portal_controller" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-controller"
  display_name = "Support Portal Controller"
}

resource "google_service_account" "portal_worker" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-worker"
  display_name = "Support Portal Agent Worker (No Spanner IAM)"
}

resource "google_service_account" "portal_tasks" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-tasks"
  display_name = "Support Portal Cloud Tasks Invoker"
}

resource "google_service_account" "portal_scheduler" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-sched"
  display_name = "Support Portal Reconciler Scheduler"
}

resource "google_service_account" "portal_sink" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-sink"
  display_name = "Support Portal Escrow Sink (No Spanner IAM)"
}

# Isolated Retcon control plane, dashboard, MCP server, worker pools, and guard job.

module "retcon" {
  source = "../../modules/retcon"

  project_id           = var.project_id
  region               = var.region
  name_prefix          = var.name_prefix
  controlplane_image   = var.controlplane_image
  dashboard_image      = var.dashboard_image
  enable_mcp           = true
  mcp_image            = var.mcp_image
  mcp_database_id      = var.spanner_database
  mcp_max_instances    = var.mcp_max_instances
  create_pubsub_topics = true
  pubsub_topic_names = {
    actions           = "${var.name_prefix}-actions"
    compensations     = "${var.name_prefix}-compensations"
    quarantine_events = "${var.name_prefix}-quarantine-events"
  }
  mcp_agent_bindings = {
    "serviceAccount:${local.worker_sa_email}" = {
      agents = [
        "agent-*",
        "desk-*",
        "triage-*",
        "shipping-*",
        "returns-*",
        "refund-*",
        "billing-*",
        "loyalty-*",
        "escalation-*",
        "specialist-*",
      ]
      kinds = ["AGENT"]
    }
  }
  databases = {
    (var.spanner_database) = {
      project         = var.project_id
      instance        = var.spanner_instance
      database        = var.spanner_database
      dispatcher_sink = "log"
      enable_guard    = true
      guard_schedule  = "*/5 * * * *"
    }
  }
  default_database_id   = var.spanner_database
  enable_dashboard_iap  = var.enable_iap
  dashboard_iap_members = local.operator_iap_members
  coordinator_invokers  = var.extra_invokers
  worker_instances      = var.worker_instances
  schedules_paused      = var.schedules_paused
  labels                = local.labels

  depends_on = [google_service_account.portal_worker]
}

# Cloud Tasks queue for dispatching portal agent turns.

resource "google_cloud_tasks_queue" "work" {
  project  = var.project_id
  location = var.region
  name     = "${var.name_prefix}-work"

  rate_limits {
    max_concurrent_dispatches = var.max_concurrent_dispatches
    max_dispatches_per_second = 25
  }

  retry_config {
    max_attempts  = 5
    min_backoff   = "2s"
    max_backoff   = "30s"
    max_doublings = 3
  }

  depends_on = [google_project_service.portal_apis]
}

# Controller least-privilege IAM (single Spanner DB, queue enqueuer, tasks SA user).

resource "google_spanner_database_iam_member" "controller_db_user" {
  project  = var.project_id
  instance = var.spanner_instance
  database = var.spanner_database
  role     = "roles/spanner.databaseUser"
  member   = "serviceAccount:${google_service_account.portal_controller.email}"
}

resource "google_cloud_tasks_queue_iam_member" "controller_tasks_enqueuer" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_tasks_queue.work.name
  role     = "roles/cloudtasks.enqueuer"
  member   = "serviceAccount:${google_service_account.portal_controller.email}"
}

resource "google_service_account_iam_member" "controller_tasks_sa_user" {
  service_account_id = google_service_account.portal_tasks.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.portal_controller.email}"
}

# Worker Vertex AI access (zero Spanner IAM; MCP invoker granted via module.retcon.mcp_agent_bindings).

resource "google_project_iam_member" "worker_aiplatform_user" {
  project = var.project_id
  role    = "roles/aiplatform.user"
  member  = "serviceAccount:${google_service_account.portal_worker.email}"

  depends_on = [google_project_service.portal_apis]
}

# Cloud Run v2 services.

resource "google_cloud_run_v2_service" "controller" {
  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-controller"
  ingress             = "INGRESS_TRAFFIC_ALL"
  deletion_protection = false
  labels              = local.labels

  template {
    service_account = google_service_account.portal_controller.email

    scaling {
      min_instance_count = 0
      max_instance_count = 5
    }

    containers {
      image   = var.portal_backend_image
      command = ["retcon-portal-controller"]

      ports {
        container_port = 8080
      }

      resources {
        cpu_idle = true
        limits = {
          cpu    = "1"
          memory = "1Gi"
        }
      }

      env {
        name  = "RETCON_SPANNER_PROJECT"
        value = var.project_id
      }

      env {
        name  = "RETCON_SPANNER_INSTANCE"
        value = var.spanner_instance
      }

      env {
        name  = "RETCON_DATABASE"
        value = var.spanner_database
      }

      env {
        name  = "PORTAL_AUTH_MODE"
        value = "cloud-run"
      }

      env {
        name  = "PORTAL_ALLOWED_WEB_SA"
        value = google_service_account.portal_web.email
      }

      env {
        name  = "PORTAL_ALLOWED_WORKER_SA"
        value = google_service_account.portal_worker.email
      }

      env {
        name  = "PORTAL_ALLOWED_SCHEDULER_SA"
        value = google_service_account.portal_scheduler.email
      }

      env {
        name  = "PORTAL_ALLOWED_SINK_SA"
        value = google_service_account.portal_sink.email
      }

      env {
        name  = "PORTAL_TASKS_QUEUE"
        value = local.queue_full_name
      }

      env {
        name  = "PORTAL_TASKS_SA"
        value = google_service_account.portal_tasks.email
      }

      env {
        name  = "PORTAL_WORKER_URL"
        value = local.worker_service_url
      }

      env {
        name  = "PORTAL_INTAKE_ENABLED"
        value = var.intake_enabled ? "true" : "false"
      }

      env {
        name  = "PORTAL_DAILY_BUDGET"
        value = tostring(var.daily_budget)
      }

      env {
        name  = "PORTAL_RUSH_BUDGET"
        value = tostring(var.rush_budget)
      }

      env {
        name  = "PORTAL_VIP_BUDGET"
        value = tostring(var.vip_budget)
      }

      env {
        name  = "PORTAL_CASE_BUDGET"
        value = tostring(var.case_budget)
      }

      env {
        name  = "PORTAL_RUSH_DURATION_SECONDS"
        value = tostring(var.rush_duration_seconds)
      }

      env {
        name  = "PORTAL_DASHBOARD_URL"
        value = module.retcon.dashboard_url
      }

      env {
        name  = "PORTAL_DATABASE_ID"
        value = var.spanner_database
      }

      env {
        name  = "PORTAL_MAX_SLOTS"
        value = tostring(var.max_concurrent_dispatches)
      }

      env {
        name  = "PORTAL_LEASE_SECONDS"
        value = "90"
      }

      startup_probe {
        initial_delay_seconds = 2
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

  depends_on = [
    module.retcon,
    google_spanner_database_iam_member.controller_db_user,
    google_cloud_tasks_queue_iam_member.controller_tasks_enqueuer,
    google_service_account_iam_member.controller_tasks_sa_user,
  ]
}

resource "google_cloud_run_v2_service_iam_member" "controller_web_invoker" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.controller.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.portal_web.email}"
}

resource "google_cloud_run_v2_service_iam_member" "controller_worker_invoker" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.controller.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.portal_worker.email}"
}

resource "google_cloud_run_v2_service_iam_member" "controller_scheduler_invoker" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.controller.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.portal_scheduler.email}"
}

resource "google_cloud_run_v2_service_iam_member" "controller_sink_invoker" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.controller.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.portal_sink.email}"
}

resource "google_cloud_run_v2_service" "worker" {
  project             = var.project_id
  location            = var.region
  name                = local.worker_service_name
  ingress             = "INGRESS_TRAFFIC_ALL"
  deletion_protection = false
  labels              = local.labels

  template {
    service_account                  = google_service_account.portal_worker.email
    max_instance_request_concurrency = var.worker_concurrency
    timeout                          = "300s"

    scaling {
      min_instance_count = 0
      max_instance_count = var.worker_max_instances
    }

    containers {
      image   = var.portal_backend_image
      command = ["retcon-portal-worker"]

      ports {
        container_port = 8080
      }

      resources {
        cpu_idle = true
        limits = {
          cpu    = "1"
          memory = "1Gi"
        }
      }

      env {
        name  = "PORTAL_AUTH_MODE"
        value = "cloud-run"
      }

      env {
        name  = "PORTAL_ALLOWED_TASKS_SA"
        value = google_service_account.portal_tasks.email
      }

      env {
        name  = "PORTAL_CONTROLLER_URL"
        value = google_cloud_run_v2_service.controller.uri
      }

      env {
        name  = "PORTAL_MCP_URL"
        value = module.retcon.mcp_url
      }

      env {
        name  = "PORTAL_GEMINI_MODEL"
        value = var.gemini_model
      }

      env {
        name  = "PORTAL_GEMINI_LOCATION"
        value = var.gemini_location
      }

      env {
        name  = "PORTAL_EMBEDDING_MODEL"
        value = var.embedding_model
      }

      env {
        name  = "PORTAL_EMBEDDING_LOCATION"
        value = var.embedding_location
      }

      env {
        name  = "GOOGLE_CLOUD_PROJECT"
        value = var.project_id
      }

      env {
        name  = "PORTAL_MAX_OUTPUT_TOKENS"
        value = "512"
      }

      env {
        name  = "PORTAL_LEASE_SECONDS"
        value = "90"
      }

      startup_probe {
        initial_delay_seconds = 2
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

  depends_on = [
    google_cloud_run_v2_service_iam_member.controller_worker_invoker,
    google_project_iam_member.worker_aiplatform_user,
  ]
}

resource "google_cloud_run_v2_service_iam_member" "worker_tasks_invoker" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.worker.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.portal_tasks.email}"
}

resource "google_cloud_run_v2_service" "sink" {
  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-sink"
  ingress             = "INGRESS_TRAFFIC_ALL"
  deletion_protection = false
  labels              = local.labels

  template {
    service_account = google_service_account.portal_sink.email

    scaling {
      min_instance_count = 0
      max_instance_count = 4
    }

    containers {
      image   = var.portal_backend_image
      command = ["retcon-portal-sink"]

      ports {
        container_port = 8080
      }

      resources {
        cpu_idle = true
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
      }

      env {
        name  = "PORTAL_AUTH_MODE"
        value = "cloud-run"
      }

      env {
        name  = "PORTAL_ALLOWED_DISPATCHER_SA"
        value = module.retcon.database_service_account_emails[var.spanner_database]
      }

      env {
        name  = "PORTAL_CONTROLLER_URL"
        value = google_cloud_run_v2_service.controller.uri
      }

      startup_probe {
        initial_delay_seconds = 2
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

  depends_on = [google_cloud_run_v2_service_iam_member.controller_sink_invoker]
}

resource "google_cloud_run_v2_service_iam_member" "sink_dispatcher_invoker" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.sink.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${module.retcon.database_service_account_emails[var.spanner_database]}"
}

resource "google_cloud_run_v2_service" "web" {
  project             = var.project_id
  location            = var.region
  name                = local.web_service_name
  ingress             = "INGRESS_TRAFFIC_ALL"
  iap_enabled         = var.enable_iap
  deletion_protection = false
  labels              = local.labels

  template {
    service_account = google_service_account.portal_web.email

    scaling {
      min_instance_count = 0
      max_instance_count = 4
    }

    containers {
      image = var.portal_web_image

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

      env {
        name  = "RETCON_APP_MODE"
        value = "support"
      }

      env {
        name  = "RETCON_CONTROLLER_URL"
        value = google_cloud_run_v2_service.controller.uri
      }

      env {
        name  = "RETCON_COORDINATOR_AUTH"
        value = "oidc"
      }

      env {
        name  = "RETCON_STATIC_DIR"
        value = "/srv/web"
      }

      env {
        name  = "RETCON_DASHBOARD_URL"
        value = module.retcon.dashboard_url
      }

      env {
        name  = "RETCON_DATABASE_ID"
        value = var.spanner_database
      }

      env {
        name  = "RETCON_SUPERVISOR_USERS"
        value = join(",", var.supervisor_emails)
      }

      dynamic "env" {
        for_each = var.enable_iap ? [local.web_iap_audience] : []
        content {
          name  = "RETCON_IAP_AUDIENCE"
          value = env.value
        }
      }

      dynamic "env" {
        for_each = var.enable_iap ? [] : ["true"]
        content {
          name  = "RETCON_IAP_DISABLED"
          value = env.value
        }
      }

      startup_probe {
        initial_delay_seconds = 2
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

  depends_on = [google_cloud_run_v2_service_iam_member.controller_web_invoker]
}

resource "google_cloud_run_v2_service_iam_member" "web_iap_invoker" {
  count = var.enable_iap ? 1 : 0

  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.web.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${local.iap_service_agent}"
}

resource "google_iap_web_cloud_run_service_iam_member" "web_staff" {
  for_each = var.enable_iap ? toset(var.staff_iap_members) : toset([])

  project                = var.project_id
  location               = var.region
  cloud_run_service_name = google_cloud_run_v2_service.web.name
  role                   = "roles/iap.httpsResourceAccessor"
  member                 = each.value
}

# Periodic reconciler sweep (leases, outbox flush, replay handoffs, rush replenishment).

resource "google_cloud_scheduler_job" "reconcile" {
  project     = var.project_id
  region      = var.region
  name        = "${var.name_prefix}-reconcile"
  description = "Periodic Support Portal controller /internal/reconcile sweep"
  schedule    = "* * * * *"
  time_zone   = "UTC"
  paused      = var.schedules_paused

  http_target {
    http_method = "POST"
    uri         = "${google_cloud_run_v2_service.controller.uri}/internal/reconcile"

    oidc_token {
      service_account_email = google_service_account.portal_scheduler.email
      audience              = google_cloud_run_v2_service.controller.uri
    }
  }

  depends_on = [
    module.retcon,
    google_cloud_run_v2_service_iam_member.controller_scheduler_invoker,
  ]
}

# Optional Cloud Monitoring alerts (IDs and counts only; disabled by default).

resource "google_logging_metric" "budget_exhausted" {
  count = var.enable_monitoring_alerts ? 1 : 0

  project     = var.project_id
  name        = local.budget_metric_name
  description = "Count of Support Portal model-attempt budget exhaustion log events (counts only)."
  filter      = "resource.type=\"cloud_run_revision\" AND resource.labels.service_name=\"${var.name_prefix}-controller\" AND \"budget_exhausted\""

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }

  depends_on = [google_project_service.portal_apis]
}

resource "google_monitoring_alert_policy" "portal_5xx" {
  count = var.enable_monitoring_alerts ? 1 : 0

  project               = var.project_id
  display_name          = "${var.name_prefix}: Cloud Run 5xx responses"
  combiner              = "OR"
  notification_channels = var.notification_channels

  conditions {
    display_name = "5xx responses > 5 in 5m"
    condition_threshold {
      filter          = "resource.type=\"cloud_run_revision\" AND resource.labels.location=\"${var.region}\" AND resource.labels.service_name=monitoring.regex.full_match(\"${local.portal_service_id_regex}\") AND metric.type=\"run.googleapis.com/request_count\" AND metric.labels.response_code_class=\"5xx\""
      duration        = "0s"
      comparison      = "COMPARISON_GT"
      threshold_value = 5

      aggregations {
        alignment_period     = "300s"
        per_series_aligner   = "ALIGN_SUM"
        cross_series_reducer = "REDUCE_SUM"
      }
    }
  }

  depends_on = [google_project_service.portal_apis]
}

resource "google_monitoring_alert_policy" "portal_queue_depth" {
  count = var.enable_monitoring_alerts ? 1 : 0

  project               = var.project_id
  display_name          = "${var.name_prefix}: Cloud Tasks queue backlog"
  combiner              = "OR"
  notification_channels = var.notification_channels

  conditions {
    display_name = "Queue depth > 100 for 5m"
    condition_threshold {
      filter          = "resource.type=\"cloud_tasks_queue\" AND resource.labels.location=\"${var.region}\" AND resource.labels.queue_id=\"${var.name_prefix}-work\" AND metric.type=\"cloudtasks.googleapis.com/queue/depth\""
      duration        = "300s"
      comparison      = "COMPARISON_GT"
      threshold_value = 100

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MEAN"
      }
    }
  }

  depends_on = [google_project_service.portal_apis]
}

resource "google_monitoring_alert_policy" "portal_budget_exhausted" {
  count = var.enable_monitoring_alerts ? 1 : 0

  project               = var.project_id
  display_name          = "${var.name_prefix}: Model-attempt budget exhausted"
  combiner              = "OR"
  notification_channels = var.notification_channels

  conditions {
    display_name = "Budget exhaustion events > 0 in 5m"
    condition_threshold {
      filter          = "resource.type=\"cloud_run_revision\" AND metric.type=\"logging.googleapis.com/user/${google_logging_metric.budget_exhausted[0].name}\""
      duration        = "0s"
      comparison      = "COMPARISON_GT"
      threshold_value = 0

      aggregations {
        alignment_period     = "300s"
        per_series_aligner   = "ALIGN_SUM"
        cross_series_reducer = "REDUCE_SUM"
      }
    }
  }

  depends_on = [
    google_project_service.portal_apis,
    google_logging_metric.budget_exhausted,
  ]
}
