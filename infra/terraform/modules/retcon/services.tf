# Cloud Run services, worker pools, jobs, and Cloud Scheduler triggers.

resource "google_cloud_run_v2_service" "coordinator" {
  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-coordinator"
  ingress             = var.ingress
  deletion_protection = false
  labels              = var.labels

  template {
    service_account = google_service_account.coordinator.email

    scaling {
      min_instance_count = var.coordinator_min_instances
      max_instance_count = var.coordinator_max_instances
    }

    dynamic "vpc_access" {
      for_each = var.vpc_egress != null ? [var.vpc_egress] : []
      content {
        egress = vpc_access.value.egress
        network_interfaces {
          network    = vpc_access.value.network
          subnetwork = vpc_access.value.subnetwork
          tags       = vpc_access.value.tags
        }
      }
    }

    containers {
      image   = var.controlplane_image
      command = ["/usr/local/bin/coordinator"]

      ports {
        container_port = 8080
      }

      resources {
        cpu_idle = true
        limits = {
          cpu    = var.coordinator_cpu
          memory = var.coordinator_memory
        }
      }

      env {
        name  = "RETCON_REGISTRY"
        value = jsonencode(local.registry_entries)
      }

      env {
        name  = "RETCON_REGION"
        value = var.region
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

  lifecycle {
    precondition {
      condition     = contains(keys(var.databases), local.default_db_id)
      error_message = "default_database_id must reference a key in var.databases."
    }
  }

  depends_on = [
    google_project_service.runtime_apis,
    google_service_account_iam_member.coordinator_impersonate_db,
    google_spanner_database_iam_member.db_runtime_user,
  ]
}

resource "google_cloud_run_v2_service" "dashboard" {
  project             = var.project_id
  location            = var.region
  name                = local.dashboard_service_name
  ingress             = local.dashboard_ingress
  iap_enabled         = var.enable_dashboard_iap
  deletion_protection = false
  labels              = var.labels

  template {
    service_account = google_service_account.dashboard.email

    scaling {
      min_instance_count = 0
      max_instance_count = var.dashboard_max_instances
    }

    dynamic "vpc_access" {
      for_each = var.vpc_egress != null ? [var.vpc_egress] : []
      content {
        egress = vpc_access.value.egress
        network_interfaces {
          network    = vpc_access.value.network
          subnetwork = vpc_access.value.subnetwork
          tags       = vpc_access.value.tags
        }
      }
    }

    containers {
      image = var.dashboard_image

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
        name  = "RETCON_COORDINATOR_URL"
        value = google_cloud_run_v2_service.coordinator.uri
      }

      env {
        name  = "RETCON_COORDINATOR_AUTH"
        value = "oidc"
      }

      env {
        name  = "RETCON_STATIC_DIR"
        value = "/srv/web"
      }

      dynamic "env" {
        for_each = var.enable_dashboard_iap ? [local.dashboard_iap_audience] : []
        content {
          name  = "RETCON_IAP_AUDIENCE"
          value = env.value
        }
      }

      dynamic "env" {
        for_each = var.enable_dashboard_iap ? [] : ["true"]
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

  depends_on = [
    google_project_service.runtime_apis,
    google_cloud_run_v2_service_iam_member.coordinator_dashboard_invoker,
  ]
}

resource "google_cloud_run_v2_service" "mcp" {
  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-mcp"
  ingress             = var.ingress
  deletion_protection = false
  labels              = var.labels

  template {
    service_account = google_service_account.mcp.email

    scaling {
      min_instance_count = 0
      max_instance_count = var.mcp_max_instances
    }

    dynamic "vpc_access" {
      for_each = var.vpc_egress != null ? [var.vpc_egress] : []
      content {
        egress = vpc_access.value.egress
        network_interfaces {
          network    = vpc_access.value.network
          subnetwork = vpc_access.value.subnetwork
          tags       = vpc_access.value.tags
        }
      }
    }

    containers {
      image = var.mcp_image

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
        name  = "RETCON_SPANNER_PROJECT"
        value = coalesce(var.databases[local.mcp_db_id].project, var.project_id)
      }

      env {
        name  = "RETCON_SPANNER_INSTANCE"
        value = var.databases[local.mcp_db_id].instance
      }

      env {
        name  = "RETCON_DATABASE"
        value = var.databases[local.mcp_db_id].database
      }

      env {
        name  = "RETCON_MCP_AUTH_MODE"
        value = "cloud-run"
      }

      env {
        name  = "RETCON_MCP_AGENT_BINDINGS"
        value = local.mcp_agent_bindings_json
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
    google_project_service.runtime_apis,
    google_spanner_database_iam_member.mcp_db_user,
  ]
}

# retcon-mcp used to be optional (count = var.enable_mcp ? 1 : 0). These keep existing
# deployments from destroying and recreating the service, its service account, and its Spanner grant.
moved {
  from = google_cloud_run_v2_service.mcp[0]
  to   = google_cloud_run_v2_service.mcp
}

moved {
  from = google_service_account.mcp[0]
  to   = google_service_account.mcp
}

moved {
  from = google_spanner_database_iam_member.mcp_db_user[0]
  to   = google_spanner_database_iam_member.mcp_db_user
}

resource "google_cloud_run_v2_worker_pool" "detector" {
  for_each = var.databases

  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-detector-${each.key}"
  deletion_protection = false
  labels              = var.labels

  scaling {
    scaling_mode          = "MANUAL"
    manual_instance_count = var.worker_instances
  }

  template {
    service_account = google_service_account.db_runtime[each.key].email

    dynamic "vpc_access" {
      for_each = var.vpc_egress != null ? [var.vpc_egress] : []
      content {
        egress = vpc_access.value.egress
        network_interfaces {
          network    = vpc_access.value.network
          subnetwork = vpc_access.value.subnetwork
          tags       = vpc_access.value.tags
        }
      }
    }

    containers {
      image   = var.controlplane_image
      command = ["/usr/local/bin/detector"]
      args = concat(
        local.detector_notify_topic != "" ? ["-notify-topic=${local.detector_notify_topic}"] : [],
        var.alert_webhook_url != "" ? ["-alert-webhook=${var.alert_webhook_url}"] : [],
        each.value.detector_args,
      )

      resources {
        limits = {
          cpu    = var.worker_cpu
          memory = var.worker_memory
        }
      }

      env {
        name  = "RETCON_SPANNER_PROJECT"
        value = coalesce(each.value.project, var.project_id)
      }

      env {
        name  = "RETCON_SPANNER_INSTANCE"
        value = each.value.instance
      }

      env {
        name  = "RETCON_DATABASE"
        value = each.value.database
      }

      env {
        name  = "RETCON_REGION"
        value = var.region
      }

      dynamic "env" {
        for_each = { for k in sort(keys(each.value.detector_env)) : k => each.value.detector_env[k] }
        content {
          name  = env.key
          value = env.value
        }
      }
    }
  }

  depends_on = [
    google_project_service.runtime_apis,
    google_spanner_database_iam_member.db_runtime_user,
    google_pubsub_topic_iam_member.db_runtime_publisher,
  ]
}

resource "google_cloud_run_v2_worker_pool" "dispatcher" {
  for_each = var.databases

  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-dispatcher-${each.key}"
  deletion_protection = false
  labels              = var.labels

  scaling {
    scaling_mode          = "MANUAL"
    manual_instance_count = var.worker_instances
  }

  template {
    service_account = google_service_account.db_runtime[each.key].email

    dynamic "vpc_access" {
      for_each = var.vpc_egress != null ? [var.vpc_egress] : []
      content {
        egress = vpc_access.value.egress
        network_interfaces {
          network    = vpc_access.value.network
          subnetwork = vpc_access.value.subnetwork
          tags       = vpc_access.value.tags
        }
      }
    }

    containers {
      image   = var.controlplane_image
      command = ["/usr/local/bin/dispatcher"]
      args = concat(
        ["-sink=${each.value.dispatcher_sink}"],
        each.value.dispatcher_sink_url != "" ? ["-sink-url=${each.value.dispatcher_sink_url}"] : [],
        each.value.dispatcher_args,
      )

      resources {
        limits = {
          cpu    = var.worker_cpu
          memory = var.worker_memory
        }
      }

      env {
        name  = "RETCON_SPANNER_PROJECT"
        value = coalesce(each.value.project, var.project_id)
      }

      env {
        name  = "RETCON_SPANNER_INSTANCE"
        value = each.value.instance
      }

      env {
        name  = "RETCON_DATABASE"
        value = each.value.database
      }

      env {
        name  = "RETCON_REGION"
        value = var.region
      }

      dynamic "env" {
        for_each = { for k in sort(keys(each.value.dispatcher_env)) : k => each.value.dispatcher_env[k] }
        content {
          name  = env.key
          value = env.value
        }
      }
    }
  }

  depends_on = [
    google_project_service.runtime_apis,
    google_spanner_database_iam_member.db_runtime_user,
    google_pubsub_topic_iam_member.db_runtime_publisher,
  ]
}

resource "google_cloud_run_v2_job" "guard" {
  for_each = local.guard_databases

  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-guard-${each.key}"
  deletion_protection = false
  labels              = var.labels

  template {
    task_count = 1

    template {
      service_account = google_service_account.guard[0].email
      max_retries     = 0
      timeout         = "55s"

      dynamic "vpc_access" {
        for_each = var.vpc_egress != null ? [var.vpc_egress] : []
        content {
          egress = vpc_access.value.egress
          network_interfaces {
            network    = vpc_access.value.network
            subnetwork = vpc_access.value.subnetwork
            tags       = vpc_access.value.tags
          }
        }
      }

      containers {
        image   = var.controlplane_image
        command = ["/usr/local/bin/guard"]
        args    = ["-once"]

        resources {
          limits = {
            cpu    = "1"
            memory = "512Mi"
          }
        }

        env {
          name  = "RETCON_SPANNER_PROJECT"
          value = coalesce(each.value.project, var.project_id)
        }

        env {
          name  = "RETCON_SPANNER_INSTANCE"
          value = each.value.instance
        }

        env {
          name  = "RETCON_DATABASE"
          value = each.value.database
        }

        env {
          name  = "RETCON_COORDINATOR_URL"
          value = google_cloud_run_v2_service.coordinator.uri
        }

        env {
          name  = "RETCON_DATABASE_ID"
          value = each.key
        }

        env {
          name  = "RETCON_COORDINATOR_AUTH"
          value = "oidc"
        }

        dynamic "env" {
          for_each = { for k in sort(keys(each.value.guard_env)) : k => each.value.guard_env[k] }
          content {
            name  = env.key
            value = env.value
          }
        }
      }
    }
  }

  depends_on = [
    google_project_service.runtime_apis,
    google_spanner_database_iam_member.guard_db_user,
    google_cloud_run_v2_service_iam_member.coordinator_guard_invoker,
  ]
}

resource "google_cloud_scheduler_job" "resume" {
  project     = var.project_id
  region      = var.region
  name        = "${var.name_prefix}-coordinator-resume"
  description = "Periodic Retcon coordinator /v1/resume sweep for incomplete incidents"
  schedule    = var.resume_schedule
  time_zone   = "UTC"
  paused      = var.schedules_paused

  http_target {
    http_method = "POST"
    uri         = "${google_cloud_run_v2_service.coordinator.uri}/v1/resume"

    oidc_token {
      service_account_email = google_service_account.scheduler.email
      audience              = google_cloud_run_v2_service.coordinator.uri
    }
  }

  depends_on = [
    google_project_service.runtime_apis,
    google_cloud_run_v2_service_iam_member.coordinator_scheduler_invoker,
  ]
}

resource "google_cloud_scheduler_job" "guard" {
  for_each = local.guard_databases

  project     = var.project_id
  region      = var.region
  name        = "${var.name_prefix}-guard-${each.key}"
  description = "Periodic Retcon guard SQL rule evaluation for ${each.key}"
  schedule    = each.value.guard_schedule
  time_zone   = "UTC"
  paused      = var.schedules_paused

  http_target {
    http_method = "POST"
    uri         = "https://run.googleapis.com/v2/projects/${var.project_id}/locations/${var.region}/jobs/${google_cloud_run_v2_job.guard[each.key].name}:run"

    oauth_token {
      service_account_email = google_service_account.scheduler.email
      scope                 = "https://www.googleapis.com/auth/cloud-platform"
    }
  }

  depends_on = [
    google_project_service.runtime_apis,
    google_cloud_run_v2_job_iam_member.guard_scheduler_invoker,
  ]
}
