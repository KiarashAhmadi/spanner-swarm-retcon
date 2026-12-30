# Optional smoke-test fixtures (gated by var.smoke_fixtures = true):
# - Spanner-less service account <prefix>-smoke-agent (bound to mcp-smoke-* on DB A)
# - Spanner-less service account <prefix>-smoke-demo (bound to M5 demo smoke agents on DB A)
# - Spanner-less service account <prefix>-smoke-bf (bound to smoke-multidb-a on DB A and
#   brownfield/multi-DB agents on DB B)
# - Secondary authenticated Cloud Run service <prefix>-mcp-b pinned to var.mcp_database_id_b

locals {
  # Deterministic plan-time emails so for_each on mcp_invokers is known during plan.
  smoke_agent_email = "${var.name_prefix}-smoke-agent@${var.project_id}.iam.gserviceaccount.com"
  smoke_demo_email  = "${var.name_prefix}-smoke-demo@${var.project_id}.iam.gserviceaccount.com"
  smoke_bf_email    = "${var.name_prefix}-smoke-bf@${var.project_id}.iam.gserviceaccount.com"

  smoke_agent_bindings = var.smoke_fixtures ? {
    "serviceAccount:${local.smoke_agent_email}" = {
      agents = ["mcp-smoke-*"]
      kinds  = ["AGENT"]
    }
    "serviceAccount:${local.smoke_demo_email}" = {
      agents = [
        "demo-importer",
        "agent-07",
        "agent-08",
        "agent-09",
        "agent-10",
        "agent-11",
        "agent-12",
        "agent-13",
        "agent-14",
        "agent-15",
        "agent-16",
        "agent-17",
        "agent-18",
        "agent-19",
        "agent-20",
        "agent-21",
        "healthy-??",
        "human-ops-1",
        "human-ops-2",
        "c5-importer",
        "c5-poison-agent",
      ]
      kinds = ["AGENT", "HUMAN", "IMPORT"]
    }
    "serviceAccount:${local.smoke_bf_email}" = {
      agents = ["smoke-multidb-a"]
      kinds  = ["AGENT"]
    }
  } : {}

  mcp_b_db_valid = (
    var.smoke_fixtures
    && trimspace(var.mcp_database_id_b) != ""
    && contains(keys(local.databases_map), var.mcp_database_id_b)
    && var.mcp_database_id_b != local.primary_mcp_db_id
  )
  mcp_b_db = try(local.databases_map[var.mcp_database_id_b], null)

  smoke_bf_agents_b = [
    "smoke-multidb-b",
    "brownfield-seed",
    "brownfield-poison",
    "brownfield-deposit",
    "clean-view-seed",
    "clean-view-poison",
    "guard-smoke-agent",
  ]
  mcp_b_agent_bindings_json = jsonencode({
    (lower(local.smoke_bf_email)) = {
      agents = local.smoke_bf_agents_b
      kinds  = ["AGENT", "HUMAN", "IMPORT"]
    }
  })
  mcp_b_invokers = var.smoke_fixtures ? setunion(
    toset(length(var.mcp_invokers) > 0 ? var.mcp_invokers : var.coordinator_invokers),
    toset(["serviceAccount:${local.smoke_bf_email}"]),
  ) : toset([])
}

# Spanner-less MCP smoke-test agent service account (bound to mcp-smoke-* above; zero Spanner IAM).
resource "google_service_account" "smoke_agent" {
  count = var.smoke_fixtures ? 1 : 0

  project      = var.project_id
  account_id   = "${var.name_prefix}-smoke-agent"
  display_name = "Retcon Smoke MCP Agent (No Spanner IAM)"
}

resource "google_service_account_iam_member" "smoke_agent_token_creator" {
  for_each = var.smoke_fixtures ? toset(var.coordinator_invokers) : toset([])

  service_account_id = google_service_account.smoke_agent[0].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = each.value
}

# Spanner-less demo smoke-test service account (bound to M5 demo agents above; zero Spanner IAM).
resource "google_service_account" "smoke_demo" {
  count = var.smoke_fixtures ? 1 : 0

  project      = var.project_id
  account_id   = "${var.name_prefix}-smoke-demo"
  display_name = "Retcon Smoke Demo Agent (No Spanner IAM)"
}

resource "google_service_account_iam_member" "smoke_demo_token_creator" {
  for_each = var.smoke_fixtures ? toset(var.coordinator_invokers) : toset([])

  service_account_id = google_service_account.smoke_demo[0].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = each.value
}

# Spanner-less brownfield/multi-DB smoke-test service account (zero Spanner IAM).
resource "google_service_account" "smoke_bf" {
  count = var.smoke_fixtures ? 1 : 0

  project      = var.project_id
  account_id   = "${var.name_prefix}-smoke-bf"
  display_name = "Retcon Smoke Brownfield Agent (No Spanner IAM)"
}

resource "google_service_account_iam_member" "smoke_bf_token_creator" {
  for_each = var.smoke_fixtures ? toset(var.coordinator_invokers) : toset([])

  service_account_id = google_service_account.smoke_bf[0].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = each.value
}

# Dedicated DB-B-scoped server identity for the secondary smoke MCP endpoint.
resource "google_service_account" "mcp_b" {
  count = var.smoke_fixtures ? 1 : 0

  project      = var.project_id
  account_id   = "${var.name_prefix}-mcp-b"
  display_name = "Retcon Smoke MCP Server B"

  lifecycle {
    precondition {
      condition     = trimspace(var.mcp_database_id_b) != ""
      error_message = "mcp_database_id_b must be set when smoke_fixtures = true."
    }
    precondition {
      condition     = contains(keys(local.databases_map), var.mcp_database_id_b)
      error_message = "mcp_database_id_b must reference a registered database ID in var.databases."
    }
    precondition {
      condition     = var.mcp_database_id_b != local.primary_mcp_db_id
      error_message = "mcp_database_id_b must be distinct from the primary mcp_database_id."
    }
  }
}

resource "google_spanner_database_iam_member" "mcp_b_db_user" {
  count = var.smoke_fixtures ? 1 : 0

  project  = coalesce(try(local.mcp_b_db.project, null), var.project_id)
  instance = try(local.mcp_b_db.instance, "invalid")
  database = try(local.mcp_b_db.database, "invalid")
  role     = "roles/spanner.databaseUser"
  member   = "serviceAccount:${google_service_account.mcp_b[0].email}"

  lifecycle {
    precondition {
      condition     = local.mcp_b_db_valid
      error_message = "mcp_database_id_b must reference a registered database ID distinct from the primary mcp_database_id."
    }
  }
}

resource "google_cloud_run_v2_service" "mcp_b" {
  count = var.smoke_fixtures ? 1 : 0

  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-mcp-b"
  ingress             = var.ingress
  deletion_protection = false

  template {
    service_account = google_service_account.mcp_b[0].email

    scaling {
      min_instance_count = 0
      max_instance_count = 2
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
        value = coalesce(try(local.mcp_b_db.project, null), var.project_id)
      }

      env {
        name  = "RETCON_SPANNER_INSTANCE"
        value = try(local.mcp_b_db.instance, "")
      }

      env {
        name  = "RETCON_DATABASE"
        value = try(local.mcp_b_db.database, "")
      }

      env {
        name  = "RETCON_MCP_AUTH_MODE"
        value = "cloud-run"
      }

      env {
        name  = "RETCON_MCP_AGENT_BINDINGS"
        value = local.mcp_b_agent_bindings_json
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
      condition     = local.mcp_b_db_valid
      error_message = "mcp_database_id_b must reference a registered database ID distinct from the primary mcp_database_id."
    }
  }

  depends_on = [
    module.retcon,
    google_spanner_database_iam_member.mcp_b_db_user,
    google_service_account.smoke_bf,
  ]
}

resource "google_cloud_run_v2_service_iam_member" "mcp_b_invokers" {
  for_each = local.mcp_b_invokers

  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.mcp_b[0].name
  role     = "roles/run.invoker"
  member   = each.value
}
