# Isolated demo swarm smoke-test Terraform root (M14.4, D42).
# Calls the reusable platform module directly with a dedicated, Spanner-less
# <name_prefix>-smoke-demo service account bound strictly to the 21 demo swarm
# agent patterns so infra/terraform/live/runtime stays free of workload identity.
# Never creates, drops, or runs DDL against any Cloud Spanner database.

locals {
  labels = {
    managed_by = "terraform"
    component  = "retcon-swarm-smoke"
  }

  # Deterministic plan-time email so module.retcon's for_each on mcp_invokers is known during plan.
  smoke_demo_email = "${var.name_prefix}-smoke-demo@${var.project_id}.iam.gserviceaccount.com"

  smoke_demo_bindings = {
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
  }
}

# Spanner-less demo smoke-test service account (zero Spanner IAM).
resource "google_service_account" "smoke_demo" {
  project      = var.project_id
  account_id   = "${var.name_prefix}-smoke-demo"
  display_name = "Retcon Smoke Demo Agent (No Spanner IAM)"
}

resource "google_service_account_iam_member" "smoke_demo_token_creator" {
  for_each = toset(var.coordinator_invokers)

  service_account_id = google_service_account.smoke_demo.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = each.value
}

module "retcon" {
  source = "../../../../../infra/terraform/modules/retcon"

  project_id           = var.project_id
  region               = var.region
  name_prefix          = var.name_prefix
  controlplane_image   = var.controlplane_image
  dashboard_image      = var.dashboard_image
  mcp_image            = var.mcp_image
  mcp_database_id      = var.spanner_database
  mcp_catalog_revision = var.mcp_catalog_revision
  mcp_invokers         = var.coordinator_invokers
  mcp_agent_bindings   = local.smoke_demo_bindings
  databases = {
    (var.spanner_database) = {
      project        = var.project_id
      instance       = var.spanner_instance
      database       = var.spanner_database
      enable_guard   = true
      guard_schedule = "*/5 * * * *"
    }
  }
  default_database_id   = var.spanner_database
  coordinator_invokers  = var.coordinator_invokers
  enable_dashboard_iap  = var.enable_dashboard_iap
  dashboard_iap_members = var.dashboard_iap_members
  schedules_paused      = var.schedules_paused
  ingress               = var.ingress
  dashboard_ingress     = var.dashboard_ingress
  vpc_egress            = var.vpc_egress
  labels                = local.labels

  depends_on = [
    google_service_account.smoke_demo,
  ]
}
