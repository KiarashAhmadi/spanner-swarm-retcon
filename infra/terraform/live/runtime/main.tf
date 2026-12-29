locals {
  default_database_id = var.default_database_id != "" ? var.default_database_id : var.databases[0].id
  primary_mcp_db_id   = var.mcp_database_id != "" ? var.mcp_database_id : local.default_database_id
  databases_map = {
    for db in var.databases : db.id => {
      project            = db.project
      instance           = db.instance
      database           = db.database
      service_account_id = db.service_account_id
      enable_guard       = db.enable_guard
      guard_schedule     = db.guard_schedule
      guard_env          = db.guard_env
    }
  }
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
  effective_mcp_agent_bindings = merge(local.smoke_agent_bindings, var.mcp_agent_bindings)
}

module "retcon" {
  source = "../../modules/retcon"

  project_id            = var.project_id
  region                = var.region
  name_prefix           = var.name_prefix
  controlplane_image    = var.controlplane_image
  dashboard_image       = var.dashboard_image
  mcp_image             = var.mcp_image
  mcp_database_id       = var.mcp_database_id
  mcp_invokers          = length(var.mcp_invokers) > 0 ? var.mcp_invokers : var.coordinator_invokers
  mcp_agent_bindings    = local.effective_mcp_agent_bindings
  databases             = local.databases_map
  default_database_id   = local.default_database_id
  coordinator_invokers  = var.coordinator_invokers
  enable_dashboard_iap  = var.enable_dashboard_iap
  dashboard_iap_members = var.dashboard_iap_members
  schedules_paused      = var.schedules_paused
  ingress               = var.ingress
  dashboard_ingress     = var.dashboard_ingress
  vpc_egress            = var.vpc_egress
  psc_google_apis       = var.psc_google_apis
  vpc_sc_perimeter_name = var.vpc_sc_perimeter_name

  depends_on = [
    google_service_account.smoke_agent,
    google_service_account.smoke_demo,
    google_service_account.smoke_bf,
  ]
}
