locals {
  default_database_id = var.default_database_id != "" ? var.default_database_id : var.databases[0].id
  databases_map = {
    for db in var.databases : db.id => {
      project             = db.project
      instance            = db.instance
      database            = db.database
      service_account_id  = db.service_account_id
      detector_args       = db.detector_args
      detector_env        = db.detector_env
      dispatcher_sink     = db.dispatcher_sink
      dispatcher_sink_url = db.dispatcher_sink_url
      dispatcher_args     = db.dispatcher_args
      dispatcher_env      = db.dispatcher_env
      enable_guard        = db.enable_guard
      guard_schedule      = db.guard_schedule
      guard_env           = db.guard_env
    }
  }
  smoke_agent_bindings = local.smoke_agent_enabled ? {
    "serviceAccount:${local.smoke_agent_email}" = {
      agents = ["mcp-smoke-*"]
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
  enable_mcp            = var.enable_mcp
  mcp_image             = var.mcp_image
  mcp_database_id       = var.mcp_database_id
  mcp_invokers          = length(var.mcp_invokers) > 0 ? var.mcp_invokers : var.coordinator_invokers
  mcp_agent_bindings    = local.effective_mcp_agent_bindings
  databases             = local.databases_map
  default_database_id   = local.default_database_id
  coordinator_invokers  = var.coordinator_invokers
  enable_dashboard_iap  = var.enable_dashboard_iap
  dashboard_iap_members = var.dashboard_iap_members
  worker_instances      = var.worker_instances
  schedules_paused      = var.schedules_paused
  create_pubsub_topics  = var.create_pubsub_topics
  alert_webhook_url     = var.alert_webhook_url
  ingress               = var.ingress
  dashboard_ingress     = var.dashboard_ingress
  vpc_egress            = var.vpc_egress
  psc_google_apis       = var.psc_google_apis
  vpc_sc_perimeter_name = var.vpc_sc_perimeter_name

  depends_on = [google_service_account.smoke_agent]
}
