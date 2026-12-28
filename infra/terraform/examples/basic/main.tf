# Minimal public-ingress Retcon deployment for one attached Spanner database.

module "retcon" {
  source = "../../modules/retcon"

  project_id            = var.project_id
  region                = var.region
  controlplane_image    = var.controlplane_image
  dashboard_image       = var.dashboard_image
  mcp_image             = var.mcp_image
  mcp_agent_bindings    = var.mcp_agent_bindings
  coordinator_invokers  = var.coordinator_invokers
  dashboard_iap_members = var.dashboard_iap_members

  databases = {
    (var.spanner_database) = {
      instance = var.spanner_instance
      database = var.spanner_database
    }
  }
}
