# Enterprise private-network Retcon deployment:
# - Internal-only Cloud Run ingress
# - Direct VPC egress for all Cloud Run services, worker pools, and guard jobs
# - Private Service Connect endpoint for Google APIs (vpc-sc bundle) + private Cloud DNS zone
# - Attachment of the project to an existing VPC Service Controls perimeter

module "retcon" {
  source = "../../modules/retcon"

  project_id         = var.project_id
  region             = var.region
  controlplane_image = var.controlplane_image
  dashboard_image    = var.dashboard_image
  enable_mcp         = true
  mcp_image          = var.mcp_image
  mcp_invokers       = var.mcp_invokers
  # Bind each agent service account to the agent ID patterns it may act as (zero Spanner IAM):
  #   mcp_agent_bindings = {
  #     "serviceAccount:support-agent@my-project.iam.gserviceaccount.com" = {
  #       agents = ["support-*"]
  #       kinds  = ["AGENT"]
  #     }
  #   }
  mcp_agent_bindings    = var.mcp_agent_bindings
  dashboard_iap_members = var.dashboard_iap_members

  ingress           = "INGRESS_TRAFFIC_INTERNAL_ONLY"
  dashboard_ingress = "INGRESS_TRAFFIC_INTERNAL_LOAD_BALANCER"

  vpc_egress = {
    network    = var.vpc_network
    subnetwork = var.vpc_subnetwork
    egress     = "ALL_TRAFFIC"
  }

  psc_google_apis = {
    enabled       = true
    network       = var.vpc_network
    ip_address    = var.psc_ip_address
    bundle        = "vpc-sc"
    endpoint_name = "retconpsc"
    dns_zone_name = "retcon-googleapis-psc"
  }

  vpc_sc_perimeter_name = var.vpc_sc_perimeter_name

  databases = {
    for id, db_name in var.databases : id => {
      instance = var.spanner_instance
      database = db_name
    }
  }
}
