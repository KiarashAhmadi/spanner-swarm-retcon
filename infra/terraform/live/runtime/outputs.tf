output "coordinator_url" {
  value = module.retcon.coordinator_url
}

output "dashboard_url" {
  value = module.retcon.dashboard_url
}

output "dashboard_iap_audience" {
  value = module.retcon.dashboard_iap_audience
}

output "mcp_url" {
  value = module.retcon.mcp_url
}

output "guard_job_names" {
  value = module.retcon.guard_job_names
}

output "resume_scheduler_job_name" {
  value = module.retcon.resume_scheduler_job_name
}

output "guard_scheduler_job_names" {
  value = module.retcon.guard_scheduler_job_names
}

output "database_service_account_emails" {
  value = module.retcon.database_service_account_emails
}

output "registry_json" {
  value = module.retcon.registry_json
}

output "controlplane_image" {
  value = var.controlplane_image
}

output "dashboard_image" {
  value = var.dashboard_image
}

output "mcp_image" {
  value = var.mcp_image
}

output "smoke_agent_email" {
  value = var.smoke_fixtures ? google_service_account.smoke_agent[0].email : null
}

output "smoke_demo_email" {
  value = var.smoke_fixtures ? google_service_account.smoke_demo[0].email : null
}

output "smoke_bf_email" {
  value = var.smoke_fixtures ? google_service_account.smoke_bf[0].email : null
}

output "mcp_url_b" {
  value = var.smoke_fixtures ? google_cloud_run_v2_service.mcp_b[0].uri : null
}

output "mcp_b_service_account_email" {
  value = var.smoke_fixtures ? google_service_account.mcp_b[0].email : null
}
