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

output "detector_worker_pool_names" {
  value = module.retcon.detector_worker_pool_names
}

output "dispatcher_worker_pool_names" {
  value = module.retcon.dispatcher_worker_pool_names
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

output "pubsub_topics" {
  value = module.retcon.pubsub_topics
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

output "smoke_sink_image" {
  value = var.smoke_sink_image
}

output "smoke_sink_url" {
  value = local.smoke_sink_enabled ? google_cloud_run_v2_service.smoke_sink[0].uri : null
}

output "smoke_subscriptions" {
  value = { for k, v in google_pubsub_subscription.smoke : k => v.name }
}

output "smoke_secret_name" {
  value = var.smoke_fixtures ? google_secret_manager_secret.smoke_sink_token[0].secret_id : null
}

output "smoke_workflow_name" {
  value = var.smoke_fixtures ? google_workflows_workflow.smoke_action_sink[0].name : null
}

output "smoke_agent_email" {
  value = local.smoke_agent_enabled ? google_service_account.smoke_agent[0].email : null
}
