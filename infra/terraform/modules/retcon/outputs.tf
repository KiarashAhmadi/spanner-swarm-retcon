output "coordinator_url" {
  description = "HTTPS URL of the Retcon recovery coordinator Cloud Run service."
  value       = google_cloud_run_v2_service.coordinator.uri
}

output "coordinator_service_name" {
  description = "Cloud Run service name of the Retcon coordinator."
  value       = google_cloud_run_v2_service.coordinator.name
}

output "dashboard_url" {
  description = "HTTPS URL of the Retcon operator dashboard Cloud Run service."
  value       = google_cloud_run_v2_service.dashboard.uri
}

output "dashboard_service_name" {
  description = "Cloud Run service name of the Retcon dashboard."
  value       = google_cloud_run_v2_service.dashboard.name
}

output "dashboard_iap_audience" {
  description = "Expected IAP JWT audience for retcon-dashboard when IAP is enabled."
  value       = var.enable_dashboard_iap ? local.dashboard_iap_audience : ""
}

output "mcp_url" {
  description = "HTTPS URL of the optional Retcon MCP Cloud Run service (null when disabled)."
  value       = var.enable_mcp ? google_cloud_run_v2_service.mcp[0].uri : null
}

output "mcp_service_name" {
  description = "Cloud Run service name of the optional Retcon MCP server (null when disabled)."
  value       = var.enable_mcp ? google_cloud_run_v2_service.mcp[0].name : null
}

output "detector_worker_pool_names" {
  description = "Map of logical database ID to Cloud Run detector worker pool name."
  value       = { for k, v in google_cloud_run_v2_worker_pool.detector : k => v.name }
}

output "dispatcher_worker_pool_names" {
  description = "Map of logical database ID to Cloud Run dispatcher worker pool name."
  value       = { for k, v in google_cloud_run_v2_worker_pool.dispatcher : k => v.name }
}

output "guard_job_names" {
  description = "Map of logical database ID to Cloud Run guard job name."
  value       = { for k, v in google_cloud_run_v2_job.guard : k => v.name }
}

output "resume_scheduler_job_name" {
  description = "Cloud Scheduler job name for /v1/resume."
  value       = google_cloud_scheduler_job.resume.name
}

output "guard_scheduler_job_names" {
  description = "Map of logical database ID to Cloud Scheduler job name for guard runs."
  value       = { for k, v in google_cloud_scheduler_job.guard : k => v.name }
}

output "coordinator_service_account_email" {
  description = "Service account email used by retcon-coordinator."
  value       = google_service_account.coordinator.email
}

output "dashboard_service_account_email" {
  description = "Service account email used by retcon-dashboard."
  value       = google_service_account.dashboard.email
}

output "scheduler_service_account_email" {
  description = "Service account email used by Cloud Scheduler."
  value       = google_service_account.scheduler.email
}

output "guard_service_account_email" {
  description = "Service account email used by Retcon guard jobs (null when guard is disabled on all databases)."
  value       = length(local.guard_databases) > 0 ? google_service_account.guard[0].email : null
}

output "mcp_service_account_email" {
  description = "Service account email used by retcon-mcp (null when disabled)."
  value       = var.enable_mcp ? google_service_account.mcp[0].email : null
}

output "database_service_account_emails" {
  description = "Map of logical database ID to per-database runtime service account email."
  value       = { for k, v in google_service_account.db_runtime : k => v.email }
}

output "registry_json" {
  description = "Resolved RETCON_REGISTRY JSON array injected into retcon-coordinator."
  value       = jsonencode(local.registry_entries)
}

output "pubsub_topics" {
  description = "Map of logical Pub/Sub topic key (actions, compensations, quarantine_events) to topic name."
  value       = { for k, v in google_pubsub_topic.retcon : k => v.name }
}

output "psc_endpoint_ip" {
  description = "Internal IP address of the optional Private Service Connect endpoint for Google APIs (null when disabled)."
  value       = var.psc_google_apis.enabled ? google_compute_global_address.psc_google_apis[0].address : null
}
