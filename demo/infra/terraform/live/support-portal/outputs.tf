output "portal_web_url" {
  description = "HTTPS URL of the IAP-protected Support Portal web service."
  value       = google_cloud_run_v2_service.web.uri
}

output "dashboard_url" {
  description = "HTTPS URL of the companion Retcon operator dashboard Cloud Run service."
  value       = module.retcon.dashboard_url
}

output "coordinator_url" {
  description = "HTTPS URL of the portal's isolated Retcon recovery coordinator Cloud Run service."
  value       = module.retcon.coordinator_url
}

output "controller_url" {
  description = "HTTPS URL of the Support Portal controller Cloud Run service."
  value       = google_cloud_run_v2_service.controller.uri
}

output "worker_url" {
  description = "HTTPS URL of the Support Portal AI agent worker Cloud Run service."
  value       = google_cloud_run_v2_service.worker.uri
}

output "mcp_url" {
  description = "HTTPS URL of the portal's isolated Retcon Spanner MCP Cloud Run service."
  value       = module.retcon.mcp_url
}

output "queue_name" {
  description = "Short name of the Cloud Tasks queue dispatching portal work items."
  value       = google_cloud_tasks_queue.work.name
}

output "worker_service_account_email" {
  description = "Service account email for the Spanner-less portal worker service."
  value       = google_service_account.portal_worker.email
}

output "controller_service_account_email" {
  description = "Service account email for the portal controller service."
  value       = google_service_account.portal_controller.email
}

output "database_service_account_email" {
  description = "Per-database Retcon runtime service account email for the isolated portal database."
  value       = module.retcon.database_service_account_emails[var.spanner_database]
}

output "tasks_service_account_email" {
  description = "Service account email used by Cloud Tasks OIDC tokens to invoke the portal worker."
  value       = google_service_account.portal_tasks.email
}

output "scheduler_service_account_email" {
  description = "Service account email used by Cloud Scheduler to invoke controller /internal/reconcile."
  value       = google_service_account.portal_scheduler.email
}

output "web_service_account_email" {
  description = "Service account email for the IAP-protected portal web proxy."
  value       = google_service_account.portal_web.email
}

output "controlplane_image" {
  description = "Deployed controlplane image reference."
  value       = var.controlplane_image
}

output "dashboard_image" {
  description = "Deployed dashboard image reference."
  value       = var.dashboard_image
}

output "mcp_image" {
  description = "Deployed MCP image reference."
  value       = var.mcp_image
}

output "portal_backend_image" {
  description = "Deployed portal backend image reference."
  value       = var.portal_backend_image
}

output "portal_web_image" {
  description = "Deployed portal web image reference."
  value       = var.portal_web_image
}

output "spanner_instance" {
  description = "Configured Cloud Spanner instance ID."
  value       = var.spanner_instance
}

output "spanner_database" {
  description = "Configured isolated Cloud Spanner database ID."
  value       = var.spanner_database
}

output "mcp_catalog_revision" {
  description = "Configured Terraform-managed MCP catalog revision token (empty when unset)."
  value       = var.mcp_catalog_revision
  depends_on  = [module.retcon]
}

output "intake_enabled" {
  description = "Whether the portal controller is configured to accept new cases and runs."
  value       = var.intake_enabled
  depends_on  = [google_cloud_run_v2_service.controller]
}

output "schedules_paused" {
  description = "Whether Retcon resume/guard schedules and the portal reconciler schedule are paused."
  value       = var.schedules_paused
  depends_on  = [module.retcon, google_cloud_scheduler_job.reconcile]
}
