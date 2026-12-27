output "repository_id" {
  description = "Artifact Registry repository ID."
  value       = google_artifact_registry_repository.retcon.repository_id
}

output "repository_url" {
  description = "Docker image repository base URL."
  value       = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.retcon.repository_id}"
}

output "build_service_account_email" {
  description = "Email of the dedicated Cloud Build service account."
  value       = google_service_account.build.email
}

output "build_service_account_name" {
  description = "Full resource name of the dedicated Cloud Build service account."
  value       = google_service_account.build.name
}

output "source_bucket_name" {
  description = "Cloud Storage bucket name used for Cloud Build source staging."
  value       = google_storage_bucket.build_sources.name
}
