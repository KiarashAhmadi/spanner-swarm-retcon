module "retcon_build" {
  source = "../../modules/retcon-build"

  project_id         = var.project_id
  region             = var.region
  repository_id      = var.repository_id
  source_bucket_name = var.source_bucket_name
}
