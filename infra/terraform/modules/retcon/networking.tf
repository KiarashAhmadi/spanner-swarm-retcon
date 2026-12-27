# Optional private networking: Private Service Connect endpoint for Google APIs + DNS zone,
# and optional attachment of this project to an existing VPC Service Controls perimeter.

resource "google_compute_global_address" "psc_google_apis" {
  count = var.psc_google_apis.enabled ? 1 : 0

  project      = var.project_id
  name         = "${var.psc_google_apis.endpoint_name}-addr"
  purpose      = "PRIVATE_SERVICE_CONNECT"
  address_type = "INTERNAL"
  network      = var.psc_google_apis.network
  address      = var.psc_google_apis.ip_address

  depends_on = [google_project_service.runtime_apis]
}

resource "google_compute_global_forwarding_rule" "psc_google_apis" {
  count = var.psc_google_apis.enabled ? 1 : 0

  project               = var.project_id
  name                  = var.psc_google_apis.endpoint_name
  target                = var.psc_google_apis.bundle
  network               = var.psc_google_apis.network
  ip_address            = google_compute_global_address.psc_google_apis[0].id
  load_balancing_scheme = ""
  no_automate_dns_zone  = true

  depends_on = [google_project_service.runtime_apis]
}

resource "google_dns_managed_zone" "psc_google_apis" {
  count = var.psc_google_apis.enabled ? 1 : 0

  project     = var.project_id
  name        = var.psc_google_apis.dns_zone_name
  dns_name    = var.psc_google_apis.dns_domain
  description = "Private DNS zone routing Google APIs to the Retcon PSC endpoint"
  visibility  = "private"

  private_visibility_config {
    networks {
      network_url = var.psc_google_apis.network
    }
  }

  depends_on = [google_project_service.runtime_apis]
}

resource "google_dns_record_set" "psc_google_apis_a" {
  count = var.psc_google_apis.enabled ? 1 : 0

  project      = var.project_id
  managed_zone = google_dns_managed_zone.psc_google_apis[0].name
  name         = var.psc_google_apis.dns_domain
  type         = "A"
  ttl          = 300
  rrdatas      = [google_compute_global_address.psc_google_apis[0].address]
}

resource "google_dns_record_set" "psc_google_apis_wildcard" {
  count = var.psc_google_apis.enabled ? 1 : 0

  project      = var.project_id
  managed_zone = google_dns_managed_zone.psc_google_apis[0].name
  name         = "*.${var.psc_google_apis.dns_domain}"
  type         = "CNAME"
  ttl          = 300
  rrdatas      = [var.psc_google_apis.dns_domain]
}

resource "google_access_context_manager_service_perimeter_resource" "project" {
  count = var.vpc_sc_perimeter_name != "" ? 1 : 0

  perimeter_name = var.vpc_sc_perimeter_name
  resource       = "projects/${data.google_project.current.number}"
}
