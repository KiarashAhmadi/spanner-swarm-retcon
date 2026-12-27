variable "project_id" {
  description = "Google Cloud project ID."
  type        = string
}

variable "region" {
  description = "Google Cloud region."
  type        = string
  default     = "europe-west1"
}

variable "spanner_instance" {
  description = "Existing Cloud Spanner Enterprise instance ID."
  type        = string
}

variable "spanner_database" {
  description = "Existing Cloud Spanner database ID already attached with Retcon."
  type        = string
}

variable "controlplane_image" {
  description = "Digest-pinned controlplane container image."
  type        = string
}

variable "dashboard_image" {
  description = "Digest-pinned dashboard container image."
  type        = string
}

variable "dashboard_iap_members" {
  description = "Principals granted IAP access to the dashboard (e.g. [\"user:operator@example.com\"])."
  type        = list(string)
}

variable "coordinator_invokers" {
  description = "Additional principals allowed to call the coordinator directly."
  type        = list(string)
  default     = []
}
