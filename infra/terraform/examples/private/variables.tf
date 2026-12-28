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

variable "databases" {
  description = "Logical database IDs mapped to Spanner database names on var.spanner_instance."
  type        = map(string)
}

variable "controlplane_image" {
  description = "Digest-pinned controlplane container image."
  type        = string
}

variable "dashboard_image" {
  description = "Digest-pinned dashboard container image."
  type        = string
}

variable "mcp_image" {
  description = "Digest-pinned Retcon MCP container image."
  type        = string
}

variable "vpc_network" {
  description = "Existing VPC network self-link or resource path for Direct VPC egress and PSC."
  type        = string
}

variable "vpc_subnetwork" {
  description = "Existing VPC subnetwork name or resource path for Direct VPC egress."
  type        = string
}

variable "psc_ip_address" {
  description = "Reserved internal IPv4 address for the Private Service Connect Google APIs endpoint (e.g. 10.254.0.10)."
  type        = string
}

variable "vpc_sc_perimeter_name" {
  description = "Existing VPC Service Controls perimeter name (accessPolicies/<id>/servicePerimeters/<name>)."
  type        = string
}

variable "dashboard_iap_members" {
  description = "Principals granted IAP access to the internal dashboard."
  type        = list(string)
}

variable "mcp_invokers" {
  description = "Additional principals granted roles/run.invoker on the internal MCP server."
  type        = list(string)
  default     = []
}

variable "mcp_agent_bindings" {
  description = "IAM member -> agent IDs (and optional step kinds) it may act as through retcon-mcp. Each key is also granted roles/run.invoker. Keys must be serviceAccount:<email> or user:<email>."
  type = map(object({
    agents = list(string)
    kinds  = optional(list(string), ["AGENT"])
  }))
  default = {}
}
