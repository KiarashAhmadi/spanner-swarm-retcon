# Optional smoke-test fixture (gated by var.smoke_fixtures = true):
# - Spanner-less service account retcon-smoke-agent (bound to mcp-smoke-*)

locals {
  # Deterministic plan-time email so module.retcon's for_each on mcp_invokers is known during plan.
  smoke_agent_email = "${var.name_prefix}-smoke-agent@${var.project_id}.iam.gserviceaccount.com"
}

# Spanner-less MCP smoke-test agent service account (bound to mcp-smoke-* in main.tf; zero Spanner IAM).
resource "google_service_account" "smoke_agent" {
  count = var.smoke_fixtures ? 1 : 0

  project      = var.project_id
  account_id   = "${var.name_prefix}-smoke-agent"
  display_name = "Retcon Smoke MCP Agent (No Spanner IAM)"
}

resource "google_service_account_iam_member" "smoke_agent_token_creator" {
  for_each = var.smoke_fixtures ? toset(var.coordinator_invokers) : toset([])

  service_account_id = google_service_account.smoke_agent[0].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = each.value
}
