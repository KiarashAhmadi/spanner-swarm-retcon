# Optional smoke-test fixtures (gated by var.smoke_fixtures = true):
# - Spanner-less service account <prefix>-smoke-agent (bound to mcp-smoke-*)
# - Spanner-less service account <prefix>-smoke-demo (bound to M5 demo smoke agents)

locals {
  # Deterministic plan-time emails so module.retcon's for_each on mcp_invokers is known during plan.
  smoke_agent_email = "${var.name_prefix}-smoke-agent@${var.project_id}.iam.gserviceaccount.com"
  smoke_demo_email  = "${var.name_prefix}-smoke-demo@${var.project_id}.iam.gserviceaccount.com"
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

# Spanner-less demo smoke-test service account (bound to M5 demo agents in main.tf; zero Spanner IAM).
resource "google_service_account" "smoke_demo" {
  count = var.smoke_fixtures ? 1 : 0

  project      = var.project_id
  account_id   = "${var.name_prefix}-smoke-demo"
  display_name = "Retcon Smoke Demo Agent (No Spanner IAM)"
}

resource "google_service_account_iam_member" "smoke_demo_token_creator" {
  for_each = var.smoke_fixtures ? toset(var.coordinator_invokers) : toset([])

  service_account_id = google_service_account.smoke_demo[0].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = each.value
}
