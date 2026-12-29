# Optional smoke-test fixtures (gated by var.smoke_fixtures = true):
# - Pull subscription on retcon-quarantine-events (when create_pubsub_topics is true)
# - Spanner-less service account retcon-smoke-agent (bound to mcp-smoke-*)

locals {
  smoke_subscriptions = var.smoke_fixtures && var.create_pubsub_topics ? {
    quarantine_events = "retcon-quarantine-events-smoke"
  } : {}

  smoke_subscription_subscriber_pairs = merge([
    for sub_key, _ in local.smoke_subscriptions : {
      for member in var.coordinator_invokers : "${sub_key}:${member}" => {
        sub_key = sub_key
        member  = member
      }
    }
  ]...)

  # Deterministic plan-time email so module.retcon's for_each on mcp_invokers is known during plan.
  smoke_agent_email = "${var.name_prefix}-smoke-agent@${var.project_id}.iam.gserviceaccount.com"
}

# Pull subscription for deployed smoke tests.
resource "google_pubsub_subscription" "smoke" {
  for_each = local.smoke_subscriptions

  project                    = var.project_id
  name                       = each.value
  topic                      = "projects/${var.project_id}/topics/${module.retcon.pubsub_topics[each.key]}"
  ack_deadline_seconds       = 20
  message_retention_duration = "3600s"

  expiration_policy {
    ttl = ""
  }
}

resource "google_pubsub_subscription_iam_member" "smoke_subscribers" {
  for_each = local.smoke_subscription_subscriber_pairs

  project      = var.project_id
  subscription = google_pubsub_subscription.smoke[each.value.sub_key].name
  role         = "roles/pubsub.subscriber"
  member       = each.value.member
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
