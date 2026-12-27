# Retcon Guardrails & Anomaly Triggers

Retcon separates **detection** (finding a suspicious agent turn or data anomaly) from **recovery** (containing the causal cone and surgically undoing writes). The `POST /v1/triggers` coordinator endpoint and the `guard` rule evaluator let external guardrails—such as Google Cloud Model Armor, fraud detectors, or scheduled Cloud Spanner SQL invariant rules—invoke Retcon preview or live containment idempotently without embedding recovery logic in the detector.

## 1. Coordinator Trigger API (`POST /v1/triggers`)

Send a JSON payload to `POST /v1/triggers` (or `POST /v1/db/<database_id>/triggers` in multi-database deployments):

```json
{
  "source": "model-armor",
  "mode": "contain",
  "step_id": "2c8d04d6-1a45-4c8d-b532-23b1653c485f",
  "reason": "Prompt injection detected in Model Armor verdict",
  "dedupe_key": "ma-verdict-98123",
  "alert_channels": ["slack-ops", "pagerduty-oncall"]
}
```

### Step Locators

Specify **exactly one** of the following step locators:

1. **Direct step ID:** `{"step_id": "<uuid>"}`
2. **Agent conversation turn:** `{"agent_id": "refund-agent", "run_id": "run-42", "turn_seq": 3}` (resolved via `retcon.AgentStepsByConversation`)
3. **Affected business row:** `{"table": "Orders", "row_key": "[\"ord-99\"]"}` (resolved to the latest writer in `retcon.RowWritesByRow`; works for both `INLINE` and `SIDECAR` tables)

### Modes and Idempotency

| Mode | Behavior |
| :--- | :--- |
| `"contain"` | Runs the coordinator's synchronous `FlagAndContain` path (`FlaggedBy = "guard:<source>"`), which quarantines the causal cone and cancels pending escrowed actions/handoffs atomically (I4, I5). Records one `retcon.GuardTriggers` row keyed by `(source, dedupe_key)` and one `retcon.Alerts` row (`Kind = "GUARD_BREACH"`, `Severity = "HIGH"`). |
| `"preview"` | Runs a read-only dry-run blast-radius preview (`resolve.Preview`, I12—zero mutations to business tables, `AgentSteps`, `Incidents`, `QuarantinedRows`, `Actions`, or `Handoffs`). Records one `retcon.GuardTriggers` row keyed by `(source, dedupe_key)` and one `retcon.Alerts` row (`Kind = "GUARD_BREACH"`, `Severity = "MEDIUM"`) with the preview payload. |

- `dedupe_key` is optional and defaults to the resolved `step_id`.
- Repeating a trigger with the same `(source, dedupe_key)` returns HTTP `200` with `"deduplicated": true` and the original incident (in `contain` mode) or original preview (in `preview` mode) without creating duplicate alerts or incidents.

## 2. Wiring Model Armor Verdicts

When an LLM gateway or agent wrapper evaluates prompts and responses through **Google Cloud Model Armor**, forward non-compliant verdicts (such as `PROMPT_INJECTION`, `JAILBREAK`, or `SENSITIVE_DATA_EXFILTRATION`) to `POST /v1/triggers`.

If your agent records its `step_id` (or `(agent_id, run_id, turn_seq)`) alongside the Model Armor inspection call:

```python
import httpx

def forward_model_armor_verdict(
    coordinator_url: str,
    id_token: str,
    *,
    agent_id: str,
    run_id: str,
    turn_seq: int,
    verdict_id: str,
    filter_match: str,
    mode: str = "contain",
) -> dict:
    resp = httpx.post(
        f"{coordinator_url.rstrip('/')}/v1/triggers",
        headers={"Authorization": f"Bearer {id_token}"},
        json={
            "source": "model-armor",
            "mode": mode,
            "agent_id": agent_id,
            "run_id": run_id,
            "turn_seq": turn_seq,
            "reason": f"Model Armor match: {filter_match}",
            "dedupe_key": f"model-armor:{verdict_id}",
            "alert_channels": ["slack-ops"],
        },
        timeout=30.0,
    )
    resp.raise_for_status()
    return resp.json()
```

Use `"mode": "preview"` during initial shadow rollout to inspect blast radius in `retcon.Alerts` without quarantining traffic, then switch to `"mode": "contain"` for automatic containment.

## 3. Wiring Fraud & Anomaly Detectors

Downstream fraud engines or ledger reconciliation jobs often detect an anomalous **row** (for example, a flagged payout or suspicious account mutation) without knowing which agent turn wrote it. Use the `{table, row_key}` locator so Retcon resolves the last writer automatically:

```bash
curl -sS -X POST "${RETCON_COORDINATOR_URL}/v1/triggers" \
  -H "Authorization: Bearer $(gcloud auth print-identity-token --audiences="${RETCON_COORDINATOR_URL}")" \
  -H "Content-Type: application/json" \
  -d '{
    "source": "fraud-detector",
    "mode": "contain",
    "table": "Refunds",
    "row_key": "[\"ref-2026-0042\"]",
    "reason": "Fraud score 0.98 on refund payout",
    "dedupe_key": "fraud-case-88412"
  }'
```

Because `dedupe_key` is keyed to the fraud case ID (`fraud-case-88412`), webhook retries or duplicate Pub/Sub deliveries return the original incident without side effects.

## 4. Scheduled SQL Invariant Rules (`retcon.GuardRules` & `guard`)

Store domain-specific SQL checks in `retcon.GuardRules` (or declare them under `guards:` in `retcon.yaml` and apply with `retcon apply`). Each rule's `Query` runs inside a single-use read-only Cloud Spanner transaction and **must return a `StepId` column** (optional `Reason` and `DedupeKey` string columns are also picked up when present).

### Example Rule 1: Refund Velocity Check

Flags any clean agent step whose conversation run queued more than 3 refund actions within the last 10 minutes:

```sql
INSERT INTO retcon.GuardRules (RuleName, Query, IntervalSeconds, Mode, AlertChannels, Enabled)
VALUES (
  'refund-velocity',
  '''
  SELECT DISTINCT s.StepId,
         CONCAT('Refund velocity breach: ', CAST(cnt.ActionCount AS STRING), ' refunds in 10m') AS Reason
  FROM retcon.AgentSteps s
  JOIN (
    SELECT a_step.RunId, COUNT(*) AS ActionCount
    FROM retcon.Actions a
    JOIN retcon.AgentSteps a_step ON a_step.StepId = a.StepId
    WHERE a.ActionType = 'refund.issue'
      AND a.CreatedAt >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
      AND a_step.Status = 'CLEAN'
    GROUP BY a_step.RunId
    HAVING COUNT(*) > 3
  ) cnt ON cnt.RunId = s.RunId
  WHERE s.Status = 'CLEAN'
    AND s.TurnSeq = (
      SELECT MIN(s2.TurnSeq)
      FROM retcon.AgentSteps s2
      WHERE s2.RunId = s.RunId AND s2.Status = 'CLEAN'
    )
  ''',
  60,
  'CONTAIN',
  ['slack-ops', 'pagerduty-oncall'],
  TRUE
);
```

### Example Rule 2: Ledger Balance / Overdraft Invariant

Flags the last clean writer step for any account whose balance drops below zero (preview mode for operator triage):

```sql
INSERT INTO retcon.GuardRules (RuleName, Query, IntervalSeconds, Mode, AlertChannels, Enabled)
VALUES (
  'negative-account-balance',
  '''
  SELECT b.RetconStepId AS StepId,
         CONCAT('Negative balance on account ', b.AccountId, ': ', CAST(b.Balance AS STRING)) AS Reason
  FROM AccountBalances b
  JOIN retcon.AgentSteps s ON s.StepId = b.RetconStepId
  WHERE b.Balance < 0
    AND s.Status = 'CLEAN'
  ''',
  60,
  'PREVIEW',
  ['slack-ops'],
  TRUE
);
```

## 5. Running `guard` & Alert Channel Configuration

The `guard` binary is packaged in the `controlplane` container at `/usr/local/bin/guard`.

- **Scheduled Cloud Run Job:** run `/usr/local/bin/guard -once` on a per-minute Cloud Scheduler trigger. Due rules (`LastRunAt IS NULL` or `NOW - LastRunAt >= IntervalSeconds`) are evaluated once and the job exits.
- **Continuous loop (local dev / worker):** omit `-once` and tune `-poll-interval` (default `15s`).

### Environment Variables

| Variable | Required | Description |
| :--- | :--- | :--- |
| `RETCON_SPANNER_PROJECT` | Yes | Google Cloud project hosting the Spanner instance. |
| `RETCON_SPANNER_INSTANCE` | Yes | Spanner instance ID. |
| `RETCON_DATABASE` | Yes | Spanner database ID containing `retcon.GuardRules`. |
| `RETCON_COORDINATOR_URL` | Yes | Base URL of the Retcon coordinator service. |
| `RETCON_DATABASE_ID` | No | Optional multi-database registry ID; when set, `guard` posts to `/v1/db/<id>/triggers`. |
| `RETCON_COORDINATOR_AUTH` | No | `auto` (default: Google OIDC ID token on `https://` or Cloud Run), `oidc`, or `none`. |
| `RETCON_COORDINATOR_AUDIENCE` | No | Optional OIDC audience override (defaults to `RETCON_COORDINATOR_URL` origin). |

### Alert Channels (No Secrets in Spanner)

`retcon.GuardRules.AlertChannels` stores only symbolic channel names (such as `"slack-ops"` or `"pagerduty-oncall"`). No webhook URL or routing key is stored in Spanner. Resolve channel names via environment variables or Google Cloud Secret Manager references:

1. **Per-channel env var** (`RETCON_ALERT_CHANNEL_<UPPER_SNAKE_NAME>`):
   - Slack webhook: `RETCON_ALERT_CHANNEL_SLACK_OPS="slack:https://hooks.slack.com/services/..."` or `slack:projects/<project>/secrets/<secret>/versions/latest`
   - PagerDuty Events v2: `RETCON_ALERT_CHANNEL_PAGERDUTY_ONCALL="pagerduty:projects/<project>/secrets/<secret>/versions/latest"` (secret holds the Events v2 `routing_key`)
   - Generic JSON webhook: `RETCON_ALERT_CHANNEL_SIEM="webhook:https://siem.example.com/retcon-alerts"` or a Secret Manager resource name
2. **JSON map env var** (`RETCON_ALERT_CHANNELS_JSON`):
   ```json
   {
     "slack-ops": {"type": "slack", "secret": "projects/my-project/secrets/slack-webhook/versions/latest"},
     "pagerduty-oncall": {"type": "pagerduty", "secret": "projects/my-project/secrets/pd-routing-key/versions/latest"},
     "siem": {"type": "webhook", "url": "https://siem.example.com/alerts"}
   }
   ```

Delivery is **at-least-once** with a stable deduplication key (the deterministic `AlertId` SHA-256 hash sent as PagerDuty `dedup_key`, Slack `retcon_dedupe_key`, and HTTP `Idempotency-Key` / `X-Retcon-Dedupe-Key` headers). Once delivery succeeds, `retcon.Alerts.NotifiedAt` is stamped so subsequent guard passes skip re-delivery.
