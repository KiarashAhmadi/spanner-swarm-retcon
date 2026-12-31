# Retcon Guardrails & Anomaly Triggers

Retcon separates **detection** (finding a suspicious agent turn or data anomaly) from **recovery** (containing the causal cone and surgically undoing writes). The `POST /v1/triggers` coordinator endpoint and the `guard` rule evaluator let external guardrails—such as Google Cloud Model Armor, fraud detectors, or scheduled Cloud Spanner SQL invariant rules—invoke Retcon preview or live containment idempotently without embedding recovery logic in the detector.

## 1. Coordinator Trigger API (`POST /v1/triggers`)

Call the **coordinator directly** from a trusted detector. On Cloud Run, use an identity with `roles/run.invoker` on the coordinator and an OIDC ID token for its service URL. The [dashboard proxy](../dashboard/README.md) refuses trigger requests with HTTP `403`. Do not grant coordinator access to agent identities: their tracked turns go through [retcon-mcp](../mcp/README.md).

Send `source`, `mode`, and one locator to `POST /v1/triggers` (first registry entry) or `POST /v1/db/<database_id>/triggers` (explicit logical ID). The example below starts **live containment**; omit `alert_channels` if no destinations are configured.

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

Use the [canonical row key](contracts.md#row-key-encoding) as a JSON **string**, not a nested array. A row locator selects the latest **tracked** write at lookup time, not necessarily the write that prompted the verdict. Direct Spanner edits have no Retcon lineage, so a row locator cannot find them. Prefer a committed `step_id` when known. Invalid requests return `400`; a missing step returns `404`.

### Modes and Idempotency

| Mode | Behavior |
| :--- | :--- |
| `"contain"` | Runs the coordinator's synchronous `FlagAndContain` path (`FlaggedBy = "guard:<source>"`), which quarantines each affected step atomically with cancellation of its pending handoffs and sweeps until no new dependents appear (I4, I5). It does not resolve or replay the incident. Records one `retcon.GuardTriggers` row keyed by `(source, dedupe_key)` and one `retcon.Alerts` row (`Kind = "GUARD_BREACH"`, `Severity = "HIGH"`). |
| `"preview"` | Runs a read-only dry-run blast-radius preview (`resolve.Preview`, I12—zero mutations to business tables, `AgentSteps`, `Incidents`, `QuarantinedRows`, or `Handoffs`). Records one `retcon.GuardTriggers` row keyed by `(source, dedupe_key)` and one `retcon.Alerts` row (`Kind = "GUARD_BREACH"`, `Severity = "MEDIUM"`) with the preview payload. |

- For a **zero-write preview**, use `POST /v1/preview` with `{"step_id":"<uuid>"}` instead. A preview **trigger** persists the trigger and alert and can send notifications. Inspect `GET /v1/alerts?kind=GUARD_BREACH` or **Policies & alerts** in the dashboard.
- `dedupe_key` defaults to the resolved `step_id`. The key is scoped to the database and `source`, **not** to `mode`. Use a new key to escalate a preview to containment; otherwise the coordinator returns the preview again.
- Repeating a trigger with the same `(source, dedupe_key)` returns HTTP `200` with `"deduplicated": true` and the original incident (in `contain` mode) or original preview (in `preview` mode) without creating duplicate alerts or incidents.

## 2. Wiring Model Armor Verdicts

When an LLM gateway or agent wrapper evaluates prompts and responses through **Google Cloud Model Armor**, forward non-compliant verdicts (such as `PROMPT_INJECTION`, `JAILBREAK`, or `SENSITIVE_DATA_EXFILTRATION`) to `POST /v1/triggers`.

Have the detector correlate a verdict with a committed `step_id` or `(agent_id, run_id, turn_seq)`. A blocked prompt that never produced a committed step has no causal cone to recover. For example, from a trusted gateway:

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
    mode: str = "preview",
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
            "dedupe_key": f"model-armor:{verdict_id}:{mode}",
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
# Supply the detector's coordinator-audience OIDC token as ID_TOKEN.
curl --fail-with-body -sS -X POST "${RETCON_COORDINATOR_URL}/v1/triggers" \
  -H "Authorization: Bearer ${ID_TOKEN}" \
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

The fraud case ID (`fraud-case-88412`) keeps retries tied to the original incident even if the latest tracked writer changes. A retry can resume incomplete containment.

## 4. Scheduled SQL Invariant Rules (`retcon.GuardRules` & `guard`)

Declare checks under `databases[].guards` in `retcon.yaml` (commented example in [retcon.example.yaml](../infra/retcon.example.yaml); active rule in [support-swarm.example.yaml](../demo/infra/support-swarm.example.yaml)) and reconcile them with `retcon apply -f retcon.yaml --apply` after reviewing the dry run. Alternatively, insert rules directly as shown below. Each rule's `Query` runs in a single-use read-only Spanner transaction and **must return a `StepId` column**. Optional `Reason` and `DedupeKey` string columns customize each match. The rule name becomes `source`; changing only `Mode` does not reset deduplication.

### Example Rule 1: Refund Velocity Check

This variant of the [support-swarm.example.yaml](../demo/infra/support-swarm.example.yaml) rule contains a clean agent turn that inserted more than three `Refunds` rows in the last ten minutes. It targets the actual writer, not the first turn of a run. Test in `PREVIEW` mode before enabling automatic containment.

```sql
INSERT INTO retcon.GuardRules (RuleName, Query, IntervalSeconds, Mode, AlertChannels, Enabled)
VALUES (
  'refund-inserts-per-turn',
  '''
  SELECT rw.StepId, 'More than three refund inserts in one turn' AS Reason
  FROM retcon.RowWrites AS rw
  JOIN retcon.AgentSteps AS s ON s.StepId = rw.StepId
  WHERE rw.TableName = 'Refunds' AND rw.Op = 'INSERT'
    AND s.Kind = 'AGENT' AND s.Status = 'CLEAN'
    AND rw.CommitTs >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
  GROUP BY rw.StepId
  HAVING COUNT(*) > 3
  ''',
  60,
  'CONTAIN',
  ['slack-ops', 'pagerduty-oncall'],
  TRUE
);
```

### Example Rule 2: Ledger Balance / Overdraft Invariant

For an `INLINE` table with a string `AccountId`, preview the tracked writer of a negative balance if that step is still clean. `SIDECAR` tables store the writer in `retcon.RowHeads.LastStepId` instead of an inline `RetconStepId`.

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

- **Scheduled Cloud Run Job:** the [Terraform module](../infra/terraform/modules/retcon/services.tf) runs `/usr/local/bin/guard -once` per enabled database (`enable_guard`, `guard_schedule`, default every minute). Due rules (`LastRunAt IS NULL` or `NOW - LastRunAt >= IntervalSeconds`) are evaluated once and the job exits.
- **Continuous loop (local dev / worker):** omit `-once` and tune `-poll-interval` (default `15s`).

### Environment Variables

| Variable | Required | Description |
| :--- | :--- | :--- |
| `RETCON_SPANNER_PROJECT` | Yes | Google Cloud project hosting the Spanner instance. |
| `RETCON_SPANNER_INSTANCE` | Yes | Spanner instance ID. |
| `RETCON_DATABASE` | Yes | Spanner database ID containing `retcon.GuardRules`. |
| `RETCON_COORDINATOR_URL` | Yes | Base URL of the Retcon coordinator service. |
| `RETCON_DATABASE_ID` | No | Logical registry ID for `/v1/db/<id>/triggers`. Match it to the physical database being queried; omitting it targets the first entry. |
| `RETCON_GUARD_POLL_INTERVAL` | No | Default for `-poll-interval` in continuous mode (`15s`). |
| `RETCON_COORDINATOR_AUTH` | No | `auto` (default: Google OIDC ID token on `https://` or Cloud Run), `oidc`, or `none`. |
| `RETCON_COORDINATOR_AUDIENCE` | No | Optional OIDC audience override (defaults to `RETCON_COORDINATOR_URL` origin). |

### Alert Channels (No Secrets in Spanner)

`retcon.GuardRules.AlertChannels` stores only symbolic channel names (such as `"slack-ops"` or `"pagerduty-oncall"`). No webhook URL or routing key is stored in Spanner. Configure the **guard job** (`guard_env` in the Terraform module) for scheduled SQL rules, or the **coordinator** for `alert_channels` on direct triggers. Use Secret Manager references rather than putting credentials in configuration or Terraform state. The JSON map takes precedence over individual environment variables:

1. **Per-channel env var** (`RETCON_ALERT_CHANNEL_<UPPER_SNAKE_NAME>`):
   - Slack webhook: `RETCON_ALERT_CHANNEL_SLACK_OPS="slack:https://hooks.slack.com/services/..."` or `slack:projects/<project>/secrets/<secret>/versions/latest`
   - PagerDuty Events v2: `RETCON_ALERT_CHANNEL_PAGERDUTY_ONCALL="pagerduty:projects/<project>/secrets/<secret>/versions/latest"` (secret holds the Events v2 `routing_key`)
   - Generic JSON webhook: `RETCON_ALERT_CHANNEL_SIEM="webhook:https://siem.example.com/retcon-alerts"` or `webhook:projects/<project>/secrets/<secret>/versions/latest`
2. **JSON map env var** (`RETCON_ALERT_CHANNELS_JSON`):
   ```json
   {
     "slack-ops": {"type": "slack", "secret": "projects/my-project/secrets/slack-webhook/versions/latest"},
     "pagerduty-oncall": {"type": "pagerduty", "secret": "projects/my-project/secrets/pd-routing-key/versions/latest"},
     "siem": {"type": "webhook", "url": "https://siem.example.com/alerts"}
   }
   ```

The notifier retries transport errors, HTTP `429`, and `5xx` responses up to three attempts by default. Deduplicate deliveries with the deterministic `AlertId` (PagerDuty `dedup_key`, Slack `retcon_dedupe_key`, and HTTP `Idempotency-Key` / `X-Retcon-Dedupe-Key`). `retcon.Alerts.NotifiedAt` is stamped only after all requested channels succeed, so partial failures can produce duplicates.

- **Scheduled rules:** a later due pass can retry an unnotified alert if the query still returns the match. A query or trigger failure leaves `LastRunAt` unchanged; notification failure alone does not.
- **Direct triggers:** HTTP `200` confirms the trigger, not webhook delivery. Check `notified` when channels were requested. Reposting a deduplicated trigger does not retry delivery.
