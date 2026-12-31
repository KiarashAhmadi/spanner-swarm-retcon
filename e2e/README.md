# Verifying a change

Pick the [example](#running) that shows your change. These examples are not a suite to run together. Demonstrate the change once and record what you ran, what you expected, what you saw and which [invariants](../docs/invariants.md) it touches.

- **Deployable changes:** verify on the persistent dev stack and leave it serving pushed `main`.
- **Behavior the dev stack cannot show:** use a focused local check or a disposable fixture.
- **Docs only:** review the text. No cloud calls.

The full policy is in [AGENTS.md](../AGENTS.md).

## Running

### On the persistent dev stack

Follow the [runbook](../demo/infra/README.md#persistent-development-stack) to verify the target and serving revisions. Use the same seeded deployment for core and demo changes. Keep URLs, IDs and credentials private.

**Check seeded lineage and preview from the CLI — read-only, no Gemini.** Use your own authorized Cloud Run invoker, not impersonation. Set `RETCON_SPANNER_PROJECT` and `RETCON_PORTAL_DATABASE` from the verified private configuration. Confirm the database matches `spanner_database` and set `PORTAL_COORDINATOR_URL` to `coordinator_url` from this stack's [verified outputs](../demo/infra/terraform/live/support-portal/outputs.tf). In Bash with tracing off, `gcloud`, `curl` ≥ 7.82 and `jq`:

```bash
(
  set -euo pipefail
  export CLOUDSDK_CORE_PROJECT="${RETCON_SPANNER_PROJECT:?}"
  api="${PORTAL_COORDINATOR_URL:?}/v1/db/${RETCON_PORTAL_DATABASE:?}"
  token=$(gcloud auth print-identity-token --project="$RETCON_SPANNER_PROJECT")
  call() { printf 'Authorization: Bearer %s\n' "$token" | curl -fsS -H @- "$@"; }
  id=$(call -G "$api/tables/Tickets/history" --data-urlencode 'row_key=["tkt-base-01"]' |
    jq -er '[.writes[] | select(.agent_id=="portal-seed" and .kind=="IMPORT" and .op=="INSERT")]
            | select(length==1) | .[0].step_id')
  inspect() { call "$api/steps/$id" | jq -e 'select(.step.status=="CLEAN" and (.step.incident_id|not)) | {step,writes}'; }
  inspect
  call --json "$(jq -nc --arg id "$id" '{step_id:$id}')" "$api/preview" |
    jq -e --arg id "$id" 'select(.steps | index($id)) | {steps,rows:[.rows[] | {table,row_key,action}]}'
  inspect
)
```

Expect the same `CLEAN` import with no incident before and after preview. It inserted the ticket and two `CaseMessages` (`msg-base-01-1`, `msg-base-01-2`); all three rows and the step should appear in the preview. On a fresh seed, expect three proposed deletes. This observes committed writes and lineage (I1) and a read-only preview (I12), not atomicity or UI behavior. **Never contain the seed step.**

**UI changes.** Sign in through IAP at the private portal and dashboard URLs. Exercise the changed interaction in the affected app; for a proxy fix, review [both proxies](../dashboard/README.md#security-fixes-across-both-proxies) and demonstrate it in each affected app.

**Tracked turn, preview or recovery — no Gemini calls.** Use idle cases with no concurrent edits. This changes real dev data.

1. In **Inbox → Resolved**, note the existing messages on the seeded ear-cushion case (`tkt-base-01`) and the invoice case (`tkt-base-02`, the control). On the ear-cushion case choose **Internal note**, enter a unique marker and **Add note**. Refresh: the note should appear once. Use the case-level **Open in Retcon** link. Check the database and the new `CLEAN` / `HUMAN` step: **Row writes** should show a `CaseMessages` insert and a `Tickets` update for this case (I1).
2. For preview, choose **Preview / flag**. Expect just this step and the two rows; the note should still be visible and no incident should have opened (I12). **Stop if the step or scope differs.**
3. For recovery, enter a reason and confirm **Contain incident**. At `CONTAINED`, refresh the portal: the note should be masked, the invoice case unchanged. Choose **Resolve incident** in the dashboard. At `RESOLVED`, verify the note is gone, the previous thread is visible again and the control is unchanged (I6). Only tracked data is repaired; portal activity and `portal.CaseControl` can still reflect the human action.

**Portal intake or worker changes — paid.** Only if needed, with intake enabled, queue running and budget available, choose **New case**, select a sample order and issue, then **Create case** once. Check that work completes without failures and follow **Open in Retcon** on an AI reply to its `AGENT` step. A new ticket alone does not demonstrate worker execution.

### Focused local checks

Run from the repository root. These examples require no cloud credentials. The deployment checks use simulated tools, not live services; a passing simulation is not evidence of a successful deployment.

| Change | Command | Expected result |
| :--- | :--- | :--- |
| CLI manifest rendering | `(cd controlplane && RETCON_SPANNER_PROJECT=example-proj RETCON_SPANNER_INSTANCE=example-inst RETCON_DATABASE=example-db go run ./cmd/retcon registry -f ../infra/retcon.example.yaml)` | One JSON entry with ID and database `example-db` and the supplied project and instance; no apply. |
| Runtime ownership and teardown | `(cd e2e && uv run pytest -q tests/test_deploy.py::test_i12_runtime_ownership_and_saved_plan_teardown)` | Missing ownership, foreign targets and unsafe plans fail before mutation; owned teardown uses a saved plan. |
| Portal targeting | `(cd demo && uv run pytest -q tests/test_deploy.py::test_workflow_portal_ownership_and_protected_names)` | Conflicting queue or database and an out-of-scope pause plan are rejected. |
| Standalone deployment | `(cd e2e && uv run pytest -q tests/test_deploy.py::test_i12_standalone_runtime_without_demo_tree)` | Without the demo, preview makes no changes, full deployment builds just three images, unchanged incremental builds none and an MCP edit builds one. |
| Proxy security | `(cd dashboard && go test .)` and separately `(cd demo/portal && go test .)` | Both reject invalid IAP assertions and strip untrusted headers. The dashboard stamps actors and refuses triggers; the portal enforces desk routes and supervisor access. |
| Row-key encoding | `(cd controlplane && go test ./internal/store -run '^TestRowKeyGoldenVectors$')` and `(cd mcp && uv run pytest -q tests/test_rowkey.py::test_rowkey_golden_vectors)` | Both codecs agree with the [shared vectors](../schema/rowkey_vectors.json). |

If a change needs a different live topology, follow the [isolated ownership and cleanup procedure](../infra/README.md#private-ownership-and-cleanup). Use a disposable fixture, exercise just that behavior and verify cleanup even on failure. Do not provision another persistent stack.
