# Checks

This directory holds the offline checks for the deployment wrappers. The table below lists those and the other checks in the repository that run without cloud credentials.

Together they cover row-key encoding, the two web proxies, the portal agents and the deployment safeguards. They do not exercise recovery against Spanner; [docs/invariants.md](../docs/invariants.md) says which guarantees have an automated check. To see recovery work end to end, [deploy the demo](../demo/README.md) and [walk through a recovery](../docs/demo-details.md#try-a-recovery).

## Running

Run from the repository root. You need Go and [uv](https://docs.astral.sh/uv/). The deployment checks use simulated tools, not live services, so a passing run says nothing about a real deployment.

| What it checks | Command | Expected result |
| :--- | :--- | :--- |
| CLI manifest rendering | `(cd controlplane && RETCON_SPANNER_PROJECT=example-proj RETCON_SPANNER_INSTANCE=example-inst RETCON_DATABASE=example-db go run ./cmd/retcon registry -f ../infra/retcon.example.yaml)` | One JSON entry with ID and database `example-db` and the supplied project and instance; no apply. |
| Runtime ownership and teardown | `(cd e2e && uv run pytest -q tests/test_deploy.py::test_i12_runtime_ownership_and_saved_plan_teardown)` | Missing ownership, foreign targets and unsafe plans fail before mutation; owned teardown uses a saved plan. |
| Portal targeting | `(cd demo && uv run pytest -q tests/test_deploy.py::test_workflow_portal_ownership_and_protected_names)` | Conflicting queue or database and an out-of-scope pause plan are rejected. |
| Standalone deployment | `(cd e2e && uv run pytest -q tests/test_deploy.py::test_i12_standalone_runtime_without_demo_tree)` | Without the demo, preview makes no changes, full deployment builds just three images, unchanged incremental builds none and an MCP edit builds one. |
| Proxy security | `(cd dashboard && go test .)` and separately `(cd demo/portal && go test .)` | Both reject invalid IAP assertions and strip untrusted headers. The dashboard stamps actors and refuses triggers; the portal enforces desk routes and supervisor access. |
| Row-key encoding | `(cd controlplane && go test ./internal/store -run '^TestRowKeyGoldenVectors$')` and `(cd mcp && uv run pytest -q tests/test_rowkey.py::test_rowkey_golden_vectors)` | Both codecs agree with the [shared vectors](../schema/rowkey_vectors.json). |
| Portal agents and rush scenarios | `(cd demo && uv run pytest -q tests/test_portal_agents.py)` | Base fixtures and every rush scenario generate consistent records; specialist action checks accept in-policy cases and escalate out-of-policy ones without writing action rows. |

Maintainers also verify changes on a live stack. That procedure is in [docs/maintaining.md](../docs/maintaining.md#verifying-a-change).
