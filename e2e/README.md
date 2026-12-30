# End-to-End Tests (`retcon-e2e`)

The integration and deployed suites exercise `retcon-mcp`, the support swarm and the Go control plane against real Cloud Spanner. All tracked turns, including `HUMAN` and `IMPORT`, go through MCP. Direct Spanner access is limited to inspection, fixture/control setup and deliberately untracked edits. Offline tests require no cloud credentials.

## Test Suites

`retcon-e2e` installs and collects tests without the demo package. Its [test-only HTTP client](src/retcon_e2e/mcp_client.py) uses public MCP tools on loopback and Cloud Run. Demo tests use [their own client](../demo/src/retcon_demo/portal/mcp_client.py) and may reuse the generic test harness. Runtime deployment tests run without the demo tree. Full repository checks also require the separate portal suite.

### Offline checks (`make check`)

- [Client tests](tests/test_mcp_client_offline.py) cover wire encoding, structured errors, retries, concurrent calls, token audiences, session handling and shutdown (**I1, I2, I11, I13**).
- [Platform import checks](tests/test_import_boundary.py) enforce the private MCP engine boundary and check package exports (**I1**, D38). [Repository checks](../repo_checks/test_import_boundary.py) extend import coverage to the entire checkout and reject reverse imports of the demo.
- [Platform manifest checks](tests/test_manifests.py) verify registry JSON and placeholders for `infra/retcon.example.yaml`. [M8.1](tests/test_m8_1_mcp_e2e.py) checks query selection, seeding and tool parity using the [neutral manifest](schemas/named_queries_fixture.yaml). Supply the manifest path, database ID and expected queries explicitly.
- [Demo manifest checks](../demo/tests/test_manifests.py) verify both workload registries and their named queries, including swarm seeding parity (**I1, I11**). [Metrics tests](../demo/tests/test_metrics_offline.py) cover M5.2 reporting.
- [Markdown checks](../repo_checks/test_docs.py) validate relative links and heading anchors across the working tree (ignored files excluded). Backticked repository paths must exist except in historical records under `tasks/` and `docs/decisions.md`.
- [Runtime inputs](tests/test_deploy_inputs.py) and [wrapper tests](tests/test_deploy.py) cover three-image staging, immutable digests, baseline verification, caller bindings, preview and incremental deployment without demo files (**I12**, **I13**).
- [Portal inputs](../demo/tests/test_deploy_inputs.py) and [wrapper tests](../demo/tests/test_deploy.py) cover five-image staging, invalidation across stacks, controller and worker updates, seed and catalog refresh, queue preservation and read-only preview (**I12**). Both suites use recorded commands, not live cloud resources.

### Platform scenarios

- `tests/test_m2_2_commit_gate_race.py` (`@pytest.mark.integration`) — **M2.2** mid-thought commit-gate race tests covering **I2** (Ordering A: agent paused between read and commit gets `MCPQuarantinedError` (`QUARANTINED`) when quarantine lands first) and **I5** (Ordering B: staggered mid-thought agents committing just before quarantine reaches their source row are caught by containment's strong-read sweep before `CONTAINED`). Runs in `make check-integration`.
- `tests/test_m6_6_brownfield_attach_e2e.py` (`@pytest.mark.integration`) — **M6.6** multi-domain brownfield proof against `schemas/brownfield_fixture.sql` (zero `retcon_demo` imports). Creates and drops its own throwaway Spanner database (`rt_brownfield_*`), runs `retcon inspect` / `retcon attach` (inline `HIDDEN` + additive `SIDECAR` on `ledger.ComplianceTags`), exercises all 7 PK types, colliding default-schema `Actions`, 3-way merge, `OVERLAP` review, `ON DELETE CASCADE` `REFERENTIAL_CONFLICT` protection, handoff cancellation, mid-thought commit gate, and the read-only dashboard API (**I1–I7, I10, I12**). Runs in `make check-integration`.
- `tests/test_m8_1_mcp_e2e.py` (`@pytest.mark.integration`) — **M8.1** end-to-end proof spawning a live `retcon-mcp --transport http` server and local Go `coordinator` against real Cloud Spanner: verifies multi-turn MCP reads/writes, I11 aggregate enforcement, mid-turn containment rejecting `commit_turn` with a structured `QUARANTINED` tool error (`stop: true`, zero leaked rows), dry-run preview, and surgical undo leaving unrelated MCP traffic untouched (**I1, I2, I3, I6, I10, I11, I12**). Runs in `make check-integration`.
- `tests/test_m11_6_recovery_without_actions.py` (`@pytest.mark.integration`) — **M11.6** end-to-end recovery lifecycle in an isolated temporary Spanner database (`rt_m11_6_*`) running the `coordinator` and a loopback `retcon-mcp` server against tracked Spanner tables and internal handoffs. Confirms retired external-action storage is absent while `retcon.Handoffs` and `retcon_HandoffQueue` remain, verifies removed `/v1/actions` routes return `404`, and exercises atomic commits, mid-thought commit-gate rejection, read-only preview, containment with atomic handoff cancellation, disjoint merge and deletion of tracked `Records` rows, `OVERLAP` review, and idempotent healing replay of only eligible outside incoming handoffs (**I1, I2, I4, I5, I6, I7, I12**). Runs in `make check-integration`.
- `tests/test_m12_5_recovery_without_detector.py` (`@pytest.mark.integration`) — **M12.5** end-to-end recovery proof without the drift detector or a Change Stream in an isolated temporary Spanner database (`rt_m12_5_*`) running the `coordinator` and a loopback `retcon-mcp` server: verifies inline tracking and sidecar attachment of `SidecarItems`, concurrent healthy traffic, mid-thought commit-gate rejection, dry-run preview, atomic handoff cancellation, direct raw Spanner edits during quarantine under `MVCC_RESTORE` (disjoint merge + overlapping review), coordinator restart and resume, zero alerts, and idempotent healing replay of only eligible outside incoming handoffs (**I1, I2, I4–I8, I12**). Runs in `make check-integration`.
- [test_deployed_m7_m8.py](tests/test_deployed_m7_m8.py) (`@pytest.mark.deployed`) — M7–M9 and M13 verification across distinct MCP endpoints: database isolation, `APPEND_REVERSAL` / `DELTA_RECONCILE`, clean views and direct edits during quarantine, two explicit guard job executions, recovery, named queries and caller isolation (**I13**). Runs via `make smoke-deployed`.

### Workload scenarios (`demo/tests/`)

- [test_multi_run_isolation.py](../demo/tests/test_multi_run_isolation.py) (`@pytest.mark.integration`) — Runs the scripted scenario twice in the same database with Run 1's `agent-07` flagged/quarantined in between, verifying Run 2 starts fresh conversations and commits cleanly. Runs in `make check-integration`.
- [test_m5_2_demo_acceptance.py](../demo/tests/test_m5_2_demo_acceptance.py) (`@pytest.mark.demo`) — **M5.2** automated verification of all five PoC acceptance checks from [docs/design.md](../docs/design.md) §8 using real Vertex AI Gemini (`gemini-3.8-flash` + `gemini-embedding-001`) and real Cloud Spanner. Runs via `make check-demo`.
- [test_deployed_smoke.py](../demo/tests/test_deployed_smoke.py) — deployed swarm tests against real authenticated Cloud Run and Spanner. `make smoke-demo-scripted` uses `deployed`; the distinct opt-in `make smoke-demo-gemini` uses `deployed_gemini`.
- [test_m10_portal.py](../demo/tests/test_m10_portal.py) (`@pytest.mark.portal_deployed`) — **M10/M13.3** isolated portal smoke checks for unauthenticated rejection, controller-owned seed and reconcile authorization, and paid end-to-end case execution through Cloud Tasks, Gemini workers and MCP, including idempotent human resolution (**I1–I3, I8, I13**).

## Running

Run from the repository root with Git, GNU Make, Bash, Go, Python, `uv` and Node.js/npm. **Use the full gates for implementation changes.** Platform targets also work without `demo/` or `repo_checks/`. The demo consumes platform tools, so its checks need the platform source. Each gate fails when required directories are missing rather than skipping a suite.

| Scope | Offline checks | Terraform validation | Real Spanner integration |
| :--- | :--- | :--- | :--- |
| Full checkout | `make check` | `make check-terraform` | `make check-integration` |
| Platform | `make check-platform` | `make check-terraform-platform` | `make check-integration-platform` |
| Demo | `make check-demo-offline` | `make check-terraform-demo` | `make check-integration-demo` |

### Offline checks

Install each frontend from its own lockfile. The platform target only needs the operator frontend. For the full checkout:

```bash
(cd dashboard/web && npm ci)
(cd demo/portal/web && npm ci)
make check
```

Run `make check` before every commit. `make -j2 check` can run platform and demo checks in parallel; both must finish before `make check-repo` starts. The latter runs two steps:

1. `make check-repo-tests` runs Ruff and the Markdown, import and [platform boundary tests](../repo_checks/test_platform_boundary.py). The tests reject reverse imports even in disabled branches, workload paths and build rules, and verify that missing required trees stop the gates before tool execution.
2. [verify_platform_checkout.py](../repo_checks/verify_platform_checkout.py) creates a disposable Git tree from current source, including uncommitted edits and unignored additions. It excludes the demo, repository checks, prior virtual environments and build outputs, and known private files such as `.env` and Terraform variable files. It clears inherited Python paths, Git and Make settings and cloud variables, installs dependencies from caches, verifies `retcon_demo` cannot be imported, collects MCP and end-to-end tests and runs `make check-platform` without recursing into full gates. It stages exactly `controlplane`, `dashboard` and `mcp`, then records a two-database `--plan-only` preview using stand-ins for cloud commands. It makes no real cloud calls and checks that no ownership directory is created. This is not a real Terraform plan or a deployment test.

**Cache prerequisites.** The disposable check uses `uv sync --offline` in `mcp/` and `e2e/`, `npm ci --offline` in `dashboard/web/`, the local Go toolchain and `GOPROXY=file://<GOMODCACHE>/cache/download` when available (otherwise `off`, no network fallback). Have the dependencies and pinned Go tools cached first. If a package is missing, populate the caches during dependency setup: run `uv sync` in each Python project, `npm ci` in the web projects and `make check-platform` with dependency access. Then rerun the full check. An existing virtual environment or installed frontend alone cannot supply a missing cache entry.

### Focused offline checks

These reuse the full recipes but do not replace the gates. Avoid running `check-portal` or `check-deploy` concurrently with `check-python` under `-j`:

```bash
make check-dashboard           # Operator Go checks + check-web
make check-web                 # Operator only: npm run build && npm test
make check-portal-app          # check-portal-go + check-portal-web
make check-portal-go           # Independent Go module in demo/portal/
make check-portal-web          # Portal build and Vitest, then disposable TypeScript isolation check
make check-portal              # Ruff in demo/ + demo/tests/test_portal_offline.py
make check-python              # All offline Python checks, including both sets of deployment helpers and tests
make check-deploy              # Both shell groups, ruff on helpers/tests, offline deploy suites in e2e/ and demo/ (not test_deployed*.py)
make check-repo-tests          # Repository tests only, without the disposable checkout
make check-repo                # Repository tests followed by the disposable platform proof
```

`make check-portal-web` requires both sets of `node_modules`. After testing the portal, it introduces a type error in a disposable copy, verifies the portal typecheck fails and confirms the operator still builds. [Deployment tests](../demo/tests/test_deploy_inputs.py) also break portal Go and staging inputs in a disposable fixture and verify the operator still builds and stages independently. Neither app imports the other.

`make check-python` runs `check-python-platform`, `check-python-demo` and `check-repo-tests` in sequence, not the disposable proof. For one side's deployment checks use `make check-deploy-platform` or `make check-deploy-demo`.

### Terraform validation

`make check-terraform` validates six platform configurations followed by two demo roots. It requires Terraform and provider download access. Each root gets a fresh temporary `TF_DATA_DIR` for backend-disabled initialization and validation. This does not apply infrastructure. See the [Terraform guide](../infra/README.md#validating-terraform-locally).

### Real Spanner integration

Follow the [project and backend checks](../infra/README.md#prerequisites--environment-variables) first. Integration needs Application Default Credentials and exported `RETCON_SPANNER_PROJECT` and `RETCON_SPANNER_INSTANCE` for the verified Enterprise instance. `withdb` supplies temporary databases and drops them on exit; do not point pytest at an existing database. No emulator or local Docker is used.

`make check-integration` runs the following phases serially, even under `-j`. `make check-integration-demo` runs phases 2 and 3 in that order.

1. `make check-integration-platform` — Go (`-p 1`), `mcp/` and `e2e/` on the generic fixture with `--secondary`.
2. `make check-integration-swarm` — scripted swarm and multi-run isolation on the swarm fixture.
3. `make check-integration-portal` — `portal_integration` on the layered portal fixture.

For the five M5.2 acceptance checks, `make check-demo` uses a fresh temporary database and **paid** Vertex AI Gemini calls. It requires Vertex AI access in the same verified project, not a deployed stack.

## Deployed smoke tests

These targets **mutate live data** but do not provision or drop databases. Use separate shells for the standalone runtime, swarm fixture and portal. A skipped check is not a pass. Use only [isolated run-owned stacks](../infra/README.md#isolated-run-owned-verification-stacks-m132m136). Verify serving revisions against the built digests before testing. Keep all credentials and tokens private.

For the runtime and portal, read outputs with the wrapper's root-specific `TF_DATA_DIR`, not the default workspace. The runtime and portal roots live in separate trees (`infra/terraform/live/runtime` and `demo/infra/terraform/live/support-portal`), while `deploy_tf_data_dir` still keys on the root name (`runtime` or `support-portal`). In the same shell with the verified bucket and isolated `RETCON_TFSTATE_PREFIX`, set `root` to `runtime` or `support-portal` as appropriate:

```bash
(
  set -eu
  REPO_ROOT="$PWD"
  source infra/deploy-common.sh
  case "${root:?}" in
    runtime) root_dir="infra/terraform/live/runtime" ;;
    support-portal) root_dir="demo/infra/terraform/live/support-portal" ;;
    *) echo "Unknown root: $root (expected runtime or support-portal)" >&2; exit 2 ;;
  esac
  bucket="${RETCON_TFSTATE_BUCKET:-${RETCON_SPANNER_PROJECT:?}-retcon-tfstate}"
  TF_DATA_DIR="$(deploy_tf_data_dir "$(deploy_state_dir)" "$root" "${RETCON_TFSTATE_PREFIX:?}" "$bucket")"
  export TF_DATA_DIR
  terraform -chdir="$root_dir" output
)
```

### Runtime — `make smoke-deployed`

This target runs only the `deployed` tests in `e2e/` on the [neutral runtime fixture](schemas/runtime_smoke.example.yaml). It needs Spanner, guard job execution and smoke service-account impersonation permissions, not Vertex AI. Keep the operator authorized to invoke both MCP endpoints but **unbound** to agent IDs for the I13 negative tests. Export the project and instance above, `RETCON_REGION`, a fresh `RETCON_ID_TOKEN` for the coordinator, and the following from the isolated runtime [outputs](../infra/terraform/live/runtime/outputs.tf):

| Environment | Source |
| :--- | :--- |
| `RETCON_DATABASE`, `RETCON_DATABASE_B` | Run-owned database names A (`Entities`, `EntityLinks`, `Records`) and B (brownfield), also used as registry IDs |
| `RETCON_COORDINATOR_URL`, `RETCON_MCP_URL`, `RETCON_MCP_URL_B` | `coordinator_url`, `mcp_url`, `mcp_url_b` (distinct MCP services) |
| `RETCON_GUARD_JOB` | `guard_job_names` entry for B |
| `RETCON_SMOKE_AGENT_EMAIL`, `RETCON_SMOKE_BF_EMAIL` | `smoke_agent_email`, `smoke_bf_email`; defaults would target the wrong prefix |

The tests mint service-account tokens for the respective MCP audiences. If the operator token is audience-specific, supply separate `RETCON_OPERATOR_MCP_ID_TOKEN` and `RETCON_OPERATOR_MCP_ID_TOKEN_B` for the two MCP services.

### Deployed swarm

Use the [single-database swarm fixture](../demo/infra/README.md#isolated-swarm-smoke-fixture), not the runtime above. Read its [outputs](../demo/infra/terraform/live/swarm-smoke/outputs.tf) with the same backend and root-specific `TF_DATA_DIR` used for its reviewed apply. Export the verified `RETCON_SPANNER_PROJECT`. Map this stack's `spanner_instance`, `spanner_database`, `coordinator_url` and `mcp_url` outputs to `RETCON_SPANNER_INSTANCE`, `RETCON_DATABASE`, `RETCON_COORDINATOR_URL` and `RETCON_MCP_URL` respectively. Supply a fresh coordinator `RETCON_ID_TOKEN`. Set **`RETCON_SMOKE_DEMO_EMAIL`** from `smoke_demo_email` (required; no fallback). Use an authorized invoker with permission to mint an ID token for that caller and MCP audience.

- `make smoke-demo-scripted` is required for deployment verification. Only model decisions are scripted; Gemini generation and embedding calls are blocked. The test still checks containment under 1,000 ms, healthy traffic, queued handoff cancellation, surgical undo, merge and review.
- `RETCON_DEMO_ALLOW_PAID=true make smoke-demo-gemini` is a separate paid opt-in, requiring Vertex AI. Without opt-in it skips. It requires real generation and embedding calls and never substitutes the scripted client.

### Portal — `make smoke-support-portal`

From the isolated portal [outputs](../demo/infra/terraform/live/support-portal/outputs.tf), export `PORTAL_CONTROLLER_URL` (`controller_url`), `PORTAL_COORDINATOR_URL` (`coordinator_url`) and optionally `PORTAL_WEB_URL` (`portal_web_url`) for the IAP check. Set `PORTAL_DATABASE_ID` to the run-owned `RETCON_PORTAL_DATABASE` and check that it matches `spanner_database`. Verify the URLs independently: the test uses them to select services and does not enforce a database ID match.

- Set `PORTAL_IMPERSONATE_SA` to `web_service_account_email` for desk operations and internal-route rejection checks. Use the isolated deployment opt-in `PORTAL_ALLOW_WEB_IMPERSONATION=true` to grant the deployer impersonation rights.
- To check successful reconcile, supply `PORTAL_SCHEDULER_IMPERSONATE_SA` (`scheduler_service_account_email`) with appropriate impersonation rights. For idempotent seed verification use the allowlisted `PORTAL_SEED_IMPERSONATE_SA` or set `PORTAL_TEST_CHECK_SEED=true` as the authorized deployer. Without any of these identity or seed settings, the internal authorization test skips.
- With intake enabled and the queue running, use `PORTAL_TEST_ALLOW_PAID=true make smoke-support-portal` for the real-Gemini case. Without this opt-in that test skips; an unpaid run does not verify the full flow.
