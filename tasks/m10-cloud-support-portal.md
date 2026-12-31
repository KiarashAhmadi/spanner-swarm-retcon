# M10 — Cloud Support Portal

M10 introduced the [Solstice Supply portal](../docs/demo-details.md#cloud-support-portal-m10) on an isolated database and Terraform stack. Refunds are tracked rows, not payment deliveries (M11); no drift stream is required (M12).

Under the [M13 controller protocol](../docs/contracts.md#16-m13-tracked-gateway-contracts-d38), workers have no Spanner IAM and use `AGENT` turns. The controller uses `IMPORT` or `HUMAN` turns through MCP for tracked writes and limits direct mutations to untracked `portal.*` tables.

- [x] **M10.1 Schema extension, backend core, metering, and bootstrap**
  - **Needs:** M9.4
  - **Files:** `demo/schema/support_portal.sql`, `demo/src/retcon_demo/llm.py`, `demo/src/retcon_demo/portal/{__init__,config,auth,catalog,budget,store,controller,sink,bootstrap}.py`, `demo/pyproject.toml`, `demo/uv.lock`, `demo/Dockerfile`, `demo/cloudbuild.yaml`
  - **Scope:** Layer `demo/schema/support_portal.sql` strictly after `schema/migrations/0001_retcon_core.sql` and `demo/schema/support_swarm.sql` (adding `OrderItems`, `ShipmentEvents`, `CaseMessages`, `WorkReceipts`, `RetconChanges` updates, and untracked `portal.*` operational tables). Implement `retcon-portal-controller` (staff desk API, worker internal API with lease/slot/outbox coordination, scheduler reconcile endpoint, sink receipts endpoint, Cloud Tasks enqueueing), `retcon-portal-sink` (Spanner-less OIDC HTTP sink forwarding `/refunds` and `/compensations` with `Idempotency-Key` to the controller), `retcon-portal-bootstrap` (fail-closed fresh database creation, DDL apply, ownership marker `portal.Meta`, catalog seed, and intake enablement), and single-attempt metered Gemini helpers in `llm.py`.
  - **Done when:** `demo/` lint, format, and offline tests pass and `retcon-portal-bootstrap` fails closed on non-owned databases while cleanly initializing and seeding a fresh database.

- [x] **M10.2 Spanner-less AI agent worker runtime and offline tests**
  - **Needs:** M10.1
  - **Files:** `demo/src/retcon_demo/portal/{mcp_client,agents,vip_agents,worker}.py`, `demo/tests/test_portal_offline.py`
  - **Scope:** Build `retcon-portal-worker` receiving Cloud Tasks HTTP dispatches at `POST /tasks/execute`. Workers hold zero Spanner IAM and never import `google.cloud.spanner` or `retcon` SDK directly; all business reads, writes, vector searches, named queries (`run_customer_links`), handoffs, and escrowed refund actions go through `retcon-mcp`. Support heartbeat renewal, `WorkReceipts` deduplication, idempotent commit reconciliation (D31), pre-commit active checks (aborting on stop/takeover), metered Gemini calls (daily/run/case attempt ceilings, never forcing VIP/refund approval, no scripted fallback in deployed code), pause-after-read turns, and the 4-channel VIP incident drill.
  - **Done when:** `demo/tests/test_portal_offline.py` passes (covering I1, I2, I3, I9, I10, I11, I13, including AST verification of zero Spanner/SDK imports in worker modules).

- [x] **M10.3 Go IAP support proxy and Google Liquid Glass Support Portal SPA**
  - **Needs:** M10.1
  - **Files:** `dashboard/{config,main,support,support_test}.go`, `dashboard/Dockerfile.support`, `dashboard/cloudbuild.support.yaml`, `dashboard/web/{support.html,vite.support.config.ts}`, `dashboard/web/src/support/`
  - **Scope:** Add `RETCON_APP_MODE=support` (keeping default `operator` unchanged) enforcing IAP JWT verification, strict staff/supervisor route allowlisting, client `X-Retcon-Portal-*` header stripping, and server-side `X-Retcon-Portal-User` / `X-Retcon-Portal-Role` stamping before forwarding to `RETCON_CONTROLLER_URL` via OIDC. Build the standalone Support Portal SPA in Google Liquid Glass (`Inbox`, `Agents`, `Runs`, `NewCaseDialog`, `OrderInspector`, `CaseThread`, `ActionPill`, `ProductArt`) with restricted placeholders for quarantined records, `?db=` deep links into Retcon, honest slot-ceiling indicators, attempt-ceiling budget framing, and visible-tab polling. Verify optical refraction via `?lensCheck=1` in Chrome.
  - **Done when:** `make check-dashboard` (including `npm run build:support`) and Chrome `?lensCheck=1` verification pass cleanly.

- [x] **M10.4 Isolated Terraform root, declarative manifest, deploy/teardown wrappers, and docs**
  - **Needs:** M10.1, M10.2, M10.3
  - **Files:** `infra/support-portal.example.yaml`, `infra/terraform/live/support-portal/`, `infra/build-images.sh`, `infra/portal-deploy.sh`, `infra/portal-teardown.sh`, `Makefile`, `tasks/`, `docs/`, `README.md`, `infra/README.md`, `demo/README.md`
  - **Scope:** Add `infra/support-portal.example.yaml` (`retcon.dev/v1` for all 10 tracked tables, `_Clean` views, `refund_instant`/`refund_standard` HTTP OIDC escrow + compensation routes, `legacy-sync` drift tag, `refund-velocity` preview guard, and `customer_links` named query). Add the isolated `infra/terraform/live/support-portal/` root wrapping `modules/retcon` with `name_prefix = "portal"`, distinct Pub/Sub topics, least-privilege service accounts (zero Spanner IAM on web/worker/sink), Cloud Tasks queue, Cloud Scheduler reconciler, and optional monitoring alerts. Extend `infra/build-images.sh` with `--with-portal` and `--portal-only`, add `infra/portal-deploy.sh` and `infra/portal-teardown.sh` (`--pause`, `--destroy`, optional `--drop-database`), update `Makefile`, record D33, and update documentation.
  - **Done when:** `make check-terraform` passes including `infra/terraform/live/support-portal`, `infra/support-portal.example.yaml` validates against `controlplane/internal/config`, and `e2e/tests/test_docs.py` passes with zero broken links or stale paths.

- [x] **M10.5 Real-Spanner portal integration tests**
  - **Needs:** M10.1, M10.2, M10.3, M10.4
  - **Files:** `e2e/tests/`, `Makefile`, `docs/invariants.md`
  - **Scope:** Exercise the portal controller, store, budget metering, worker runtime via `retcon-mcp`, sink receipt recording, containment, undo, and replay against a temporary real Cloud Spanner database via `withdb`.
  - **Done when:** Integration tests pass cleanly on real Cloud Spanner and are wired into `make check-integration` and [docs/invariants.md](../docs/invariants.md).

- [x] **M10.6 Live isolated deployment and smoke verification**
  - **Needs:** M10.4, M10.5
  - **Files:** `e2e/tests/`, `e2e/pyproject.toml`, `docs/invariants.md`
  - **Scope:** Deploy the isolated `portal-*` stack via `./infra/portal-deploy.sh` without touching `live/runtime` or existing databases. Run `make smoke-support-portal` verifying IAM isolation (web/worker/sink cannot read Spanner directly), IAP/role enforcement, `retcon-mcp` agent bindings, rush and VIP drill flows, escrow receipt delivery, and Retcon containment/undo deep links.
  - **Done when:** `make smoke-support-portal` passes against the live deployment and [docs/invariants.md](../docs/invariants.md) lists the deployed test coverage.

- [x] **M10.7 Full verification, pause, and closeout**
  - **Needs:** M10.6
  - **Files:** `AGENTS.md`, `tasks/m10-cloud-support-portal.md`, `tasks/README.md`, `docs/design.md`
  - **Scope:** Confirm `make check`, `make check-terraform`, `make check-integration`, and `make smoke-support-portal` all pass on the merged tree; verify `./infra/portal-teardown.sh --pause` leaves worker pools at 0, schedules paused, queue paused, and intake disabled; tick checkboxes and update milestone status lines.
  - **Done when:** All checks pass, checkboxes are ticked, and changes are committed and pushed on `main`.
