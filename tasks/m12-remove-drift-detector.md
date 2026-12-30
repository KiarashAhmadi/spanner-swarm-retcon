# M12 — Remove the drift detector

Retcon recovers **tracked agent work**, not arbitrary database activity. Since [M13](m13-fold-sdk-into-mcp.md), `retcon-mcp` records turn lineage at commit time. The coordinator uses that lineage to find the blast radius and Spanner MVCC to repair affected rows. Neither operation needs a Change Stream consumer.

The [detector cutover runbook](../infra/README.md#removing-the-drift-detector-m12-cutover-runbook) separates stopping the worker from optional, owner-approved cleanup of legacy streams and drift tables.

**Remove:** `retcon-detector`, external-write classification, drift reporting, external-mutation alerts, detector webhooks, quarantine Pub/Sub notifications, and the requirement for `RetconChanges`. Do not move the watcher into another service. Direct writes outside Retcon will not be monitored; their read dependencies cannot be reconstructed.

**Keep:** operator flagging, Guard rules and triggers, Guard alerts, quarantine and commit checks, clean views, graph traversal, MVCC version retention, conflict review, internal handoffs, and healing replay. M11 keeps drift monitoring during Dispatcher removal; M12 retires it separately.

- [x] **M12.1 Define the cutover and compatibility plan**
  - **Needs:** M11.6
  - **Files:** `docs/design.md`, `docs/contracts.md`, `docs/decisions.md`, `infra/README.md`, `schema/README.md`
  - **Scope:** Document the monitoring and notification paths that disappear, affected API clients and manifests, and how to identify subscribers and shared or custom streams. Order the rollout so the old worker stops before its dependencies are retired. Separate disabling the worker from any optional cleanup of historical data or resources.
  - **Done when:** The runbook covers fresh installs, existing deployments, rollback, and owner approval before destructive cleanup. No step assumes that a stream or topic belongs exclusively to Retcon based on its name.

- [x] **M12.2 Remove detector reporting and configuration**
  - **Needs:** M12.1
  - **Files:** `controlplane/internal/{api,dashboard,config}/`, `controlplane/cmd/retcon/`, `dashboard/`, `infra/*.yaml`, `e2e/`, `docs/contracts.md`
  - **Scope:** Remove drift counts, recent events, partition lag, and detector-specific controls from the dashboard and API. Remove drift-rule reconciliation and reject obsolete drift configuration with migration guidance. Preserve shared alert storage, historical alert readability, Guard notifications, and quarantine visibility.
  - **Done when:** The dashboard builds and loads without querying drift tables. Tests cover obsolete configuration, Guard alerts, and incident review across registered databases.

- [x] **M12.3 Retire the worker and deployment resources**
  - **Needs:** M12.2
  - **Files:** `controlplane/`, `infra/`, `Makefile`, `demo/`, `e2e/`, `.github/`
  - **Scope:** Remove `cmd/detector`, `internal/drift`, dedicated dependencies, build targets, worker pools, IAM grants, notification settings, outputs, and lifecycle scripts. Update examples, demo acceptance checks, and deployed smoke tests. Preserve shared infrastructure and application-owned topics. Replace detector startup and drift assertions with checks of tracked recovery rather than skipping coverage.
  - **Done when:** Builds, Terraform plans, and test harnesses require no detector binary, worker, webhook, or quarantine topic. Guard triggers still open incidents and emit their own alerts.

- [x] **M12.4 Remove the Change Stream requirement and drift schema**
  - **Needs:** M12.3
  - **Files:** `schema/`, `controlplane/`, `sdk/`, `mcp/`, `demo/`, `e2e/`, `docs/contracts.md`, `docs/spanner-notes.md`
  - **Scope:** Omit `RetconChanges`, `retcon.DriftEvents`, `retcon.DriftRules`, and `retcon.StreamPartitions` from fresh installs. Synchronize embedded DDL, Go and Python contracts, fixtures, demo and portal bootstrap in one commit (D4). Retire stream options and watch-list management from onboarding. Preserve `retcon.Alerts`, `retcon.RetconGraph`, and database `version_retention_period`. Keep `retcon upgrade` additive; report legacy dependencies that block detach rather than silently dropping a stream.
  - **Done when:** Temporary real Spanner databases cover fresh attach, repeat apply, upgrade from a populated legacy fixture, and safe detach. Existing streams and history survive normal upgrades. Both inline and sidecar recovery work without a Change Stream.

- [x] **M12.5 Prove recovery without the detector**
  - **Needs:** M12.4
  - **Files:** `controlplane/internal/`, `e2e/`, `demo/`, `README.md`, `AGENTS.md`, component READMEs, `docs/`, `tasks/`
  - **Scope:** With no detector or stream, flag a bad agent step, preview its downstream readers and handoff consumers, contain them while healthy traffic continues, repair affected rows, and replay only eligible incoming handoffs. Under `MVCC_RESTORE`, test a direct human correction during quarantine: changing the same field must route to review, while an independent field edit must survive the merge. Verify these outcomes without any drift event or alert. Refresh diagrams, operational guidance, and invariant-to-test links; preserve earlier milestones as history.
  - **Done when:** Tests explicitly cover I1, I2, I4–I8, and I12, including restart and idempotent replay. `make check`, `make check-integration`, and `make check-terraform` pass. Updated demo and deployed smoke checks pass in approved environments before release. No active setup or recovery guide requires the detector.

## Verification evidence (2026-12-29)

Completed on `main` per [D36 and D37](../docs/decisions.md):

| Step | Commit | Key verification |
| :--- | :--- | :--- |
| M12.1 (decisions & cutover runbook) | `ed73449` | `make check` passed (1m01s; `e2e/tests/test_docs.py` 2/2); recorded D36/D37 and the ordered cutover runbook in `infra/README.md` |
| M12.2 (reporting, UI & `DriftRules` config) | `daaf4b6` | `make check` passed (dashboard web 26/26); targeted real-Spanner integration passed (`internal/api` 25.08s, `internal/drift` 5.22s, `cmd/retcon` 133.08s, `e2e/tests/test_m6_6_brownfield_attach_e2e.py` 168.03s) |
| M12.3 (worker, Pub/Sub & Terraform removal) | `e0c362c` | `make check`, `bash -n infra/*.sh`, `make check-terraform` (7/7 roots), and targeted real-Spanner integration (`guard` 3.94s, `contain` 12.19s, `resolve` 55.54s, `e2e` 5/5 in 184.46s) passed in 5m37s; `go mod tidy` produced no diff |
| M12.4 (Change Stream & drift schema removal) | `fd105fb` | Real-Spanner Change Stream drop semantics probed and recorded in `docs/spanner-notes.md`; full `make check && make check-integration` passed (18m14s; `cmd/retcon` 129.51s, `api` 24.30s, `attach` 492.60s incl. `TestM12_4_I6_I8_I12_UpgradeFromM11LegacyFixture_RepeatApplyAndSafeDetach` 149.03s, `TestM6_4` 161.35s, `TestM7` 108.25s, `TestM11_5` 67.12s, `contain` 13.23s, `guard` 2.54s, `lineage` 2.95s, `replay` 1.46s, `resolve` 57.18s, `sdk` 14/14, `mcp` 10/10, `e2e` 5/5, `demo` 1+1+3) |
| M12.5 (E2E test, docs & architecture diagram) | `e3e5dd2` | `make check` (Python 55+20+88+3, dashboard web 26/26, `test_docs.py` 2/2), `bash -n infra/*.sh && make check-terraform` (7/7), 204/204 `docs/invariants.md` test references verified (`missing=0`), `e2e/tests/test_m12_5_recovery_without_detector.py` passed (33.37s), and `make check-demo` passed (89.02s; `gemini-3.8-flash`, 882.2 ms containment / 2 sweeps, 89.2% healthy rate [35.04 vs 39.30 commits/s; p50 63.3→79.5 ms, p95 157.1→417.3 ms], 0/2771 errors, 2 deleted / 1 merged `Refunds` rows, 62 restored / 1 review, Check 5 direct edits: disjoint preserved, overlap → review, 0 alerts). (No non-doc/non-e2e code changed after `fd105fb`'s full `make check-integration` run.) |

### In-place cloud rollout & deployed smoke evidence (2026-12-29)

- **Pre-rollout inventory & image build:** verified `support-portal` was the only Spanner database, `portal-detector-support-portal` the only Cloud Run worker pool, `portal-quarantine-events` the only Pub/Sub topic (0 subscriptions), `RetconChanges` (`ALL=False`) the only Change Stream, and legacy drift tables held `DriftEvents=0`, `DriftRules=1`, `StreamPartitions=13` (`retcon.Alerts=0`). Scaled `portal-detector-support-portal` to 0 instances and rebuilt all 5 digest-pinned container images (`controlplane`, `dashboard`, `mcp`, `portal-backend`, `portal-web`) from `e3e5dd2` via Cloud Build (9m50s).
- **In-place `live/support-portal` update (Option A, D37):** reviewed `portal-deploy.sh --skip-build --plan-only --enable-intake` (with existing `work_queue_name=portal-work-2` preserved) and applied with `--allow-deletions` (`0 added, 7 changed, 4 destroyed`: `detector["support-portal"]`, `pubsub_topic.retcon["quarantine_events"]`, `db_runtime_publisher`, and Terraform management of `pubsub.googleapis.com` with `disable_on_destroy = false`; state entries `58` → `54`). `retcon apply` reported no changes required and `retcon upgrade --dry-run` printed the additive D37 warning while leaving legacy objects intact. Explicitly dropped `RetconChanges`, `retcon.DriftEvents`, `retcon.DriftRules`, and `retcon.StreamPartitions`; post-drop `retcon inspect` reported `tables=16 indexes=10 queues=1 graph=true` with zero change streams and zero warnings on `retcon upgrade --dry-run`. Live `portal-coordinator` `/v1/overview` returned only the 7 non-drift keys, `/v1/alerts` returned `0`, and `make smoke-support-portal` passed (`1 passed, 1 skipped` with `PORTAL_TEST_ALLOW_PAID` unset).
- **Temporary `live/runtime` (`--smoke-fixtures`) & `make smoke-deployed`:** created fresh `support-swarm` (0 DDL, 14 metadata changes) and brownfield `banking-ledger` (37 DDL, 11 metadata changes; `Actions` and `LegacyAudit` untouched) databases with `drift:` removed from local `retcon.yaml`, verified repeat `retcon apply --dry-run` was a no-op and both databases had `tables=16 indexes=10 queues=1 graph=true` and zero change streams. Deployed `live/runtime --skip-build --smoke-fixtures` (41 managed resources / 42 state entries; one retry after transient IAM propagation on initial `coordinator` startup impersonation). Confirmed 0 worker pools, 0 Pub/Sub topics/subscriptions across the project, and both `/v1/overview` and `/v1/db/banking-ledger/overview` omitted `total_drift_events`, `recent_drift`, and `partitions`. `make smoke-deployed` passed **7/7** in 127.85s (`test_deployed_cloud_run_spanner_smoke`: `gemini-3.8-flash`, 245.0 ms containment / 2 sweeps, 1352 healthy commits / 0 errors, `ref-c42-1` merged with `ReviewNote` preserved, `ref-c42-2`/`ref-c42-3` deleted, 62 rows restored / 1 open review, Check 5 direct edits: disjoint preserved, overlap → review, 0 alerts; plus all 6 tests in `test_deployed_m7_m8.py`).
- **Post-smoke cleanup:** destroyed only `live/runtime` (`41 destroyed`, state `0`) and dropped `support-swarm` and `banking-ledger`, leaving only `support-portal` (`READY`), 0 worker pools, 0 Pub/Sub topics/subscriptions, 6 portal Cloud Run services, 1 guard job (`portal-guard-support-portal`), `live/build` (`8` managed / `8` state entries), and `live/support-portal` (`52` managed / `54` state entries).
