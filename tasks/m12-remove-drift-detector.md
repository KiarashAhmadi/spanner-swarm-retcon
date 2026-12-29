# M12 — Remove the drift detector

Retcon recovers **tracked agent work**, not arbitrary database activity. The SDK and MCP server record lineage at commit time. The Coordinator uses that lineage to find the blast radius and Spanner MVCC to repair affected rows. Neither operation needs a Change Stream consumer.

**Remove:** `retcon-detector`, external-write classification, drift reporting, external-mutation alerts, detector webhooks, quarantine Pub/Sub notifications, and the requirement for `RetconChanges`. Do not move the watcher into another service. Direct writes outside Retcon will not be monitored; their read dependencies cannot be reconstructed.

**Keep:** operator flagging, Guard rules and triggers, Guard alerts, quarantine and commit checks, clean views, graph traversal, MVCC version retention, conflict review, internal handoffs, and healing replay. M11 keeps drift monitoring during Dispatcher removal; M12 retires it separately.

- [x] **M12.1 Define the cutover and compatibility plan**
  - **Needs:** M11.6
  - **Files:** `docs/design.md`, `docs/contracts.md`, `docs/decisions.md`, `infra/README.md`, `schema/README.md`
  - **Scope:** Document the monitoring and notification paths that disappear, affected API clients and manifests, and how to identify subscribers and shared or custom streams. Order the rollout so the old worker stops before its dependencies are retired. Separate disabling the worker from any optional cleanup of historical data or resources.
  - **Done when:** The runbook covers fresh installs, existing deployments, rollback, and owner approval before destructive cleanup. No step assumes that a stream or topic belongs exclusively to Retcon based on its name.

- [ ] **M12.2 Remove detector reporting and configuration**
  - **Needs:** M12.1
  - **Files:** `controlplane/internal/{api,dashboard,config}/`, `controlplane/cmd/retcon/`, `dashboard/`, `infra/*.yaml`, `e2e/`, `docs/contracts.md`
  - **Scope:** Remove drift counts, recent events, partition lag, and detector-specific controls from the dashboard and API. Remove drift-rule reconciliation and reject obsolete drift configuration with migration guidance. Preserve shared alert storage, historical alert readability, Guard notifications, and quarantine visibility.
  - **Done when:** The dashboard builds and loads without querying drift tables. Tests cover obsolete configuration, Guard alerts, and incident review across registered databases.

- [ ] **M12.3 Retire the worker and deployment resources**
  - **Needs:** M12.2
  - **Files:** `controlplane/`, `infra/`, `Makefile`, `demo/`, `e2e/`, `.github/`
  - **Scope:** Remove `cmd/detector`, `internal/drift`, dedicated dependencies, build targets, worker pools, IAM grants, notification settings, outputs, and lifecycle scripts. Update examples, demo acceptance checks, and deployed smoke tests. Preserve shared infrastructure and application-owned topics. Replace detector startup and drift assertions with checks of tracked recovery rather than skipping coverage.
  - **Done when:** Builds, Terraform plans, and test harnesses require no detector binary, worker, webhook, or quarantine topic. Guard triggers still open incidents and emit their own alerts.

- [ ] **M12.4 Remove the Change Stream requirement and drift schema**
  - **Needs:** M12.3
  - **Files:** `schema/`, `controlplane/`, `sdk/`, `mcp/`, `demo/`, `e2e/`, `docs/contracts.md`, `docs/spanner-notes.md`
  - **Scope:** Omit `RetconChanges`, `retcon.DriftEvents`, `retcon.DriftRules`, and `retcon.StreamPartitions` from fresh installs. Synchronize embedded DDL, Go and Python contracts, fixtures, demo and portal bootstrap in one commit (D4). Retire stream options and watch-list management from onboarding. Preserve `retcon.Alerts`, `retcon.RetconGraph`, and database `version_retention_period`. Keep `retcon upgrade` additive; report legacy dependencies that block detach rather than silently dropping a stream.
  - **Done when:** Temporary real Spanner databases cover fresh attach, repeat apply, upgrade from a populated legacy fixture, and safe detach. Existing streams and history survive normal upgrades. Both inline and sidecar recovery work without a Change Stream.

- [ ] **M12.5 Prove recovery without the detector**
  - **Needs:** M12.4
  - **Files:** `controlplane/internal/`, `e2e/`, `demo/`, `README.md`, `AGENTS.md`, component READMEs, `docs/`, `tasks/`
  - **Scope:** With no detector or stream, flag a bad agent step, preview its downstream readers and handoff consumers, contain them while healthy traffic continues, repair affected rows, and replay only eligible incoming handoffs. Under `MVCC_RESTORE`, test a direct human correction during quarantine: changing the same field must route to review, while an independent field edit must survive the merge. Verify these outcomes without any drift event or alert. Refresh diagrams, operational guidance, and invariant-to-test links; preserve earlier milestones as history.
  - **Done when:** Tests explicitly cover I1, I2, I4–I8, and I12, including restart and idempotent replay. `make check`, `make check-integration`, and `make check-terraform` pass. Updated demo and deployed smoke checks pass in approved environments before release. No active setup or recovery guide requires the detector.
