# End-to-End Tests (`retcon-e2e`)

Cross-component verification tests exercising the `retcon-mcp` server, the `retcon-demo` support swarm workload, and the Go control plane binaries (`coordinator`, `guard`, `retcon`) together against real Cloud Spanner instances.

## Test Suites

- `tests/test_offline.py` — Offline unit tests for M5.2 metrics reporting. Runs in `make check`.
- `tests/test_docs.py` — Repository hygiene checks over every Markdown file in the working tree (git-ignored files excluded): relative links and heading anchors must resolve, and backticked repository paths must exist (`tasks/` and `docs/decisions.md` are exempt from the path check). Covers no invariant. Runs in `make check`.
- `tests/test_deploy_inputs.py` — Offline unit tests for deterministic image input selection, invalidation boundaries, staged contexts, parallel build failures, unique digest resolution, and atomic baseline verification (no cloud calls). Runs in `make check` and `make check-deploy`.
- `tests/test_deploy.py` — Offline command-recording wrapper tests exercising `infra/deploy.sh` and `infra/portal-deploy.sh` across preview, opt-in incremental, and full flows without cloud credentials (**I12**, **I13**, and workflow checks). Runs in `make check` and `make check-deploy`.
- `tests/test_m2_2_commit_gate_race.py` (`@pytest.mark.integration`) — **M2.2** mid-thought commit-gate race tests covering **I2** (Ordering A: agent paused between read and commit gets `MCPQuarantinedError` (`QUARANTINED`) when quarantine lands first) and **I5** (Ordering B: staggered mid-thought agents committing just before quarantine reaches their source row are caught by containment's strong-read sweep before `CONTAINED`). Runs in `make check-integration`.
- `tests/test_multi_run_isolation.py` (`@pytest.mark.integration`) — Runs the scripted scenario twice in the same database with Run 1's `agent-07` flagged/quarantined in between, verifying Run 2 starts fresh conversations and commits cleanly. Runs in `make check-integration`.
- `tests/test_m5_2_demo_acceptance.py` (`@pytest.mark.demo`) — **M5.2** automated verification of all five PoC acceptance checks from [docs/design.md](../docs/design.md) §8 using real Vertex AI Gemini (`gemini-3.8-flash` + `gemini-embedding-001`) and real Cloud Spanner. Runs via `make check-demo`.
- `tests/test_m6_6_brownfield_attach_e2e.py` (`@pytest.mark.integration`) — **M6.6** multi-domain brownfield proof against `schemas/brownfield_fixture.sql` (zero `retcon_demo` imports). Creates and drops its own throwaway Spanner database (`rt_brownfield_*`), runs `retcon inspect` / `retcon attach` (inline `HIDDEN` + additive `SIDECAR` on `ledger.ComplianceTags`), exercises all 7 PK types, colliding default-schema `Actions`, 3-way merge, `OVERLAP` review, `ON DELETE CASCADE` `REFERENTIAL_CONFLICT` protection, handoff cancellation, mid-thought commit gate, and the read-only dashboard API (**I1–I7, I10, I12**). Runs in `make check-integration`.
- `tests/test_m8_1_mcp_e2e.py` (`@pytest.mark.integration`) — **M8.1** end-to-end proof spawning a live `retcon-mcp --transport http` server and local Go `coordinator` against real Cloud Spanner: verifies multi-turn MCP reads/writes, I11 aggregate enforcement, mid-turn containment rejecting `commit_turn` with a structured `QUARANTINED` tool error (`stop: true`, zero leaked rows), dry-run preview, and surgical undo leaving unrelated MCP traffic untouched (**I1, I2, I3, I6, I10, I11, I12**). Runs in `make check-integration`.
- `tests/test_m10_portal.py` (`@pytest.mark.portal_deployed`) — **M10** opt-in deployed smoke test against an isolated Cloud Support Portal stack (`PORTAL_CONTROLLER_URL`, `PORTAL_COORDINATOR_URL`, optional `PORTAL_WEB_URL`, and `PORTAL_TEST_ALLOW_PAID=true` for the real-Gemini vertical slice). Verifies unauthenticated rejection, role authorization, and end-to-end case execution through Cloud Tasks, Gemini workers, and `retcon-mcp` without targeting the default stack or creating/dropping databases (**I1–I3, I13**).
- `tests/test_m11_6_recovery_without_actions.py` (`@pytest.mark.integration`) — **M11.6** end-to-end recovery lifecycle in an isolated temporary Spanner database (`rt_m11_6_*`) running the `coordinator` and a loopback `retcon-mcp` server against tracked Spanner tables and internal handoffs. Confirms retired external-action storage is absent while `retcon.Handoffs` and `retcon_HandoffQueue` remain, verifies removed `/v1/actions` routes return `404`, and exercises atomic commits, mid-thought commit-gate rejection, read-only preview, containment with atomic handoff cancellation, disjoint merge and deletion of tracked `Refunds` rows, `OVERLAP` review, and idempotent healing replay of only eligible outside incoming handoffs (**I1, I2, I4, I5, I6, I7, I12**). Runs in `make check-integration`.
- `tests/test_m12_5_recovery_without_detector.py` (`@pytest.mark.integration`) — **M12.5** end-to-end recovery proof without the drift detector or a Change Stream in an isolated temporary Spanner database (`rt_m12_5_*`) running the `coordinator` and a loopback `retcon-mcp` server: verifies inline and sidecar tracking, concurrent healthy traffic, mid-thought commit-gate rejection, dry-run preview, atomic handoff cancellation, direct raw Spanner edits during quarantine under `MVCC_RESTORE` (disjoint merge + overlapping review), coordinator restart and resume, zero alerts, and idempotent healing replay of only eligible outside incoming handoffs (**I1, I2, I4–I8, I12**). Runs in `make check-integration`.
- `tests/test_deployed_smoke.py` (`@pytest.mark.deployed`) — MVP smoke test against deployed Cloud Run `coordinator`, real Cloud Spanner, and real Vertex AI Gemini. Starts no local binaries and never creates or drops a database. Runs via `make smoke-deployed`.
- `tests/test_deployed_m7_m8.py` (`@pytest.mark.deployed`) — M7 + M8 deployed verification across `support-swarm` and `brownfield-db`: multi-database isolation, `APPEND_REVERSAL` / `DELTA_RECONCILE` policies, `<Table>_Clean` views & direct edits during quarantine, scheduled `guard` job containment, and live `retcon-mcp` recovery across distinct DB A and DB B endpoints. Runs via `make smoke-deployed`.

## Running

Full release gates (mandatory before commit / task completion):

```bash
# Offline checks (Go + demo + mcp + e2e + dashboard + infra/*.sh syntax)
make check
# Or run independent offline groups concurrently (no shared writes):
make -j2 check

# All three integration phases sequentially in temporary Spanner DBs (stays serial under -j)
make check-integration
```

Focused iteration targets (reuse the same recipes; never replace `make check` or `make check-integration`; avoid running overlapping targets such as `check-portal` or `check-deploy` concurrently with `check-python` under `-j`):

```bash
make check-web                 # Single typecheck, both Vite bundles (dist/ and dist-support/), Vitest
make check-portal              # Portal Python ruff + offline tests in demo/
make check-deploy              # Individual bash -n on infra/*.sh, ruff on infra/deploy_*.py, offline tests/test_deploy*.py (excl. test_deployed*.py)
make check-integration-core    # Phase 1: Go (-p 1), mcp/, core e2e/ on --secondary generic fixture
make check-integration-demo    # Phase 2: demo/ swarm integration + tests/test_multi_run_isolation.py
make check-integration-portal  # Phase 3: demo/ portal_integration on layered portal fixture
```

Explicit paid / deployed suites:

```bash
# M5.2 five PoC acceptance checks (real Gemini + real Spanner in a fresh temp DB)
make check-demo

# Deployed Cloud Run + Spanner smoke tests (MVP + M7/M8)
make smoke-deployed

# Deployed Cloud Support Portal smoke test (paid Gemini slice requires PORTAL_TEST_ALLOW_PAID=true)
make smoke-support-portal
```
