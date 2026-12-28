# End-to-End Tests (`retcon-e2e`)

Cross-component verification tests exercising the Python `retcon` SDK, the `retcon-mcp` server, the `retcon-demo` support swarm workload, and the Go control plane binaries (`coordinator`, `dispatcher`, `detector`, `guard`, `retcon`) together against real Cloud Spanner instances.

## Test Suites

- `tests/test_offline.py` — Offline unit tests for `FakePaymentServer` (POST + `Idempotency-Key` recording) and M5.2 metrics reporting. Runs in `make check`.
- `tests/test_docs.py` — Repository hygiene checks over every Markdown file in the working tree (git-ignored files excluded): relative links and heading anchors must resolve, and backticked repository paths must exist (`tasks/` and `docs/decisions.md` are exempt from the path check). Covers no invariant. Runs in `make check`.
- `tests/test_m2_2_commit_gate_race.py` (`@pytest.mark.integration`) — **M2.2** mid-thought commit-gate race tests covering **I2** (Ordering A: agent paused between read and commit gets `QuarantinedError` when quarantine lands first) and **I5** (Ordering B: staggered mid-thought agents committing just before quarantine reaches their source row are caught by containment's strong-read sweep before `CONTAINED`). Runs in `make check-integration`.
- `tests/test_multi_run_isolation.py` (`@pytest.mark.integration`) — Runs the scripted scenario twice in the same database with Run 1's `agent-07` flagged/quarantined in between, verifying Run 2 starts fresh conversations and commits cleanly. Runs in `make check-integration`.
- `tests/test_m5_2_demo_acceptance.py` (`@pytest.mark.demo`) — **M5.2** automated verification of all five PoC acceptance checks from [docs/design.md](../docs/design.md) §8 using real Vertex AI Gemini (`gemini-3.8-flash` + `gemini-embedding-001`) and real Cloud Spanner. Runs via `make check-demo`.
- `tests/test_m6_6_brownfield_attach_e2e.py` (`@pytest.mark.integration`) — **M6.6** multi-domain brownfield proof against `schemas/brownfield_fixture.sql` (zero `retcon_demo` imports). Creates and drops its own throwaway Spanner database (`rt_brownfield_*`), runs `retcon inspect` / `retcon attach` (inline `HIDDEN` + additive `SIDECAR` on `ledger.ComplianceTags`), exercises all 7 PK types, colliding default-schema `Actions`, 3-way merge, `OVERLAP` review, `ON DELETE CASCADE` `REFERENTIAL_CONFLICT` protection, escrow cancellation, mid-thought commit gate, drift detection, and the read-only dashboard API (**I1–I7, I9, I10, I12**). Runs in `make check-integration`.
- `tests/test_m8_1_mcp_e2e.py` (`@pytest.mark.integration`) — **M8.1** end-to-end proof spawning a live `retcon-mcp --transport http` server and local Go `coordinator` against real Cloud Spanner: verifies multi-turn MCP reads/writes, I11 aggregate enforcement, mid-turn containment rejecting `commit_turn` with a structured `QUARANTINED` tool error (`stop: true`, zero leaked rows), dry-run preview, and surgical undo leaving unrelated MCP traffic untouched (**I1, I2, I3, I6, I10, I11, I12**). Runs in `make check-integration`.
- `tests/test_deployed_smoke.py` (`@pytest.mark.deployed`) — MVP smoke test against deployed Cloud Run `coordinator`, per-DB `dispatcher`/`detector` worker pools, real Cloud Spanner, and real Vertex AI Gemini. Starts no local binaries and never creates or drops a database. Runs via `make smoke-deployed`.
- `tests/test_deployed_m7_m8.py` (`@pytest.mark.deployed`) — M7 + M8 deployed verification across `support-swarm` and `banking-ledger`: multi-database isolation, `APPEND_REVERSAL` / `DELTA_RECONCILE` policies, legacy coexistence & quarantine Pub/Sub events, multi-sink Pub/Sub + HTTP OIDC (`smoke_sink/`) escrow, approval gating, compensation delivery, scheduled `guard` job containment, and live `retcon-mcp` recovery. Runs via `make smoke-deployed`.
- `smoke_sink/` — Minimal Cloud Run HTTP sink container (`e2e/smoke_sink/Dockerfile`, built from repo root) used by Terraform `smoke_fixtures = true` to verify OIDC-authenticated HTTP action delivery.

## Running

```bash
# Offline checks (Go + sdk + demo + mcp + e2e + dashboard)
make check

# Integration tests (Go, sdk, mcp, e2e, and demo in isolated temporary Spanner DBs)
make check-integration

# M5.2 five PoC acceptance checks (real Gemini + real Spanner in a fresh temp DB)
make check-demo

# Deployed Cloud Run + Spanner smoke tests (MVP + M7/M8)
make smoke-deployed
```
