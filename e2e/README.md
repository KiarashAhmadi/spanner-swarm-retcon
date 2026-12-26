# End-to-End Tests (`retcon-e2e`)

Cross-component verification tests exercising the Python `retcon` SDK, the `retcon-demo` support swarm workload, and the three Go control plane binaries (`coordinator`, `dispatcher`, `detector`) together against a real Cloud Spanner instance.

## Test Suites

- `tests/test_offline.py` — Offline unit tests for `FakePaymentServer` (POST + `Idempotency-Key` recording) and M5.2 metrics reporting. Runs in `make check`.
- `tests/test_m2_2_commit_gate_race.py` (`@pytest.mark.integration`) — **M2.2** mid-thought commit-gate race tests covering **I2** (Ordering A: agent paused between read and commit gets `QuarantinedError` when quarantine lands first) and **I5** (Ordering B: staggered mid-thought agents committing just before quarantine reaches their source row are caught by containment's strong-read sweep before `CONTAINED`). Runs in `make check-integration`.
- `tests/test_multi_run_isolation.py` (`@pytest.mark.integration`) — Runs the scripted scenario twice in the same database with Run 1's `agent-07` flagged/quarantined in between, verifying Run 2 starts fresh conversations and commits cleanly. Runs in `make check-integration`.
- `tests/test_m5_2_demo_acceptance.py` (`@pytest.mark.demo`) — **M5.2** automated verification of all five PoC acceptance checks from [docs/design.md](../docs/design.md) §8 using real Vertex AI Gemini (`gemini-3.8-flash` + `gemini-embedding-001`) and real Cloud Spanner. Runs via `make check-demo`.
- `tests/test_m6_6_core_banking_e2e.py` (`@pytest.mark.integration`) — **M6.6** multi-domain brownfield proof against `schemas/core_banking.sql` (zero `retcon_demo` imports). Creates and drops its own throwaway Spanner database (`rt_bank_*`), runs `retcon inspect` / `retcon attach` (inline `HIDDEN` + additive `SIDECAR` on `ledger.ComplianceTags`), exercises all 7 PK types, colliding default-schema `Actions`, 3-way merge, `OVERLAP` review, `ON DELETE CASCADE` `REFERENTIAL_CONFLICT` protection, escrow cancellation, mid-thought commit gate, drift detection, and the read-only dashboard API (**I1–I7, I9, I10, I12**). Runs in `make check-integration`.
- `tests/test_deployed_smoke.py` (`@pytest.mark.deployed`) — End-to-end smoke test against deployed Cloud Run `coordinator`/`dispatcher`/`detector`, real Cloud Spanner, real Vertex AI Gemini, and BigQuery audit tables (`change_records`, `recovery_events`). Starts no local binaries and never creates or drops a database. Runs via `make smoke-deployed`.

## Running

```bash
# Offline checks (Go + sdk + demo + e2e + dashboard)
make check

# Integration tests (includes M5.1 scripted scenario, M2.2 race tests, & multi-run isolation in one temp DB)
make check-integration

# M5.2 five PoC acceptance checks (real Gemini + real Spanner in a fresh temp DB)
make check-demo

# Deployed Cloud Run + Spanner + BigQuery smoke test
make smoke-deployed
```
