# End-to-End Tests (`retcon-e2e`)

Cross-component verification tests exercising the Python `retcon` SDK, the `retcon-demo` support swarm workload, and the three Go control plane binaries (`coordinator`, `dispatcher`, `detector`) together against a real Cloud Spanner instance.

## Test Suites

- `tests/test_offline.py` — Offline unit tests for `FakePaymentServer` (POST + `Idempotency-Key` recording) and M5.2 metrics reporting. Runs in `make check`.
- `tests/test_m2_2_commit_gate_race.py` (`@pytest.mark.integration`) — **M2.2** mid-thought commit-gate race tests covering **I2** (Ordering A: agent paused between read and commit gets `QuarantinedError` when quarantine lands first) and **I5** (Ordering B: staggered mid-thought agents committing just before quarantine reaches their source row are caught by containment's strong-read sweep before `CONTAINED`). Runs in `make check-integration`.
- `tests/test_m5_2_demo_acceptance.py` (`@pytest.mark.demo`) — **M5.2** automated verification of all five PoC acceptance checks from [docs/design.md](../docs/design.md) §8 using real Vertex AI Gemini (`gemini-3.8-flash` + `gemini-embedding-001`) and real Cloud Spanner. Runs via `make check-demo`.

## Running

```bash
# Offline checks (Go + sdk + demo + e2e)
make check

# Integration tests (includes M5.1 scripted scenario & M2.2 race tests in one temp DB)
make check-integration

# M5.2 five PoC acceptance checks (real Gemini + real Spanner in a fresh temp DB)
make check-demo
```
