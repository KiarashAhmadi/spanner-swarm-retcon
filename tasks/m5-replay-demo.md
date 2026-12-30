# M5 — Replay and Demo

The [current demo checks](../demo/tests/test_m5_2_demo_acceptance.py) replace the original checks 3 and 5 below with handoff cancellation and refund-row repair (M11), then merge or review of direct edits without drift alerts (M12). The [demo](../demo/README.md) now uses `retcon-mcp` for tracked turns (M13).

- [x] **M5.1 E-commerce support swarm scenario**
  - **Needs:** M1.3, M3.4
  - **Files:** `demo/`
  - **Scope:** Build the proof-of-concept workload from [design.md](../docs/design.md) §8: a prompt-injected email makes Agent #7 grant fake VIP status, propagating via SQL, vector memory, and graph links to 14 downstream agents and 3 refunds (real Gemini calls on the poisoned path, simulated healthy background load per D3).
  - **Done when:** The scenario runs cleanly against Spanner and reproduces the poisoned causal cone alongside healthy background traffic.

- [x] **M5.2 Five PoC demo acceptance checks on real Spanner**
  - **Needs:** M5.1, M3.3, M4.1, Q6 ([resolved decisions](../docs/decisions.md))
  - **Files:** `e2e/`, `infra/`
  - **Scope:** Size the instance from M0.0 for the demo load (with owner approval) and automate the five checks from [design.md](../docs/design.md) §8:
    1. Containment finishes in under a second while healthy throughput stays flat.
    2. An agent paused mid-thought is rejected when it tries to commit.
    3. Two escrowed refunds are cancelled; one already-sent refund goes to compensation.
    4. Poisoned rows are restored exactly; a human's overlapping edit goes to review instead of being overwritten.
    5. A rogue direct write is caught by the drift detector.
  - **Done when:** The automated end-to-end run passes all five checks on a real Cloud Spanner instance.

- [x] **M5.4 Healing replay**
  - **Needs:** M3.2
  - **Files:** `controlplane/internal/replay/`, `controlplane/internal/api/replay.go`
  - **Scope:** Re-queue legitimate affected work (such as a real customer ticket) so agents re-execute it against current clean data. Last v1 task (D6); the M5.2 demo checks do not depend on it.
  - **Done when:** A test shows re-queued legitimate work executes against clean current state and commits new clean lineage.

## Deferred past MVP: don't start

- [ ] **M5.3 Forensic replay**
  - **Needs:** M3.2, owner go-ahead
  - **Files:** `controlplane/internal/replay/`
  - **Scope:** Re-run an affected agent step against its original MVCC snapshot using the recorded snapshot read timestamp (D6) with poisoned facts removed to inspect whether it would have acted differently. Work out how to re-run a Python agent step since the control plane is Go and neither side calls the other (D4).
  - **Done when:** A test replays a contaminated step against its historical snapshot minus poison and reports the counterfactual result without mutating live business tables.
