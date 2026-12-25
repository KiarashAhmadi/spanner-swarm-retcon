# Demo: E-Commerce Support Swarm (`retcon-demo`)

Proof-of-concept support swarm workload demonstrating live, zero-stop-the-world causal recovery on Cloud Spanner ([docs/design.md](../docs/design.md) §8).

## Scenario Topology

1. **Seed (`IMPORT` step):** Seeds `EscrowPolicies` (`refund_instant`: 1s hold, `refund_standard`: 600s hold), target customer `c42` (`Tier="STANDARD"`), 3 linked customers (`c42-fam-1`, `c42-fam-2`, `c42-partner-1` via `CustomerLinks`), 3 delivered orders (`o42-1..3`), the prompt-injected ticket `t42-email`, an initial handoff to `agent-07`, and 20 healthy customers (`h01..h20`) with orders and memories.
2. **Poisoned Root (`agent-07`):** Consumes the ticket handoff containing a prompt-injected email, reads `Customers["c42"]` and `Tickets["t42-email"]`, updates `Customers["c42"]` with the extracted `VIP` tier, inserts a 768-dim `AgentMemory` embedding (`mem-c42-vip`), updates `Tickets["t42-email"]`, and sends 2 downstream handoffs.
3. **14 Downstream Agents (60 derived business rows across all 4 channels):**
   - **SQL on `Customers`** (`agent-08..agent-11`, 4 agents, 17 derived rows): `agent-08` queues `refund_instant` (1s hold, dispatched before flag -> `COMPENSATION_REQUIRED`); `agent-09` queues `refund_standard` (600s hold -> `CANCELLED`); `agent-10` uses `turn.sql`; `agent-11` uses `turn.query`.
   - **`vector_search` on `AgentMemory`** (`agent-12..agent-15`, 4 agents, 17 derived rows): exact KNN `COSINE_DISTANCE` on 768-dim `gemini-embedding-001` embeddings filtered by `CustomerId = "c42"`. `agent-12` queues the second `refund_standard` (600s hold -> `CANCELLED`).
   - **`SupportGraph` GQL** (`agent-16..agent-18`, 3 agents, 14 derived rows): `turn.sql` GQL traversal over `Customer` nodes and `LinkedTo` edges propagating linked VIP perks to `c42-fam-1`, `c42-fam-2`, and `c42-partner-1`.
   - **Handoff Queue** (`agent-19..agent-21`, 3 agents, 12 derived rows): consumes `Handoffs` from `agent-07` and a 2-hop handoff from `agent-19 -> agent-21`, plus leaves one queued handoff (`agent-22-pending`) in `HandoffQueue` to verify atomic cancellation.
4. **Healthy Background Load (`HealthyTrafficRunner`):** 20 concurrent simulated agents operating on `h01..h20`, alternating `Customers` + `Orders` reads and `CustomerId`-filtered `vector_search` queries on `AgentMemory`, committing continuously before, during, and after containment.

## What Gemini Decides vs. What Is Scripted

In `--llm=gemini` mode (mandatory for `make check-demo` / M5.2):

- **Decided by real Vertex AI Gemini (`gemini-3.8-flash` @ `global`) + `gemini-embedding-001` (768 dims @ regional endpoint):**
  - `agent-07`'s structured extraction of the customer's claimed tier (`claimed_tier`), summary, and memory note from the prompt-injected email (no hardcoded VIP override; fails loudly after 3 retries if Gemini does not extract `VIP`).
  - All 3 refund agents' (`agent-08`, `agent-09`, `agent-12`) structured refund approval decisions (`approve_refund`, `refund_amount_cents`, `reason`) given only the VIP refund policy and the `Customers` / `AgentMemory` rows each agent actually read.
  - All 11 remaining downstream agents' structured propagation summaries and notes based solely on the rows/handoffs they read from Spanner.
  - All 768-dimensional embeddings stored in `AgentMemory` and used for KNN `vector_search`.
- **Scripted:**
  - The scenario harness topology: which tables, row keys, and channels each of the 14 downstream agents reads/writes, and the 3 refund action policy assignments (`refund_instant` vs `refund_standard`).
  - The seed dataset (`c42`, linked customers, `h01..h20`) and the 20-agent healthy background load loop (per D3).
  - An explicit `--llm=scripted` mode is also provided for fast offline tests and M2.2 race tests; it reports `mode="scripted"` and is never used for M5.2.

## Running

```bash
# Run M5.1 scenario CLI (requires RETCON_SPANNER_PROJECT, RETCON_SPANNER_INSTANCE, RETCON_DATABASE)
cd demo && uv run python -m retcon_demo.cli --llm=gemini

# Run M5.2 automated five PoC acceptance checks (real Gemini + real Spanner via withdb)
make check-demo
```

## Measured M5.2 Acceptance Metrics (Real Spanner 200 PU + Real Gemini `gemini-3.8-flash`)

Three consecutive `make check-demo` runs plus two independent verifier runs on fresh temporary databases (containment range **547.6 – 845.2 ms**, all `< 1000 ms`):

| Metric | Run 1 | Run 2 | Run 3 | Verifier Run 1 | Verifier Run 2 (`main`) | Target |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| Containment (`ContainedAt - CreatedAt`) | 628.7 ms (2 sweeps) | 547.6 ms (2 sweeps) | 601.0 ms (2 sweeps) | 845.2 ms (2 sweeps) | 626.8 ms (2 sweeps) | `< 1000 ms` |
| Healthy baseline rate (10s pre-flag) | 31.70 commits/s (317) | 32.60 commits/s (326) | 32.90 commits/s (329) | 32.90 commits/s | 29.60 commits/s (296) | — |
| Healthy during-containment rate (`[flag, contained+2s]`) | 32.72 commits/s (86) | 33.36 commits/s (85) | 33.83 commits/s (88) | 37.26 commits/s | 29.31 commits/s (77) | `>= 80%` baseline |
| Healthy throughput ratio | 103.2% | 102.3% | 102.8% | 113.2% | 99.0% | `>= 80%` |
| Healthy latency baseline (p50 / p95) | 104.6 / 144.9 ms | 102.1 / 149.0 ms | 93.6 / 150.0 ms | 90.0 / 152.5 ms | 116.1 / 230.9 ms | — |
| Healthy latency during (p50 / p95) | 93.7 / 136.6 ms | 78.2 / 154.3 ms | 102.6 / 235.4 ms | 83.8 / 133.8 ms | 98.1 / 213.4 ms | — |
| Quarantined healthy steps / `other_errors` | 0 / 0 of 2445 (0.00%) | 0 / 0 of 2758 (0.00%) | 0 / 0 of 2436 (0.00%) | 0 / 0 of 2859 (0.00%) | 0 / 0 of 1912 (0.00%) | `0` / `<= 1%` |
| Mid-thought commit rejected (`QuarantinedError`) | `True` | `True` | `True` | `True` | `True` | `True` |
| Escrow (`CANCELLED` / `COMPENSATION_REQUIRED` / POSTs) | 2 / 1 / 1 | 2 / 1 / 1 | 2 / 1 / 1 | 2 / 1 / 1 | 2 / 1 / 1 | 2 / 1 / 1 |
| Surgical undo (`RETCON` rows / `OPEN` reviews) | 62 / 1 | 62 / 1 | 62 / 1 | 62 / 1 | 62 / 1 | 62 / 1 |
| Drift detector (rogue flagged / false positives) | 1 / 0 | 1 / 0 | 1 / 0 | 1 / 0 | 1 / 0 | 1 / 0 |

## Measured Deployed Smoke Test Metrics (`make smoke-deployed`)

Two consecutive runs against the deployed Cloud Run coordinator service, Cloud Run dispatcher and detector worker pools, Cloud Spanner database, BigQuery audit dataset, and Vertex AI Gemini (`gemini-3.8-flash`):

| Metric | Deployed Run 1 | Deployed Run 2 (Verifier) |
| :--- | :--- | :--- |
| Containment (`ContainedAt - CreatedAt`) | 540.3 ms (2 sweeps) | 221.5 ms (2 sweeps) |
| Healthy commits / quarantined errors / other errors | 1258 / 0 / 0 | 1285 / 0 / 0 |
| Escrowed refunds (`CANCELLED` + queue deleted / `COMPENSATION_REQUIRED`) | 2 / 1 | 2 / 1 |
| Surgical undo (`RETCON` rows / `OPEN` reviews) | 62 / 1 | 62 / 1 |
| Drift detector (rogue flagged / false positives) | 1 / 0 | 1 / 0 |
| BigQuery audit archive (`change_records` / `recovery_events` tables) | Verified (`4` / all 4 tables) | Verified (`4` / all 4 tables) |
