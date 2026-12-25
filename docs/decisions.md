# Decisions

Recorded project decisions. When an item in [open-questions.md](open-questions.md) is answered by the owner, move it here.

| ID | Decision | Decided by | Date |
| :--- | :--- | :--- | :--- |
| D1 | Go for the control plane (coordinator, dispatcher, detector), Python for the agent SDK. | Owner | 2026-12-25 |
| D2 | Business tables may carry two small tracking columns. | Owner ([design.md](design.md) §9) | 2026-12-24 |
| D3 | Real Gemini calls for the poisoned path, simulated agents for background load. | Owner ([design.md](design.md) §9) | 2026-12-24 |
| D4 | The Go and Python sides share only the database schema in `schema/`; neither calls the other. | Scaffold default (owner can change) | 2026-12-25 |
| D5 | No Spanner emulator. Tests and verification run on a real Cloud Spanner instance. | Owner | 2026-12-25 |
| D6 | Healing replay is in v1, as the last task. Forensic replay is deferred to v2. From v1 on, each step records the timestamp of the snapshot it read, so forensic replay can find the original inputs later. | Owner | 2026-12-25 |
| D7 | Coordinator recovery writes (undo restores and replay handoffs) are recorded as steps authored by a reserved `retcon` agent (`Kind = 'RETCON'`), so the drift detector distinguishes them from rogue writes (Q2). | Owner | 2026-12-25 |
| D8 | Reading a quarantined row in the SDK fails early with `QuarantinedError`, while keeping the in-transaction commit check as the strict serializable guarantee (Q3). | Owner | 2026-12-25 |
| D9 | When several contaminated steps updated the same row, undo restores from the MVCC pre-image just before the earliest contaminated write, treating any interleaved or subsequent healthy writes as overlapping edits subject to I7 (Q4). | Owner | 2026-12-25 |
| D10 | Before calling an external API, the escrow dispatcher checks quarantine, marks the action `SENDING`, and acks the queue message in one transaction; anything quarantined after that goes to `COMPENSATION_REQUIRED`, and retries use the action ID as the idempotency key (Q5). | Owner | 2026-12-25 |
| D11 | Tests and demo run on a regional Cloud Spanner Enterprise edition instance at 200 processing units in `europe-west1`; project and instance names live only in local git-ignored `.env` (Q6). | Owner | 2026-12-25 |
| D12 | Deploy a BigQuery audit dataset plus the three Go control-plane binaries on Cloud Run (coordinator as a Cloud Run service; dispatcher and detector as Cloud Run worker pools). | Owner | 2026-12-25 |
| D13 | MVP scope covers M0–M5 including the five PoC demo checks and healing replay; M0.3 (CI), M2.4 (missing-row scope readers), M4.3 (post-retention archive recovery), and M5.3 (forensic replay) are deferred past the MVP. | Owner | 2026-12-25 |
