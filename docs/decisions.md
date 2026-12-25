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
