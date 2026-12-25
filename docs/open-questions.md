# Open Questions

Agents must **not** answer these themselves. Ask the owner, then record the answer in [decisions.md](decisions.md) and remove or mark it resolved here.

## Q1 — Is replay in v1 or v2?

- **Why it matters:** [design.md](design.md) §9.4 leaves forensic and healing replay open. Knowing whether they are in scope for v1 determines whether M5.3 and M5.4 are required before the PoC is considered done.
- **Suggestion:** Implement replay after the five PoC demo checks pass, or explicitly defer to v2.
- **Blocks:** M5.3, M5.4

## Q2 — How do the coordinator's own writes appear in lineage?

- **Why it matters:** Restoring a row during resolution is a write that does not go through the agent SDK. Without a recorded step ID, the drift detector would flag Retcon's own recovery writes as rogue drift.
- **Suggestion:** Record each restore as a step authored by a reserved `retcon` agent.
- **Blocks:** M0.1

## Q3 — What does an agent see when it reads a quarantined row?

- **Why it matters:** The design rejects a commit that depends on quarantined data, but does not specify whether the read phase hides quarantined rows, fails immediately, or returns them and lets commit reject.
- **Suggestion:** Fail the read early with a clear error, and keep the in-transaction commit check as the strict guarantee.
- **Blocks:** M1.1

## Q4 — Which version is the pre-image when several contaminated steps wrote the same row?

- **Why it matters:** The design says "just before the poisoned commit", which is ambiguous when multiple contaminated steps updated the same row, possibly with healthy writes interleaved.
- **Suggestion:** Use the version just before the earliest contaminated write, and treat any healthy writes that landed in between as overlapping edits (subject to I7).
- **Blocks:** M3.2

## Q5 — What if quarantine lands while the dispatcher is already sending?

- **Why it matters:** Spanner queue delivery is at least once, and a received message can still be deleted before ack. Without an atomic handoff point, an external side effect could race with quarantine.
- **Suggestion:** Before calling the external API, the dispatcher checks quarantine, marks the action as `sending`, and acks the queue message in one transaction; anything quarantined after that point goes to compensation. A crash between marking `sending` and the external call then requires an idempotency key.
- **Blocks:** M3.4

## Q6 — Which GCP project, Spanner instance size, and budget should be used for real Spanner?

- **Why it matters:** The emulator runs a single read-write transaction at a time in memory, so the demo's containment latency and steady-throughput claims can only be verified on a real Cloud Spanner instance.
- **Suggestion:** Confirm the target GCP project, edition (Enterprise or Enterprise Plus for queues), compute capacity, and teardown policy before provisioning anything.
- **Blocks:** M5.2
