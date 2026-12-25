# M1 — SDK and Lineage

- [ ] **M1.1 Snapshot reader and query-scope capture**
  - **Needs:** M0.2, Q3 ([open-questions.md](../docs/open-questions.md))
  - **Files:** `sdk/src/retcon/reader.py`
  - **Scope:** Read from one consistent Spanner snapshot, record every row's source step ID plus the queried scope, and reject unbounded global aggregates.
  - **Done when:** Tests naming I3, I10, and I11 pass and verify single-snapshot reads, ID/scope-only lineage capture, and aggregate rejection.

- [ ] **M1.2 Quarantine-gated transactional commit**
  - **Needs:** M1.1
  - **Files:** `sdk/src/retcon/committer.py`
  - **Scope:** Inside one read-write transaction, check quarantine first, then write business rows, lineage rows, handoffs, and queued actions together (writing `PENDING_COMMIT_TIMESTAMP()` last; see [spanner-notes.md](../docs/spanner-notes.md)).
  - **Done when:** Tests naming I1 and I2 pass and verify atomic lineage writes and commit rejection when any read input is quarantined.

- [ ] **M1.3 Agent turn chaining**
  - **Needs:** M1.2
  - **Files:** `sdk/`
  - **Scope:** Link each agent turn to the agent's previous turn so conversation-carried state stays in the causal graph.
  - **Done when:** A test shows that flagging an earlier turn puts the agent's subsequent turns in the blast radius.

- [ ] **M1.4 Blast-radius query over the lineage graph**
  - **Needs:** M0.2
  - **Files:** `controlplane/internal/lineage/`
  - **Scope:** Query the Spanner Property Graph forward from a flagged step to enumerate all contaminated steps, rows, handoffs, and pending actions.
  - **Done when:** A test on a fixture graph with branches and shared descendants returns the exact expected set of steps, rows, handoffs, and actions.
