# Invariants

These rules come from [design.md](design.md) and must hold in every change. Each invariant requires a test that names its ID; update the **Test** column in the same commit that adds the test.

| ID | Rule | Test |
| :--- | :--- | :--- |
| I1 | Lineage is written in the same transaction as the data it describes. | none yet |
| I2 | A commit fails if anything it read is quarantined. The check runs inside the commit transaction. | none yet |
| I3 | No LLM call happens inside a Spanner transaction. | none yet |
| I4 | Quarantining a step and deleting its pending queue messages happen in one transaction. | `TestI4_I5_I6_ContainmentActionsHandoffsAndMidSweepCommit` (`controlplane/internal/contain/contain_test.go`), `TestI4_I6_ContainmentAtomicQueueDeleteAndHealthyIsolation` (`controlplane/internal/contain/contain_integration_test.go`) |
| I5 | Containment ends only when a sweep using a strong read finds nothing new. | `TestI4_I5_I6_ContainmentActionsHandoffsAndMidSweepCommit` (`controlplane/internal/contain/contain_test.go`), `TestI5_ContainmentCatchesMidSweepCommitOnStrongRead` (`controlplane/internal/contain/contain_integration_test.go`) |
| I6 | Recovery changes nothing outside the contaminated set. | `TestM1_4_I6_BlastRadius_BranchesSharedDescendantsAndHealthyIsolation` (`controlplane/internal/lineage/lineage_integration_test.go`), `TestI4_I6_ContainmentAtomicQueueDeleteAndHealthyIsolation` (`controlplane/internal/contain/contain_integration_test.go`) |
| I7 | A healthy edit on top of poisoned data is never silently overwritten: merge if the columns don't overlap, otherwise send it to a person. | none yet |
| I8 | All coordinator state lives in Spanner. A restart at any point resumes correctly. | `TestI8_CrashAfterFirstBatchAndResume` (`controlplane/internal/contain/contain_test.go`), `TestI8_CrashAfterFirstBatchAndResumeFreshCoordinator` (`controlplane/internal/contain/contain_integration_test.go`), `TestI8_CoordinatorHTTP_IncidentsAndResume` (`controlplane/internal/api/api_integration_test.go`) |
| I9 | External actions leave only through the dispatcher, after their hold window, and only if their source step is clean. | none yet |
| I10 | Lineage rows hold IDs, query scope, and timestamps, never copies of payloads. | none yet |
| I11 | Agent tools can't run unbounded global aggregates. | none yet |
| I12 | A dry run shows the full blast radius and changes nothing. | none yet |
