# Schema

This directory holds the core Cloud Spanner DDL that serves as the sole contract between the Go control plane (`controlplane/`) and the Python engine in `retcon-mcp` (`mcp/src/retcon_mcp/_internal/`, [D38](../docs/decisions.md); D4). Domain schemas live outside `schema/`. Load [support_swarm.sql](../demo/schema/support_swarm.sql) after the core migration for the e-commerce demo, then [support_portal.sql](../demo/schema/support_portal.sql) for the Cloud Support Portal. The portal adds four tracked tables and an untracked `portal` schema. Core integration tests use [generic_fixture.sql](../controlplane/internal/testdb/testdata/generic_fixture.sql) instead.

- Core migrations live in `migrations/` (`0001_<name>.sql`, ...) and are applied in lexical order in a single create-database operation (optionally alongside workload DDL passed via `migrate.CreateDatabaseWithExtraDDL` / `withdb --extra-ddl`).
- Statements are `;`-separated with `--` line comments; `${DATABASE}` is substituted with the target database ID by the migration loader.
- Shared golden test vectors live in [rowkey_vectors.json](rowkey_vectors.json) (7 PK types) and are verified by both Go and Python unit tests.
- Any migration added or changed here must update this README and affected Go and Python code in the same commit. Keep [core_schema.sql](../controlplane/internal/migrate/core_schema.sql) byte-identical to [0001_retcon_core.sql](migrations/0001_retcon_core.sql) for the self-contained control-plane build (`TestEmbeddedCoreSchemaMatchesMigration`).

> **Upgrading pre-M11.5 databases:** Fresh installs omit the retired external-action objects ([D34, D35](../docs/decisions.md)). Existing databases keep them until dropped explicitly via `retcon retire-actions --apply` (see [infra/README.md](../infra/README.md#removing-external-actions-m11-cutover-runbook)); `retcon upgrade` stays additive and never drops them.

> **Upgrading pre-M12.4 databases:** Fresh installs omit `RetconChanges`, `retcon.DriftEvents`, `retcon.DriftRules`, and `retcon.StreamPartitions` ([D36, D37](../docs/decisions.md)), while keeping `retcon.Alerts`, `retcon.RetconGraph`, and `version_retention_period`. `retcon upgrade` stays additive and leaves existing streams and drift tables untouched; operators drop them explicitly via SQL after verifying ownership (see [infra/README.md](../infra/README.md#removing-the-drift-detector-m12-cutover-runbook)).

> **M13 gateway cutover:** Moving tracked callers to `retcon-mcp` requires no new DDL or data migration. Stage named queries and caller bindings before switching callers; see the [M13 cutover runbook](../infra/README.md#folding-the-sdk-into-mcp-m13-cutover-runbook).

## Row Key Encoding (`rowkey_vectors.json`)

`RowKey` is a compact JSON array of primary-key parts encoded as canonical strings in primary-key ordinal order (e.g. `["c42"]`, `["42","a"]`), with no extra whitespace and no HTML escaping. All 7 Cloud Spanner scalar primary-key types are supported: `STRING`, `INT64`, `BOOL` (`"true"`/`"false"`), `UUID` (lowercase hyphenated RFC 4122), `DATE` (`YYYY-MM-DD`), `TIMESTAMP` (UTC RFC3339Nano `Z` with trailing fractional zeros and trailing `.` trimmed), and `BYTES` (standard padded RFC 4648 base64, `""` for empty).

[rowkey_vectors.json](rowkey_vectors.json) contains both untyped vectors (no `"types"` field) and typed vectors (with `"types"`, covering all 7 PK types, normalization edge cases, and a 7-column composite key), verified for byte-identical encoding and decoding across Go and Python (see [docs/contracts.md](../docs/contracts.md) §1).

## Namespace & Canonical Table Names (D18)

- Core Retcon tables, indexes, and the property graph live inside the `retcon` named schema (`CREATE SCHEMA retcon`).
- The queue (`retcon_HandoffQueue`, non-interleaved) remains at top level because Cloud Spanner does not currently support queues inside named schemas, nor cross-schema interleaving (see [docs/spanner-notes.md](../docs/spanner-notes.md)). No change stream is created on fresh installs.
- `TableName` columns are `STRING(260)` to store canonical names (`name` for default schema `''`, `schema.name` for named schemas). Only `retcon.Alerts.TableName` is nullable; `retcon.StepInputs.TableName` is `''` for non-`READ` edges.
- `FORCE_INDEX` hints targeting named-schema indexes must wrap the entire `schema.index` name in a single pair of backticks: ``@{FORCE_INDEX=`retcon.RowWritesByRow`}``.

## Migration `0001_retcon_core.sql`

### Database Options & Schema

- **`ALTER DATABASE` (`version_retention_period = '7d'`)**: Retains 7 days of MVCC version history for surgical pre-image undo.
- **`CREATE SCHEMA retcon`**: Isolates all core Retcon metadata objects from customer tables (e.g. a default-schema customer table named `Incidents` coexists cleanly with `retcon.Incidents`).

### Tables, Indexes, and Queues

- **`retcon.AgentSteps`**: One row per committed step (`StepId`, `AgentId`, `RunId`, `TurnSeq`, `Kind`, `PrevStepId`, `SnapshotTs`, `CommitTs`, `Status`, `IncidentId`, `QuarantinedAt`). Enforces `StepKindCheck` (`AGENT`, `HUMAN`, `RETCON`, `IMPORT`) and `StepStatusCheck` (`CLEAN`, `QUARANTINED`).
  - `retcon.AgentStepsByConversation` (`UNIQUE` on `(AgentId, RunId, TurnSeq)`): Resumes an agent conversation's last turn and enforces sequential turn numbering.
  - `retcon.AgentStepsByIncident` (`NULL_FILTERED` on `(IncidentId)`): Lists steps quarantined by an incident.
- **`retcon.RowWrites`** (interleaved in `retcon.AgentSteps`, `ON DELETE NO ACTION`): Every business-table row written by a step (`StepId`, `TableName`, `RowKey`, `Op`, `CommitTs`).
  - `retcon.RowWritesByRow` (`(TableName, RowKey, CommitTs) STORING (Op)`): Supports row-carry contamination checks and undo planning.
- **`retcon.StepInputs`**: Causal edges `SourceStepId -> StepId` (`SourceStepId`, `StepId`, `Kind`, `TableName`, `RowKey`, `SnapshotTs`). `Kind` is `READ`, `TURN`, or `HANDOFF`. `SourceStepId` is `'untracked'` if a read row has no known writer (`RetconStepId` for `INLINE`, `retcon.RowHeads.LastStepId` for `SIDECAR`). Stores IDs and timestamps only (I10).
  - `retcon.StepInputsByRow` (`(TableName, RowKey, SnapshotTs)`): Finds readers of a poisoned row in `[PoisonTs, RestoredTs)` even after clean partial updates overwrite `RetconStepId`.
  - `retcon.StepInputsByStep` (`(StepId)`): Looks up inputs for a given step.
- **`retcon.StepScopes`** (interleaved in `retcon.AgentSteps`, `ON DELETE NO ACTION`): Recorded query scopes (`StepId`, `ScopeSeq`, `TableName`, `Kind`, `Filters`, `RowLimit`, `SnapshotTs`) for `GET`, `QUERY`, `AGGREGATE`, `VECTOR`, and `SQL` reads.
- **`retcon.Handoffs`**: Durable inter-agent messages (`HandoffId`, `StepId`, `ToAgent`, `Payload`, `Status`, `ConsumedByStepId`, `ReplayOf`, `IncidentId`, `CreatedAt`). `Status` is `QUEUED`, `CONSUMED`, or `CANCELLED`.
  - `retcon.HandoffsByStep` (`(StepId)`): Lists handoffs sent by a step.
  - `retcon.HandoffsByConsumer` (`NULL_FILTERED` on `(ConsumedByStepId)`): Finds handoffs consumed by contaminated steps for healing replay.
  - `retcon.HandoffsByReplayOf` (`UNIQUE NULL_FILTERED` on `(ReplayOf)`): Makes healing replay idempotent.
- **`retcon_HandoffQueue`** (top-level non-interleaved `CREATE QUEUE`): Spanner queue carrying lightweight delivery metadata (`{"to_agent": "..."}`) for `retcon.Handoffs`. Received via `RECEIVE_retcon_HandoffQueue(...)`; kept in sync transactionally via `Send`/`Ack`.
- **`retcon.Incidents`**: Recovery incident state machine (`IncidentId`, `FlaggedStepId`, `Reason`, `FlaggedBy`, `Phase`, `Sweeps`, `CreatedAt`, `ContainedAt`, `ResolvedAt`). `Phase` is `FLAGGED`, `CONTAINING`, `CONTAINED`, `RESOLVING`, `REVIEW`, or `RESOLVED`.
  - `retcon.IncidentsByStep` (`UNIQUE` on `(FlaggedStepId)`): Ensures flagging the same step twice is idempotent.
- **`retcon.QuarantinedRows`**: Active/historical poison intervals `[PoisonTs, RestoredTs)` per `(TableName, RowKey, IncidentId)`.
  - `retcon.QuarantinedRowsByIncident` (`(IncidentId)`): Lists rows quarantined by an incident.
- **`retcon.ReviewItems`**: Human review queue for overlapping edits (`OVERLAP`), healthy edits on poisoned inserts (`EDITED_INSERT`), expired MVCC retention (`RETENTION_EXPIRED`), blocked parent deletes with live referencing child rows (`REFERENTIAL_CONFLICT`, D19), policy-mandated review (`POLICY_REVIEW`), or `CHECK` constraint failures during policy apply (`CONSTRAINT_VIOLATION`) with 3-way images (`BaseImage`, `PoisonImage`, `CurrentImage`), `Status` (`OPEN`, `RESOLVED`), and `Choice` (`keep_current`, `restore_base`, `apply_policy`).
- **`retcon.TrackedTables`**: Opt-in tracking registry (`TableName`, `TrackingMode` in `INLINE` | `SIDECAR`, `AttachedAt`). Merged during catalog discovery with any remaining non-`retcon` base table carrying `RetconStepId` (treated as `INLINE`).
- **`retcon.RowHeads`**: Sidecar per-row head lineage table (`TableName`, `RowKey`, `LastStepId`, `LastCommitTs`) backing zero-touch `SIDECAR` tables (customer tables with zero added tracking columns). Atomically upserted on `INSERT`/`UPDATE` and deleted on `DELETE` inside the same `ReadWriteTransaction` as the business write (I1); batch-read at the turn's exact `snapshot_ts` on reads (absent rows default to `'untracked'`). On `PlanNoop` or `keep_current` restamps, only `retcon.RowHeads` is updated so the customer table is not mutated.
- **`retcon.TablePolicies`**: Per-table recovery policies (`TableName`, `Policy`, `DeltaColumns`, `ReversalConfig`, `UpdatedAt`). Enforces `TablePolicyCheck` (`MVCC_RESTORE`, `APPEND_REVERSAL`, `DELTA_RECONCILE`, `REVIEW_ALWAYS`, `READ_ONLY_TRACKED`).
- **`retcon.Alerts`**: Idempotent high-priority operational alerts (`AlertId`, `Kind`, `Severity`, `TableName`, `RowKey`, `CommitTs`, `IncidentId`, `StepId`, `TransactionTag`, `Source`, `Detail`, `NotifiedAt`, `CreatedAt`). `AlertId` is a deterministic hash so re-detection is idempotent; `Kind` is `GUARD_BREACH` (plus historical pre-M12 `QUARANTINED_ROW_MUTATED_EXTERNALLY`).
- **`retcon.GuardRules`**: Scheduled Spanner SQL invariant rules (`RuleName`, `Query`, `IntervalSeconds`, `Mode`, `AlertChannels`, `Enabled`, `LastRunAt`). `Query` returns a `StepId` column; `Mode` is `CONTAIN` or `PREVIEW`.
- **`retcon.GuardTriggers`**: Deduplication log for guardrail triggers (`Source`, `DedupeKey`, `StepId`, `Mode`, `IncidentId`, `FiredAt`), keyed by `(Source, DedupeKey)`.
- **`retcon.PendingTurns`**: Durable in-flight MCP turn state (D31; not causal lineage). Stores `TurnId`, `Principal` (`'local'` when auth is disabled), `AgentId`, `RunId`, `TurnSeq`, `Kind`, `PrevStepId`, pre-allocated `StepId` (for idempotent commit), `Status` (`OPEN` | `COMMITTED`, enforced by `PendingTurnStatusCheck`), compact JSON `State` (cleared to `'{}'` on commit), optimistic concurrency `Version`, `CreatedAt`, `UpdatedAt`, and `ExpiresAt`. `ExpiresAt` limits use of `OPEN` turns. The owner can retry `commit_turn` on a `COMMITTED` row even after `ExpiresAt`, returning its `StepId` and `UpdatedAt` as the commit timestamp. The separate `ROW DELETION POLICY (OLDER_THAN(CreatedAt, INTERVAL 1 DAY))` makes rows eligible for automatic cleanup.
- **`retcon.NamedQueries`**: Operator-registered parameterized SQL/GQL queries exposed by `retcon-mcp` as `run_<name>` (`QueryName`, `Description`, `Statement`, `Params`, `Sources`, `MaxRows`, `Enabled`; D32).

### Property Graph

- **`retcon.RetconGraph`**: Property graph over `retcon.AgentSteps` (`Step`), `retcon.RowWrites` (`WrittenRow`), and `retcon.Handoffs` (`Handoff`) connected by `retcon.StepInputs` (`Fed`), `retcon.RowWrites` (`Wrote`), and `retcon.Handoffs` (`SentHandoff`).
