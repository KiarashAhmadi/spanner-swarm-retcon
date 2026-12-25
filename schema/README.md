# Schema

This directory holds the Cloud Spanner DDL that serves as the sole contract between the Go control plane (`controlplane/`) and the Python agent SDK (`sdk/`) (D4).

- Migrations live in `migrations/` (`0001_<name>.sql`, `0002_<name>.sql`, ...) and are applied in lexical order in a single create-database operation.
- Statements are `;`-separated with `--` line comments; `${DATABASE}` is substituted with the target database ID by the migration loader.
- Golden row-key encoding vectors live in [rowkey_vectors.json](rowkey_vectors.json) and are verified by both Go and Python unit tests.
- Any migration added or changed here must update this README and affected Go and Python code in the same commit.

## Row Key Encoding (`rowkey_vectors.json`)

`RowKey` is a compact JSON array of primary-key parts encoded as strings in primary-key ordinal order (e.g. `["c42"]`, `["42","a"]`), supporting `STRING` and `INT64` primary-key columns, with no extra whitespace and no HTML escaping.

## Migration `0001_retcon_core.sql`

### Database Options

- **`ALTER DATABASE` (`version_retention_period = '7d'`)**: Retains 7 days of MVCC version history for surgical pre-image undo.

### Tables, Indexes, and Queues

- **`AgentSteps`**: One row per committed step (`StepId`, `AgentId`, `RunId`, `TurnSeq`, `Kind`, `PrevStepId`, `SnapshotTs`, `CommitTs`, `Status`, `IncidentId`, `QuarantinedAt`). Enforces `StepKindCheck` (`AGENT`, `HUMAN`, `RETCON`, `IMPORT`) and `StepStatusCheck` (`CLEAN`, `QUARANTINED`).
  - `AgentStepsByConversation` (`UNIQUE` on `(AgentId, RunId, TurnSeq)`): Resumes an agent conversation's last turn and enforces sequential turn numbering.
  - `AgentStepsByIncident` (`NULL_FILTERED` on `(IncidentId)`): Lists steps quarantined by an incident.
- **`RowWrites`** (interleaved in `AgentSteps`, `ON DELETE NO ACTION`): Every business-table row written by a step (`StepId`, `TableName`, `RowKey`, `Op`, `CommitTs`).
  - `RowWritesByRow` (`(TableName, RowKey, CommitTs) STORING (Op)`): Supports row-carry contamination checks, undo planning, and drift verification.
- **`StepInputs`**: Causal edges `SourceStepId -> StepId` (`SourceStepId`, `StepId`, `Kind`, `TableName`, `RowKey`, `SnapshotTs`). `Kind` is `READ`, `TURN`, or `HANDOFF`. `SourceStepId` is `'untracked'` if a read row had no `RetconStepId`. Stores IDs and timestamps only (I10).
  - `StepInputsByRow` (`(TableName, RowKey, SnapshotTs)`): Finds readers of a poisoned row in `[PoisonTs, RestoredTs)` even after clean partial updates overwrite `RetconStepId`.
  - `StepInputsByStep` (`(StepId)`): Looks up inputs for a given step.
- **`StepScopes`** (interleaved in `AgentSteps`, `ON DELETE NO ACTION`): Recorded query scopes (`StepId`, `ScopeSeq`, `TableName`, `Kind`, `Filters`, `RowLimit`, `SnapshotTs`) for `GET`, `QUERY`, `AGGREGATE`, `VECTOR`, and `SQL` reads.
- **`Handoffs`**: Durable inter-agent messages (`HandoffId`, `StepId`, `ToAgent`, `Payload`, `Status`, `ConsumedByStepId`, `ReplayOf`, `IncidentId`, `CreatedAt`). `Status` is `QUEUED`, `CONSUMED`, or `CANCELLED`.
  - `HandoffsByStep` (`(StepId)`): Lists handoffs sent by a step.
  - `HandoffsByConsumer` (`NULL_FILTERED` on `(ConsumedByStepId)`): Finds handoffs consumed by contaminated steps for healing replay.
  - `HandoffsByReplayOf` (`UNIQUE NULL_FILTERED` on `(ReplayOf)`): Makes healing replay idempotent.
- **`HandoffQueue`** (`CREATE QUEUE`, interleaved in `Handoffs`, `ON DELETE CASCADE`): Spanner queue carrying lightweight delivery metadata (`{"to_agent": "..."}`) for `Handoffs`. Deleting a row atomically cancels or acks delivery.
- **`EscrowPolicies`**: Hold windows per external action type (`ActionType`, `RiskTier`, `HoldSeconds`). `RiskTier` is `LOW`, `MEDIUM`, or `HIGH`.
- **`Actions`**: Durable external side-effect requests (`ActionId`, `StepId`, `ActionType`, `Payload`, `Status`, `HoldUntil`, `SendingAt`, `SentAt`, `IncidentId`, `CreatedAt`). `ActionId` also serves as the external idempotency key. `Status` is `PENDING`, `SENDING`, `SENT`, `CANCELLED`, or `COMPENSATION_REQUIRED`.
  - `ActionsByStep` (`(StepId)`): Finds actions produced by a step during containment.
  - `ActionsByStatus` (`(Status, SendingAt)`): Supports crash recovery scans for actions stuck in `SENDING`.
- **`ActionQueue`** (`CREATE QUEUE`, interleaved in `Actions`, `ON DELETE CASCADE`): Spanner queue carrying lightweight dispatch metadata (`{"action_type": "..."}`) with delivery delayed until `HoldUntil`.
- **`Incidents`**: Recovery incident state machine (`IncidentId`, `FlaggedStepId`, `Reason`, `FlaggedBy`, `Phase`, `Sweeps`, `CreatedAt`, `ContainedAt`, `ResolvedAt`). `Phase` is `FLAGGED`, `CONTAINING`, `CONTAINED`, `RESOLVING`, `REVIEW`, or `RESOLVED`.
  - `IncidentsByStep` (`UNIQUE` on `(FlaggedStepId)`): Ensures flagging the same step twice is idempotent.
- **`QuarantinedRows`**: Active/historical poison intervals `[PoisonTs, RestoredTs)` per `(TableName, RowKey, IncidentId)`.
  - `QuarantinedRowsByIncident` (`(IncidentId)`): Lists rows quarantined by an incident.
- **`ReviewItems`**: Human review queue for overlapping edits (`OVERLAP`), healthy edits on poisoned inserts (`EDITED_INSERT`), or expired MVCC retention (`RETENTION_EXPIRED`) with 3-way images (`BaseImage`, `PoisonImage`, `CurrentImage`), `Status` (`OPEN`, `RESOLVED`), and `Choice` (`keep_current`, `restore_base`).
- **`DriftEvents`**: Rogue writes detected by the change-stream drift detector without a matching `RowWrites` record (`TableName`, `RowKey`, `CommitTs`, `ModType`, `ServerTransactionId`, `DetectedAt`).
- **`StreamPartitions`**: Change-stream reader partition checkpointing (`StreamName`, `PartitionToken`, `ParentTokens`, `StartTs`, `Watermark`, `State` in `CREATED`, `RUNNING`, `FINISHED`).

### Property Graph

- **`RetconGraph`**: Property graph over `AgentSteps` (`Step`), `RowWrites` (`WrittenRow`), `Handoffs` (`Handoff`), and `Actions` (`Action`) connected by `StepInputs` (`Fed`), `RowWrites` (`Wrote`), `Handoffs` (`SentHandoff`), and `Actions` (`QueuedAction`).

## Migration `0002_support_swarm.sql`

### Business Tables and Indexes

Every business table carries `RetconStepId STRING(36)` and `RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)` (D2) so Go and Python discover them dynamically from `INFORMATION_SCHEMA`.

- **`Customers`** (`CustomerId`, `Name`, `Email`, `Tier`, `Notes`, tracking columns).
- **`CustomerLinks`** (`CustomerId`, `LinkedCustomerId`, `Relation`, tracking columns); index `CustomerLinksByCustomer(CustomerId)`.
- **`Tickets`** (`TicketId`, `CustomerId`, `Subject`, `Body`, `Status`, `Resolution`, tracking columns); index `TicketsByCustomer(CustomerId)`.
- **`Orders`** (`OrderId`, `CustomerId`, `AmountCents`, `DiscountPct`, `Status`, tracking columns); index `OrdersByCustomer(CustomerId)`.
- **`Refunds`** (`RefundId`, `OrderId`, `CustomerId`, `AmountCents`, `Status`, tracking columns); index `RefundsByCustomer(CustomerId)`.
- **`AgentMemory`** (`MemoryId`, `CustomerId`, `AgentId`, `Content`, `Embedding ARRAY<FLOAT32>(vector_length=>768)`, tracking columns); index `AgentMemoryByCustomer(CustomerId)`. Vector search uses exact KNN via `COSINE_DISTANCE` (no vector index).

### Property Graph

- **`SupportGraph`**: Property graph with `Customers` (`Customer`) nodes and `CustomerLinks` (`LinkedTo`) edges.

### Change Stream

- **`RetconChanges`**: Watches all 6 business tables (`Customers`, `CustomerLinks`, `Tickets`, `Orders`, `Refunds`, `AgentMemory`) plus recovery tables (`Incidents`, `Actions`, `ReviewItems`, `QuarantinedRows`) with `retention_period = '7d'` and `value_capture_type = 'NEW_ROW_AND_OLD_VALUES'`. Intentionally excludes `StreamPartitions` and `DriftEvents` to prevent a self-feeding loop.
