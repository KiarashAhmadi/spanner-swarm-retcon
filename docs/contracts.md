# Retcon Contracts

Binding shared contract across the Go control plane (`controlplane/`), operator dashboard (`dashboard/`), Python agent SDK (`sdk/`), schema (`schema/`), demo (`demo/`), and end-to-end tests (`e2e/`). Do not deviate without agreement across all affected components.

> **Planned scope change (M11, [D34, D35](decisions.md)):** External actions, escrow, hold rules, action approvals, compensation delivery, `APPEND_REVERSAL` `mode: "ACTION"`, and the Dispatcher are being removed across M11.2–M11.6. Sections below remain binding for current code until their corresponding sub-task removes them. During transition, see [infra/README.md — Removing external actions](../infra/README.md#removing-external-actions-m11-cutover-runbook) for compatibility, stop/go checks, and rollback rules.

## 1. Row Key Encoding

- `RowKey` is a compact JSON array of primary-key parts encoded as canonical strings, in primary-key ordinal order: e.g. `["c42"]`, `["42","a"]`.
- No HTML escaping and no extra whitespace:
  - Go: `json.Encoder` with `SetEscapeHTML(false)` (trimmed of trailing newline).
  - Python: `json.dumps(parts, separators=(",", ":"), ensure_ascii=False)`.
- Seven Cloud Spanner scalar primary-key types are supported:

| Spanner PK Type | Canonical String in `RowKey` JSON Array | Go Typed Value | Python Typed Value |
| :--- | :--- | :--- | :--- |
| `STRING` | Raw UTF-8 string | `string` | `str` |
| `INT64` | Base-10 integer string (`"-42"`, `"0"`, `"9007199254740993"`) | `int64` | `int` (non-`bool`) |
| `BOOL` | Lowercase `"true"` or `"false"` | `bool` | `bool` |
| `UUID` | Lowercase canonical 36-char hyphenated RFC 4122 (`"550e8400-e29b-41d4-a716-446655440000"`); typed encoders normalize uppercase, hyphenless, and braced forms | `uuid.UUID` | `uuid.UUID` (accepts `str` or `uuid.UUID`) |
| `DATE` | ISO 8601 `"YYYY-MM-DD"` | `civil.Date` | `datetime.date` (non-`datetime`) |
| `TIMESTAMP` | UTC RFC3339Nano with `Z` suffix; trailing fractional zeros and trailing `.` trimmed (`"2026-12-26T12:00:00Z"`, `"2026-12-26T12:00:00.5Z"`, `"2026-12-26T12:00:00.123456789Z"`). Python explicitly strips trailing zeros and `.` before `Z` (since `DatetimeWithNanoseconds.rfc3339()` emits `.000000Z` on whole seconds). | `time.Time` (UTC) | `DatetimeWithNanoseconds` (UTC) |
| `BYTES` | Standard padded RFC 4648 base64 (`""` for empty bytes, `"3q2+7w=="`) | `[]byte` (raw) | `bytes` (base64-encoded) |

- **Go vs. Python `BYTES` convention (no double-encoding):**
  - **Go:** `[]byte` holds raw bytes (base64-encoded on `RowKey` encode, raw `[]byte` returned by `ParseRowKeyTyped`). When `RowKeyTyped` receives a `string` for `baseType == "BYTES"` (e.g. from Change Stream `mods[].keys` or `GenericColumnValue`), it validates standard padded base64 and emits it directly without double-encoding.
  - **Python:** `google-cloud-spanner` accepts and returns **base64-encoded** `bytes` (e.g. `b"3q2+7w=="`, `b""`). The `retcon` Python SDK follows that exact convention: `BYTES` values are validated base64-encoded `bytes` (or ASCII `str`), validated with `base64.b64decode(v, validate=True)` and canonicalized to `base64.b64encode(raw).decode("ascii")` without double-encoding. `KeySet`, mutations, and query params pass canonical base64 `bytes`.
- Shared golden test vectors live in `schema/rowkey_vectors.json` (7 untyped legacy vectors without `"types"` plus typed vectors with `"types"` covering all 7 PK types, normalization edge cases, and a 7-column composite key) and are tested for both encoding and decoding by Go and Python.

## 2. Business Tables & Multi-Schema Discovery

- A **canonical business table name** is `name` when `TABLE_SCHEMA = ''` (default schema) and `schema.name` for customer named schemas (e.g. `Entities`, `app.Assets`), matching `data_change_record.table_name` emitted by Cloud Spanner change streams.
- When quoting a table name in SQL, quote each `.`-separated segment individually: `` `Entities` `` or `` `app`.`Assets` ``.
- Both Go and Python discover business tables, primary keys, and columns dynamically from `INFORMATION_SCHEMA` (`t.TABLE_TYPE = 'BASE TABLE'` and `TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')`), taking the union of:
  1. All tables registered in `retcon.TrackedTables` (using their declared `TrackingMode`: `INLINE` or `SIDECAR`).
  2. Any remaining base table carrying a `RetconStepId` column (treated as `INLINE`, for zero-config greenfield convenience).
- `INLINE` business tables carry two tracking columns (D2; optional `HIDDEN` on Spanner):
  - `RetconStepId STRING(36)` — last writer step ID.
  - `RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)`.
- `SIDECAR` business tables carry zero tracking columns on the customer table (no `RetconStepId` or `RetconCommitTs` is ever requested in `SELECT`/`ReadRow` or passed in `Insert`/`Update`) and store per-row head lineage in `retcon.RowHeads(TableName, RowKey, LastStepId, LastCommitTs)`:
  - **Writes (I1):** atomically in the same `ReadWriteTransaction` as the business mutation and `retcon.AgentSteps`/`retcon.RowWrites`, `INSERT`/`UPDATE` calls `InsertOrUpdate` on `retcon.RowHeads(TableName, RowKey, LastStepId, LastCommitTs = PENDING_COMMIT_TIMESTAMP())`, and `DELETE` deletes `(TableName, RowKey)` from `retcon.RowHeads`.
  - **Reads:** after reading business rows at `snapshot_ts`, batch-read `LastStepId` from `retcon.RowHeads` at the exact same `snapshot_ts` (absent rows default to `'untracked'`).
- Skip generated columns when reading/restoring. Tracking columns (`RetconStepId`, `RetconCommitTs`) are never counted in column diffs.
- `store.Table` (Go) exposes `Schema`, `RawName`, `Name` (canonical), and `TrackingMode` (`INLINE` | `SIDECAR`), plus referential-integrity topology discovered from `INFORMATION_SCHEMA` (see `docs/spanner-notes.md`): `ParentTable` (canonical schema-qualified `INTERLEAVE IN PARENT` target; `PARENT_TABLE_NAME` is unqualified in Spanner and is prefixed with `TABLE_SCHEMA || '.'` when non-empty), `OnDeleteAction` (`"CASCADE"` | `"NO ACTION"` | `""`), `ForeignKeys` (outgoing FKs resolved via the schema-matched 3-way join across `REFERENTIAL_CONSTRAINTS` and `KEY_COLUMN_USAGE`), and `ReferencingChildren` (incoming `INTERLEAVE` and `FOREIGN_KEY` edges scanned across **all** non-system, non-`retcon` base tables, including untracked tables, with `ChildTracked` indicating whether the child table is in the tracked catalog). `TableSchema` (Python) exposes `schema`, `raw_name`, `name` (canonical), and `tracking_mode`.

## 3. Schema & Migrations

- Core Retcon migrations live in `schema/migrations/*.sql`, applied in lexical order. `schema/migrations/` contains **only** domain-agnostic Retcon metadata DDL (D18); workload/demo schemas live outside `schema/`.
- Statements are `;`-separated with `--` line comments; `${DATABASE}` is replaced by the migration loader with the target database ID.
- Migrations are applied together in a single create-database call (optionally with extra workload DDL files via `migrate.CreateDatabaseWithExtraDDL` / `withdb --extra-ddl`) so tables, indexes, queues, property graphs, and change streams are created in one operation.
- **Namespace & fallback policy (D18, verified in `docs/spanner-notes.md`):**
  - Core tables, indexes, and the property graph live inside the `retcon` named schema (`CREATE SCHEMA retcon`). A customer's default-schema table named `Actions` coexists cleanly with `retcon.Actions`.
  - Queues (`retcon_HandoffQueue`, `retcon_ActionQueue`, non-interleaved) and the change stream (`RetconChanges`) remain at top level because Cloud Spanner does not currently support queues or change streams inside named schemas, nor cross-schema interleaving.
  - `TableName` columns are `STRING(260) NOT NULL` to fit `schema.table` (`128 + 1 + 128`).
  - `FORCE_INDEX` hints for named-schema indexes **must** wrap the entire qualified name in a single pair of backticks: ``@{FORCE_INDEX=`retcon.RowWritesByRow`}`` (keep `<col> IS NOT NULL` predicates on `NULL_FILTERED` indexes).

### `0001_retcon_core.sql`

```sql
ALTER DATABASE `${DATABASE}` SET OPTIONS (version_retention_period = '7d');

CREATE SCHEMA retcon;

CREATE TABLE retcon.AgentSteps (
  StepId STRING(36) NOT NULL,
  AgentId STRING(64) NOT NULL,
  RunId STRING(64) NOT NULL,
  TurnSeq INT64 NOT NULL,
  Kind STRING(16) NOT NULL,            -- AGENT | HUMAN | RETCON | IMPORT
  PrevStepId STRING(36),
  SnapshotTs TIMESTAMP,                -- snapshot the step read (D6)
  CommitTs TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
  Status STRING(16) NOT NULL,          -- CLEAN | QUARANTINED
  IncidentId STRING(36),
  QuarantinedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true),
  CONSTRAINT StepKindCheck CHECK (Kind IN ('AGENT','HUMAN','RETCON','IMPORT')),
  CONSTRAINT StepStatusCheck CHECK (Status IN ('CLEAN','QUARANTINED'))
) PRIMARY KEY (StepId);
CREATE UNIQUE INDEX retcon.AgentStepsByConversation ON retcon.AgentSteps(AgentId, RunId, TurnSeq);
CREATE NULL_FILTERED INDEX retcon.AgentStepsByIncident ON retcon.AgentSteps(IncidentId);

CREATE TABLE retcon.RowWrites (
  StepId STRING(36) NOT NULL,
  TableName STRING(260) NOT NULL,
  RowKey STRING(1024) NOT NULL,
  Op STRING(8) NOT NULL,               -- INSERT | UPDATE | DELETE
  CommitTs TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (StepId, TableName, RowKey), INTERLEAVE IN PARENT retcon.AgentSteps ON DELETE NO ACTION;
CREATE INDEX retcon.RowWritesByRow ON retcon.RowWrites(TableName, RowKey, CommitTs) STORING (Op);

CREATE TABLE retcon.StepInputs (       -- causal edges: SourceStepId fed StepId
  SourceStepId STRING(36) NOT NULL,    -- 'untracked' if the row had no RetconStepId
  StepId STRING(36) NOT NULL,
  Kind STRING(8) NOT NULL,             -- READ | TURN | HANDOFF
  TableName STRING(260) NOT NULL,      -- '' unless READ
  RowKey STRING(1024) NOT NULL,        -- READ: row key; TURN: StepId; HANDOFF: HandoffId
  SnapshotTs TIMESTAMP NOT NULL
) PRIMARY KEY (SourceStepId, StepId, Kind, TableName, RowKey);
CREATE INDEX retcon.StepInputsByRow ON retcon.StepInputs(TableName, RowKey, SnapshotTs);
CREATE INDEX retcon.StepInputsByStep ON retcon.StepInputs(StepId);

CREATE TABLE retcon.StepScopes (
  StepId STRING(36) NOT NULL,
  ScopeSeq INT64 NOT NULL,
  TableName STRING(260) NOT NULL,
  Kind STRING(16) NOT NULL,            -- GET | QUERY | AGGREGATE | VECTOR | SQL
  Filters JSON NOT NULL,               -- equality filters only
  RowLimit INT64,
  SnapshotTs TIMESTAMP NOT NULL
) PRIMARY KEY (StepId, ScopeSeq), INTERLEAVE IN PARENT retcon.AgentSteps ON DELETE NO ACTION;

CREATE TABLE retcon.Handoffs (
  HandoffId STRING(36) NOT NULL,
  StepId STRING(36) NOT NULL,          -- step that sent it
  ToAgent STRING(64) NOT NULL,
  Payload JSON NOT NULL,
  Status STRING(16) NOT NULL,          -- QUEUED | CONSUMED | CANCELLED
  ConsumedByStepId STRING(36),
  ReplayOf STRING(36),
  IncidentId STRING(36),
  CreatedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (HandoffId);
CREATE INDEX retcon.HandoffsByStep ON retcon.Handoffs(StepId);
CREATE NULL_FILTERED INDEX retcon.HandoffsByConsumer ON retcon.Handoffs(ConsumedByStepId);
CREATE UNIQUE NULL_FILTERED INDEX retcon.HandoffsByReplayOf ON retcon.Handoffs(ReplayOf);

CREATE TABLE retcon.EscrowPolicies (
  ActionType STRING(64) NOT NULL,
  RiskTier STRING(16) NOT NULL,        -- LOW | MEDIUM | HIGH
  HoldSeconds INT64 NOT NULL,
  SinkType STRING(16),
  SinkConfig JSON,
  CompensationSinkType STRING(16),
  CompensationSinkConfig JSON,
  HoldRules JSON
) PRIMARY KEY (ActionType);
CREATE TABLE retcon.Actions (
  ActionId STRING(36) NOT NULL,        -- also the idempotency key
  StepId STRING(36) NOT NULL,
  ActionType STRING(64) NOT NULL,
  Payload JSON NOT NULL,
  Status STRING(24) NOT NULL,          -- PENDING | SENDING | SENT | CANCELLED | COMPENSATION_REQUIRED
  HoldUntil TIMESTAMP NOT NULL,
  SendingAt TIMESTAMP OPTIONS (allow_commit_timestamp = true),
  SentAt TIMESTAMP OPTIONS (allow_commit_timestamp = true),
  IncidentId STRING(36),
  CreatedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
  ApprovalStatus STRING(16),
  ApprovedBy STRING(128),
  ApprovedAt TIMESTAMP,
  CompensationStatus STRING(16),
  CompensationSentAt TIMESTAMP,
  CompensationSendingAt TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (ActionId);
CREATE INDEX retcon.ActionsByStep ON retcon.Actions(StepId);
CREATE INDEX retcon.ActionsByStatus ON retcon.Actions(Status, SendingAt);

CREATE TABLE retcon.Incidents (
  IncidentId STRING(36) NOT NULL,
  FlaggedStepId STRING(36) NOT NULL,
  Reason STRING(1024),
  FlaggedBy STRING(128) NOT NULL,
  Phase STRING(16) NOT NULL,           -- FLAGGED | CONTAINING | CONTAINED | RESOLVING | REVIEW | RESOLVED
  Sweeps INT64 NOT NULL,
  CreatedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
  ContainedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true),
  ResolvedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (IncidentId);
CREATE UNIQUE INDEX retcon.IncidentsByStep ON retcon.Incidents(FlaggedStepId);

CREATE TABLE retcon.QuarantinedRows (  -- row is poisoned for snapshots in [PoisonTs, RestoredTs)
  TableName STRING(260) NOT NULL,
  RowKey STRING(1024) NOT NULL,
  IncidentId STRING(36) NOT NULL,
  PoisonTs TIMESTAMP NOT NULL,
  RestoredTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (TableName, RowKey, IncidentId);
CREATE INDEX retcon.QuarantinedRowsByIncident ON retcon.QuarantinedRows(IncidentId);

CREATE TABLE retcon.ReviewItems (
  IncidentId STRING(36) NOT NULL,
  TableName STRING(260) NOT NULL,
  RowKey STRING(1024) NOT NULL,
  Reason STRING(24) NOT NULL,          -- OVERLAP | EDITED_INSERT | RETENTION_EXPIRED | REFERENTIAL_CONFLICT
  ConflictColumns ARRAY<STRING(128)>,
  BaseImage JSON, PoisonImage JSON, CurrentImage JSON,
  Status STRING(16) NOT NULL,          -- OPEN | RESOLVED
  Choice STRING(16),                   -- keep_current | restore_base
  ResolvedBy STRING(128),
  CreatedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
  ResolvedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (IncidentId, TableName, RowKey);

CREATE TABLE retcon.DriftEvents (
  TableName STRING(260) NOT NULL,
  RowKey STRING(1024) NOT NULL,
  CommitTs TIMESTAMP NOT NULL,
  ModType STRING(8) NOT NULL,
  ServerTransactionId STRING(MAX),
  DetectedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
  TransactionTag STRING(64)
) PRIMARY KEY (TableName, RowKey, CommitTs);
CREATE TABLE retcon.StreamPartitions (
  StreamName STRING(128) NOT NULL,
  PartitionToken STRING(MAX) NOT NULL,
  ParentTokens ARRAY<STRING(MAX)>,
  StartTs TIMESTAMP NOT NULL,
  Watermark TIMESTAMP NOT NULL,
  State STRING(16) NOT NULL            -- CREATED | RUNNING | FINISHED
) PRIMARY KEY (StreamName, PartitionToken);

CREATE TABLE retcon.TrackedTables (
  TableName STRING(260) NOT NULL,
  TrackingMode STRING(16) NOT NULL,    -- INLINE | SIDECAR
  AttachedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
  CONSTRAINT TrackedTableModeCheck CHECK (TrackingMode IN ('INLINE','SIDECAR'))
) PRIMARY KEY (TableName);

CREATE TABLE retcon.RowHeads (
  TableName STRING(260) NOT NULL,
  RowKey STRING(1024) NOT NULL,
  LastStepId STRING(36) NOT NULL,
  LastCommitTs TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (TableName, RowKey);

CREATE TABLE retcon.TablePolicies (
  TableName STRING(260) NOT NULL,
  Policy STRING(24) NOT NULL,
  DeltaColumns ARRAY<STRING(128)>,     -- DELTA_RECONCILE
  ReversalConfig JSON,                 -- APPEND_REVERSAL
  UpdatedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
  CONSTRAINT TablePolicyCheck CHECK (Policy IN
    ('MVCC_RESTORE','APPEND_REVERSAL','DELTA_RECONCILE','REVIEW_ALWAYS','READ_ONLY_TRACKED'))
) PRIMARY KEY (TableName);

CREATE TABLE retcon.DriftRules (
  TableName STRING(260) NOT NULL,      -- canonical name or '*'
  TransactionTag STRING(64) NOT NULL,  -- exact tag, or prefix ending in '*'
  Disposition STRING(16) NOT NULL,     -- TRUSTED | DRIFT
  UpdatedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (TableName, TransactionTag);

CREATE TABLE retcon.Alerts (
  AlertId STRING(64) NOT NULL,         -- deterministic hash, so re-detection is idempotent
  Kind STRING(40) NOT NULL,            -- QUARANTINED_ROW_MUTATED_EXTERNALLY | GUARD_BREACH
  Severity STRING(8) NOT NULL,
  TableName STRING(260),
  RowKey STRING(1024),
  CommitTs TIMESTAMP,
  IncidentId STRING(36),
  StepId STRING(36),
  TransactionTag STRING(64),
  Source STRING(128),
  Detail JSON,
  NotifiedAt TIMESTAMP,
  CreatedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (AlertId);

CREATE TABLE retcon.GuardRules (
  RuleName STRING(64) NOT NULL,
  Query STRING(MAX) NOT NULL,          -- must return a StepId column
  IntervalSeconds INT64 NOT NULL,
  Mode STRING(16) NOT NULL,            -- CONTAIN | PREVIEW
  AlertChannels ARRAY<STRING(64)>,
  Enabled BOOL NOT NULL,
  LastRunAt TIMESTAMP
) PRIMARY KEY (RuleName);

CREATE TABLE retcon.GuardTriggers (
  Source STRING(128) NOT NULL,         -- rule name or external source
  DedupeKey STRING(256) NOT NULL,      -- defaults to StepId
  StepId STRING(36) NOT NULL,
  Mode STRING(16) NOT NULL,
  IncidentId STRING(36),
  FiredAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (Source, DedupeKey);

CREATE TABLE retcon.PendingTurns (     -- in-flight MCP turn state (D31); not lineage
  TurnId STRING(36) NOT NULL,
  Principal STRING(320) NOT NULL,      -- verified caller, or 'local' when auth is off
  AgentId STRING(64) NOT NULL,
  RunId STRING(64) NOT NULL,
  TurnSeq INT64 NOT NULL,
  Kind STRING(16) NOT NULL,
  PrevStepId STRING(36),
  StepId STRING(36) NOT NULL,          -- the step this turn commits as (idempotent commit)
  Status STRING(16) NOT NULL,          -- OPEN | COMMITTED
  State STRING(MAX) NOT NULL,          -- JSON text; emptied to '{}' on commit
  Version INT64 NOT NULL,
  CreatedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
  UpdatedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
  ExpiresAt TIMESTAMP NOT NULL,
  CONSTRAINT PendingTurnStatusCheck CHECK (Status IN ('OPEN','COMMITTED'))
) PRIMARY KEY (TurnId),
  ROW DELETION POLICY (OLDER_THAN(CreatedAt, INTERVAL 1 DAY));

CREATE TABLE retcon.NamedQueries (
  QueryName STRING(48) NOT NULL,
  Description STRING(1024),
  Statement STRING(MAX) NOT NULL,      -- SQL or GQL; aggregates are rejected by the SDK
  Params JSON NOT NULL,                -- [{"name","type","required"}]
  Sources JSON NOT NULL,               -- [{"table","key":[...],"step":...}]
  MaxRows INT64 NOT NULL,
  Enabled BOOL NOT NULL
) PRIMARY KEY (QueryName);

-- Top-level non-interleaved queues (kept in sync via transactional Send/Ack).
CREATE QUEUE retcon_HandoffQueue (
  HandoffId STRING(36) NOT NULL,
  Payload JSON NOT NULL                -- {"to_agent": "..."} only
) PRIMARY KEY (HandoffId);
CREATE QUEUE retcon_ActionQueue (
  ActionId STRING(36) NOT NULL,
  Payload JSON NOT NULL                -- {"action_type": "..."} only
) PRIMARY KEY (ActionId);

CREATE PROPERTY GRAPH retcon.RetconGraph
  NODE TABLES (
    retcon.AgentSteps KEY (StepId) LABEL Step PROPERTIES (StepId, AgentId, RunId, Kind, Status, IncidentId, CommitTs),
    retcon.RowWrites AS WrittenRows KEY (StepId, TableName, RowKey) LABEL WrittenRow PROPERTIES (TableName, RowKey, Op, CommitTs),
    retcon.Handoffs KEY (HandoffId) LABEL Handoff PROPERTIES (HandoffId, ToAgent, Status),
    retcon.Actions KEY (ActionId) LABEL Action PROPERTIES (ActionId, ActionType, Status)
  )
  EDGE TABLES (
    retcon.StepInputs AS Fed KEY (SourceStepId, StepId, Kind, TableName, RowKey)
      SOURCE KEY (SourceStepId) REFERENCES AgentSteps (StepId)
      DESTINATION KEY (StepId) REFERENCES AgentSteps (StepId)
      LABEL Fed PROPERTIES (Kind, SnapshotTs),
    retcon.RowWrites AS Wrote KEY (StepId, TableName, RowKey)
      SOURCE KEY (StepId) REFERENCES AgentSteps (StepId)
      DESTINATION KEY (StepId, TableName, RowKey) REFERENCES WrittenRows (StepId, TableName, RowKey)
      LABEL Wrote NO PROPERTIES,
    retcon.Handoffs AS SentHandoff KEY (HandoffId)
      SOURCE KEY (StepId) REFERENCES AgentSteps (StepId)
      DESTINATION KEY (HandoffId) REFERENCES Handoffs (HandoffId)
      LABEL SentHandoff NO PROPERTIES,
    retcon.Actions AS QueuedAction KEY (ActionId)
      SOURCE KEY (StepId) REFERENCES AgentSteps (StepId)
      DESTINATION KEY (ActionId) REFERENCES Actions (ActionId)
      LABEL QueuedAction NO PROPERTIES
  );

-- Top-level change stream; workload attach/fixture DDL extends it with tracked business tables.
CREATE CHANGE STREAM RetconChanges
  FOR retcon.Incidents, retcon.Actions, retcon.ReviewItems, retcon.QuarantinedRows
  OPTIONS (
    retention_period = '7d',
    value_capture_type = 'NEW_ROW_AND_OLD_VALUES'
  );
```

### Demo & Test Fixture Schemas (Outside `schema/`)

- **`demo/schema/support_swarm.sql`**: E-commerce demo business tables (`Customers`, `CustomerLinks`, `Tickets`, `Orders`, `Refunds`, `AgentMemory` with `ARRAY<FLOAT32>(vector_length=>768)` exact KNN via `COSINE_DISTANCE`), `CustomerId` indexes, `SupportGraph`, and `ALTER CHANGE STREAM RetconChanges SET FOR Customers, CustomerLinks, Tickets, Orders, Refunds, AgentMemory, retcon.Incidents, retcon.Actions, retcon.ReviewItems, retcon.QuarantinedRows;`. Never watch `retcon.StreamPartitions` or `retcon.DriftEvents` (prevents a self-feeding loop).
- **`controlplane/internal/testdb/testdata/generic_fixture.sql`**: Neutral domain-agnostic fixture used by non-demo Go, Python SDK, and core E2E integration tests (`Entities`, `EntityLinks`, `Records`, `Embeddings`, `EntityGraph`, customer named schema `app.Assets`, untracked collision-proof default-schema `Actions`, untracked `UntrackedNotes`, and `ALTER CHANGE STREAM RetconChanges SET FOR ...`).

## 4. Contamination Semantics

Starting from the flagged step, repeat until a fixed point (nothing added):

1. **Step edge:** any step with a `retcon.StepInputs` row whose `SourceStepId` is contaminated.
2. **Row carry:** any step with a `READ` input on `(TableName, RowKey)` that a contaminated step wrote, where `SnapshotTs >=` that contaminated write's `CommitTs` and (if the incident already recorded `RestoredTs` for the row) `SnapshotTs < RestoredTs`. This catches readers after a clean partial update overwrote `RetconStepId` while poisoned columns remained.

A clean step that blindly updates a poisoned row without reading poisoned state is **not** contaminated; it is a healthy edit subject to I7.

Known MVP limitation: readers of a scope from which poison *removed* a row are not detected yet; scopes are still recorded in `retcon.StepScopes`, and M2.4 tracks adding scope-based matching.

Blast-radius traversal uses hop-by-hop BFS (not quantified path patterns, which enumerate walks) over `retcon.RetconGraph`.

## 5. SDK Commit Gate

Executed first inside the read-write transaction (and therefore re-executed on every Spanner retry), under default serializable isolation. Reject with `QuarantinedError` if any of the following holds:

1. Any read source step (`SourceStepId`), the agent's previous turn (`PrevStepId`), or the consumed handoff's sender step has `Status = 'QUARANTINED'`.
2. The consumed handoff has `Status = 'CANCELLED'`.
3. Any row read has a `retcon.QuarantinedRows` entry with `PoisonTs <= SnapshotTs AND (RestoredTs IS NULL OR SnapshotTs < RestoredTs)`.

The half-open interval `[PoisonTs, RestoredTs)` guarantees that a slow agent that read poisoned data and commits after undo is still rejected, while an agent that read the clean pre-poison or post-restore version is not rejected.

## 6. Containment Protocol

1. Quarantine the flagged step alone first.
2. Run hop-by-hop BFS (`BlastRadius`) on a fresh strong read-only transaction (running queries of a BFS level concurrently on the same read-only transaction to minimize round trips).
3. Quarantine everything in the cone not yet `QUARANTINED`, in batches of up to 25 steps, one read-write transaction per batch.
4. Repeat from step 2; terminate only when a strong-read BFS finds nothing new (I5), then mark the incident `CONTAINED` with `ContainedAt`.

Each batch transaction atomically performs (I4):
- Update `retcon.AgentSteps`: set `Status = 'QUARANTINED'`, `IncidentId`, `QuarantinedAt` (never overwrite another incident's existing `IncidentId`).
- Upsert `retcon.QuarantinedRows` for rows written by the batch with the minimum `PoisonTs`.
- For `PENDING` actions from the batch: set `Status = 'CANCELLED'`, `IncidentId`, and ack/delete their `retcon_ActionQueue` message.
- For `SENDING` or `SENT` actions from the batch: set `Status = 'COMPENSATION_REQUIRED'`, `IncidentId`.
- For `QUEUED` handoffs from the batch: set `Status = 'CANCELLED'`, `IncidentId`, and ack/delete their `retcon_HandoffQueue` message.

All containment operations are idempotent; no leases or locks between coordinator instances are required (I8).

## 7. Escrow Dispatcher (D10, D23, D26, I9)

1. Receive ready messages from `retcon_ActionQueue` via `RECEIVE_retcon_ActionQueue(...)` using a strong read.
2. In one read-write transaction: join `retcon.Actions`, `retcon.AgentSteps`, and (left join) `retcon.EscrowPolicies` and check that the action is `PENDING`, its source step is `CLEAN`, approval is satisfied (`ApprovalStatus` is not `REQUIRED`/`REJECTED`, and `APPROVED` if live `HoldRules` require approval), and the effective hold deadline `max(HoldUntil, CreatedAt + evaluated HoldSeconds)` has passed (so an out-of-date SDK cannot shorten a hold). If eligible, set `Status = 'SENDING'`, `SendingAt = PENDING_COMMIT_TIMESTAMP()`, and ack/delete the `retcon_ActionQueue` message. If claim-time evaluation determines approval is required and `ApprovalStatus` is `NULL`/empty, atomically set `ApprovalStatus = 'REQUIRED'` and ack the `retcon_ActionQueue` message while leaving `Status = 'PENDING'` (making the action visible in `GET /v1/actions?approval_status=REQUIRED` and actionable via `POST /v1/actions/{id}/approval`); any queued action whose `ApprovalStatus` is already `REQUIRED` or `REJECTED` is likewise acked without sending. If the source step is `QUARANTINED` while the action is still `PENDING`, do nothing (containment deletes the message).
3. Outside the transaction, route by `ActionType` via the cached `retcon.EscrowPolicies` `Router` (refreshing periodically and on rate-limited cache miss; falling back to the dispatcher's `-sink` / `-sink-url` default sink when `SinkType` is unset):
   - **`PUBSUB`**: publishes JSON body to `topic` (optional `project`, defaulting to `RETCON_SPANNER_PROJECT`) with attributes `action_id`, `idempotency_key`, `action_type`, and `step_id` (tested with `pstest` on real Spanner per D26).
   - **`HTTP`**: POSTs JSON body to `url` with `Idempotency-Key` and `auth` (`none` | `oidc` Google ID token | `secret` Bearer token fetched and cached from Secret Manager).
   - **`WORKFLOW`**: creates a Cloud Workflows execution via the Workflow Executions v1 REST API with `{action_id, idempotency_key, action_type, step_id, payload}` inside the JSON `argument`. Because Cloud Workflows has no native idempotency key, delivery is **at-least-once** and the target workflow must deduplicate on `idempotency_key`.
   - **`LOG`**: writes structured JSON lines.
4. Update the action: if still `SENDING`, set `Status = 'SENT'` and `SentAt`; if containment already moved it to `COMPENSATION_REQUIRED`, keep `COMPENSATION_REQUIRED` and only set `SentAt`.
5. Crash recovery: periodically scan `retcon.Actions` stuck in `SENDING` for more than 30 seconds and re-send with the same `ActionId` idempotency key.
6. **Dynamic hold rules (`HoldRules`):** JSON array of `{path, op, value, hold_seconds, require_approval}` supporting dotted paths (with optional array indices) and operators `>`, `>=`, `<`, `<=`, `==`, `!=`, `in`, `not_in`, `exists`. The effective hold is the largest matching `hold_seconds`, never less than `EscrowPolicies.HoldSeconds`; `require_approval` is the logical OR of matching rules. Shared golden test vectors live in `schema/hold_rule_vectors.json` and are tested by both Go and Python.
7. **Compensation sweeper (D10, D23, I9):** periodically scan `retcon.Actions` where `Status = 'COMPENSATION_REQUIRED' AND SentAt IS NOT NULL AND CompensationSentAt IS NULL` and either `CompensationStatus IS NULL`, or `CompensationStatus = 'SENDING'` with `CompensationSendingAt IS NULL` or older than the stuck threshold relative to Spanner `CURRENT_TIMESTAMP()`. For each action whose `ActionType` has a `CompensationSinkType` configured, acquire an exclusive claim in a read-write transaction (re-checking the same filter against `CURRENT_TIMESTAMP()` and setting `CompensationStatus = 'SENDING'` and `CompensationSendingAt = PENDING_COMMIT_TIMESTAMP()` via mutations), deliver `{action_id, action_type, step_id, incident_id, payload, sent_at}` to the compensation sink with `Idempotency-Key: <ActionId>:compensation`, and record `CompensationStatus = 'SENT'` and `CompensationSentAt` (using `CURRENT_TIMESTAMP()`). A failed send or crash after send and before `MarkCompensationSent` leaves the claim in place so retry happens only after the stuck threshold. Delivery is therefore **at-least-once** with stable key `<ActionId>:compensation` (same model as D10), and receivers must deduplicate on `idempotency_key`. Actions without `SentAt` are never compensated; adding a compensation sink later makes eligible historical actions dispatchable.

## 8. Surgical Undo & Review (D7, D9, I6, I7, I12)

For each `(TableName, RowKey)` written by contaminated steps with contaminated commit timestamps $C_1 < C_2 < \dots < C_n$:

- `base` = row version at $C_1 - 1\mu\text{s}$.
- `poisonCols` = union of column diffs `(row@(Ci - 1µs) -> row@Ci)` across $i = 1..n$ (excluding tracking columns).
- `healthyCols` = union of column diffs `(row@Ci -> row@(C(i+1) - 1µs))` for $i = 1..n-1$ and `(row@Cn -> current)` (excluding tracking columns). Diffing against `current` also detects rogue writes that bypassed the SDK.
- `cleanWriteAfterPoison` = true when ``retcon.RowWrites@{FORCE_INDEX=`retcon.RowWritesByRow`}`` has any row for `(TableName, RowKey)` with `CommitTs > C1` authored by a `StepId` outside the contaminated cone (read in the same transaction as `current`).

Decision rules (implemented as one pure planner function shared by dry-run preview and resolve):
- `base` absent, `current` present, `healthyCols` empty, and `cleanWriteAfterPoison` false → delete the row, **unless** a live referencing child row (interleaved or FK, tracked or untracked) exists outside the current transaction's delete set, in which case route the parent to human review (`REFERENTIAL_CONFLICT`, D19) leaving it untouched and quarantined (demotion propagates transitively upward within the batch).
- `base` absent, `current` present, and (`healthyCols` non-empty or `cleanWriteAfterPoison` true) → route to human review (`EDITED_INSERT`), row stays untouched and quarantined.
- Poison deleted the row and it is still absent → re-insert `base`.
- A healthy write deleted the row after poison → leave it deleted.
- Both `base` and `current` present, `healthyCols` empty, `poisonCols` non-empty, and `cleanWriteAfterPoison` true → route to human review (`OVERLAP` with `ConflictColumns = poisonCols`), row stays untouched and quarantined (prevents silently reverting a clean same-value write).
- Both `base` and `current` present, `poisonCols ∩ healthyCols == ∅` (and not caught by the `cleanWriteAfterPoison` rule above) → set `poisonCols` to `base` values while keeping `healthyCols`.
- Both `base` and `current` present, `poisonCols ∩ healthyCols != ∅` → route to human review (`OVERLAP`), row stays untouched and quarantined.
- Any required historical version is older than version retention → route to human review (`RETENTION_EXPIRED`).

Known limitation: if a clean write after poison repeats a poisoned value in one column while changing a different column, only the changed column is detected in `healthyCols` because `retcon.RowWrites` does not record column names.

Execution:
- Historical MVCC images are immutable and may be read outside the write transaction.
- `current` rows must be read inside the read-write transaction that writes the undo. (A preliminary strong read-only snapshot may be used solely to assign tentative execution phases; every batch re-reads `current` and re-plans inside its write transaction, preserving I7 and I8.)
- **Three-phase topological execution (M6.3):** Using directed `Parent -> Child` edges (from `INTERLEAVE IN PARENT` and `FOREIGN KEY`), Tarjan strongly connected components (SCCs), and topological depths (`depth(Parent) < depth(Child)`):
  1. **Phase 1 (`REINSERT`):** top-down (`depth ASC`, parents before children).
  2. **Phase 2 (`RESTORE` / `MERGE` / `NOOP` / `REVIEW`):** middle (so FK updates run after reinserts and before deletes).
  3. **Phase 3 (`DELETE`):** bottom-up (`depth DESC`, children before parents).
  - Self-referential FKs are sorted by row-level edges (`REINSERT` ancestor before descendant, `DELETE` descendant before ancestor). Multi-table FK cycles (SCC size `> 1`) stay together in a single batch (when `<= 1000` rows), and `batchSize` chunking respects phase and SCC boundaries. Intra-transaction mutations are ordered so parent inserts precede child inserts and child deletes precede parent deletes.
  - Before buffering `PlanDelete` mutations (and before any `PENDING_COMMIT_TIMESTAMP()` write), each write transaction executes a fixed-point live-child referential check across `ReferencingChildren` (skipping FKs with any `NULL` referenced column, and scanning untracked child tables too). Any parent with a surviving child row outside the batch's delete set is demoted to `REVIEW` (`REFERENTIAL_CONFLICT`), preventing both `ON DELETE CASCADE` destruction of healthy/under-review rows (I6/I7) and `NO ACTION` aborts.
  - Resolving a review item with `choice = "restore_base"` when `base` is absent (delete) runs the same live-child check inside the transaction and returns `409 Conflict` while any blocking child row remains.
- Each undo write is recorded as a step with `AgentId = 'retcon'`, `Kind = 'RETCON'`, `retcon.RowWrites`, updated business-table tracking columns (for `INLINE` tables), and `retcon.QuarantinedRows.RestoredTs = PENDING_COMMIT_TIMESTAMP()`, all in the same transaction.
- **Per-table recovery policies (`retcon.TablePolicies`, M7.1, D21, D22):** `PlanRow` inspects each table's effective policy (default `MVCC_RESTORE`):
  - `MVCC_RESTORE`: standard MVCC rules above.
  - `APPEND_REVERSAL`: clean poisoned inserts plan `REVERSE` (inserting a compensating reversal row per `ReversalConfig` with `mode="ROW"`, or enqueuing a `PENDING` action under the `RETCON` step with `mode="ACTION"` — evaluating the action type's `HoldRules` via `escrow.ParseHoldRules` / `escrow.EvaluateHoldRules` so `HoldUntil` uses the evaluated hold and, when approval is required, inserting `ApprovalStatus = 'REQUIRED'` without sending to `retcon_ActionQueue`, matching the SDK, I9), never changing business columns of the poisoned row while re-stamping its tracking metadata to a clean `RETCON` step (`retcon.RowHeads` only for `SIDECAR`, D22), and committing reversal + `RowWrites` + `RestoredTs` atomically (I8). Edited inserts route to `EDITED_INSERT`; poisoned updates/deletes route to `POLICY_REVIEW`.
  - `DELTA_RECONCILE`: when base and current are present and poison touched configured `DeltaColumns`, sets each poisoned delta column to `current - Σ(after_i - before_i)` using exact `INT64`/`NUMERIC` arithmetic (D21) while applying standard MVCC overlap checks to non-delta columns; falls back to MVCC rules when base/current is absent or routes to review when a delta cannot be computed (e.g. `NULL`).
  - `REVIEW_ALWAYS`: any row with something to undo routes to `POLICY_REVIEW`; no-op rows close without a review item.
  - `READ_ONLY_TRACKED`: any recorded write routes to `POLICY_REVIEW`; the resolver never writes to the table.
  - `REVERSE` and `RECONCILE` rows each execute in their own single-row transaction; a `CHECK` constraint violation (`codes.OutOfRange`, see `docs/spanner-notes.md`) opens a `CONSTRAINT_VIOLATION` review item in a follow-up transaction while leaving the row untouched and quarantined.
  - Human review resolution (`POST /v1/incidents/{id}/reviews`) supports `choice` in `keep_current | restore_base | apply_policy`: `apply_policy` runs `APPEND_REVERSAL` or `DELTA_RECONCILE` under human approval, and `restore_base` returns `409 Conflict` on `APPEND_REVERSAL` and `READ_ONLY_TRACKED` tables. On `DELTA_RECONCILE` tables, `apply_policy` re-reads the current row inside the write transaction and invokes the same pure `PlanRow` planner used by preview and resolve: if `PlanRow` returns `RECONCILE`, all delta and non-delta `RestoreValues` are applied together with the `RETCON` step, `RowWrites`, and `RestoredTs` in the same transaction (a `CHECK` constraint violation rolls back and leaves the review `OPEN`); if `PlanRow` returns `REVIEW` (for example a healthy edit overlaps a poisoned non-delta column) or any non-`RECONCILE` action, nothing changes and `409 Conflict` is returned telling the operator to choose `keep_current` or `restore_base` (I7).
- **Sidecar (`SIDECAR`) undo & restamp semantics:** `ReadRowSnapshot` reads business `dataCols` only and fetches `LastStepId` from `retcon.RowHeads` using the same `RowReader` (historical MVCC `ReadRowAtTimestamp` reads skip `retcon.RowHeads`). `DELETE` deletes both the business row and `retcon.RowHeads`; `REINSERT`/`RESTORE`/`MERGE` write business data columns only and upsert `retcon.RowHeads`. On `NOOP` restamp (when `current` is present and its `LastStepId` is in the contaminated cone) or review `keep_current` restamp, the resolver inserts a `RETCON` step with no `retcon.RowWrites` rows (`writes = nil`), upserts `retcon.RowHeads` to the new `RETCON` step, and closes `RestoredTs` — leaving the customer table completely untouched. Review `restore_base` follows the same `DELETE`/`REINSERT`/`RESTORE` sidecar rules.

## 9. Healing Replay (D6)

For a `RESOLVED` incident:
- Find handoffs consumed by contaminated steps whose sender step is outside the contaminated cone, excluding the handoff consumed by `FlaggedStepId` unless `include_root = true`.
- In one transaction, create a `RETCON` step, insert new `retcon.Handoffs` rows with `ReplayOf = <original HandoffId>`, and send corresponding `retcon_HandoffQueue` messages.
- The unique index on `ReplayOf` (`retcon.HandoffsByReplayOf`) makes replay idempotent.

## 10. Drift Detection & Legacy Coexistence (M4.1, M7.2)

- For every business-table data change record from `RetconChanges` (read via `READ_RetconChanges(...)`), verify there is a `retcon.RowWrites` row with matching `(TableName, RowKey, CommitTs)`.
- When missing, classify the write against `retcon.DriftRules` (cached and periodically refreshed; table-specific rules beat `*`, exact tags beat `prefix*` rules, longer prefixes beat shorter prefixes, `DRIFT` beats `TRUSTED` on ties, unmatched defaults to `DRIFT`) and check whether the target row had an open quarantine interval `[PoisonTs, RestoredTs)` in `retcon.QuarantinedRows` at `CommitTs`:
  - Trusted tag + healthy row -> nothing recorded (still subject to I7 review at resolve if it overlaps poisoned columns).
  - Untrusted/untagged + healthy row -> `retcon.DriftEvents` row (recording `TransactionTag` when present).
  - Trusted tag + quarantined row -> `retcon.Alerts` row (`Kind = QUARANTINED_ROW_MUTATED_EXTERNALLY`, `Severity = HIGH`, deterministic SHA-256 `AlertId`), optionally delivered to `-alert-webhook` with `NotifiedAt` stamped on 2xx.
  - Untrusted/untagged + quarantined row -> both the `retcon.DriftEvents` row and the `retcon.Alerts` row.
- When `-notify-topic` is configured, `retcon.QuarantinedRows` change records publish `{table, row_key, incident_id, state}` (`QUARANTINED` | `RESTORED`) to Cloud Pub/Sub.
- `retcon views --tables=... | --all-tracked [--dry-run | --apply]` generates `<Table>_Clean` (`CREATE OR REPLACE VIEW ... SQL SECURITY INVOKER`, explicit non-hidden business columns) filtering out rows with an open `retcon.QuarantinedRows` entry across all 7 supported PK types.
- Checkpoint partitions and parent/child transitions in `retcon.StreamPartitions`.

## 11. Go Packages & Coordinator HTTP API

Packages under `controlplane/`:
- `internal/store`: centralized core object names & canonical table-name helpers (`names.go`: `SchemaRetcon`, `Table*`, `Index*`, `GraphRetcon`, `QueueHandoff`, `QueueAction`, `DefaultChangeStream`, `CanonicalTableName`, `SplitTableName`, `IsValidTableName`, `QuoteTableName`, `IsRetconTable`), status/kind/tracking-mode constants, `RowKey`, `ParseRowKey`, `LoadCatalog(ctx, client) (map[string]Table, error)`, `RetconStep(stepID, runID string, writes []Write) []*spanner.Mutation`.
- `internal/migrate` & `cmd/migrate`: embeds a byte-for-byte copy of `schema/migrations/0001_retcon_core.sql` (`core_schema.sql` / `CoreSchemaSQL`, verified by `TestEmbeddedCoreSchemaMatchesMigration`) so container builds (`controlplane/Dockerfile`, whose build context is `controlplane/`) stay self-contained; exports `EmbeddedCoreStatements`, `LoadDDLPaths`, `CreateDatabaseWithExtraDDL`, `CreateDatabaseRaw`, and `UpdateDatabaseDDL`.
- `internal/attach` & `cmd/retcon`: onboarding, upgrade, clean-view, and declarative configuration CLI (`inspect [--json]`, `attach --tables=... | --all-tables [--mode=inline|sidecar] [--hidden-columns=auto|true|false] [--retention=7d] [--stream=RetconChanges] [--dry-run | --apply]`, `detach [--tables=... | --all] [--drop-columns] [--force] [--dry-run | --apply]`, `upgrade [--dry-run | --apply]`, `views --tables=... | --all-tracked [--dry-run | --apply]`, `apply -f <retcon.yaml> [--database=<id>] [--dry-run | --apply] [--prune]`, `registry -f <retcon.yaml>`). `attach`, `detach`, `upgrade`, `views`, and `apply` default to `--dry-run`; `--apply` executes DDL via `UpdateDatabaseDdl` and transactional metadata updates without recreating the database or touching customer rows. `upgrade` diffs the embedded declarative core schema against `INFORMATION_SCHEMA` and only emits additive `CREATE TABLE`, `CREATE INDEX`, and nullable `ALTER TABLE ... ADD COLUMN` statements (refusing any other schema difference, D20). Packaged at `/usr/local/bin/retcon` alongside `coordinator`, `dispatcher`, `detector`, and `guard`.
- `internal/config`: strict declarative `retcon.yaml` (`apiVersion: retcon.dev/v1`) parser (env placeholder interpolation `${VAR}` / `${VAR:-default}` inside string scalar values, unknown-key and duplicate-key rejection, full schema validation), `RETCON_REGISTRY` JSON exporter (`[{"id","project","instance","database","service_account"}]`), and idempotent planner/applier reconciling DDL (attach/upgrade + optional `<Table>_Clean` views) and metadata rows across `retcon.TrackedTables`, `retcon.TablePolicies`, `retcon.EscrowPolicies`, `retcon.DriftRules`, and `retcon.GuardRules` (leaving absent rows untouched unless `--prune`, preserving `GuardRules.LastRunAt`, and reporting pre-existing `COMPENSATION_REQUIRED` actions when adding a compensation sink). Example manifest: `infra/retcon.example.yaml`.
- `internal/testdb`: `Client(t)`, `Commit(t, StepSpec)` fixture matching SDK writes, neutral fixture `testdata/generic_fixture.sql`, and `cmd` `internal/testdb/withdb` (supporting repeatable `--extra-ddl <path>`).
- `internal/lineage`: `BlastRadius(ctx, txn *spanner.ReadOnlyTransaction, stepID, incidentID string) (*Cone, error)` returning `Cone` (`Steps`, `Rows` with contaminated commit times, `Handoffs`, `Actions`).
- `internal/registry`: multi-database configuration loader (`RETCON_REGISTRY` inline JSON array `[{"id","project","instance","database","service_account"}]` or `RETCON_REGISTRY_FILE`, falling back to `RETCON_SPANNER_PROJECT` / `RETCON_SPANNER_INSTANCE` / `RETCON_DATABASE` with `id = RETCON_DATABASE`) and isolated per-database Spanner client opener with optional IAM service account impersonation (`spanner.Scope`).
- `internal/contain`, `internal/api` + `cmd/coordinator` (`internal/api/resolve.go`, `internal/api/replay.go`, `internal/api/actions.go`, `internal/api/alerts.go`, `internal/api/triggers.go`, `internal/api/dashboard.go`, and `internal/api/multidb.go` wire resolve, replay, action approval, alerts, guard triggers, read-only dashboard, and multi-database routing).
- `internal/dashboard`: read-only Spanner queries powering the operator dashboard and alerts endpoints.
- `internal/resolve`, `internal/replay`.
- `internal/escrow` + `cmd/dispatcher`, `internal/drift` (including `CatalogProvider` / `RefreshCatalog`, `RuleProvider` / `RefreshRules`, `ClassifyExternalWrite`, `PubSubQuarantineNotifier`, `WebhookAlertNotifier`) + `cmd/detector` (`-stream`, `-heartbeat-ms`, `-start-ts`, `-notify-topic`, `-alert-webhook`), `internal/guard` + `cmd/guard` (evaluates enabled `retcon.GuardRules` in single-use read-only transactions, posts triggers to `/v1/triggers` or `/v1/db/<id>/triggers` with Google OIDC auth, and delivers Slack, PagerDuty Events v2, and generic JSON alerts from env/Secret Manager; supports `-once` for scheduled Cloud Run jobs; packaged at `/usr/local/bin/guard`).

Every Go binary (and `infra/deploy.sh` / `infra/teardown.sh`) requires `RETCON_SPANNER_PROJECT`, `RETCON_SPANNER_INSTANCE`, and `RETCON_DATABASE` explicitly (no default database name; e.g. `<your-app-database>` / `support-swarm`); `cmd/coordinator` alternatively accepts `RETCON_REGISTRY` or `RETCON_REGISTRY_FILE` for multi-database operation (D24).

Coordinator HTTP API (JSON, listens on `PORT`, default `8080`; `/healthz` is reserved by Cloud Run):
- `GET /health`
- `GET /v1/databases` — returns `{databases: [{id, default}]}` listing registered databases in registry order (first entry has `default: true`).
- `/v1/db/{id}/<rest>` — routes to `/v1/<rest>` on database `{id}`'s isolated `api.Server` (unknown `{id}` returns `404`). Unprefixed `/v1/<rest>` paths route to the first (default) registry entry, except `POST /v1/resume` which covers every registered database.
- `POST /v1/incidents` `{step_id, reason, flagged_by}` — runs containment synchronously and returns `{incident_id, phase, steps, sweeps, created_at, contained_at}` (flagging the same step twice returns the existing incident).
- `GET /v1/incidents/{id}`
- `POST /v1/preview` `{step_id}` (summary includes `rows_to_reverse` and `rows_to_reconcile`; each row includes `policy`)
- `POST /v1/incidents/{id}/resolve`
- `GET /v1/incidents/{id}/reviews`
- `POST /v1/incidents/{id}/reviews` `{table, row_key, choice, resolved_by}` (`choice` in `keep_current | restore_base | apply_policy`; `restore_base` returns `409` on `APPEND_REVERSAL` and `READ_ONLY_TRACKED`)
- `GET /v1/policies` — returns `{policies: [{table, policy, delta_columns, reversal_config}]}` for all discovered business tables merged with explicit `retcon.TablePolicies` rows.
- `POST /v1/incidents/{id}/replay` `{include_root}`
- `GET /v1/actions?approval_status=&status=&limit=50&offset=0` — lists `retcon.Actions` ordered by `CreatedAt DESC, ActionId DESC` and returns `{actions: [{action_id, step_id, action_type, status, approval_status, approved_by, approved_at?, hold_until, created_at, sending_at?, sent_at?, incident_id?, compensation_status?, compensation_sent_at?, payload}], has_more, next_offset}`.
- `POST /v1/actions/{id}/approval` `{decision: "approve"|"reject", decided_by}` — atomically approves (`ApprovalStatus = 'APPROVED'`, `ApprovedBy`, `ApprovedAt`, and sends `retcon_ActionQueue` with `deliver_time = HoldUntil`; `409` if source step is quarantined or action is not awaiting approval) or rejects (`ApprovalStatus = 'REJECTED'`, `Status = 'CANCELLED'`, acks queue defensively) and returns the updated action.
- `POST /v1/triggers` `{source, mode: "contain"|"preview", step_id? | (agent_id, run_id, turn_seq)? | (table, row_key)?, reason?, dedupe_key?, alert_channels?}` — resolves the step locator, runs containment (`FlagAndContain`, `FlaggedBy="guard:<source>"`) or read-only dry-run preview (`resolve.Preview`, I12), records `retcon.GuardTriggers` keyed by `(source, dedupe_key)` (defaulting `dedupe_key` to `step_id`) and a deterministic `GUARD_BREACH` row in `retcon.Alerts`, and returns the earlier result with `deduplicated: true` on repeats.
- `POST /v1/resume` — resumes every incident in `FLAGGED`, `CONTAINING`, or `RESOLVING` across every registered database and reports per database (`{databases: {<id>: ResumeResult}, resumed, contained, resolved, errors?}`). Also runs on startup. (`POST /v1/db/{id}/resume` resumes only database `{id}`.)

Read-only dashboard inspection endpoints (D15; Spanner-only via lock-free strong read-only transactions — single-use strong read for `GET /v1/steps`, one consistent strong `ReadOnlyTransaction` per multi-query endpoint so sub-queries share a snapshot timestamp, and two single-use MVCC `ReadTimestamp` reads for `diff` — `schema/` completely untouched, zero new mutations, preserving I6/I12). Common conventions: timestamps are normalized to UTC; empty JSON slices encode as `[]` (never `null`); list endpoints default to `limit=50` (clamped at max `200`) and `offset=0`, fetching `limit+1` rows to return `has_more` and `next_offset`; `/v1/tables/{table}/*` validates `{table}` (canonical `table` or `schema.table`) strictly via `store.IsValidTableName` and against `store.LoadCatalog` (`404` if absent) and quotes each segment separately via `store.QuoteTableName`; large numeric vector columns (`ARRAY<FLOAT32>` or `ARRAY<FLOAT64>` with length `> 8`, e.g. `Embeddings.Embedding`) are summarized as `{"__retcon_vector__": true, "length": N, "element_type": "FLOAT32"|"FLOAT64"}`:

- `GET /v1/overview` — returns `{as_of, incidents_by_phase, open_reviews, actions_by_status, active_quarantined_rows, total_drift_events, open_alerts, total_steps, quarantined_steps, compensation_actions, recent_drift, partitions}` (`compensation_actions` and `recent_drift` capped at 25 newest, with `recent_drift` entries carrying optional `transaction_tag`; `partitions` entries carry `{stream_name, partition_token, state, start_ts, watermark, lag_seconds}`, with `lag_seconds = 0` for `FINISHED` partitions).
- `GET /v1/alerts?kind=&limit=50&offset=0` — returns `{alerts: [{alert_id, kind, severity, table, row_key, commit_ts, incident_id, step_id, transaction_tag, source, detail, notified_at, created_at}], has_more, next_offset}` ordered by `CreatedAt DESC, AlertId DESC` (`kind` optionally filters `QUARANTINED_ROW_MUTATED_EXTERNALLY` or `GUARD_BREACH`).
- `GET /v1/incidents?phase=&limit=50&offset=0` — returns `{incidents, has_more, next_offset}` (`contain.Incident` fields plus `open_reviews`, with `steps` counted via `retcon.AgentStepsByIncident`), ordered by `CreatedAt DESC, IncidentId DESC`.
- `GET /v1/steps?agent_id=&run_id=&kind=&status=&incident_id=&limit=50&offset=0` — returns `{steps, has_more, next_offset}` (each step: `{step_id, agent_id, run_id, turn_seq, kind, prev_step_id, snapshot_ts, commit_ts, status, incident_id, quarantined_at}`), ordered by `CommitTs DESC, StepId DESC`.
- `GET /v1/steps/{id}` — returns `{step, next_step_ids, inputs, scopes, writes, handoffs, actions}` (`404` if missing).
- `GET /v1/lineage/{step_id}?direction=both&max_depth=10&max_nodes=200` — bounded lineage graph (`direction` in `both|forward|upstream`; caps `max_depth<=25`, `max_nodes<=500`; `404` if root missing). Returns `{root_step_id, direction, truncated, nodes, edges, rows, handoffs, actions}`, where `nodes` include `depth` (`0` root, `+k` downstream, `-k` upstream) and `relation` (`root|downstream|upstream`), and `edges` carry `kind` (`READ|TURN|HANDOFF|ROW_CARRY`). Forward traversal follows §4 (including row-carry with `SnapshotTs >= CommitTs` and `< RestoredTs` when set); upstream walks `retcon.StepInputs` and reverse row-carry (`retcon.RowWritesByRow` with `CommitTs <= input.SnapshotTs`).
- `GET /v1/tables` — returns dynamically discovered business tables `{tables: [{name, tracking_mode, policy, primary_keys, columns: [{name, type, nullable, is_vector}]}]}` (`tracking_mode` is `"INLINE"` or `"SIDECAR"`, `policy` is the effective recovery policy defaulting to `"MVCC_RESTORE"`, `columns` lists non-generated data columns, excluding tracking columns).
- `GET /v1/tables/{table}/rows?pk=&step_id=&quarantined=&limit=50&offset=0` — returns `{table, primary_keys, columns, rows: [{row_key, values, retcon_step_id, retcon_commit_ts, quarantined, incident_ids}], has_more, next_offset}` (`pk` matches exact `RowKey` or case-insensitive substring on the first PK column: `TO_BASE64(t.<pk0>)` for `BYTES`, `FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E*SZ', t.<pk0>, 'UTC')` for `TIMESTAMP`, and `CAST(t.<pk0> AS STRING)` for all other supported PK types; `quarantined` builds typed `UNNEST` arrays for all 7 PK types; `row_key` is computed from raw `GenericColumnValue` PK columns before display summarization). For `SIDECAR` tables, `RetconStepId`/`RetconCommitTs` are omitted from the business-table `SELECT` and batch-loaded from `retcon.RowHeads` for the returned page; when `step_id` is set, matching `RowKey`s are pre-loaded from `retcon.RowHeads WHERE TableName = @tableName AND LastStepId = @stepID` and applied via a typed CTE (returning an empty page immediately on 0 matches, and composing cleanly with `quarantined` and `pk`).
- `GET /v1/tables/{table}/history?row_key=...` — returns `{table, row_key, quarantine_intervals: [{incident_id, poison_ts, restored_ts}], writes: [{step_id, agent_id, kind, status, incident_id, op, commit_ts}]}` ordered by `CommitTs DESC` (``retcon.RowWrites@{FORCE_INDEX=`retcon.RowWritesByRow`}``).
- `GET /v1/tables/{table}/diff?row_key=...&commit_ts=...` — returns `{table, row_key, commit_ts, retention_expired, before, after, changed_columns}` using single-use MVCC reads at `commit_ts - 1µs` and `commit_ts` (absent row -> `null`; expired version retention -> HTTP `200` with `retention_expired: true`; diffs compare exact full column values before summarizing vectors; tracking columns excluded from `changed_columns`).

Dashboard proxy contract (`dashboard/`, D14, D24; listens on `PORT`, default `8081`, Cloud Run sets `8080`):
- `GET /health` — returns `200 {"status":"ok"}` (bypasses IAP JWT verification for probes).
- `GET /api/me` — returns `200 {"email":"<verified>","auth_mode":"iap"|"dev"}` (`401` if unauthenticated).
- `GET /api/health` — proxies to coordinator `GET /health`.
- `GET /api/databases` — proxies to coordinator `GET /v1/databases`.
- `/api/db/{db}/*` and all other `/api/*` — reverse-proxy to coordinator `/v1/db/{db}/*` and `/v1/*` respectively (stripping incoming `Authorization`, `X-Serverless-Authorization`, `Proxy-Authorization`, `Cookie`, and all `X-Goog-*` headers, and attaching a Google OIDC ID token in `oidc`/`auto` mode).
- Guard triggers deny-list: `/api/triggers` and `/api/db/{db}/triggers` (including trailing-slash, double-slash, percent-encoded, dot-segment, and mixed-case-`db` variants whose rewritten upstream path targets `/v1/triggers` or `/v1/db/{db}/triggers`) are machine-to-machine endpoints and are **not reachable through the dashboard**; the proxy refuses every method with `403 {"error":"..."}` without forwarding to the coordinator.
- Non-`/api/`, non-`/health` `GET`/`HEAD` paths serve static files from `RETCON_STATIC_DIR` with SPA fallback to `index.html`.
- Fails closed at startup unless `RETCON_IAP_AUDIENCE` is configured (`/projects/<PROJECT_NUMBER>/locations/<REGION>/services/retcon-dashboard`) or `RETCON_IAP_DISABLED=true` with an empty audience (local dev only). When IAP is enabled, every `/api/*` request must carry a valid `X-Goog-IAP-JWT-Assertion` header (ES256 JWK, `iss == "https://cloud.google.com/iap"`, matching `aud`).
- Server-side identity stamping (D16): on both unprefixed (`/api/...`) and database-prefixed (`/api/db/{db}/...`) routes, overwrites `flagged_by` on `POST .../incidents`, `resolved_by` on `POST .../incidents/{id}/reviews`, and `decided_by` on `POST .../actions/{id}/approval` with the verified operator email before forwarding (removing case-folding duplicate keys; client-supplied values are never trusted).

## 12. Python SDK (`retcon`)

```python
client = retcon.Client(project, instance, database)
client.refresh_catalog()
agent = client.agent(agent_id, run_id=None, kind="AGENT")  # resumes the conversation's last step
turn = agent.turn(handoff=None)
turn = client.resume_turn(agent_id=..., run_id=..., kind="AGENT", prev_step_id=None, turn_seq=0, handoff=None)  # reconstructs Turn without querying Spanner (D31)
turn.export_read_state() -> dict[str, Any]  # JSON-safe snapshot_ts (nanosecond RFC3339), reads, checked_rows, scopes
turn.restore_read_state(state) -> None      # restores exported state into a fresh open turn before any read
turn.get(table, key) -> dict | None
turn.query(table, where={...}, order_by=None, limit=50) -> list[dict]
turn.aggregate(table, "COUNT"|"SUM"|"MIN"|"MAX"|"AVG", column=None, where={...})  # filter required; reads rows (cap 1000) and computes locally so every row is recorded
turn.vector_search(table, column, vector, k=5, where=None) -> list[dict]
turn.sql(statement, params, param_types, sources=[RowSource(table, key=[...], step="RetconStepId")], max_rows=None)  # SQL or GQL; aggregates/GROUP BY rejected; for INLINE sources, step is required in result fields; for SIDECAR sources, step may be None (or omitted "RetconStepId") and is resolved from retcon.RowHeads at snapshot_ts; when max_rows is set (positive int), streams at most max_rows + 1 rows and raises UnboundedQueryError before capturing snapshot_ts or recording lineage/scopes if exceeded (I11)
turn.think(fn, *args)  # LLM call; raises if a commit is running
turn.insert(table, row)
turn.update(table, row)
turn.delete(table, key)
turn.handoff(to_agent, payload, *, handoff_id=None) -> str
turn.action(action_type, payload, *, action_id=None) -> str
turn.commit(*, step_id=None, in_transaction=None) -> CommitResult(step_id, commit_ts)  # in_transaction(txn) runs before gate reads
client.receive_handoffs(max_duration="5s", *, to_agent=None) -> Iterator[Handoff]
# Errors: QuarantinedError, UnboundedQueryError, HandoffConsumedError, DuplicateWriteError, TransactionStateError, ReadOnlyTableError
```

- All reads in a turn share one snapshot timestamp: the first read is a strong single-use read that captures the read timestamp; subsequent reads use single-use reads at that exact timestamp, so no transaction stays open during `think()` (I3).
- Every read performs a strong quarantine check and raises `QuarantinedError` early (D8).
- `commit()` uses mutations only (no DML) in order: gate reads, escrow policy + `CURRENT_TIMESTAMP`, then writes (`AgentSteps` / `Handoffs` / `Actions` parent mutations before interleaved child/queue `send` mutations).
- `HoldUntil` = `now + evaluated HoldSeconds` (default `900s` for unknown action types), evaluated against `retcon.EscrowPolicies.HoldRules` using the shared rules in `schema/hold_rule_vectors.json`. When no matching rule requires approval, `retcon_ActionQueue` is sent with `deliver_time = HoldUntil`; when approval is required, `ApprovalStatus = 'REQUIRED'` is written and no queue message is sent until an operator approves via `POST /v1/actions/{id}/approval` (D23, I9).
- `TableSchema` exposes `policy` loaded from `retcon.TablePolicies` (default `"MVCC_RESTORE"`). `turn.insert()`, `turn.update()`, and `turn.delete()` on a `READ_ONLY_TRACKED` table immediately raise `ReadOnlyTableError`, and `commit()` re-reads `retcon.TablePolicies` inside the commit transaction so stale catalogs cannot bypass the guard.
- Writing the same `(table, key)` twice in one turn raises an error.

## 13. Testing Conventions

- Integration tests use Go build tag `integration` and pytest marker `integration`.
- `make check` runs offline checks plus `go vet -tags integration ./...`, `go mod tidy -diff`, pinned `staticcheck` and `deadcode` in both Go modules (with `-tags integration` in `controlplane/`), and the Markdown link and path checks in `e2e/tests/test_docs.py`.
- `go run ./internal/testdb/withdb [--secondary] [--extra-ddl <path>]... -- <cmd>` creates `rt_<random>` (max 30 chars) with core `schema/migrations/` plus any `--extra-ddl` workload/fixture files, sets `RETCON_TEST_DATABASE` (and, with `--secondary`, creates and always drops a second temporary database exported as `RETCON_TEST_DATABASE_B`), runs `<cmd>`, drops all temporary databases on success, failure, `SIGINT`, and `SIGTERM`, and waits/retries if the instance is at its database limit.
- `make check-integration` runs two temporary-database passes sequentially: (1) Go `controlplane/`, Python `sdk/`, and core `e2e/` tests against two temporary databases (`withdb --secondary --extra-ddl ../controlplane/internal/testdb/testdata/generic_fixture.sql`); (2) `demo/` integration tests and `e2e/tests/test_multi_run_isolation.py` against `demo/schema/support_swarm.sql`. `make check-demo` uses `--extra-ddl ../demo/schema/support_swarm.sql`.
- Go integration tests run with `-p 1`. Because tests share one database, every test uses fresh UUIDs and asserts only on its own IDs.
- Test names/docstrings explicitly name the invariant IDs they verify (e.g. `TestI4_...`).

## 14. Retcon Spanner MCP Server (`retcon-mcp`, D25, D29, D30, D31, D32)

Python MCP server package (`mcp/`, depending on `retcon-sdk` and the official `mcp` SDK) serving stdio (`--transport stdio`) and streamable HTTP (`--transport http`, mounted at `/mcp` with `stateless_http=True` by default, plus `GET /health` returning `200 {"status":"ok"}` on `0.0.0.0:${PORT:-8080}`). Requires `RETCON_SPANNER_PROJECT`, `RETCON_SPANNER_INSTANCE`, and `RETCON_DATABASE` explicitly; `--turn-ttl-seconds` / `RETCON_MCP_TURN_TTL_SECONDS` configures pending turn TTL (default `1800`).

- **Caller identity binding & authentication (D30, I13):**
  - `--auth-mode` / `RETCON_MCP_AUTH_MODE` selects `cloud-run` or `none`. When unset (or empty), `--transport http` (and `create_http_app`) defaults to `cloud-run` (fail closed), while `--transport stdio` (and direct in-process `RetconMCPServer(client)` construction) defaults to `none` (principal `'local'`).
  - `--agent-bindings` / `RETCON_MCP_AGENT_BINDINGS` accepts a JSON object mapping bare caller emails (lowercased; `serviceAccount:`/`user:` IAM prefixes, whitespace, `allUsers`/`allAuthenticatedUsers`, and duplicate keys after normalization are rejected; empty/omitted yields `{}` and fails closed) to `{"agents": ["<case-sensitive-glob>", ...], "kinds": ["AGENT" | "HUMAN" | "IMPORT"]}` (`kinds` defaults to `["AGENT"]`; `RETCON` is explicitly forbidden). Malformed configuration causes `retcon-mcp` to exit non-zero at startup before opening a Spanner client.
  - In `cloud-run` mode, each `tools/call` extracts the caller email from the Cloud Run-validated ID token JWT, preferring `X-Serverless-Authorization` over `Authorization` whenever both are present (matching Cloud Run; if `X-Serverless-Authorization` is present but empty or malformed, it fails closed without falling back). Tokens with a present non-`true` `email_verified` claim or missing/empty `email` are rejected, and raw tokens are never included in error messages.
  - `begin_turn` enforces `agent_id`, `kind`, and (when `handoff_id` is supplied) the target `to_agent` of the resolved handoff before creating a `retcon.PendingTurns` row. Every turn-scoped tool enforces `PendingTurns.Principal` ownership (returning `UNKNOWN_TURN` on mismatch). `receive_handoffs` rejects an explicit unauthorized `to_agent` with `FORBIDDEN_AGENT` and filters streamed handoffs so only those addressed to agent IDs the caller is bound to are returned.
  - `begin_turn` and `commit_turn` each emit one single-line structured JSON log record to the `retcon_mcp.audit` logger containing `event`, `principal`, `agent_id`, `run_id`, `turn_id`, `status`, and `step_id`.

- **Turn lifecycle (durable state in `retcon.PendingTurns`, D31; no in-process turn state or handoff cache):**
  - `begin_turn({agent_id, run_id?, handoff_id?, kind?})` -> `{turn_id, agent_id, run_id, turn_seq, prev_step_id}` (inserts an `OPEN` row owned by the caller `Principal`, defaulting to `'local'`, with pre-allocated `StepId`, `Version = 0`, and `ExpiresAt = CURRENT_TIMESTAMP() + ttl_seconds`; persists only `{handoff_id, step_id, to_agent}` for consumed handoffs, never the payload).
  - `commit_turn({turn_id})` -> `{turn_id, step_id, commit_ts, run_id, turn_seq}` (replays staged ops and marks the row `COMMITTED` with `State = '{}'` inside the SDK commit transaction; idempotent across duplicate/concurrent calls; `QuarantinedError` and `HandoffConsumedError` delete the `OPEN` row).
  - `abort_turn({turn_id})` -> `{turn_id, aborted: true}` (deletes the `OPEN`, non-expired row owned by the caller).
  - Reads and staged writes use optimistic concurrency on `Version` (up to 3 retries on conflict) and enforce a 4 MiB UTF-8 cap on `State`. Expired turns, wrong-principal requests, and unknown IDs return `UNKNOWN_TURN`.
- **Per-table tools** generated dynamically from `INFORMATION_SCHEMA`, `retcon.TrackedTables`, and `retcon.TablePolicies` (named-schema tables map `.` to `__`, e.g. `app.Assets` -> `app__Assets`; no raw SQL tool is ever exposed):
  - `get_<S>({turn_id, key: {<pk>: ...}})` -> `{found, row}`
  - `query_<S>({turn_id, where?: {...}, order_by?, limit?})` -> `{rows, count}`
  - `aggregate_<S>({turn_id, op, column?, where: {...}})` -> `{op, column, value}` (non-empty `where` required in JSON Schema with `minProperties: 1` and re-enforced by the SDK, I11)
  - `vector_search_<S>({turn_id, column?, vector, k?, where?})` -> `{rows, count}` (generated only for tables with `ARRAY<FLOAT32>` or `ARRAY<FLOAT64>` columns)
  - `insert_<S>({turn_id, row})`, `update_<S>({turn_id, row})`, `delete_<S>({turn_id, key})` -> `{staged: true, op, table}` (omitted for `READ_ONLY_TRACKED` tables; SDK write rejection still enforces read-only tables on stale caches)
- **Named queries (`retcon.NamedQueries`, D32):**
  - Operators declare parameterized SQL or GQL queries under `queries:` per database in `retcon.yaml` (`name` matching `^[A-Za-z][A-Za-z0-9_]{0,47}$`, optional `description` up to 1024 chars, `sql`, optional scalar `params` from the 11 Spanner scalar types with `required` defaulting to `true`, non-empty `sources` referencing declared tracked tables with `step` required for `INLINE` and optional for `SIDECAR`, `max_rows` defaulting to `200` within `1..1000`, `enabled` defaulting to `true`), reconciled by `retcon apply` (dry-run, idempotent, and `--prune`).
  - At startup (and on `refresh()` unless explicit `named_queries` were injected), `retcon-mcp` loads enabled rows from `retcon.NamedQueries` (returning an empty list with a warning if the table does not exist yet on pre-M9.3 databases) and registers each valid query as `run_<name>({turn_id, params?})` -> `{rows, count}` (`params` is required in the JSON Schema only when at least one parameter has `required: true`). Malformed rows, invalid queries (aggregates/`GROUP BY`, unknown source table, wrong PK arity, missing `INLINE` `step`, invalid names/types, or out-of-range `MaxRows`), and tool-name collisions are logged as errors and skipped without crashing server startup.
  - Each `run_<name>` call runs through `TurnStore.run_read` (enforcing `PendingTurns.Principal` ownership) and delegates to `turn.sql(..., sources=..., max_rows=MaxRows)`, recording `READ` edges for every declared source row and `SQL` `StepScopes` with `RowLimit = MaxRows` while checking quarantine (I1, I2). Exceeding `MaxRows` returns `UNBOUNDED_QUERY` without recording lineage or capturing `snapshot_ts` (I11). No raw SQL tool is ever exposed.
- **Handoffs & escrowed actions:**
  - `send_handoff({turn_id, to_agent, payload})` -> `{handoff_id, to_agent}`
  - `receive_handoffs({to_agent?, max_duration?, limit?})` -> `{handoffs, count}`
  - `request_action({turn_id, action_type, payload})` -> `{action_id, action_type, hold_seconds, approval_required, risk_tier}` (`action_type` carries an `enum` of configured `retcon.EscrowPolicies` types when non-empty)
- **Structured errors:** Tool failures return `CallToolResult(is_error=True)` with JSON payload `{error, retryable, stop, message}`. `UnauthenticatedError` maps to `{"error": "UNAUTHENTICATED", "retryable": false, "stop": true, "message": "..."}`, and `ForbiddenAgentError` maps to `{"error": "FORBIDDEN_AGENT", "retryable": false, "stop": true, "message": "..."}`. `QuarantinedError` maps to `{"error": "QUARANTINED", "retryable": false, "stop": true, "message": "..."}` and deletes the `OPEN` turn row so the agent stops rather than retries. `TurnConflictError` maps to `{"error": "TURN_CONFLICT", "retryable": true, "stop": false, "message": "..."}`, `TurnTooLargeError` maps to `{"error": "TURN_TOO_LARGE", "retryable": false, "stop": false, "message": "..."}`, and `UnboundedQueryError` (unfiltered `aggregate_<S>` or `run_<name>` exceeding `MaxRows`) maps to `{"error": "UNBOUNDED_QUERY", "retryable": false, "stop": false, "message": "..."}`.

## 15. Cloud Support Portal Contract (M10, in progress, D33)

The isolated Cloud Support Portal layers `demo/schema/support_portal.sql` strictly after `schema/migrations/0001_retcon_core.sql` and `demo/schema/support_swarm.sql` (adding `OrderItems`, `ShipmentEvents`, `CaseMessages`, `WorkReceipts`, `RetconChanges` updates, and untracked `portal.*` operational tables excluded from lineage and `RetconChanges`). Core `schema/` is unchanged.

- **Declarative Retcon manifest (`infra/support-portal.example.yaml`):** Tracks all 10 business tables (`Customers`, `CustomerLinks`, `Tickets`, `Orders`, `Refunds`, `AgentMemory`, `OrderItems`, `ShipmentEvents`, `CaseMessages`, `WorkReceipts`) with `tracking: inline`, `policy: MVCC_RESTORE`, and `clean_view: true`; defines HTTP OIDC escrow and compensation routes for `refund_instant` (`LOW`, `hold_seconds: 1`) and `refund_standard` (`HIGH`, `hold_seconds: 600`) targeting `${PORTAL_SINK_URL}/refunds` and `${PORTAL_SINK_URL}/compensations`; trusts transaction tag `legacy-sync`; configures `refund-velocity` guard in `preview` mode; and registers named query `customer_links` (`max_rows: 200`, exposed by `retcon-mcp` as `run_customer_links`).
- **Support proxy mode (`dashboard/support.go`, `RETCON_APP_MODE=support`):** Default `RETCON_APP_MODE=operator` is unchanged. In `support` mode, the proxy requires `RETCON_CONTROLLER_URL`, verifies IAP JWTs (unless `RETCON_IAP_DISABLED=true` in local dev), serves `GET /health` and `GET /api/me` (`{email, role, auth_mode, dashboard_url, database_id}`), resolves `role` (`supervisor` if in `RETCON_SUPERVISOR_USERS`, else `staff`), strips client-supplied `X-Retcon-Portal-*` headers, stamps `X-Retcon-Portal-User` and `X-Retcon-Portal-Role`, and forwards allowlisted `/api/desk/*` routes (plus `Idempotency-Key`) to the controller using an OIDC ID token.
- **Backend services (`demo/src/retcon_demo/portal/`):** Four entrypoints packaged in `demo/Dockerfile` (built via `demo/cloudbuild.yaml`): `retcon-portal-controller` (desk API, worker lease/budget/lifecycle API, scheduler `/internal/reconcile`, sink `/internal/receipts`, Cloud Tasks outbox enqueueing), `retcon-portal-worker` (Cloud Tasks `POST /tasks/execute`; zero Spanner IAM and zero Spanner/SDK imports; accesses business data strictly via `retcon-mcp`), `retcon-portal-sink` (`POST /refunds` and `POST /compensations` forwarding to the controller with `Idempotency-Key`; zero Spanner IAM), and `retcon-portal-bootstrap` (fail-closed fresh DB creation, ownership marker in `portal.Meta`, catalog seed, and intake enablement).
