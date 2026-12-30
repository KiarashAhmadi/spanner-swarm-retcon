# Retcon Contracts

Binding shared contract across the Go control plane (`controlplane/`), operator dashboard (`dashboard/`), Retcon Spanner MCP server (`mcp/`, including its private Python engine under `mcp/src/retcon_mcp/_internal/` per [D38](decisions.md)), schema (`schema/`), demo (`demo/`), and end-to-end tests (`e2e/`). Do not deviate without agreement across all affected components.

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
  - **Go:** `[]byte` holds raw bytes (base64-encoded on `RowKey` encode, raw `[]byte` returned by `ParseRowKeyTyped`). When `RowKeyTyped` receives a `string` for `baseType == "BYTES"` (e.g. from `GenericColumnValue`), it validates standard padded base64 and emits it directly without double-encoding.
  - **Python:** `google-cloud-spanner` accepts and returns **base64-encoded** `bytes` (e.g. `b"3q2+7w=="`, `b""`). The Python engine inside `retcon-mcp` follows that exact convention: `BYTES` values are validated base64-encoded `bytes` (or ASCII `str`), validated with `base64.b64decode(v, validate=True)` and canonicalized to `base64.b64encode(raw).decode("ascii")` without double-encoding. `KeySet`, mutations, and query params pass canonical base64 `bytes`.
- Shared golden test vectors live in `schema/rowkey_vectors.json` (7 untyped legacy vectors without `"types"` plus typed vectors with `"types"` covering all 7 PK types, normalization edge cases, and a 7-column composite key) and are tested for both encoding and decoding by Go and Python.

## 2. Business Tables & Multi-Schema Discovery

- A **canonical business table name** is `name` when `TABLE_SCHEMA = ''` (default schema) and `schema.name` for customer named schemas (e.g. `Entities`, `app.Assets`).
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
- Migrations are applied together in a single create-database call (optionally with extra workload DDL files via `migrate.CreateDatabaseWithExtraDDL` / `withdb --extra-ddl`) so tables, indexes, queues, and property graphs are created in one operation.
- **Namespace & fallback policy (D18, verified in `docs/spanner-notes.md`):**
  - Core tables, indexes, and the property graph live inside the `retcon` named schema (`CREATE SCHEMA retcon`). A customer's default-schema table named `Incidents` coexists cleanly with `retcon.Incidents`.
  - The queue (`retcon_HandoffQueue`, non-interleaved) remains at top level because Cloud Spanner does not currently support queues inside named schemas, nor cross-schema interleaving.
  - `TableName` columns are `STRING(260)` to fit `schema.table` (`128 + 1 + 128`). All are `NOT NULL` except `retcon.Alerts.TableName`.
  - `FORCE_INDEX` hints for named-schema indexes **must** wrap the entire qualified name in a single pair of backticks: ``@{FORCE_INDEX=`retcon.RowWritesByRow`}`` (keep `<col> IS NOT NULL` predicates on `NULL_FILTERED` indexes).

### `0001_retcon_core.sql`

The following DDL mirrors the [core migration](../schema/migrations/0001_retcon_core.sql), with comments describing current behavior. For existing databases, use the additive upgrade and explicit legacy cutovers described in [schema/README.md](../schema/README.md).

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
  SourceStepId STRING(36) NOT NULL,    -- 'untracked' if no INLINE or SIDECAR writer is known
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
  Reason STRING(24) NOT NULL,          -- See §8 for review reasons across all policies
  ConflictColumns ARRAY<STRING(128)>,
  BaseImage JSON, PoisonImage JSON, CurrentImage JSON,
  Status STRING(16) NOT NULL,          -- OPEN | RESOLVED
  Choice STRING(16),                   -- keep_current | restore_base | apply_policy
  ResolvedBy STRING(128),
  CreatedAt TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
  ResolvedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true)
) PRIMARY KEY (IncidentId, TableName, RowKey);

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

CREATE TABLE retcon.Alerts (
  AlertId STRING(64) NOT NULL,         -- deterministic hash, so re-detection is idempotent
  Kind STRING(40) NOT NULL,            -- GUARD_BREACH (plus legacy QUARANTINED_ROW_MUTATED_EXTERNALLY)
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
  Statement STRING(MAX) NOT NULL,      -- SQL or GQL; retcon-mcp rejects aggregates
  Params JSON NOT NULL,                -- [{"name":"cid","type":"STRING","required":true}]
  Sources JSON NOT NULL,               -- [{"table":"Customers","key":["CustomerId"],"step":"RetconStepId"}]
  MaxRows INT64 NOT NULL,
  Enabled BOOL NOT NULL
) PRIMARY KEY (QueryName);

-- Top-level non-interleaved queue (kept in sync via transactional Send/Ack).
CREATE QUEUE retcon_HandoffQueue (
  HandoffId STRING(36) NOT NULL,
  Payload JSON NOT NULL                -- {"to_agent": "..."} only
) PRIMARY KEY (HandoffId);

CREATE PROPERTY GRAPH retcon.RetconGraph
  NODE TABLES (
    retcon.AgentSteps KEY (StepId) LABEL Step PROPERTIES (StepId, AgentId, RunId, Kind, Status, IncidentId, CommitTs),
    retcon.RowWrites AS WrittenRows KEY (StepId, TableName, RowKey) LABEL WrittenRow PROPERTIES (TableName, RowKey, Op, CommitTs),
    retcon.Handoffs KEY (HandoffId) LABEL Handoff PROPERTIES (HandoffId, ToAgent, Status)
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
      LABEL SentHandoff NO PROPERTIES
  );
```

### Demo & Test Fixture Schemas (Outside `schema/`)

- **`demo/schema/support_swarm.sql`**: E-commerce demo business tables (`Customers`, `CustomerLinks`, `Tickets`, `Orders`, `Refunds`, `AgentMemory` with `ARRAY<FLOAT32>(vector_length=>768)` exact KNN via `COSINE_DISTANCE`), `CustomerId` indexes, and `SupportGraph`.
- **`demo/schema/support_portal.sql`**: Applied after `support_swarm.sql` for the isolated Cloud Support Portal (§15); adds four tracked business tables and untracked `portal.*` operational tables.
- **`controlplane/internal/testdb/testdata/generic_fixture.sql`**: Neutral domain-agnostic fixture used by non-demo Go, MCP, and core E2E integration tests (`Entities`, `EntityLinks`, `Records`, `Embeddings`, `EntityGraph`, customer named schema `app.Assets`, untracked default-schema `Actions`, and untracked `UntrackedNotes`).

## 4. Contamination Semantics

Starting from the flagged step, repeat until a fixed point (nothing added):

1. **Step edge:** any step with a `retcon.StepInputs` row whose `SourceStepId` is contaminated.
2. **Row carry:** any step with a `READ` input on `(TableName, RowKey)` that a contaminated step wrote, where `SnapshotTs >=` that contaminated write's `CommitTs` and (if the incident already recorded `RestoredTs` for the row) `SnapshotTs < RestoredTs`. This catches readers after a clean partial update overwrote `RetconStepId` while poisoned columns remained.

A clean step that blindly updates a poisoned row without reading poisoned state is **not** contaminated; it is a healthy edit subject to I7.

Known MVP limitation: readers of a scope from which poison *removed* a row are not detected yet; scopes are still recorded in `retcon.StepScopes`, and M2.4 tracks adding scope-based matching.

Blast-radius traversal uses hop-by-hop BFS (not quantified path patterns, which enumerate walks) over `retcon.RetconGraph`.

## 5. Commit Gate

Inside each attempt of the serializable read-write transaction, the private pending-turn participant (§14.2) checks ownership and turn state first. It returns the prior result for a committed turn or buffers completion for a valid open turn. The gate then runs before business and lineage writes. A rejection rolls back the buffered completion too. Reject with `QuarantinedError` if any of the following holds:

1. Any read source step (`SourceStepId`), the agent's previous turn (`PrevStepId`), or the consumed handoff's sender step has `Status = 'QUARANTINED'`.
2. The consumed handoff is missing or has `Status = 'CANCELLED'`.
3. Any row read has a `retcon.QuarantinedRows` entry with `PoisonTs <= SnapshotTs AND (RestoredTs IS NULL OR SnapshotTs < RestoredTs)`.

An already consumed handoff instead raises `HandoffConsumedError`. The transaction also rechecks `retcon.TablePolicies` and rejects attempted writes to `READ_ONLY_TRACKED` tables with `ReadOnlyTableError`.

The half-open interval `[PoisonTs, RestoredTs)` guarantees that a slow agent that read poisoned data and commits after undo is still rejected, while an agent that read the clean pre-poison or post-restore version is not rejected.

## 6. Containment Protocol

1. Quarantine the flagged step alone first.
2. Run hop-by-hop BFS (`BlastRadius`) on a fresh strong read-only transaction (running queries of a BFS level concurrently on the same read-only transaction to minimize round trips).
3. Quarantine pending steps in batches (default 25 steps), one read-write transaction per batch. Include already quarantined steps if their queued handoffs still need cancellation or the incident's row intervals are missing or start too late.
4. Repeat from step 2; terminate only when a strong-read BFS finds nothing new (I5), then mark the incident `CONTAINED` with `ContainedAt`.

Each batch transaction atomically performs (I4):
- Update `retcon.AgentSteps`: set `Status = 'QUARANTINED'`, `IncidentId`, `QuarantinedAt` (never overwrite another incident's existing `IncidentId`).
- Upsert `retcon.QuarantinedRows` for rows written by the batch with the minimum `PoisonTs`.
- For `QUEUED` handoffs from the batch: set `Status = 'CANCELLED'`, `IncidentId`, and ack/delete their `retcon_HandoffQueue` message.

All containment operations are idempotent; no leases or locks between coordinator instances are required (I8).

## 7. External Actions (Removed in M11.4, D34)

External actions, the escrow dispatcher, dynamic hold rules, approval gating, multi-sink routing, and the compensation sweeper were removed in M11.4 per [D34](decisions.md), and invariant I9 was retired without renumbering (see [invariants.md](invariants.md)). Retcon recovers tracked agent state in Cloud Spanner only; applications own any external side effects and their compensation. The unused schema tables, indexes, queue, graph elements, and change-stream entry were removed from fresh installs in M11.5 (D35); existing databases drop them only via `retcon retire-actions --apply` (see [infra/README.md — Removing external actions](../infra/README.md#removing-external-actions-m11-cutover-runbook)).

## 8. Surgical Undo & Review (D7, D9, I6, I7, I12)

For each `(TableName, RowKey)` written by contaminated steps with contaminated commit timestamps $C_1 < C_2 < \dots < C_n$:

- `base` = row version at $C_1 - 1\mu\text{s}$.
- `poisonCols` = union of column diffs `(row@(Ci - 1µs) -> row@Ci)` across $i = 1..n$ (excluding tracking columns).
- `healthyCols` = union of column diffs `(row@Ci -> row@(C(i+1) - 1µs))` for $i = 1..n-1$ and `(row@Cn -> current)` (excluding tracking columns). Diffing against `current` also detects rogue writes that bypassed `retcon-mcp`.
- `cleanWriteAfterPoison` = true when ``retcon.RowWrites@{FORCE_INDEX=`retcon.RowWritesByRow`}`` has any row for `(TableName, RowKey)` with `CommitTs > C1` authored by a `StepId` outside the contaminated cone (read in the same transaction as `current`).

The pure `PlanRow` planner is shared by dry-run preview and resolve. Missing history outside version retention routes to `RETENTION_EXPIRED` before policy selection. For the default `MVCC_RESTORE` policy:
- `base` absent, `current` present, `healthyCols` empty, and `cleanWriteAfterPoison` false → delete the row, **unless** a live referencing child row (interleaved or FK, tracked or untracked) exists outside the current transaction's delete set, in which case route the parent to human review (`REFERENTIAL_CONFLICT`, D19) leaving it untouched and quarantined (demotion propagates transitively upward within the batch).
- `base` absent, `current` present, and (`healthyCols` non-empty or `cleanWriteAfterPoison` true) → route to human review (`EDITED_INSERT`), row stays untouched and quarantined.
- `base` present and the final poisoned write deleted a then-present row that is still absent → re-insert `base` **only** if `healthyCols` is empty. Otherwise route to `OVERLAP` to preserve intervening healthy edits.
- Both `base` and `current` absent, or a healthy deletion left the row absent → leave it deleted (`NOOP`).
- Both `base` and `current` present with no poisoned column changes → `NOOP`.
- Both `base` and `current` present, `healthyCols` empty, `poisonCols` non-empty, and `cleanWriteAfterPoison` true → route to human review (`OVERLAP` with `ConflictColumns = poisonCols`), row stays untouched and quarantined (prevents silently reverting a clean same-value write).
- Both `base` and `current` present, `poisonCols ∩ healthyCols == ∅` (and not caught by the `cleanWriteAfterPoison` rule above) → set `poisonCols` to `base` values while keeping `healthyCols`.
- Both `base` and `current` present, `poisonCols ∩ healthyCols != ∅` → route to human review (`OVERLAP`), row stays untouched and quarantined.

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
  - `APPEND_REVERSAL`: clean poisoned inserts plan `REVERSE` (inserting a compensating reversal row per `ReversalConfig` with `mode="ROW"`), never changing business columns of the poisoned row while re-stamping its tracking metadata to a clean `RETCON` step (`retcon.RowHeads` only for `SIDECAR`, D22), and committing reversal + `RowWrites` + `RestoredTs` atomically (I8). Edited inserts route to `EDITED_INSERT`; poisoned updates/deletes route to `POLICY_REVIEW`. As a safety net for stored legacy `mode="ACTION"` rows remaining in `retcon.TablePolicies`, both preview and resolve route those inserts to `POLICY_REVIEW` so they agree, and resolving them with `choice = "apply_policy"` returns `409 Conflict` with migration guidance (new or updated configurations reject `mode="ACTION"`).
  - `DELTA_RECONCILE`: when base and current are present and poison touched configured `DeltaColumns`, sets each poisoned delta column to `current - Σ(after_i - before_i)` using exact `INT64`/`NUMERIC` arithmetic (D21) while applying standard MVCC overlap checks to non-delta columns; falls back to MVCC rules when base/current is absent or routes to review when a delta cannot be computed (e.g. `NULL`).
  - `REVIEW_ALWAYS`: any row with something to undo routes to `POLICY_REVIEW`; no-op rows close without a review item.
  - `READ_ONLY_TRACKED`: any recorded write routes to `POLICY_REVIEW`; the resolver never writes to the table.
  - `REVERSE` and `RECONCILE` rows each execute in their own single-row transaction; a `CHECK` constraint violation (`codes.OutOfRange`, see `docs/spanner-notes.md`) opens a `CONSTRAINT_VIOLATION` review item in a follow-up transaction while leaving the row untouched and quarantined.
  - Human review resolution (`POST /v1/incidents/{id}/reviews`) supports `choice` in `keep_current | restore_base | apply_policy`: `apply_policy` runs `APPEND_REVERSAL` or `DELTA_RECONCILE` under human approval, and `restore_base` returns `409 Conflict` on `APPEND_REVERSAL` and `READ_ONLY_TRACKED` tables. On `DELTA_RECONCILE` tables, `apply_policy` re-reads the current row inside the write transaction and invokes the same pure `PlanRow` planner used by preview and resolve: if `PlanRow` returns `RECONCILE`, all delta and non-delta `RestoreValues` are applied together with the `RETCON` step, `RowWrites`, and `RestoredTs` in the same transaction (a `CHECK` constraint violation rolls back and leaves the review `OPEN`); if `PlanRow` returns `REVIEW` (for example a healthy edit overlaps a poisoned non-delta column) or any non-`RECONCILE` action, nothing changes and `409 Conflict` is returned telling the operator to choose `keep_current` or `restore_base` (I7).
  - For an open `RETENTION_EXPIRED` item, `restore_base` and `DELTA_RECONCILE`'s `apply_policy` cannot use missing history. Repeating an already resolved choice is idempotent; changing the recorded choice returns `409 Conflict`.
- **Sidecar (`SIDECAR`) undo & restamp semantics:** `ReadRowSnapshot` reads business `dataCols` only and fetches `LastStepId` from `retcon.RowHeads` using the same `RowReader` (historical MVCC `ReadRowAtTimestamp` reads skip `retcon.RowHeads`). `DELETE` deletes both the business row and `retcon.RowHeads`; `REINSERT`/`RESTORE`/`MERGE` write business data columns only and upsert `retcon.RowHeads`. On `NOOP` restamp (when `current` is present and its `LastStepId` is in the contaminated cone) or review `keep_current` restamp, the resolver inserts a `RETCON` step with no `retcon.RowWrites` rows (`writes = nil`), upserts `retcon.RowHeads` to the new `RETCON` step, and closes `RestoredTs` — leaving the customer table completely untouched. Review `restore_base` follows the same `DELETE`/`REINSERT`/`RESTORE` sidecar rules.

## 9. Healing Replay (D6)

For a `RESOLVED` incident:
- Find handoffs consumed by contaminated steps whose sender step is outside the contaminated cone, excluding the handoff consumed by `FlaggedStepId` unless `include_root = true`.
- Skip originals already replayed. If any candidates remain, create a `RETCON` step, insert new `retcon.Handoffs` rows with `ReplayOf = <original HandoffId>`, and send corresponding `retcon_HandoffQueue` messages in one transaction.
- The unique index on `ReplayOf` (`retcon.HandoffsByReplayOf`) makes replay idempotent.
- Replay creates internal handoffs only and never sends or reverses external business requests; applications own deduplication, idempotency, and compensation for any external effects triggered when replayed work executes.

## 10. Clean Views & Direct Writes (M7.2, M12)

- **Clean views:** `retcon views --tables=... | --all-tracked [--dry-run | --apply]` generates `<Table>_Clean` (`CREATE OR REPLACE VIEW ... SQL SECURITY INVOKER`, explicit non-hidden business columns) filtering out rows with an open `retcon.QuarantinedRows` entry across all 7 supported PK types.
- **Direct writes & retired drift detector (M12, [D36, D37](decisions.md)):** The drift detector (`retcon-detector`, `cmd/detector`, `internal/drift`), external-write classification, drift reporting, new `QUARANTINED_ROW_MUTATED_EXTERNALLY` alert generation, detector webhooks, quarantine Pub/Sub notifications, and the `RetconChanges` Change Stream and drift tables (`retcon.DriftEvents`, `retcon.DriftRules`, `retcon.StreamPartitions`) on fresh installs were removed in M12. Direct writes outside Retcon are not monitored asynchronously; direct edits to quarantined rows remain protected during resolution by MVCC diffing (I7), and `retcon.Alerts` retains Guard (`GUARD_BREACH`) and historical pre-M12 `QUARANTINED_ROW_MUTATED_EXTERNALLY` alerts. Existing databases keep legacy drift tables and change streams untouched during additive `retcon upgrade` (see [infra/README.md — Removing the drift detector](../infra/README.md#removing-the-drift-detector-m12-cutover-runbook)).

## 11. Go Packages & Coordinator HTTP API

Packages under `controlplane/`:
- `internal/store`: centralized core object names & canonical table-name helpers (`names.go`: `SchemaRetcon`, `Table*`, `Index*`, `GraphRetcon`, `QueueHandoff`, `CanonicalTableName`, `SplitTableName`, `IsValidTableName`, `QuoteTableName`, `IsRetconTable`), status/kind/tracking-mode constants, `RowKey`, `ParseRowKey`, `LoadCatalog(ctx, client) (map[string]Table, error)`, `RetconStep(stepID, runID string, writes []Write) []*spanner.Mutation`.
- `internal/migrate` & `cmd/migrate`: embeds a byte-for-byte copy of `schema/migrations/0001_retcon_core.sql` (`core_schema.sql` / `CoreSchemaSQL`, verified by `TestEmbeddedCoreSchemaMatchesMigration`) so container builds (`controlplane/Dockerfile`, whose build context is `controlplane/`) stay self-contained; exports `EmbeddedCoreStatements`, `LoadDDLPaths`, `CreateDatabaseWithExtraDDL`, `CreateDatabaseRaw`, and `UpdateDatabaseDDL`.
- `internal/attach` & `cmd/retcon`: onboarding, upgrade, clean-view, and declarative configuration CLI (`inspect [--json]`, `attach --tables=... | --all-tables [--mode=inline|sidecar] [--hidden-columns=auto|true|false] [--retention=7d] [--dry-run | --apply]`, `detach [--tables=... | --all] [--drop-columns] [--force] [--dry-run | --apply]`, `upgrade [--dry-run | --apply]`, `retire-actions [--ack-file=<path>] [--dry-run | --apply]`, `views --tables=... | --all-tracked [--dry-run | --apply]`, `apply -f <retcon.yaml> [--database=<id>] [--dry-run | --apply] [--prune]`, `registry -f <retcon.yaml>`). `attach`, `detach`, `upgrade`, `retire-actions`, `views`, and `apply` default to `--dry-run`; `--apply` executes DDL via `UpdateDatabaseDdl` and transactional metadata updates without recreating the database or touching customer rows. Passing `--stream` to `inspect`, `attach`, or `detach` is rejected with migration guidance pointing to the M12 cutover runbook. `upgrade` diffs the embedded declarative core schema against `INFORMATION_SCHEMA` and only emits additive `CREATE TABLE`, `CREATE INDEX`, and nullable `ALTER TABLE ... ADD COLUMN` statements (refusing any other schema difference, D20), leaving legacy drift tables and change streams untouched with an informational warning. `detach --all` refuses and reports every change stream watching any `retcon.*` table (and `--drop-columns` refuses when a stream explicitly tracks `RetconStepId` or `RetconCommitTs`) rather than silently dropping a stream (D37). Packaged at `/usr/local/bin/retcon` alongside `coordinator` and `guard`.
- `internal/config`: strict declarative `retcon.yaml` (`apiVersion: retcon.dev/v1`) parser (env placeholder interpolation `${VAR}` / `${VAR:-default}` inside string scalar values, unknown-key and duplicate-key rejection, rejection of obsolete `databases[].drift` and `databases[].stream` with migration guidance pointing to the M12 cutover runbook, and full schema validation), `RETCON_REGISTRY` JSON exporter (`[{"id","project","instance","database","service_account"}]`), and idempotent planner/applier reconciling DDL (attach/upgrade + optional `<Table>_Clean` views) and metadata rows across the four tables `retcon.TrackedTables`, `retcon.TablePolicies`, `retcon.GuardRules`, and `retcon.NamedQueries` (leaving absent rows untouched unless `--prune`, preserving `GuardRules.LastRunAt`, and leaving any legacy `retcon.DriftRules` rows unread and unpruned). Example manifest: `infra/retcon.example.yaml` (application-neutral onboarding sample; two-database demo/brownfield fixture in `demo/infra/support-swarm.example.yaml`).
- `internal/testdb`: `Client(t)`, `Commit(t, StepSpec)` fixture matching `retcon-mcp` writes, neutral fixture `testdata/generic_fixture.sql`, and `cmd` `internal/testdb/withdb` (supporting repeatable `--extra-ddl <path>`).
- `internal/lineage`: `BlastRadius(ctx, txn *spanner.ReadOnlyTransaction, stepID, incidentID string) (*Cone, error)` returning `Cone` (`Steps`, `Rows` with contaminated commit times, `Handoffs`).
- `internal/registry`: multi-database configuration loader (`RETCON_REGISTRY` inline JSON array `[{"id","project","instance","database","service_account"}]` or `RETCON_REGISTRY_FILE`, falling back to `RETCON_SPANNER_PROJECT` / `RETCON_SPANNER_INSTANCE` / `RETCON_DATABASE` with `id = RETCON_DATABASE`) and isolated per-database Spanner client opener with optional IAM service account impersonation (`spanner.Scope`).
- `internal/contain`, `internal/api` + `cmd/coordinator` (`internal/api/resolve.go`, `internal/api/replay.go`, `internal/api/alerts.go`, `internal/api/triggers.go`, `internal/api/dashboard.go`, and `internal/api/multidb.go` wire resolve, replay, alerts, guard triggers, read-only dashboard, and multi-database routing).
- `internal/dashboard`: read-only Spanner queries powering the operator dashboard and alerts endpoints.
- `internal/resolve`, `internal/replay`.
- `internal/guard` + `cmd/guard` (evaluates enabled `retcon.GuardRules` in single-use read-only transactions, posts triggers to `/v1/triggers` or `/v1/db/<id>/triggers` with Google OIDC auth, and delivers Slack, PagerDuty Events v2, and generic JSON alerts from env/Secret Manager; supports `-once` for scheduled Cloud Run jobs; packaged at `/usr/local/bin/guard`).

**Target selection:** There is no default database name. Single-database commands use `RETCON_SPANNER_PROJECT`, `RETCON_SPANNER_INSTANCE`, and `RETCON_DATABASE` (or equivalent flags where supported). `retcon apply` and `retcon registry` read their targets from the manifest; `cmd/coordinator` also accepts `RETCON_REGISTRY` or `RETCON_REGISTRY_FILE` (D24). Both `infra/deploy.sh` and `infra/teardown.sh` require `RETCON_SPANNER_PROJECT`. Deployment can take database targets from `--config` / `RETCON_CONFIG`; teardown requires explicit instance and database variables for `--delete-database`.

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
- `POST /v1/triggers` `{source, mode: "contain"|"preview", step_id? | (agent_id, run_id, turn_seq)? | (table, row_key)?, reason?, dedupe_key?, alert_channels?}` — resolves the step locator, runs containment (`FlagAndContain`, `FlaggedBy="guard:<source>"`) or read-only dry-run preview (`resolve.Preview`, I12), records `retcon.GuardTriggers` keyed by `(source, dedupe_key)` (defaulting `dedupe_key` to `step_id`) and a deterministic `GUARD_BREACH` row in `retcon.Alerts`, and returns the earlier result with `deduplicated: true` on repeats.
- `POST /v1/resume` — resumes every incident in `FLAGGED`, `CONTAINING`, or `RESOLVING` across every registered database and reports per database (`{databases: {<id>: ResumeResult}, resumed, contained, resolved, errors?}`). Also runs on startup before `ListenAndServe()` in registry order (one `Resume` per database, never re-running databases that already succeeded, and keeping the `Resume` context free of a retry deadline so healthy long-running recovery is not cut short). Startup only—never `POST /v1/resume`—applies a bounded 180s shared retry budget (`1s`–`10s` cancelable exponential backoff with `0–25%` jitter, reset per database; zero new env vars or IAM privileges; paired with `startup_probe.failure_threshold = 42` in `infra/terraform/modules/retcon/services.tf`) solely for gRPC `codes.Unauthenticated`-wrapped `impersonate: status code 403` errors (`iam.serviceAccounts.getAccessToken` / `IAM_PERMISSION_DENIED` on `iam.googleapis.com`, excluding disabled-API/account, billing/user-project, org-policy, and VPC-SC denials); generic Spanner `PermissionDenied`, other auth/gRPC errors, and non-fatal per-incident `res.Errors` are not retried, a non-retryable fatal error still checks remaining databases without further retries, and budget exhaustion or cancellation fails closed (exit `1`). Retry logs record only the database ID, permission name, attempt, elapsed time, and backoff (never raw error bodies or credentials). (`POST /v1/db/{id}/resume` resumes only database `{id}`.)

Read-only dashboard inspection endpoints (D15; Spanner-only via lock-free strong read-only transactions — single-use strong read for `GET /v1/steps`, one consistent strong `ReadOnlyTransaction` per multi-query endpoint so sub-queries share a snapshot timestamp, and two single-use MVCC `ReadTimestamp` reads for `diff` — `schema/` completely untouched, zero new mutations, preserving I6/I12). Common conventions: timestamps are normalized to UTC; empty JSON slices encode as `[]` (never `null`); list endpoints default to `limit=50` (clamped at max `200`) and `offset=0`, fetching `limit+1` rows to return `has_more` and `next_offset`; `/v1/tables/{table}/*` validates `{table}` (canonical `table` or `schema.table`) strictly via `store.IsValidTableName` and against `store.LoadCatalog` (`404` if absent) and quotes each segment separately via `store.QuoteTableName`; large numeric vector columns (`ARRAY<FLOAT32>` or `ARRAY<FLOAT64>` with length `> 8`, e.g. `Embeddings.Embedding`) are summarized as `{"__retcon_vector__": true, "length": N, "element_type": "FLOAT32"|"FLOAT64"}`:

- `GET /v1/overview` — returns `{as_of, incidents_by_phase, open_reviews, active_quarantined_rows, open_alerts, total_steps, quarantined_steps}`.
- `GET /v1/alerts?kind=&limit=50&offset=0` — returns `{alerts: [{alert_id, kind, severity, table, row_key, commit_ts, incident_id, step_id, transaction_tag, source, detail, notified_at, created_at}], has_more, next_offset}` ordered by `CreatedAt DESC, AlertId DESC` (`kind` optionally filters `GUARD_BREACH` or historical pre-M12 `QUARANTINED_ROW_MUTATED_EXTERNALLY`).
- `GET /v1/incidents?phase=&limit=50&offset=0` — returns `{incidents, has_more, next_offset}` (`contain.Incident` fields plus `open_reviews`, with `steps` counted via `retcon.AgentStepsByIncident`), ordered by `CreatedAt DESC, IncidentId DESC`.
- `GET /v1/steps?agent_id=&run_id=&kind=&status=&incident_id=&limit=50&offset=0` — returns `{steps, has_more, next_offset}` (each step: `{step_id, agent_id, run_id, turn_seq, kind, prev_step_id, snapshot_ts, commit_ts, status, incident_id, quarantined_at}`), ordered by `CommitTs DESC, StepId DESC`.
- `GET /v1/steps/{id}` — returns `{step, next_step_ids, inputs, scopes, writes, handoffs}` (`404` if missing).
- `GET /v1/lineage/{step_id}?direction=both&max_depth=10&max_nodes=200` — bounded lineage graph (`direction` in `both|forward|upstream`; caps `max_depth<=25`, `max_nodes<=500`; `404` if root missing). Returns `{root_step_id, direction, truncated, nodes, edges, rows, handoffs}`, where `nodes` include `depth` (`0` root, `+k` downstream, `-k` upstream) and `relation` (`root|downstream|upstream`), and `edges` carry `kind` (`READ|TURN|HANDOFF|ROW_CARRY`). Forward traversal follows §4 (including row-carry with `SnapshotTs >= CommitTs` and `< RestoredTs` when set); upstream walks `retcon.StepInputs` and reverse row-carry (`retcon.RowWritesByRow` with `CommitTs <= input.SnapshotTs`).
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
- Server-side identity stamping (D16): on both unprefixed (`/api/...`) and database-prefixed (`/api/db/{db}/...`) routes, overwrites `flagged_by` on `POST .../incidents` and `resolved_by` on `POST .../incidents/{id}/reviews` with the verified operator email before forwarding (removing case-folding duplicate keys; client-supplied values are never trusted).

## 12. Standalone Python SDK (Removed in M13.5, D38)

The standalone `retcon-sdk` distribution, public `retcon` Python import, and generic external `Turn.commit(in_transaction=...)` callback were removed in M13.5 per [D38](decisions.md) (no compatibility package). The Python snapshot, lineage, row-key, read-only policy, and commit-gate engine now lives privately under `mcp/src/retcon_mcp/_internal/` (never re-exported from `retcon_mcp`), and `in_transaction` is replaced by a narrow, typed, server-private D31 pending-turn completion participant (see §14.2). All callers — agents and trusted `IMPORT`/`HUMAN` writers alike — access tracked tables strictly through `retcon-mcp` (§14).

Internal engine invariants preserved behind `retcon-mcp`:

- All reads in a turn share one snapshot timestamp: the first read is a strong single-use read that captures the read timestamp; subsequent reads use single-use reads at that exact timestamp, so no transaction stays open while the caller thinks between tool calls (I3).
- Every read performs a strong quarantine check and raises `QuarantinedError` early (D8), mapped to a structured `QUARANTINED` MCP error.
- `commit()` uses mutations only (no DML) in order: the server-private D31 `PendingTurnCompletion` check/update (short-circuiting on already-`COMMITTED` turns), gate reads, `CURRENT_TIMESTAMP`, then writes (`AgentSteps` / `Handoffs` parent mutations before interleaved child/queue `send` mutations).
- `TableSchema` exposes `policy` loaded from `retcon.TablePolicies` (default `"MVCC_RESTORE"`). `insert()`, `update()`, and `delete()` on a `READ_ONLY_TRACKED` table immediately raise `ReadOnlyTableError`, and `commit()` re-reads `retcon.TablePolicies` inside the commit transaction so stale catalogs cannot bypass the guard.
- Writing the same `(table, key)` twice in one turn raises `DuplicateWriteError`.

## 13. Testing Conventions

- Integration tests use Go build tag `integration` and pytest markers `integration` or `portal_integration` (while `demo`, `deployed`, `deployed_gemini` and `portal_deployed` are selected separately).
- **Independent clients (D42):** `e2e/` installs and collects without `retcon-demo`. Its test-only `retcon_e2e.mcp_client` calls public Streamable HTTP tools, using explicit `none` auth on loopback or audience-bound ID tokens on Cloud Run. It preserves structured errors, supports concurrent callers and closes owned connections deterministically. Only reads and idempotent `commit_turn` may retry `TURN_CONFLICT`; never retry ambiguous staging. This is not an SDK or a second implementation of tracked writes. Workload tests in `demo/tests/` use the demo client (§16.2) and may consume generic harness helpers, not vice versa.
- **Fixtures:** M11/M12 recovery tests use `controlplane/internal/testdb/testdata/generic_fixture.sql` (`Entities`, `Records`, plus `SidecarItems` attached in sidecar mode for M12). The core named-query parity test uses `e2e/schemas/named_queries_fixture.yaml`, not a workload manifest. Manifest helpers require explicit `manifest_path` and `database_id`; seeding also requires `query_names`.
- `make check` runs `make check-platform` and `make check-demo-offline` (parallelizable), followed by `make check-repo` only after both succeed. Missing required trees fail the corresponding full or side gate. Platform checks need `controlplane/`, `dashboard/`, `e2e/`, `infra/`, `mcp/` and `schema/`, not `demo/` or `repo_checks/`. Demo checks consume the platform. Repository checks require all three trees.
- `make check-repo-tests` runs repository lint, Markdown, import and [platform boundary checks](../repo_checks/test_platform_boundary.py), including gated reverse imports, literal workload paths and build rules. `make check-repo` adds the [disposable checkout proof](../repo_checks/verify_platform_checkout.py). It uses current source without the demo, existing installs or inherited workspace paths, checks offline dependency installation and test collection, runs only `make check-platform` inside the copy, stages exactly the three core images and records a simulated preview without cloud calls. It requires prepared `uv`, npm and Go module caches (see [test setup](../e2e/README.md#offline-checks)). It cannot replace integration, Terraform or live checks.
- All three Go modules (`controlplane/`, `dashboard/`, `demo/portal/`) run `go vet`, `go mod tidy -diff`, pinned `staticcheck` and `deadcode`, with the `integration` tag for control-plane analysis. Repository-wide Markdown and import checks in `repo_checks/` run separately via `pytest --noconftest` from `e2e/`. Each `infra/*.sh` and `demo/infra/*.sh` script must pass `bash -n`; neither group may be empty. Independent groups support `make -j2 check`.
- `make check` includes `check-dashboard` (`check-dashboard-go` and `check-web`) and `check-portal-app` (`check-portal-go` and `check-portal-web`). Install dependencies separately with `npm ci` in `dashboard/web/` and `demo/portal/web/`. Each web target runs `npm run build && npm test` in its own tree. `check-portal-web` requires both installs for a second check in disposable copies: a deliberate portal type error must fail the portal typecheck while the operator still builds. The demo deployment tests verify analogous Go build and staging isolation.
- `make check-terraform` runs `make check-terraform-platform` (six configurations) then `make check-terraform-demo` (two), each with a fresh temporary `TF_DATA_DIR` per root. It checks recursive formatting across `infra/terraform` and `demo/infra/terraform` and runs `terraform init -backend=false` and `terraform validate` in both modules, both examples, and all four live roots (`infra/terraform/live/build`, `infra/terraform/live/runtime`, `demo/infra/terraform/live/swarm-smoke` and `demo/infra/terraform/live/support-portal`), eight configurations in total. It requires provider download access.
- Focused targets listed by `make help` are for iteration only. Never substitute them for `make check` before every commit or the full integration and Terraform checks for completion. Do not run overlapping targets such as `check-portal` or `check-deploy` concurrently with `check-python`.
- `make check-python` runs platform and demo lint, formatting and offline tests with strict markers, then `make check-repo-tests` without the disposable proof. `make check-deploy` runs the shell checks, lints and format-checks the helpers and deployment tests, and runs offline `tests/test_deploy*.py` in `e2e/` then `demo/` (excluding `test_deployed*.py`, failing on an empty group).
- Run integration tests on real Cloud Spanner, not an emulator. Verify the approved project and instance before creating temporary databases. From `controlplane/`, `go run ./internal/testdb/withdb [--secondary] [--extra-ddl <path>]... -- <cmd>` creates `rt_<random>` (max 30 chars) with core `schema/migrations/` plus any `--extra-ddl` workload/fixture files, sets `RETCON_TEST_DATABASE` (and, with `--secondary`, creates and always drops a second temporary database exported as `RETCON_TEST_DATABASE_B`), runs `<cmd>`, drops all temporary databases on success, failure, `SIGINT`, and `SIGTERM`, and waits/retries if the instance is at its database limit.
- `make check-integration` runs `make check-integration-platform` then `make check-integration-demo` (swarm followed by portal). All three temporary-database passes are strictly sequential even under `make -j`, reporting elapsed time and outcome per phase: (1) `check-integration-platform` — Go `controlplane/`, Python `mcp/`, and core `e2e/` tests against two temporary databases (`withdb --secondary --extra-ddl ../controlplane/internal/testdb/testdata/generic_fixture.sql`); (2) `check-integration-swarm` — `demo/` swarm integration tests including `demo/tests/test_multi_run_isolation.py` (excluding portal, paid and deployed cases) against `demo/schema/support_swarm.sql`; (3) `check-integration-portal` — `demo/` Cloud Support Portal integration tests (`-m portal_integration`) against the layered fixture (`--extra-ddl ../demo/schema/support_swarm.sql --extra-ddl ../demo/schema/support_portal.sql`). The separate paid `make check-demo` selects `-m demo` in `demo/` with `--extra-ddl ../demo/schema/support_swarm.sql`.
- Deployed verification is separate: use Cloud Build (no local Docker), verify immutable image digests on live Cloud Run revisions, and use distinct isolated run-owned stacks (§16.5). `make smoke-deployed` selects `-m deployed` only in `e2e/` (multi-DB); `make smoke-demo-scripted` selects `-m deployed` in `demo/` (required scripted swarm). `RETCON_DEMO_ALLOW_PAID=true make smoke-demo-gemini` selects `-m deployed_gemini` in `demo/` (opt-in). `make smoke-support-portal` selects `-m portal_deployed` in `demo/`; its paid Gemini slice requires `PORTAL_TEST_ALLOW_PAID=true`.
- Go integration tests run with `-p 1`. Because tests share one database within a phase, every test uses fresh UUIDs and asserts only on its own IDs.
- Test names/docstrings explicitly name the invariant IDs they verify (e.g. `TestI4_...`).

## 14. Retcon Spanner MCP Server (`retcon-mcp`, D25, D29, D30, D31, D32, D38)

Python MCP server package (`mcp/`, embedding the private Python engine under `mcp/src/retcon_mcp/_internal/` per D38) serving stdio (`--transport stdio`) and streamable HTTP (`--transport http`, mounted at `/mcp` with `stateless_http=True` by default, plus `GET /health` returning `200 {"status":"ok"}` on `0.0.0.0:${PORT:-8080}`). Under D38, `retcon-mcp` is the sole tracked Cloud Spanner access gateway for all callers (agents and trusted `IMPORT`/`HUMAN` backends alike). The CLI defaults to HTTP. Specify the target via `--project`, `--instance`, and `--database` or their environment equivalents (`RETCON_SPANNER_PROJECT`, `RETCON_SPANNER_INSTANCE`, `RETCON_DATABASE`); `--turn-ttl-seconds` / `RETCON_MCP_TURN_TTL_SECONDS` configures pending turn TTL (default `1800`).

- **Caller identity binding & authentication (D30, I13):**
  - `--auth-mode` / `RETCON_MCP_AUTH_MODE` selects `cloud-run` or `none`. When unset (or empty), `--transport http` (and `create_http_app`) defaults to `cloud-run` (fail closed), while `--transport stdio` (and direct in-process `RetconMCPServer(client)` construction) defaults to `none` (principal `'local'`).
  - `--agent-bindings` / `RETCON_MCP_AGENT_BINDINGS` accepts a JSON object mapping bare caller emails (lowercased; `serviceAccount:`/`user:` IAM prefixes, whitespace, `allUsers`/`allAuthenticatedUsers`, and duplicate keys after normalization are rejected; empty/omitted yields `{}` and fails closed) to `{"agents": ["<case-sensitive-glob>", ...], "kinds": ["AGENT" | "HUMAN" | "IMPORT"]}` (`kinds` defaults to `["AGENT"]`; `RETCON` is explicitly forbidden). Malformed configuration causes `retcon-mcp` to exit non-zero at startup before opening a Spanner client.
  - In `cloud-run` mode, each `tools/call` extracts the caller email from the Cloud Run-validated ID token JWT, preferring `X-Serverless-Authorization` over `Authorization` whenever both are present (matching Cloud Run; if `X-Serverless-Authorization` is present but empty or malformed, it fails closed without falling back). Tokens with a present non-`true` `email_verified` claim or missing/empty `email` are rejected, and raw tokens are never included in error messages.
  - `begin_turn` enforces `agent_id`, `kind`, and (when `handoff_id` is supplied) the target `to_agent` of the resolved handoff before creating a `retcon.PendingTurns` row. Every turn-scoped tool enforces `PendingTurns.Principal` ownership (returning `UNKNOWN_TURN` on mismatch). `receive_handoffs` rejects an explicit unauthorized `to_agent` with `FORBIDDEN_AGENT` and filters streamed handoffs so only those addressed to agent IDs the caller is bound to are returned.
  - Successful `begin_turn` and `commit_turn` calls each emit one single-line structured JSON log record to the `retcon_mcp.audit` logger containing `event`, `principal`, `agent_id`, `run_id`, `turn_id`, `status`, and `step_id`.

- **Turn lifecycle (durable state in `retcon.PendingTurns`, D31; no in-process turn state or handoff cache):**
  - `begin_turn({agent_id, run_id?, handoff_id?, kind?})` -> `{turn_id, agent_id, run_id, turn_seq, prev_step_id}` (inserts an `OPEN` row owned by the caller `Principal`, defaulting to `'local'`, with pre-allocated `StepId`, `Version = 0`, and `ExpiresAt = CURRENT_TIMESTAMP() + ttl_seconds`; persists only `{handoff_id, step_id, to_agent}` for consumed handoffs, never the payload).
  - `commit_turn({turn_id})` -> `{turn_id, step_id, commit_ts, run_id, turn_seq}` (replays staged ops and marks the row `COMMITTED` with `State = '{}'` inside the engine commit transaction; idempotent across duplicate/concurrent calls; `QuarantinedError` and `HandoffConsumedError` delete the `OPEN` row).
  - `abort_turn({turn_id})` -> `{turn_id, aborted: true}` (deletes the `OPEN`, non-expired row owned by the caller).
  - Reads and staged writes use optimistic concurrency on `Version` (up to 3 retries on conflict) and enforce a 4 MiB UTF-8 cap on `State`. Expired `OPEN` turns, wrong-principal requests, and unknown IDs return `UNKNOWN_TURN`. The owner can still retry `commit_turn` for a `COMMITTED` turn after `ExpiresAt` while its row exists. It returns the original `StepId` and `UpdatedAt` as `commit_ts` without reapplying writes. The 1-day cleanup policy uses `CreatedAt`, not `ExpiresAt`.
- **Per-table tools** generated dynamically from `INFORMATION_SCHEMA`, `retcon.TrackedTables`, and `retcon.TablePolicies` (named-schema tables map `.` to `__`, e.g. `app.Assets` -> `app__Assets`; no raw SQL tool is ever exposed):
  - `get_<S>({turn_id, key: {<pk>: ...}})` -> `{found, row}`
  - `query_<S>({turn_id, where?: {...}, order_by?, limit?})` -> `{rows, count}`
  - `aggregate_<S>({turn_id, op, column?, where: {...}})` -> `{op, column, value}` (non-empty `where` required in JSON Schema with `minProperties: 1` and re-enforced by the engine, I11)
  - `vector_search_<S>({turn_id, column?, vector, k?, where?})` -> `{rows, count}` (generated only for tables with `ARRAY<FLOAT32>` or `ARRAY<FLOAT64>` columns; `column` required if more than one qualifies)
  - `insert_<S>({turn_id, row})`, `update_<S>({turn_id, row})`, `delete_<S>({turn_id, key})` -> `{staged: true, op, table}` (omitted for `READ_ONLY_TRACKED` tables; engine write rejection still enforces read-only tables on stale caches)
- **Named queries (`retcon.NamedQueries`, D32):**
  - Operators declare parameterized SQL or GQL queries under `queries:` per database in `retcon.yaml` (`name` matching `^[A-Za-z][A-Za-z0-9_]{0,47}$`, optional `description` up to 1024 chars, `sql`, optional scalar `params` from the 11 Spanner scalar types with `required` defaulting to `true`, non-empty `sources` referencing declared tracked tables with `step` required for `INLINE` and optional for `SIDECAR`, `max_rows` defaulting to `200` within `1..1000`, `enabled` defaulting to `true`), reconciled by `retcon apply` (dry-run, idempotent, and `--prune`).
  - At startup (and on `refresh()` unless explicit `named_queries` were injected), `retcon-mcp` loads enabled rows from `retcon.NamedQueries` (returning an empty list with a warning if the table does not exist yet on pre-M9.3 databases) and registers each valid query as `run_<name>({turn_id, params?})` -> `{rows, count}` (`params` is required in the JSON Schema only when at least one parameter has `required: true`). Malformed rows, invalid queries (aggregates/`GROUP BY`, unknown source table, wrong PK arity, missing `INLINE` `step`, invalid names/types, or out-of-range `MaxRows`), and tool-name collisions are logged as errors and skipped without crashing server startup.
  - Each `run_<name>` call runs through `TurnStore.run_read` (enforcing `PendingTurns.Principal` ownership) and delegates to `turn.sql(..., sources=..., max_rows=MaxRows)`, recording `READ` edges for every declared source row and `SQL` `StepScopes` with `RowLimit = MaxRows` while checking quarantine (I1, I2). Exceeding `MaxRows` returns `UNBOUNDED_QUERY` without recording lineage or capturing `snapshot_ts` (I11). No raw SQL tool is ever exposed.
- **Handoffs:**
  - `send_handoff({turn_id, to_agent, payload})` -> `{handoff_id, to_agent}`
  - `receive_handoffs({to_agent?, max_duration?, limit?})` -> `{handoffs, count}` (defaults: `max_duration: "1s"`, `limit: 10`). Each handoff includes `handoff_id`, `step_id`, `to_agent`, `payload`, `status`, `created_at`, and `replay_of`. Receiving does not consume it: pass `handoff_id` to `begin_turn`; consumption and queue acknowledgment are atomic with `commit_turn`.
- **Structured errors:** Tool failures return `CallToolResult(is_error=True)` with JSON payload `{error, retryable, stop, message}`. `UnauthenticatedError` maps to `{"error": "UNAUTHENTICATED", "retryable": false, "stop": true, "message": "..."}`, and `ForbiddenAgentError` maps to `{"error": "FORBIDDEN_AGENT", "retryable": false, "stop": true, "message": "..."}`. `QuarantinedError` and `HandoffConsumedError` at commit map to `QUARANTINED` and `HANDOFF_CONSUMED`, respectively (`retryable: false`, `stop: true`), and delete the `OPEN` turn row. A quarantined read also deletes the open turn and returns `QUARANTINED`. `LegacyActionTurnError` maps to `{"error": "LEGACY_ACTION_TURN", "retryable": false, "stop": true, "message": "..."}` (leaving the `OPEN` turn row intact without committing partial writes until `abort_turn` or expiry). `TurnConflictError` maps to `{"error": "TURN_CONFLICT", "retryable": true, "stop": false, "message": "..."}`, `TurnTooLargeError` maps to `{"error": "TURN_TOO_LARGE", "retryable": false, "stop": false, "message": "..."}`, and `UnboundedQueryError` (unfiltered `aggregate_<S>` or `run_<name>` exceeding `MaxRows`) maps to `{"error": "UNBOUNDED_QUERY", "retryable": false, "stop": false, "message": "..."}`. Beginning in M13.3, transient Spanner errors (`Aborted`, `DeadlineExceeded`, `ServiceUnavailable`) map to `{"error": "TRANSIENT_ERROR", "retryable": true, "stop": false, "message": "..."}` rather than non-retryable `INTERNAL_ERROR`, keeping permanent errors (`AlreadyExists`, `NotFound`, `OutOfRange`, `InvalidArgument` -> `INTERNAL_ERROR`, plus validation errors -> `INVALID_ARGUMENT`) `retryable: false` so transient failures during `commit_turn` do not deadlock caller reservations.

### 14.1 Write-Only Commit-Timestamp Marker (D38, M13.3)

To allow callers (such as the Cloud Support Portal writing `Tickets.UpdatedAt` and `CaseMessages.CreatedAt`) to record exact Spanner commit timestamps over MCP without substituting a client clock or altering the schema:

- **Wire syntax:** The exact single-key JSON object `{"$commit_timestamp": true}` (boolean `true` only). Reject extra keys, non-boolean values (such as `1`, `"true"`, or `false`), and raw `"spanner.commit_timestamp()"` strings with `INVALID_ARGUMENT`.
- **Allowed positions:** Accepted **only** in `insert_<S>` and `update_<S>` row payloads for catalog-verified, writable, non-key, non-generated, non-tracking (`RetconStepId`, `RetconCommitTs`) `TIMESTAMP` columns carrying `OPTIONS (allow_commit_timestamp = true)`. Catalog discovery reads `INFORMATION_SCHEMA.COLUMN_OPTIONS` (keeping `Catalog.from_rows` backwards-compatible with default `column_option_rows=()`).
- **Rejected positions & `JSON` preservation:** Rejected with `INVALID_ARGUMENT` in primary keys, `where`/query predicates, protected/tracking columns, generated columns, ordinary `TIMESTAMP` columns without `allow_commit_timestamp = true`, and non-`TIMESTAMP` scalar/array columns. `JSON` columns containing the literal object `{"$commit_timestamp": true}` are preserved untouched as ordinary JSON data.
- **Durable staging & decode:** Because `spanner.COMMIT_TIMESTAMP` is the plain string `"spanner.commit_timestamp()"`, `retcon-mcp` uses a distinct internal sentinel object during coercion so serialization writes `{"$commit_timestamp": true}` back into `retcon.PendingTurns.State` (never colliding with a raw string) and decodes the sentinel to `spanner.COMMIT_TIMESTAMP` **only** at Spanner mutation time. Committed values equal the transaction's actual `commit_ts`.

### 14.2 Private Engine Boundary (D38 Contract 4, M13.5)

- **Internal layout:** The engine modules (`catalog`, `client`, `committer`, `errors`, `reader`, `rowkey`, `types`, and `py.typed`) live in the private `_internal` subpackage under `mcp/src/retcon_mcp/` (`retcon_mcp._internal.*`). `mcp/src/retcon_mcp/__init__.py` (`__all__`) never re-exports any `_internal` symbol.
- **Breaking removal:** The standalone `retcon-sdk` distribution, public `retcon` Python import, and generic external `Turn.commit(in_transaction=...)` callback are removed with no compatibility package. D30–D32 and both public transports (stdio and streamable HTTP) remain supported.
- **Server-private D31 participant:** `in_transaction` is replaced by a narrow, typed, server-only pending-turn completion participant that verifies `Principal` ownership, `Status` (`OPEN` vs. `COMMITTED`), `Version`, and `ExpiresAt > now_ts`, and updates `Status = 'COMMITTED'`, `State = '{}'`, `Version = version + 1`, and `UpdatedAt = spanner.COMMIT_TIMESTAMP` **in the same retried transaction** as the commit gate, lineage writes, handoff ack/send, and business mutations. Failed commits leave no false completion.
- **Enforcement:** `e2e/tests/test_import_boundary.py` checks platform imports and MCP exports (`__all__`). `repo_checks/test_import_boundary.py` checks all Python sources outside `mcp/`, including the demo, for forbidden `retcon`, `retcon_sdk` or `retcon_mcp._internal` imports (including aliases), and rejects platform imports of `retcon_demo`. The worker guard in `demo/tests/test_portal_offline.py` remains in force.

## 15. Cloud Support Portal Contract (M10, D33)

The isolated Cloud Support Portal layers `demo/schema/support_portal.sql` strictly after `schema/migrations/0001_retcon_core.sql` and `demo/schema/support_swarm.sql` (adding `OrderItems`, `ShipmentEvents`, `CaseMessages`, `WorkReceipts`, and untracked `portal.*` operational tables excluded from lineage). Core `schema/` is unchanged.

- **Build ownership (D42):** `infra/build-images.sh` accepts only `controlplane`, `dashboard` and `mcp`. `demo/infra/build-images.sh` builds those three plus `portal-backend` and `portal-web` by default or with `--with-portal`; `--portal-only` selects just the latter two. Each command supports an explicit `--images` subset. The demo calls generic helpers with explicit inputs; the platform never loads portal policy.
- **Rollout ownership:** `demo/infra/portal_inputs.py` defines portal build contexts, manifest, bootstrap and seed inputs. `demo/infra/portal_plan.py` owns operational outputs, catalog refresh markers, authenticated seed requests to the controller and image targets (including both controller and worker for `portal-backend`). The deployment wrapper preserves the ordering in §16.1. Supplied digests never establish a verified source baseline.
- **Verification:** `demo/tests/test_manifests.py` checks the portal registry and query definition offline. `demo/tests/test_m10_portal.py` checks the deployed portal separately (§13).
- **Declarative Retcon manifest (`demo/infra/support-portal.example.yaml`):** Tracks all 10 business tables (`Customers`, `CustomerLinks`, `Tickets`, `Orders`, `Refunds`, `AgentMemory`, `OrderItems`, `ShipmentEvents`, `CaseMessages`, `WorkReceipts`) with `tracking: inline`, `policy: MVCC_RESTORE`, and `clean_view: true`; configures `refund-velocity` guard in `preview` mode; and registers named query `customer_links` (`max_rows: 200`, exposed by `retcon-mcp` as `run_customer_links`).
- **Independent web applications (D42):** The operator binary requires `RETCON_COORDINATOR_URL` and has no desk handler. The portal has its own Go module, Node lockfile, React/Vite app and image in `demo/portal/`; neither binary has an application mode switch. `demo/portal/cloudbuild.yaml` builds `portal-web` from that tree alone, installing `/usr/local/bin/portal` and the compiled SPA at `/srv/web`. The Python `portal-backend` context excludes both `demo/portal/` and `demo/infra/`.
- **Desk proxy (`demo/portal/server.go`):** Requires `RETCON_CONTROLLER_URL`, verifies IAP JWTs on API calls in production and serves `GET /health` and `GET /api/me` (`{email, role, auth_mode, dashboard_url, database_id}`). Verified users in `RETCON_SUPERVISOR_USERS` are supervisors; others are staff. Only allowlisted `/api/desk/*` methods and paths may reach the controller. POSTs require JSON or `X-Retcon-Portal-Request: 1` and a matching host if `Origin` is present. Run mutations require supervisor access. The proxy strips caller credentials and `X-Retcon-Portal-*` headers, stamps `X-Retcon-Portal-User` and `X-Retcon-Portal-Role`, preserves `Idempotency-Key` and uses a controller-audience OIDC token on Cloud Run. The UI masks restricted records and links to the companion dashboard with the encoded `?db=` ID.
- **Security maintenance:** Review `auth.go`, `config.go`, `server.go` and the corresponding tests in both `dashboard/` and `demo/portal/` whenever changing identity verification or proxy handling. Apply relevant fixes and negative tests independently, then run `make check-dashboard check-portal-app` and the full gates. Preserve operator actor stamping and trigger refusals as well as portal role, CSRF and route restrictions. No cross-app imports, shared packages, symlinks or combined typecheck.
- **Backend services (`demo/src/retcon_demo/portal/`):** Three entrypoints packaged in `demo/Dockerfile` (built via `demo/cloudbuild.yaml`): `retcon-portal-controller` (desk API, worker lease/budget/lifecycle API, scheduler `/internal/reconcile`, Cloud Tasks outbox enqueueing), `retcon-portal-worker` (Cloud Tasks `POST /tasks/execute`; zero Spanner IAM and zero Spanner or private-engine imports; accesses business data strictly via `retcon-mcp`), and `retcon-portal-bootstrap` (fail-closed fresh DB creation, ownership marker in `portal.Meta`, and intake flag management; seeding is controller-owned via `POST /internal/seed`). Under D38 (M13.3), `retcon-portal-controller` also executes all tracked business writes and controller-owned seeding (`POST /internal/seed`) through `retcon-mcp` per §16.1.

## 16. M13 Tracked-Gateway Contracts (D38)

Approved under [D38](decisions.md) before moving any code. No Cloud Spanner schema change or data migration is required; `schema/` remains the sole shared Go/Python storage contract (D4, D38). Direct untracked Spanner writes remain outside Retcon lineage (no drift monitoring reintroduced; recovery policies unchanged).

### 16.1 Contract 1 — Cloud Support Portal Two-Phase Write & Recovery Protocol (M13.3)

**Write-path inventory (`demo/src/retcon_demo/portal/store.py`):** All **nine** tracked write paths run over `retcon-mcp` via `demo/src/retcon_demo/portal/pending_ops.py` (replacing **eight** former `Turn.commit(in_transaction=...)` callback commits — **six** with explicit `step_id`, **two** without — plus **one** ordinary catalog commit):

| # | Method | Write path | Agent ID pattern | Kind | Former `Turn.commit` shape |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | `seed_base_store` | Base catalog | `portal-seed` | `IMPORT` | Ordinary commit (no callback, no `step_id`) |
| 2 | `seed_base_store` | Sample tickets | `portal-seed` | `IMPORT` | `in_transaction` callback (no explicit `step_id`) |
| 3 | `create_ondemand_case` | Case intake | `portal-intake` | `IMPORT` | `in_transaction` callback + explicit `step_id` |
| 4 | `_reserve_rush_wave_ops_in_txn` / `_RushWaveHandler` | Rush waves | `portal-rush-seed` | `IMPORT` | `in_transaction` callback + explicit `step_id` |
| 5 | `start_run` | VIP start | `portal-vip-seed` | `IMPORT` | `in_transaction` callback + explicit `step_id` |
| 6 | `trigger_human_overlap` | Human overlap | `human-ops-<suffix>` | `HUMAN` | `in_transaction` callback + explicit `step_id` |
| 7 | `release_case` (`requeue=True`) | Release & requeue | `human-<slug(actor)>` | `HUMAN` | `in_transaction` callback (no explicit `step_id`) |
| 8 | `add_human_note` | Human note | `human-<slug(actor)>` | `HUMAN` | `in_transaction` callback + explicit `step_id` |
| 9 | `resolve_case` | Case resolution | `human-<slug(actor)>` | `HUMAN` | `in_transaction` callback + explicit `step_id` |

**Storage & key-length limits (no new DDL):**

- Pending operation records and resource reservations live in existing `portal.Meta` (`Key STRING(64)`). Never prefix a raw 64-hex `_idempotency_hash` or 64-char `TicketId` directly (would overflow 64 chars). Use compact/hashed keys strictly `<= 64` chars: e.g. `op:<hex32>` (35 chars), `idem:<b64url43>` (48 chars), `cl:<b64url43>` (46 chars, case lock), `rl:<b64url43>` (46 chars, run lock), and `seed:base` (9 chars), where `<b64url43>` is unpadded URL-safe base64 of the 32-byte SHA-256 digest.
- `portal.IdempotencyKeys` (existing 7-day `ROW DELETION POLICY`) stores **completed** HTTP responses only so TTL never deletes outstanding pending operations or reservations.
- `AgentSteps.RunId` and `PendingTurns.RunId` are `STRING(64)`. Derive every logical batch `RunId` from a bounded operation/batch ID `<= 64` chars (e.g. `p-<op_hex32>` or `p-<op_hex32>-b<n>`) rather than embedding variable-length `TicketId`s.

**Four-phase protocol:** Business data and lineage stay atomic inside `retcon-mcp`. Portal status, activity, and dispatch may lag briefly until finalization. **Do not report a tracked operation as successful or dispatch its Cloud Tasks before finalization commits. Never call MCP inside a retryable Spanner transaction.** Rush run creation is separate from its tracked waves (see step 1).

1. **Reserve.** One Spanner read-write transaction verifies original admission, run exclusivity, `CaseControl.Version`, active reservation locks, and `portal.IdempotencyKeys` preconditions. It persists a stable `op_id`, canonical payload fingerprint, bounded reconstruction inputs, pre-generated resource IDs (ticket, message, work, outbox, event IDs), and monotonic `lease_generation` + `lease_expires_at`.
   - **`Idempotency-Key` rules:** These apply to six `POST` routes under `/api/desk`: `/cases`, `/cases/{case_id}/release`, `/cases/{case_id}/notes`, `/cases/{case_id}/resolve`, `/runs`, and `/runs/{run_id}/human-overlap`. Other desk mutations do not implement this replay contract.
     - Keep `portal.IdempotencyKeys.KeyHash` keyed by `(route, actor, key)` and store the payload fingerprint inside `ResponseJson` using a versioned internal envelope (unwrapped transparently on replay; legacy unwrapped rows remain readable) so no new DDL or unbounded `portal.Meta` entry is needed.
     - Completed hit with matching `(route, actor, key)` and matching payload fingerprint → return stored `(status_code, response)` with zero side effects and no dispatch. Mismatched payload fingerprint → `409 Conflict`.
     - In-flight `idem:<b64url43>` with matching payload fingerprint → join/wait while the lease is active, or take over with incremented `lease_generation` once expired. Mismatched payload fingerprint → `409 Conflict`.
     - Different key hitting an active resource/case/run reservation → `409 Conflict`.
     - Omitted `Idempotency-Key` → permitted as a one-shot non-deduplicated attempt (fresh `op_id`, still checks/acquires resource reservations and returns `409` on conflict, writes no `portal.IdempotencyKeys` row; retrying without a key after commit observes normal version conflict). `trigger_human_overlap` stays repeatable with distinct `Idempotency-Key`s (or omitted keys when no active overlap reservation holds the run), returns `409` on concurrent overlap reservation conflict, and replays on matching `(route, actor, key)`.
   - **Case reservation checks:** Check `cl:<b64url43>` in `release_case(requeue=False)`, `release_case(requeue=True)`, `take_over_case`, `add_human_note`, `resolve_case`, `claim_work` (return `retry_later`/skip rather than cancelling queued work while pending finalization), `reserve_model_attempt`, `assert_active`, and `_release_case_control_active_in_txn`. `release_case(requeue=True)` must also handle MCP-created sub-tickets lacking a `CaseControl` row consistently with `_load_case_control_in_txn` and verify no conflicting in-flight work.
   - **Rush waves & `stop_run`/expiry/archive races:** Transactionally reserve disjoint `[start_seq, start_seq + batch_n)` ranges (counting reserved-but-unfinalized cases against `max_slots` and run budget) in `portal.Runs.Metadata` paired with an `op:<hex32>` record, eliminating snapshot-based `next_seq` races across `start_run`, concurrent `finish_work`, and `reconcile`. For `start_run(mode="rush")`, `portal.IdempotencyKeys` records **run creation only** (with `work_ids: []` and the reserved initial wave op ID); the initial call executes and returns the wave's `work_ids` once finalized, an idempotent retry returns the stored `201` without double-spawning, and `/internal/reconcile` finishes any interrupted wave. `stop_run`, run expiry, and `archive_run` are **never blocked** by a stuck/ambiguous wave reservation; if a run enters `DRAINING`/`STOPPED`/`EXPIRED` after a wave's MCP turn commits, finalization still writes `CaseControl` (inheriting the run's `Archived` flag) and advances `next_seq`/`spawned_count` with **zero** `QUEUED` `WorkItems` or `TaskOutbox` rows (if work rows are written, mark them `CANCELLED` with zero outbox entries). `reconcile` must **not** transition `DRAINING -> STOPPED/EXPIRED` or VIP `RUNNING -> COMPLETED` while an unresolved wave or VIP reservation exists for that run.
2. **Stage.** Use a unique `(AgentId, RunId)` tuple at `TurnSeq = 0` per logical batch (distinct `RunId`s per split seed batch, e.g. `-b{i}`), keeping every batch safely below the 4 MiB `retcon.PendingTurns.State` cap. Note `begin_turn` does not return the pre-allocated `StepId`. On every `begin_turn` (including after re-staging), assert `turn_seq == 0`; if `turn_seq > 0`, immediately call `abort_turn` and treat the batch as already committed (proceed to read-only verification in step 3). Persist `turn_id`, and **before** calling `commit_turn`, durably write the complete set of returned `handoff_id`s and finalizer inputs and mark the operation `READY` with a conditional `lease_generation` check. **Only a `READY` turn may call `commit_turn`.** On ambiguous staging failures, abandon/best-effort `abort_turn` the partial turn and never re-send handoffs on a `READY` or partial turn; an old lease holder cannot promote a superseded attempt.
3. **Commit & recover.** Replay **only** `commit_turn` on the recorded `READY` `turn_id` and same principal. While a `COMMITTED` `retcon.PendingTurns` row survives (even past `ExpiresAt`, default `1800s`, until the 1-day `ROW DELETION POLICY`), `commit_turn` returns the prior `CommitResult` (`step_id`, `commit_ts`).
   - On transient transport errors or `retryable: true` MCP errors (`TURN_CONFLICT`, or transient Spanner errors mapped in M13.3: `Aborted`, `DeadlineExceeded`, `ServiceUnavailable`), retry `commit_turn` on the same `turn_id` or hand off to `/internal/reconcile`.
   - On `UNKNOWN_TURN` (missing/deleted including `_delete_if_open` on `QuarantinedError`/`HandoffConsumedError` or 1-day TTL, expired `OPEN`, or wrong `Principal`) or non-retryable `INTERNAL_ERROR`, run read-only verification: (a) query ``retcon.AgentSteps@{FORCE_INDEX=`retcon.AgentStepsByConversation`}`` for `(AgentId, RunId, TurnSeq = 0)` plus `retcon.HandoffsByStep` and expected `retcon.RowWrites` rows; if present with matching expected effects, finalize using that `StepId` and `CommitTs`; (b) if absent, query `retcon.PendingTurns` metadata (`Status`, `ExpiresAt`, `CURRENT_TIMESTAMP()`, never `State`) matching the server's `expires_at <= now_ts` gate; re-stage a fresh `turn_id` (or release on confirmed terminal error) **only** after proving both no `TurnSeq = 0` step exists and no `OPEN` unexpired (still-committable) turn remains. For `INTERNAL_ERROR` with an unexpired `OPEN` turn, the controller attempts `abort_turn` and repeats verification in a fresh snapshot before deciding. Mismatched effects, unresolved commit state, or exhausted restaging attempts retain the reservation as `NEEDS_INVESTIGATION` (`503 AMBIGUOUS_COMMIT`). Never accept `turn_seq > 0` as a retry, and never blindly compensate committed business data.
   - On terminal `QUARANTINED`, `FORBIDDEN_AGENT`, `UNAUTHENTICATED`, `READ_ONLY_TABLE`, or `INVALID_ARGUMENT`, never blindly retry; release the reservation without writing a `portal.IdempotencyKeys` success entry and return the mapped error (notably `409` `QUARANTINED` on quarantined intake or requeue).
4. **Finalize & reconcile.** One conditional Spanner read-write transaction checks `lease_generation` (and non-finalized state), writes the original HTTP status/response to `portal.IdempotencyKeys` (when `Idempotency-Key` was supplied), records the actual MCP `StepId`, writes `portal.CaseControl` / `portal.Runs` / `portal.WorkItems`, `portal.ActivityEvents`, and uniquely identified `portal.TaskOutbox` rows (using pre-generated IDs), deletes the reservation and `op:<hex32>` record (clearing transient inputs), and commits. Dispatch outbox rows only after finalization. `/internal/reconcile` runs pending-operation recovery in bounded batches **outside** the existing sweep transaction and **before** dispatch. Split seed runs checkpoint completed batches in `portal.Meta` and publish work, `seed_version`, and `intake_enabled` only after all prerequisite batches commit.

**Data fidelity & read-only operational projection boundary:**

- **Tracked inputs stay in the MCP turn:** `create_ondemand_case` moves its `Orders`, `Customers`, and `OrderItems` reads into its `IMPORT` MCP turn (intake on a quarantined customer/order returns terminal `409` `QUARANTINED` and releases its reservation). `release_case(requeue=True)` reads `Tickets(CustomerId, OrderId, Category)` inside its `HUMAN` MCP turn so requeuing a quarantined ticket fails closed (`409` `QUARANTINED`, reservation released) rather than enqueueing triage work on poisoned state; `release_case(requeue=False)` makes no MCP call.
- **Blind `HUMAN` edits stay blind (I7):** `trigger_human_overlap`, `add_human_note`, and `resolve_case` must not add tracked pre-reads of `Customers` or `Tickets` inside their MCP turns; `_load_case_control_in_txn`'s fallback `Tickets` lookup stays outside the MCP turn.
- **Permitted read-only operational projections:** Direct read-only Spanner queries in the controller are permitted for portal UI display, quarantine masking (using existing `<Table>_Clean` views where applicable plus tightly scoped read-only metadata/projection queries for what clean views hide — notably the quarantined placeholder and `IncidentId`), handoff/replay discovery, and commit/expiry verification against `retcon.AgentSteps`, `retcon.RowWrites`, `retcon.Handoffs`, and `retcon.PendingTurns` metadata columns (`Status`, `Version`, `ExpiresAt`, `UpdatedAt`, `StepId` — **never** `PendingTurns.State`). These projections must never substitute for tracked inputs when deriving a tracked write. Direct controller mutations are confined strictly to untracked `portal.*`; database creation, DDL, and `portal.Meta.owner` checks remain in `retcon-portal-bootstrap`.
- Preserve quarantine placeholders, VIP masking, review behavior, per-run budget/slot constraints, and payload-free lineage (I10). Small local row-key and timestamp presentation helpers live in `demo/src/retcon_demo/portal/pending_ops.py` without duplicating the lineage committer.

**Controller IAM & seeding (M13.3):**

- Inject `PORTAL_MCP_URL` into `retcon-portal-controller`. In `demo/infra/terraform/live/support-portal/main.tf`, declare deterministic `local.controller_sa_email`, include `google_service_account.portal_controller` in `module.retcon`'s `depends_on`, and bind the controller SA to `agents = ["portal-seed", "portal-intake", "portal-rush-seed", "portal-vip-seed", "human-*"]` with `kinds = ["IMPORT", "HUMAN"]` (`AuthPolicy` binds `kinds` per principal rather than per pattern, so `IMPORT`/`HUMAN` apply across those five patterns; `AGENT` and `RETCON` stay excluded). `retcon-portal-worker` remains strictly `AGENT`-only with zero Spanner IAM or imports.
- Seeding is controller-owned (`POST /internal/seed`, permitted while `intake_enabled = false`) so seeding and `/internal/reconcile` share the same principal. Restrict `POST /internal/seed` via Cloud Run IAM (`roles/run.invoker` for deploy invokers) plus an explicit controller allowlist of verified caller emails using `retcon_demo.portal.auth.verify_caller` (accepting either a Cloud Run-validated user OIDC token or an impersonated SA ID token with `--audiences=<controller_url> --include-email`, matching `demo/tests/test_m10_portal.py`; failing closed when empty). Never expose `/internal/seed` through `demo/portal/server.go` or grant workers bootstrap authority. `demo/infra/portal-deploy.sh` invokes `POST /internal/seed` only **after** MCP catalog refresh (`mcp_catalog_revision`) and flips `portal.Meta.intake_enabled = 'true'` only after seeding succeeds. `retcon-portal-bootstrap`'s ownership/DDL-only phase remains independent of MCP.

### 16.2 Contract 2 — M5 Demo Named Queries & Shared Sync Client (D32, M13.2)

[support-swarm.example.yaml](../demo/infra/support-swarm.example.yaml) declares two bounded demo queries alongside `customer_links` (`retcon.NamedQueries`, D32). The [demo scenario](../demo/src/retcon_demo/scenario.py) uses their MCP tools instead of supplying SQL or GQL:

| Tool (`run_<name>`) | Parameters & `max_rows` | Required `sources` |
| :--- | :--- | :--- |
| `run_demo_customer_tier` | `cid: STRING` (required), `1` row | `Customers(CustomerId)` with `step: RetconStepId` |
| `run_demo_support_links` | `cid: STRING`, `rel: STRING` (both required), `200` rows | `GRAPH SupportGraph` query returning source/destination customers and `e.RetconStepId AS LinkStepId`: `Customers(SrcCustomerId)` (`SrcStepId`), `CustomerLinks(SrcCustomerId, DstCustomerId)` (`LinkStepId`), and `Customers(DstCustomerId)` (`DstStepId`) |

- No arbitrary SQL or GQL is accepted from clients. Demo fixtures select the manifest, database ID and expected queries explicitly in `demo/tests/conftest.py`. They seed only those definitions in `retcon.NamedQueries` on temporary databases before server startup and check parity without running `retcon apply`. `controlplane/internal/config/config_test.go` and `e2e/tests/test_manifests.py` verify the generic `infra/retcon.example.yaml`. `demo/tests/test_manifests.py` verifies `demo/infra/support-swarm.example.yaml` and `demo/infra/support-portal.example.yaml` as well as the separate `demo/infra/swarm-smoke.example.yaml` via the compiled `retcon registry` CLI and `load_manifest_named_queries`, including swarm query parity.
- The demo's synchronous facade (`SyncMCPClient` / `SyncStreamableHTTPMCPClient` in `demo/src/retcon_demo/portal/mcp_client.py`) exposes a flat 1:1 MCP tool surface with reusable pooled HTTP connections, thread-safe access for concurrent healthy workers, and deterministic shutdown. It performs no client-side snapshots, `agent()`/`turn()` caching, SQL, lineage, or transaction emulation, and performs **zero** staging retries (retries `TURN_CONFLICT` only on reads and idempotent `commit_turn`). Existing async `StreamableHTTPMCPClient` staging calls may retain `retry_conflicts` only for explicit guaranteed-no-mutation conflicts and must never replay ambiguous staging.

### 16.3 Contract 3 — Deployed Multi-Database Smoke Strategy (M13.2 & M13.4)

- The reusable `retcon` module deploys a single MCP endpoint per enabled deployment. The standalone runtime smoke fixture uses [runtime_smoke.example.yaml](../e2e/schemas/runtime_smoke.example.yaml) with DB A (`Entities`, `EntityLinks`, `Records`, `run_entity_links(eid)`) and brownfield DB B. It exercises tracked turns, quarantine, undo, guard and caller isolation without any workload identity or Gemini dependency (D42).
- Only when `smoke_fixtures = true`, `infra/terraform/live/runtime/smoke_fixtures.tf` (which also groups the test-only `smoke_agent_bindings` local with the fixture definitions) deploys a second authenticated Cloud Run `retcon-mcp` service (`${var.name_prefix}-mcp-b`) explicitly pinned to a distinct registered database B (`var.mcp_database_id_b`, rejecting absent or duplicate values matching `mcp_database_id`). It reuses the same immutable `mcp_image`, uses a separate DB-scoped server SA (`${var.name_prefix}-mcp-b`, `<= 30` chars at the 15-char `name_prefix` limit, `roles/spanner.databaseUser` on DB B only), sets `min = 0` and `RETCON_MCP_AUTH_MODE=cloud-run`, and restricts invokers. Set `RETCON_MCP_URL_B` from Terraform output `mcp_url_b`. `infra/deploy_plan.py` includes both endpoints in its guarded target-address mapping.
- Smoke fixture principals (all Spanner-less, `<= 30` chars at a 15-char prefix, each granting `roles/iam.serviceAccountTokenCreator` to `var.coordinator_invokers` only when `smoke_fixtures = true`; ID tokens minted for each endpoint URL's audience):
  - `${var.name_prefix}-smoke-agent` (unchanged): `AGENT`-only on `["mcp-smoke-*"]`.
  - `${var.name_prefix}-smoke-bf`: bound to `smoke-multidb-a` (`AGENT` only) on A and the explicit `smoke_bf_agents_b` list (`AGENT`, `HUMAN`, `IMPORT`) on B.
  - The unbound operator remains unbound (preserving I13 negative tests).
- **Demo-only caller:** `demo/infra/terraform/live/swarm-smoke/` calls the module for one separate database configured via `demo/infra/swarm-smoke.example.yaml`. Only this root creates `${var.name_prefix}-smoke-demo` and outputs `smoke_demo_email`. The caller has no Spanner roles and is bound only to `demo-importer`, `agent-07` through `agent-21`, `healthy-??`, `human-ops-1`, `human-ops-2`, `c5-importer` and `c5-poison-agent` (`AGENT`, `HUMAN`, `IMPORT`). Both swarm tests require `RETCON_SMOKE_DEMO_EMAIL` from that output. The scripted test blocks Gemini calls; the paid test requires real model and embedding calls, never a scripted fallback.
- **Ownership:** Non-default runtime and portal state prefixes require an independent private record for mutations. Match resolved project, instance, region, root, bucket, state and name prefixes, database registry and stack settings against the record, live state and saved plans. `--plan-only` never reserves or changes ownership. Validate isolated pause and destroy plans and any database drop target before mutation. Preserve the record through retries and release only after verified cleanup (§16.5).
- Direct Spanner access in E2E and deployed smoke tests is restricted to read-only inspection, setup/control metadata, and deliberately untracked edits.

### 16.4 Contract 4 — Private Engine Boundary (M13.5)

See §14.2 above: the Python engine lives in private `retcon_mcp._internal` internals (never re-exported from `retcon_mcp.__init__`), the public `retcon` import and generic `Turn.commit(in_transaction=...)` callback are removed with no compatibility package, and D31 pending-turn completion runs through a narrow, typed, server-private participant inside the same retried transaction.

### 16.5 Staged Rollout, Isolated Verification & Rollback

See [infra/README.md — Folding the SDK into MCP](../infra/README.md#folding-the-sdk-into-mcp-m13-cutover-runbook) for the complete fresh-install, upgrade (staging `retcon.NamedQueries` and `mcp_agent_bindings` before activating migrated callers; never running old and new portal writers concurrently on an unresolved operation), rollback (finishing/resolving pending operations and restoring pinned caller digests before reverting `retcon-mcp`/config; no table drops or implicit teardown), and isolated run-owned verification stack procedures.
