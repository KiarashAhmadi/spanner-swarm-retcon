# Cloud Spanner Notes

Record verified Cloud Spanner behavior here before building on it. Always note how each fact was checked (real instance or public docs).

## Reading the evidence

These notes describe the schema, clients, and experiments **at the milestone tested**. For current DDL, use the [schema guide](../schema/README.md) and [core migration](../schema/migrations/0001_retcon_core.sql), not the historical SQL examples below.

- **Storage:** The current graph is `retcon.RetconGraph`. The only Retcon queue is `retcon_HandoffQueue`, a top-level, non-interleaved queue paired transactionally with `retcon.Handoffs` (M6.1).
- **Recovery:** External actions and escrow were retired in M11. The drift detector and Change Stream requirement were removed in M12. The M11.5 and M12.4 probes still matter for legacy object dependencies. Seven-day MVCC version retention is independent of Change Streams.
- **Tracked access:** Since M13, callers use [retcon-mcp](../mcp/README.md). Python SDK examples record earlier tests of the engine now private to the server, not a supported client API. See [D34–D38](decisions.md) for the cutovers.

## Checked on a real instance

### Temporary instance setup

The Spanner Admin API requires a display name of 4–30 characters, separate from the instance ID. Verified against the live API during the M13 documentation refresh: `gcloud spanner instances create` rejected a longer `--description` with `INVALID_ARGUMENT` on `instance.display_name`.

### M0 (Foundation & Schema Validation)

Checked on a regional Cloud Spanner Enterprise instance (`200` processing units, `europe-west1`, `--default-backup-schedule-type=NONE`):

- The M0 versions of `schema/migrations/0001_retcon_core.sql` and `demo/schema/support_swarm.sql` applied cleanly in a single `CreateDatabase` DDL operation: commit-timestamp columns, `CREATE QUEUE` (`HandoffQueue`, `ActionQueue`) interleaved in parent tables with `JSON` payload, `CREATE PROPERTY GRAPH` (`RetconGraph`, `SupportGraph`), `CREATE CHANGE STREAM` (`RetconChanges` with `retention_period='7d'` and `value_capture_type='NEW_ROW_AND_OLD_VALUES'`), `ARRAY<FLOAT32>(vector_length=>768)`, and `ALTER DATABASE ... SET OPTIONS (version_retention_period = '7d')`.
- `GRAPH RetconGraph` and `GRAPH SupportGraph` GQL queries execute and return expected node/edge properties.
- Queue tables (`HandoffQueue`) accept `INSERT`, `SELECT`, and `DELETE` via SQL.
- `RECEIVE_<Queue>(...)` must run over `ExecuteStreamingSql` — unary `ExecuteSql` fails with `INVALID_ARGUMENT: Queue receive queries must be executed via ExecuteStreamingSql` (so `gcloud spanner databases execute-sql` cannot invoke `RECEIVE_*`, whereas Go/Python client streaming query APIs can).
- `cloud.google.com/go/spanner` v1.96.2 exposes `spanner.Send(queue, key, payload, spanner.WithDeliveryTime(t))` and `spanner.Ack(queue, key, spanner.WithIgnoreNotFound(true))`.
- Reading at a step's commit timestamp minus 1 microsecond (`spanner.ReadTimestamp(commitTs.Add(-time.Microsecond))`) returned the previous row version; reading at `commitTs` returned the updated version.
- `INFORMATION_SCHEMA.COLUMNS` + `INFORMATION_SCHEMA.TABLES` + `INFORMATION_SCHEMA.INDEX_COLUMNS` dynamically discover business tables (`RetconStepId` column), non-generated columns (`IS_GENERATED = 'NEVER'`), and primary keys.

### M1 (Python SDK & Lineage)

Checked on the real regional Cloud Spanner Enterprise instance (`google-cloud-spanner` 3.72.3):

- `Transaction.send(queue, key, payload=JsonObject(...), deliver_time=...)` and `Transaction.ack(queue, key, ignore_not_found=True)` work in mutations-only read-write transactions (parent `Handoffs`/`Actions` insert buffered before interleaved queue `send`).
- `SELECT HandoffId, Payload FROM RECEIVE_HandoffQueue(max_duration => '3s')` streams queued handoffs over a strong single-use `database.snapshot()` read; acking in `turn.commit()` prevents redelivery.
- Single-use strong reads return `results.metadata.transaction.read_timestamp` (as `proto.datetime_helpers.DatetimeWithNanoseconds`). Converting to `google.api_core.datetime_helpers.DatetimeWithNanoseconds` preserves full nanosecond precision when stored in `TIMESTAMP` columns or passed back as `database.snapshot(read_timestamp=...)` for consistent multi-read turns.
- Exact KNN with `COSINE_DISTANCE(Embedding, @vec)` on `ARRAY<FLOAT32>(vector_length=>768)` works with `param_types.Array(param_types.FLOAT32)`.
- `GRAPH RetconGraph MATCH (a:Step {StepId: @root})-[e:Fed]->{1,5}(b:Step) RETURN DISTINCT b.StepId` returns every downstream step along `TURN` edges in `StepInputs`.
- `QuarantinedRows` gate queries (`committer.py` and `reader.py`) with the `UNNEST` key list on the left and `JOIN@{JOIN_METHOD=APPLY_JOIN} QuarantinedRows q ON q.TableName = r.TableName AND q.RowKey = r.RowKey` compile to `Distributed Cross Apply` + `KeyRangeAccumulator` + primary-key-seeking `TableScan` (no `'Full scan': 'true'` metadata; verified via `QueryMode.PLAN` and `QueryMode.PROFILE` with `scanned_rows = 0` against 25 unrelated quarantined rows, vs `'Full scan': 'true'` and all rows scanned on an unkeyed predicate).

### M1.4 & M2 (Lineage Graph, Containment & Queue Cancellation)

Checked on the real Cloud Spanner Enterprise instance via `withdb` integration tests:

- Concurrent hop-by-hop queries (`GRAPH RetconGraph MATCH (src:Step)-[:Fed]->(dst:Step)`, `GRAPH RetconGraph MATCH (s:Step)-[:Wrote]->(w:WrittenRow)`, `StepInputs@{FORCE_INDEX=StepInputsByRow}` row-carry range scans, `Handoffs`, and `Actions`) execute safely in parallel on a single `*spanner.ReadOnlyTransaction` with `spanner.StrongRead()`.
- Calling `spanner.Ack(queue, spanner.Key{id}, spanner.WithIgnoreNotFound(true))` in the same `ReadWriteTransaction` as `AgentSteps`, `QuarantinedRows`, `Actions`, and `Handoffs` updates atomically cancels pending `ActionQueue` and `HandoffQueue` messages; subsequent `RECEIVE_ActionQueue(max_duration=>'2s')` and `RECEIVE_HandoffQueue(max_duration=>'2s')` calls do not deliver cancelled messages while continuing to deliver untouched healthy messages.
- Scanned `TIMESTAMP` columns from Spanner rows may carry a non-canonical UTC `*time.Location` pointer (breaking `reflect.DeepEqual` against `time.UTC` values); normalize with `.UTC()` or compare with `time.Time.Equal`.
- `AnalyzeQuery` plans on the real instance confirm that forcing `@{FORCE_INDEX=ActionsByStep}`, `@{FORCE_INDEX=HandoffsByStep}`, `@{FORCE_INDEX=IncidentsByStep}`, `@{FORCE_INDEX=QuarantinedRowsByIncident}`, and `@{FORCE_INDEX=StepInputsByRow}` (including the per-BFS-level batched `UNNEST` + `JOIN@{JOIN_METHOD=APPLY_JOIN} StepInputs@{FORCE_INDEX=StepInputsByRow}` row-carry query, plus leading-PK `StepId IN UNNEST(@stepIDs)` on `RowWrites`) produces index/PK seeks with `Distributed Cross Apply` + `KeyRangeAccumulator` back-joins and zero `Full scan: true` plan nodes (verified against a negative probe query on unindexed `Actions.ActionType`, which emits `Full scan: true`), keeping containment `ReadWriteTransaction` lock footprints narrow under concurrent healthy traffic.

### M3.1–M3.3 & M5.4 (Resolution, MVCC Undo & Healing Replay)

Checked on the real Cloud Spanner Enterprise instance via `withdb` integration tests:

- `spanner.GenericColumnValue` passed by value into `spanner.InsertMap` and `spanner.UpdateMap` reads and writes back arbitrary business table column types (including `STRING`, `INT64`, nullable columns, and 768-dim `ARRAY<FLOAT32>`) losslessly without table-specific Go structs.
- Single-use MVCC historical reads at `spanner.ReadTimestamp(ci.Add(-time.Microsecond))` and `spanner.ReadTimestamp(ci)` return exact pre- and post-commit versions (or `codes.NotFound` when absent before an `INSERT` or after a `DELETE`), allowing 3-way column diffing against `current` read inside the undo `ReadWriteTransaction`.
- Buffering a `Kind='RETCON'` `AgentSteps` row, new `Handoffs` row (`ReplayOf=<orig>`), and interleaved `spanner.Send("HandoffQueue", ...)` in one `ReadWriteTransaction` works atomically, and the unique null-filtered `HandoffsByReplayOf` index enforces idempotent healing replay.

### M3.4, M4.1 (Historical: Escrow Dispatcher & Change Streams)

Checked on the real regional Cloud Spanner Enterprise instance (via `withdb` integration tests):

- `SELECT ActionId FROM RECEIVE_ActionQueue(max_duration => '20s')` streams queued actions over a strong single-use read once `deliver_time` (`HoldUntil`) has elapsed; messages remain in `ActionQueue` until acknowledged via `spanner.Ack("ActionQueue", spanner.Key{actionID}, spanner.WithIgnoreNotFound(true))` in a read-write transaction.
- `SELECT ChangeRecord FROM READ_RetconChanges(start_timestamp => @start_ts, end_timestamp => @end_ts, partition_token => @partition_token, heartbeat_milliseconds => @heartbeat_ms)` returns a single column decoding into `[]*struct` with `data_change_record`, `heartbeat_record`, and `child_partitions_record`, using `spanner.NullJSON` for `mods[].keys`, `mods[].new_values`, `mods[].old_values`, and `column_types[].type`.
- Querying `READ_RetconChanges` with `partition_token => NULL` yields an initial `child_partitions_record` whose child partition token(s) carry the `data_change_record` entries (`INSERT`, `UPDATE`, `DELETE`) and `heartbeat_record` watermarks; bounded `[start_timestamp, end_timestamp]` reads terminate cleanly with `iterator.Done`.

### M2.2 & M5 (Mid-Thought Commit Races & Support Swarm PoC Demo)

Checked on the real regional Cloud Spanner Enterprise instance (`200` processing units, `europe-west1`) via `e2e/` integration and `make check-demo` tests:

- Both race orderings between an agent paused mid-thought (between read and commit) and concurrent containment work as designed under strict serializability (M2.2): when containment quarantines first, `turn.commit()` fails with `QuarantinedError` (I2); when a mid-thought agent commits before quarantine reaches its source row, containment's confirming strong-read sweep catches and quarantines it before marking `CONTAINED` (I5). The commit race tests later exercised `commit_turn` over MCP, where the rejection is `QUARANTINED` with `stop: true`. [M15](../tasks/m15-faster-verification.md) retired those tests.
- **Historical pre-M13 throughput:** Under 20 concurrent healthy background agents (~30–40 commits/s on 200 PU, alternating `Customers` reads, `Orders` queries, and `CustomerId`-filtered 768-dim `COSINE_DISTANCE` KNN searches on `AgentMemory`), live containment of a 15-step / 63-row causal cone completes in `< 1s` with zero quarantined healthy steps and healthy throughput >= 80% of the 10s pre-flag baseline. For the MCP path, see the [demo measurements](../demo/details.md#results).

### Operator Dashboard Read API

Checked on the real Cloud Spanner Enterprise instance via `withdb` integration tests (`TestI6_I12_DashboardReadOnly_*`):

- On a freshly created temporary database with `version_retention_period = '7d'` (before version GC advances), a single-use `ReadRow` at a pre-creation timestamp (e.g. `2020-01-01T00:00:00Z`) returns `codes.NotFound` rather than `FailedPrecondition`/`OutOfRange`. Do not classify `NotFound` as expired retention; cover `IsRetentionExpiredError` / `retention_expired` mapping in offline unit tests rather than relying on a pre-creation read on a fresh database.
- Forcing the `NULL_FILTERED` index `AgentSteps@{FORCE_INDEX=AgentStepsByIncident}` requires an explicit `IncidentId IS NOT NULL` predicate in the query (alongside equality/`IN UNNEST` predicates) so Spanner accepts the `FORCE_INDEX` hint.

### M6 Pre-Flight (Named Schemas, `HIDDEN` Columns, RI Metadata & Universal PKs)

Checked on the real regional Cloud Spanner Enterprise instance (`200` processing units, `europe-west1`, `cloud.google.com/go/spanner` v1.96.2, `google-cloud-spanner` 3.72.3) using throwaway temporary databases (dropped after each run):

#### Named Schemas (`CREATE SCHEMA retcon`) & Fallbacks (M6.1)

- **Tables, interleaved tables, and indexes:** `CREATE SCHEMA retcon`, `CREATE SCHEMA IF NOT EXISTS retcon`, `CREATE TABLE retcon.AgentSteps`, interleaved `retcon.RowWrites` (`INTERLEAVE IN PARENT retcon.AgentSteps ON DELETE NO ACTION`), and secondary indexes (`CREATE INDEX retcon.RowWritesByRow ON retcon.RowWrites(...) STORING (...)`, `UNIQUE`, `NULL_FILTERED`, and `UNIQUE NULL_FILTERED`) all apply cleanly inside a single `CreateDatabase` DDL batch alongside customer named schemas (e.g. `app`).
- **Coexistence with default schema:** Default-schema `Actions` coexists with `retcon.Actions` with zero collision (identical primary keys, independent queries/mutations, separate `TABLE_SCHEMA` rows `""` vs `"retcon"`).
- **Queues (fallback required):**
  - `CREATE QUEUE retcon.HandoffQueue` is **rejected** (both interleaved and non-interleaved): `Unimplemented: queue not yet supported in named schema: retcon.HandoffQueue.`
  - Cross-schema interleaving `CREATE QUEUE retcon_HandoffQueue ... INTERLEAVE IN PARENT retcon.Handoffs ON DELETE CASCADE` is **rejected**: `InvalidArgument: Table/Index/Queue retcon_HandoffQueue cannot INTERLEAVE IN table retcon.Handoffs which is in a different named schema.`
  - **Fallback decision:** M6 created **top-level, non-interleaved** queues with the `retcon_` prefix (`CREATE QUEUE retcon_HandoffQueue (...) PRIMARY KEY (HandoffId)` and the now-retired `retcon_ActionQueue`). The handoff queue has no automatic `ON DELETE CASCADE` from `retcon.Handoffs`; Retcon sends and cancels messages transactionally via `Send`/`Ack`. Verified working with `RECEIVE_retcon_HandoffQueue(max_duration => '2s')`, Go `spanner.Send`/`spanner.Ack`, and Python `txn.send`/`txn.ack` using `"retcon_HandoffQueue"`. In `INFORMATION_SCHEMA.TABLES`, queues appear with `TABLE_SCHEMA = ''`, `TABLE_TYPE = 'QUEUE'`, and `SPANNER_STATE = NULL` (so filtering `TABLE_TYPE = 'BASE TABLE'` excludes them cleanly).
- **Property graphs (supported in named schema):** `CREATE PROPERTY GRAPH retcon.RetconGraph` over `retcon.*` tables works directly (including unaliased `retcon.AgentSteps` node declarations referenced via `REFERENCES AgentSteps`), as does `GRAPH retcon.RetconGraph MATCH (...)` (and top-level `CREATE PROPERTY GRAPH RetconGraph` over `retcon.*` also works). `INFORMATION_SCHEMA.PROPERTY_GRAPHS` reports `PROPERTY_GRAPH_SCHEMA = 'retcon'`, `PROPERTY_GRAPH_NAME = 'RetconGraph'`.
- **Change streams (historical M6 fallback, no longer required):**
  - `CREATE CHANGE STREAM retcon.RetconChanges ...` is **rejected**: `Unimplemented: change stream not yet supported in named schema: retcon.RetconChanges.`
  - **Fallback decision:** M6 kept the change stream at the **top level** (`CREATE CHANGE STREAM RetconChanges FOR retcon.Incidents, app.Assets OPTIONS (...)`). Both `CREATE CHANGE STREAM` and `ALTER CHANGE STREAM RetconChanges SET FOR ...` work across default-schema, `retcon.*`, and customer named-schema tables in one stream.
  - Reading uses top-level `READ_RetconChanges(...)` (`retcon.READ_RetconChanges(...)` fails with `InvalidArgument: Table-valued function not found: retcon.READ_RetconChanges`).
  - `data_change_record.table_name` emits unqualified names for default-schema tables (e.g. `"Actions"`, `"AllTypes"`) and `schema.table` for named-schema tables (e.g. `"retcon.Incidents"`, `"app.Assets"`), matching Retcon's canonical table-name format.
  - `INFORMATION_SCHEMA.CHANGE_STREAM_TABLES` exposes separate `TABLE_SCHEMA` (`""`, `"app"`, `"retcon"`) and `TABLE_NAME` columns.
- **`FORCE_INDEX` hint syntax for named-schema indexes:**
  - Unquoted `FROM retcon.RowWrites@{FORCE_INDEX=retcon.RowWritesByRow}` **fails** (`InvalidArgument: Unrecognized name: retcon`).
  - Unqualified `FROM retcon.RowWrites@{FORCE_INDEX=RowWritesByRow}` **fails** (`InvalidArgument: The table retcon.RowWrites does not have an index called RowWritesByRow`).
  - Split backticks ``FROM retcon.RowWrites@{FORCE_INDEX=`retcon`.`RowWritesByRow`}`` **fails** (`InvalidArgument: Unrecognized name: retcon`).
  - **Working syntax:** wrap the entire `schema.index` name in a **single** pair of backticks (or single quotes): ``FROM retcon.RowWrites@{FORCE_INDEX=`retcon.RowWritesByRow`}`` (also works with backticked table names `` `retcon`.`RowWrites` `` and `NULL_FILTERED` indexes such as ``retcon.AgentSteps@{FORCE_INDEX=`retcon.AgentStepsByIncident`}``; single-quoted `@{FORCE_INDEX='retcon.RowWritesByRow'}` also parses and plans). For `NULL_FILTERED` indexes, retain explicit `<col> IS NOT NULL` predicates for `IN UNNEST` queries (equality `= 'i1'` passes with or without it).
- **Client mutations & reads:** Both Go (`spanner.InsertMap`, `UpdateMap`, `Delete`, `ReadRow`, `Read` with `KeySetFromKeys`) and Python (`txn.insert`, `txn.update`, `txn.delete`, `snap.read` with `KeySet`) accept schema-qualified string table names (`"retcon.AgentSteps"`, `"app.Assets"`).

#### `HIDDEN` Tracking Columns (M6.4)

- Adding nullable non-generated `HIDDEN` columns to **already-populated** default-schema and named-schema tables works (both individually and in a single `UpdateDatabaseDdl` batch, as well as in `CREATE TABLE`):
  ```sql
  ALTER TABLE app.Assets ADD COLUMN RetconStepId STRING(36) HIDDEN;
  ALTER TABLE app.Assets ADD COLUMN RetconCommitTs TIMESTAMP HIDDEN OPTIONS (allow_commit_timestamp = true);
  ```
- `SELECT *` omits `HIDDEN` columns in both Go and Python.
- Explicit `SELECT RetconStepId, RetconCommitTs` and `ReadRow` / `snap.read(..., columns=[...])` return them (`NULL` on pre-existing rows; populated after `UpdateMap` with `spanner.CommitTimestamp`).
- Change streams still emit written `HIDDEN` columns in `mods[].new_values`.
- `INFORMATION_SCHEMA.COLUMNS` exposes `HIDDEN` columns with `IS_GENERATED = 'NEVER'` and a `BOOL` column `IS_HIDDEN` (`true`/`false`, **not** `'YES'`/`'NO'`).
- `CREATE PROPERTY GRAPH ... PROPERTIES (..., RetconStepId, RetconCommitTs)` and GQL queries referencing those columns (with explicit aliases when selecting the same property from multiple node variables) succeed cleanly when `RetconStepId` and `RetconCommitTs` are `HIDDEN` columns (verified on the live 200 PU Enterprise instance during `support-swarm` brownfield attach).
- In M6.4, `UpdateDatabaseDdl` executed the then-current 44-statement `retcon attach` batch and ordered `retcon detach` batches (`DROP CHANGE STREAM`, `DROP PROPERTY GRAPH`, `DROP QUEUE`, `DROP INDEX`, interleaved + standalone `DROP TABLE`, `DROP SCHEMA`, and `ALTER TABLE ... DROP COLUMN`) cleanly on populated databases without recreating the database or losing customer rows (verified via `TestM6_4_AttachInspectDetachLifecycle` and live `support-swarm` rollout).

### M7 Pre-Flight (Core Table `ADD COLUMN` & `CHECK` Violation Error Code)

Checked on the real regional Cloud Spanner Enterprise instance (`200` processing units, `europe-west1`, `cloud.google.com/go/spanner` v1.96.2) using a throwaway temporary database (dropped afterwards):

- **`ALTER TABLE retcon.<T> ADD COLUMN` on populated core tables:** Adding nullable columns (`STRING`, `JSON`, `TIMESTAMP`) via a single `UpdateDatabaseDdl` batch alongside new `CREATE TABLE retcon.*` statements succeeds cleanly on already-populated `retcon.EscrowPolicies`, `retcon.Actions`, and `retcon.DriftEvents` — including `retcon.Actions` while it is simultaneously watched by the `RetconChanges` change stream and referenced as a node/edge table in `retcon.RetconGraph`. Existing rows survive intact with `NULL` in the new columns, updates to the new columns succeed, `GRAPH retcon.RetconGraph` queries continue working, and `READ_RetconChanges` continues streaming with no change-stream or property-graph DDL edits required.
- **`CHECK` constraint violation gRPC error code:** Committing a `ReadWriteTransaction` mutation that violates a `CHECK` constraint (tested on both a customer table `CONSTRAINT BalanceNonNeg CHECK (Balance >= 0)` and `retcon.TablePolicies` `TablePolicyCheck`) fails with gRPC code **`codes.OutOfRange`** (`spanner.ErrCode(err) == codes.OutOfRange`, `status.Code(err) == codes.OutOfRange`) and message matching ``Check constraint `<Table>`.`<Constraint>` is violated for key (<key>)``.

#### Referential-Integrity Metadata in `INFORMATION_SCHEMA` (M6.3)

- `INFORMATION_SCHEMA.TABLES.PARENT_TABLE_NAME` is **unqualified** even in named schemas (e.g. `app.ChildCascade` has `TABLE_SCHEMA = 'app'`, `PARENT_TABLE_NAME = 'Parent'`, `ON_DELETE_ACTION = 'CASCADE'`; `retcon.RowWrites` has `PARENT_TABLE_NAME = 'AgentSteps'`, `ON_DELETE_ACTION = 'NO ACTION'`; root tables have `NULL`). Because Spanner forbids cross-schema interleaving, prepend `TABLE_SCHEMA || '.'` when `TABLE_SCHEMA != ''`.
- Foreign keys (same-schema, cross-schema, composite, `NO ACTION`, and `CASCADE`) resolve cleanly via the verified query below. **Always** join on `*_SCHEMA` (e.g. `PK_Actions` exists in both `''` and `'retcon'`):
  ```sql
  SELECT
    rc.CONSTRAINT_SCHEMA, rc.CONSTRAINT_NAME, rc.DELETE_RULE,
    kcu.TABLE_SCHEMA AS child_schema, kcu.TABLE_NAME AS child_table,
    kcu.COLUMN_NAME AS child_column, kcu.ORDINAL_POSITION,
    pkcu.TABLE_SCHEMA AS parent_schema, pkcu.TABLE_NAME AS parent_table,
    pkcu.COLUMN_NAME AS parent_column
  FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS rc
  JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
    ON rc.CONSTRAINT_SCHEMA = kcu.CONSTRAINT_SCHEMA
   AND rc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
  JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE pkcu
    ON rc.UNIQUE_CONSTRAINT_SCHEMA = pkcu.CONSTRAINT_SCHEMA
   AND rc.UNIQUE_CONSTRAINT_NAME = pkcu.CONSTRAINT_NAME
   AND kcu.POSITION_IN_UNIQUE_CONSTRAINT = pkcu.ORDINAL_POSITION
  ORDER BY rc.CONSTRAINT_SCHEMA, rc.CONSTRAINT_NAME, kcu.ORDINAL_POSITION;
  ```
- `INFORMATION_SCHEMA.TABLE_CONSTRAINTS` reports `CONSTRAINT_TYPE` (`'FOREIGN KEY'`, `'PRIMARY KEY'`, `'CHECK'`) and `ENFORCED = 'YES'`; `REFERENTIAL_CONSTRAINTS.DELETE_RULE` is `'CASCADE'` or `'NO ACTION'`.

#### Universal PK Types (`UUID`, `TIMESTAMP`, `DATE`, `BYTES`, `BOOL`, `INT64`, `STRING`) & `NUMERIC` (M6.2)

- Composite PK `(k_uuid UUID, k_ts TIMESTAMP, k_date DATE, k_bytes BYTES(16), k_bool BOOL, k_int INT64, k_str STRING(32))` plus nullable `NUMERIC` works in tables and change streams. `INFORMATION_SCHEMA.COLUMNS.SPANNER_TYPE` reports `UUID`, `TIMESTAMP`, `DATE`, `BYTES(16)`, `BOOL`, `INT64`, `STRING(32)`, and `NUMERIC`.
- **Go (`cloud.google.com/go/spanner` v1.96.2):**
  - `spanner.InsertMap`, `ReadRow`, `spanner.Key`, and both non-empty and empty typed `UNNEST(@arr)` slices (`[]uuid.UUID`, `[]time.Time`, `[]civil.Date`, `[][]byte`, `[]bool`, `[]int64`, `[]string`) all work cleanly (`big.Rat` / `spanner.NullNumeric` for `NUMERIC`).
  - `CAST(k_bytes AS STRING)` **fails** on non-UTF8 bytes (`InvalidArgument: Invalid cast of bytes to UTF8 string`); use `TO_BASE64(k_bytes)`.
  - `CAST(k_ts AS STRING)` formats in Spanner's default session timezone (`America/Los_Angeles`, e.g. `"2026-12-26 04:00:00.123456789-08"`), **not** UTC; use `FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E*SZ', k_ts, 'UTC')` for UTC RFC3339Nano with trimmed trailing zeros (e.g. `"2026-12-26T12:00:00Z"`, `"2026-12-26T12:00:00.12345678Z"`).
  - `GenericColumnValue` protobuf values encode `UUID` (lowercase string), `TIMESTAMP` (UTC RFC3339Nano `Z` string), `DATE` (`YYYY-MM-DD` string), `BYTES` (padded base64 string), `BOOL` (JSON/proto bool), `INT64` (string), `STRING` (string), and `NUMERIC` (decimal string).
- **Python (`google-cloud-spanner` 3.72.3):**
  - `param_types.UUID` exists; both `uuid.UUID` and `str` work in `txn.insert`, `KeySet`, scalar `params`, and `param_types.Array(param_types.UUID)`.
  - Return types from `execute_sql` and `snap.read`: `uuid.UUID`, `google.api_core.datetime_helpers.DatetimeWithNanoseconds`, `datetime.date`, `bytes`, `bool`, `int`, `str`, and `decimal.Decimal`.
  - **`BYTES` gotcha:** `google-cloud-spanner` 3.72.3 **rejects** raw non-base64 `bytes` in `txn.insert`, `KeySet`, and `params` (`ValueError: Received a bytes that is not base64 encoded...`). It expects standard base64-encoded `bytes` (e.g. `b"3q2+7w=="`) or base64 `str` (`"3q2+7w=="`), and **returns** base64-encoded `bytes` (`b"3q2+7w=="`, `b""` for empty) from reads/queries. Do **not** call `base64.b64encode` again on values returned by Spanner.
  - **`DatetimeWithNanoseconds.rfc3339()` gotcha:** `.nanosecond` preserves full 9-digit precision (`123456789`), and `.rfc3339()` trims trailing zeros for non-zero fractional seconds (`'.12Z'`, `'.12345678Z'`), **except** when `nanosecond == 0` where it emits `'.000000Z'` (e.g. `'2026-12-26T12:00:00.000000Z'`). Always strip `.000000` / trailing fractional zeros explicitly when encoding canonical `RowKey`s.
- **Change stream `column_types[].type` and `mods[].keys` / `new_values` JSON encoding:**
  - `column_types[].type`: `{"code":"UUID"}`, `{"code":"TIMESTAMP"}`, `{"code":"DATE"}`, `{"code":"BYTES"}`, `{"code":"BOOL"}`, `{"code":"INT64"}`, `{"code":"STRING"}`, `{"code":"NUMERIC"}`.
  - `mods[].keys`: `UUID` = lowercase hyphenated JSON string (`"550e8400-e29b-41d4-a716-446655440000"`); `TIMESTAMP` = UTC RFC3339Nano JSON string with `Z` and **all** trailing fractional zeros trimmed (no dot for whole seconds: `"2026-12-26T12:00:00Z"`, `"2026-12-26T12:00:00.12Z"`, `"2026-12-26T12:00:00.12345678Z"`, `"2026-12-26T12:00:00.123456789Z"`); `DATE` = `"YYYY-MM-DD"`; `BYTES` = standard padded RFC 4648 base64 JSON string (`"/w=="`, `"AAE="`, `"AQID"`, `"3q2+7w=="`, `""` for empty); `BOOL` = **JSON boolean** (`true`/`false`, not string); `INT64` = **JSON string** (`"9007199254740993"`, `"-42"`, `"0"`); `STRING` = JSON string.
  - `mods[].new_values` (`NUMERIC`): JSON string (`"123456789.012345678"`, `"0"`, `"-0.05"`) or JSON `null`.

### M7.2 Pre-Flight (Change Stream `transaction_tag` & `_Clean` Views)

Checked on the real regional Cloud Spanner Enterprise instance (`200` processing units, `europe-west1`) via throwaway `withdb` temporary databases:

- **Transaction tags in Change Streams:** `transaction_tag` set from both Go (`ReadWriteTransactionWithOptions(..., spanner.TransactionOptions{TransactionTag: "erp-sync-go"})`) and Python (`database.run_in_transaction(..., transaction_tag="erp-sync-py")`) arrives verbatim in `data_change_record.transaction_tag` when reading `READ_RetconChanges(...)` from Go.
- **`CREATE OR REPLACE VIEW ... SQL SECURITY INVOKER` strict name resolution:** Cloud Spanner rejects `SELECT t.*` (dot-star) inside a view definition (`InvalidArgument: Dot-star is not allowed in strict name resolution mode`). Listing explicit non-hidden business columns (`SELECT t.<col1>, ...`, excluding `RetconStepId` and `RetconCommitTs`) works cleanly on default-schema tables, named-schema tables (`app.Assets`), and tables with `HIDDEN` tracking columns.
- **Quarantine filter over all 7 PK types:** `WHERE NOT EXISTS (SELECT 1 FROM retcon.QuarantinedRows AS q WHERE q.TableName = '<canonical>' AND q.RestoredTs IS NULL AND <pkExpr> = JSON_VALUE(PARSE_JSON(q.RowKey), '$[i]'))` compiles and accurately hides quarantined rows and restores visibility when `RestoredTs` is populated across `UUID` (`LOWER(CAST(t.c AS STRING))`), `TIMESTAMP` (`FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E*SZ', t.c, 'UTC')`, both whole-second and fractional), `DATE` (`CAST(t.c AS STRING)`), `BYTES` (`TO_BASE64(t.c)`, both non-UTF8 and empty), `BOOL` (`CASE WHEN t.c THEN 'true' ELSE 'false' END`), `INT64` (`CAST(t.c AS STRING)`), and `STRING` (`t.c`).

### M7.4 Deployed Rollout (Guard Rule SQL)

- **`TO_JSON_STRING` on `ARRAY<STRING>` is rejected:** A guard rule that joined a business table to lineage with `TO_JSON_STRING([CAST(a.AccountId AS STRING)]) = rw.RowKey` failed at execution with `Unimplemented: Unsupported function: TO_JSON_STRING is not supported on values of type ARRAY<STRING>`. Compare a key column with the canonical `RowKey` through `LOWER(CAST(a.AccountId AS STRING)) = JSON_VALUE(PARSE_JSON(rw.RowKey), '$[0]')` instead (the same expression the `_Clean` views use). Checked through the deployed guard Cloud Run job and `gcloud spanner databases execute-sql` on a real instance.

### M9.1 (Row Deletion Policy on Named-Schema Table)

- **`ROW DELETION POLICY` on a named-schema `allow_commit_timestamp` column:** `CREATE TABLE retcon.PendingTurns (...) PRIMARY KEY (TurnId), ROW DELETION POLICY (OLDER_THAN(CreatedAt, INTERVAL 1 DAY))` (where `CreatedAt` carries `OPTIONS (allow_commit_timestamp = true)`) applies cleanly on a named-schema table via `CreateDatabase`, `UpdateDatabaseDdl` (`TestM7_I6_I8_UpgradeFromM6Schema_MatchesFreshDatabase`), and drops cleanly in `TestM6_4_AttachInspectDetachLifecycle`. Checked on the real regional Cloud Spanner Enterprise instance during `make check-integration`.

### M10 (Cloud Support Portal Layered DDL & Untracked Named Schema)

- **Historical M10 layered DDL with two `ALTER CHANGE STREAM` statements:** Applying the M10 versions of `schema/migrations/0001_retcon_core.sql`, `demo/schema/support_swarm.sql`, and `demo/schema/support_portal.sql` together in a single `CreateDatabase` call (via `withdb --extra-ddl ... --extra-ddl ...` and `retcon-portal-bootstrap`) succeeded, including `ALTER TABLE` additions on `Tickets`/`Orders`, four new tracked tables, `CREATE SCHEMA portal` with 10 untracked operational tables (and 7-day `ROW DELETION POLICY` on `portal.IdempotencyKeys`), and `ALTER CHANGE STREAM RetconChanges` expanding the watch list to all 10 business + 4 recovery tables. Checked on the real regional Cloud Spanner Enterprise instance (`200` PU, `europe-west1`).
- **Untracked `portal` schema isolation:** `portal.*` tables carry no `RetconStepId` column and are absent from `retcon.TrackedTables`, so `retcon apply` (10 `_Clean` views, 25 metadata changes) and `retcon-mcp` dynamic catalog discovery ignore them automatically without affecting tracked business tables. Checked during M10 via `retcon apply -f infra/support-portal.example.yaml --apply` on a real instance (manifest later moved to `demo/infra/support-portal.example.yaml` under D41).
- **Python client multi-query snapshots:** `google-cloud-spanner` raises `ValueError: Cannot re-use single-use snapshot` whenever more than one `execute_sql` runs inside `with database.snapshot() as snap:`; multi-query read paths (including helper lookups like `_load_active_quarantines`) must use `database.snapshot(multi_use=True)`. Checked against the real instance during M10 integration testing.

### M11.5 (Retiring Action Objects)

Checked on the real `200` PU Cloud Spanner Enterprise instance on `2026-12-29`:

- **Single-batch retirement DDL:** `ALTER CHANGE STREAM RetconChanges SET FOR ...` (dropping `retcon.Actions`), `CREATE OR REPLACE PROPERTY GRAPH retcon.RetconGraph ...` (in named schema `retcon`, omitting the `Action` node and `QueuedAction` edge), `DROP QUEUE retcon_ActionQueue`, `DROP INDEX retcon.ActionsByStep`, `DROP INDEX retcon.ActionsByStatus`, `DROP TABLE retcon.Actions`, and `DROP TABLE retcon.EscrowPolicies` all succeed together in a single `UpdateDatabaseDdl` batch.
- **Property graph metadata in `INFORMATION_SCHEMA`:** `INFORMATION_SCHEMA.PROPERTY_GRAPHS` exposes `PROPERTY_GRAPH_METADATA_JSON` (`JSON`) containing `nodeTables[].{baseTableName, labelNames}` and `edgeTables[].{baseTableName, labelNames}` (with `baseTableName` formatted as `"retcon.Actions"`).

### M12.4 (Change Stream Drop Dependencies & Drift-Free Schema)

Checked on the real `200` PU Cloud Spanner Enterprise instance on `2026-12-29` using a throwaway database (dropped afterwards):

- **`FOR ALL` change streams:** Do not appear in `INFORMATION_SCHEMA.CHANGE_STREAM_TABLES` or `INFORMATION_SCHEMA.CHANGE_STREAM_COLUMNS`; `DROP TABLE retcon.<T>` succeeds while a `FOR ALL` stream exists.
- **Explicit table-level watch (`FOR <Table>`):** Appears in `INFORMATION_SCHEMA.CHANGE_STREAM_TABLES` only (not `INFORMATION_SCHEMA.CHANGE_STREAM_COLUMNS`). `DROP TABLE retcon.<T>` fails (`Cannot drop table ... Table ... is tracked by 1 Change Stream`), whereas `ALTER TABLE <T> DROP COLUMN RetconStepId` (including `HIDDEN` columns) succeeds without altering the stream.
- **Explicit column-level watch (`FOR <Table>(<Col>)`):** Appears in both `INFORMATION_SCHEMA.CHANGE_STREAM_TABLES` and `INFORMATION_SCHEMA.CHANGE_STREAM_COLUMNS`. `ALTER TABLE <T> DROP COLUMN RetconStepId` fails (`Cannot drop column ... Column ... is tracked by 1 Change Stream`).
- Therefore, `retcon detach --all` checks `INFORMATION_SCHEMA.CHANGE_STREAM_TABLES WHERE TABLE_SCHEMA = 'retcon'`, and `retcon detach --drop-columns` checks `INFORMATION_SCHEMA.CHANGE_STREAM_COLUMNS` for the exact tracking columns (`RetconStepId`, `RetconCommitTs`) being dropped.

### M13.3 (`INFORMATION_SCHEMA.COLUMN_OPTIONS` for `allow_commit_timestamp`)

Checked on the real `200` PU regional Cloud Spanner Enterprise instance (`europe-west1`) via `mcp/tests/test_mcp_integration.py::test_m13_3_i1_commit_timestamp_marker_real_spanner` (creating and dropping a throwaway table inside a `withdb` temporary database):

- Columns declared with `OPTIONS (allow_commit_timestamp = true)` appear in `INFORMATION_SCHEMA.COLUMN_OPTIONS` with `TABLE_SCHEMA` (`''` for default schema, matching `INFORMATION_SCHEMA.TABLES`), `TABLE_NAME`, `COLUMN_NAME`, `OPTION_NAME = 'allow_commit_timestamp'`, `OPTION_TYPE = 'BOOL'`, and `OPTION_VALUE = 'TRUE'` (a `STRING` column; `Catalog.from_rows` compares case-insensitively with `.upper() == 'TRUE'`). Ordinary `TIMESTAMP` columns without the option emit no `allow_commit_timestamp` row.
- Cloud Spanner also emits `('locality_group', 'STRING', 'default')` for every column in `INFORMATION_SCHEMA.COLUMN_OPTIONS`, so callers must filter by `LOWER(OPTION_NAME) = 'allow_commit_timestamp'` (or key by `(COLUMN_NAME, OPTION_NAME)`) rather than assuming one row per column.
- Joining `INFORMATION_SCHEMA.COLUMN_OPTIONS` to `INFORMATION_SCHEMA.TABLES` on `(TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME)` with `TABLE_TYPE = 'BASE TABLE'` and `TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')` excludes views, queues, and system/internal tables cleanly, allowing `Catalog.load` to verify `allow_commit_timestamp` within its existing `multi_use=True` snapshot.

## From the public docs

- Queues, Spanner Graph, and vector indexes all need Enterprise or Enterprise Plus edition.
- Queue delivery is at least once. A message lease lasts 10 seconds; extend it with `RENEWLEASE_<Queue>`. Receiving needs a strong read. Keep payloads under 4 KB.
- After DML uses `PENDING_COMMIT_TIMESTAMP()` on a table, that table can't be read again in the same transaction. The MCP commit path uses buffered mutations, not DML. For the write-only timestamp marker exposed to callers, see the [MCP contract](contracts.md#141-write-only-commit-timestamp-marker-d38-m133).
- `version_retention_period` defaults to 1 hour. The 7-day window in the design has to be set explicitly.
- Database IDs are 2 to 30 characters.
- Instances under 1 node allow 10 databases per 100 processing units, and 1 node and larger allow 100.
- Schema changes usually take minutes, so create tables and their indexes together when creating the database.
- When two transactions conflict, the older one can abort the younger (wound-wait) and the client library retries the aborted one, so the quarantine check must be inside the retried function and run again on every attempt.

## Not checked yet

- None currently.

## References

- Spanner queues overview: https://docs.cloud.google.com/spanner/docs/queues/queues-overview
- Spanner quotas and limits: https://docs.cloud.google.com/spanner/quotas
- Spanner transactions: https://docs.cloud.google.com/spanner/docs/transactions
