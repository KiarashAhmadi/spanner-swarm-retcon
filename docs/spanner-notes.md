# Cloud Spanner Notes

Record verified Cloud Spanner behavior here before building on it. Always note how each fact was checked (real instance or public docs).

## Checked on a real instance

### M0 (Foundation & Schema Validation)

Checked on a regional Cloud Spanner Enterprise instance (`200` processing units, `europe-west1`, `--default-backup-schedule-type=NONE`):

- Both `schema/migrations/0001_retcon_core.sql` and `0002_support_swarm.sql` apply cleanly in a single `CreateDatabase` DDL operation: commit-timestamp columns, `CREATE QUEUE` (`HandoffQueue`, `ActionQueue`) interleaved in parent tables with `JSON` payload, `CREATE PROPERTY GRAPH` (`RetconGraph`, `SupportGraph`), `CREATE CHANGE STREAM` (`RetconChanges` with `retention_period='7d'` and `value_capture_type='NEW_ROW_AND_OLD_VALUES'`), `ARRAY<FLOAT32>(vector_length=>768)`, and `ALTER DATABASE ... SET OPTIONS (version_retention_period = '7d')`.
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

### M3.4, M4.1, M4.2 (Escrow Dispatcher, Change Streams, & BigQuery Archive)

Checked on the real regional Cloud Spanner Enterprise instance (via `withdb` integration tests):

- `SELECT ActionId FROM RECEIVE_ActionQueue(max_duration => '20s')` streams queued actions over a strong single-use read once `deliver_time` (`HoldUntil`) has elapsed; messages remain in `ActionQueue` until acknowledged via `spanner.Ack("ActionQueue", spanner.Key{actionID}, spanner.WithIgnoreNotFound(true))` in a read-write transaction.
- `SELECT ChangeRecord FROM READ_RetconChanges(start_timestamp => @start_ts, end_timestamp => @end_ts, partition_token => @partition_token, heartbeat_milliseconds => @heartbeat_ms)` returns a single column decoding into `[]*struct` with `data_change_record`, `heartbeat_record`, and `child_partitions_record`, using `spanner.NullJSON` for `mods[].keys`, `mods[].new_values`, `mods[].old_values`, and `column_types[].type`.
- Querying `READ_RetconChanges` with `partition_token => NULL` yields an initial `child_partitions_record` whose child partition token(s) carry the `data_change_record` entries (`INSERT`, `UPDATE`, `DELETE`) and `heartbeat_record` watermarks; bounded `[start_timestamp, end_timestamp]` reads terminate cleanly with `iterator.Done`.
- `BigQuery` streaming inserts (`tabledata.insertAll` via `cloud.google.com/go/bigquery` `ValueSaver`) accept JSON-encoded strings into BigQuery `JSON` columns (`keys`, `new_values`, `old_values`, `column_types`) with deterministic `InsertID` values and are immediately queryable through both `change_records` and the `recovery_events` view.

### M2.2 & M5 (Mid-Thought Commit Races & Support Swarm PoC Demo)

Checked on the real regional Cloud Spanner Enterprise instance (`200` processing units, `europe-west1`) via `e2e/` integration and `make check-demo` tests:

- Both race orderings between an agent paused mid-thought (between read and commit) and concurrent containment work as designed under strict serializability (M2.2): when containment quarantines first, `turn.commit()` fails with `QuarantinedError` (I2); when a mid-thought agent commits before quarantine reaches its source row, containment's confirming strong-read sweep catches and quarantines it before marking `CONTAINED` (I5).
- Under 20 concurrent healthy background agents (~30–40 commits/s on 200 PU, alternating `Customers` reads, `Orders` queries, and `CustomerId`-filtered 768-dim `COSINE_DISTANCE` KNN searches on `AgentMemory`), live containment of a 15-step / 63-row causal cone completes in `< 1s` with zero quarantined healthy steps and healthy throughput >= 80% of the 10s pre-flag baseline.

### Operator Dashboard Read API

Checked on the real Cloud Spanner Enterprise instance via `withdb` integration tests (`TestI6_I12_DashboardReadOnly_*`):

- On a freshly created temporary database with `version_retention_period = '7d'` (before version GC advances), a single-use `ReadRow` at a pre-creation timestamp (e.g. `2020-01-01T00:00:00Z`) returns `codes.NotFound` rather than `FailedPrecondition`/`OutOfRange`. Do not classify `NotFound` as expired retention; cover `IsRetentionExpiredError` / `retention_expired` mapping in offline unit tests rather than relying on a pre-creation read on a fresh database.
- Forcing the `NULL_FILTERED` index `AgentSteps@{FORCE_INDEX=AgentStepsByIncident}` requires an explicit `IncidentId IS NOT NULL` predicate in the query (alongside equality/`IN UNNEST` predicates) so Spanner accepts the `FORCE_INDEX` hint.

## From the public docs

- Queues, Spanner Graph, and vector indexes all need Enterprise or Enterprise Plus edition.
- Queue delivery is at least once. A message lease lasts 10 seconds; extend it with `RENEWLEASE_<Queue>`. Receiving needs a strong read. Keep payloads under 4 KB.
- After DML uses `PENDING_COMMIT_TIMESTAMP()` on a table, that table can't be read again in the same transaction. So the commit path must do its quarantine check first and write timestamps last.
- `version_retention_period` defaults to 1 hour. The 7-day window in the design has to be set explicitly.
- Database IDs are 2 to 30 characters.
- Instances under 1 node allow 10 databases per 100 processing units, and 1 node and larger allow 100.
- Schema changes usually take minutes, so create tables and their indexes together when creating the database.
- When two transactions conflict, the older one can abort the younger (wound-wait) and the client library retries the aborted one, so the quarantine check must be inside the retried function and run again on every attempt.

## Not checked yet

- Whether `CREATE QUEUE`, `CREATE PROPERTY GRAPH`, and `CREATE CHANGE STREAM` work inside or across a Spanner named schema (`CREATE SCHEMA retcon`) (M6.1).
- Whether `ALTER TABLE ... ADD COLUMN ... HIDDEN` works for nullable non-generated tracking columns in GoogleSQL so legacy `SELECT *` queries remain unaffected (M6.4).

## References

- Spanner queues overview: https://docs.cloud.google.com/spanner/docs/queues/queues-overview
- Spanner quotas and limits: https://docs.cloud.google.com/spanner/quotas
- Spanner transactions: https://docs.cloud.google.com/spanner/docs/transactions
