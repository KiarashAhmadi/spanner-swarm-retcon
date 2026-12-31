# Cloud Spanner Notes

Verified Cloud Spanner behavior that Retcon relies on. Record a fact here before building on it, and say how it was checked.

For the current DDL, read [schema/README.md](../schema/README.md) and the [core migration](../schema/migrations/0001_retcon_core.sql). SQL in these notes shows what was probed, not necessarily today's schema.

Unless a note says otherwise, "real instance" means a regional Cloud Spanner Enterprise instance (200 processing units, `europe-west1`) with `cloud.google.com/go/spanner` v1.96.2 and `google-cloud-spanner` 3.72.3, using temporary databases dropped after each run.

## Instance and admin API

- The Admin API requires an instance display name of 4–30 characters, separate from the instance ID. `gcloud spanner instances create` rejects a longer `--description` with `INVALID_ARGUMENT` on `instance.display_name`. *Checked against the live API.*
- Queues, Spanner Graph and vector indexes need Enterprise or Enterprise Plus. *Public docs.*
- Database IDs are 2–30 characters. Instances under 1 node allow 10 databases per 100 processing units; 1 node and larger allow 100. *Public docs.*
- Schema changes usually take minutes, so create tables and their indexes together when the database is created. *Public docs.*

## Queues

- `CREATE QUEUE` with a `JSON` payload applies in a single `CreateDatabase` batch. Queue tables accept `INSERT`, `SELECT` and `DELETE` through SQL. *Real instance.*
- `RECEIVE_<Queue>(...)` must run over `ExecuteStreamingSql`. Unary `ExecuteSql` fails with `INVALID_ARGUMENT: Queue receive queries must be executed via ExecuteStreamingSql`, so `gcloud spanner databases execute-sql` cannot receive, while the Go and Python streaming query APIs can. *Real instance.*
- Go exposes `spanner.Send(queue, key, payload, spanner.WithDeliveryTime(t))` and `spanner.Ack(queue, key, spanner.WithIgnoreNotFound(true))`. Python exposes `Transaction.send(queue, key, payload=JsonObject(...), deliver_time=...)` and `Transaction.ack(queue, key, ignore_not_found=True)`. Both work in mutations-only read-write transactions when the parent `Handoffs` row is buffered before the queue send. *Real instance.*
- `SELECT HandoffId, Payload FROM RECEIVE_retcon_HandoffQueue(max_duration => '2s')` streams queued messages over a strong single-use read. Acking in the commit transaction prevents redelivery. *Real instance.*
- Acking a message in the same read-write transaction that cancels its `Handoffs` row atomically cancels it: later receives do not deliver it, and untouched messages keep flowing. *Real instance, integration test.*
- One read-write transaction can buffer a `RETCON` `AgentSteps` row, a new `Handoffs` row with `ReplayOf`, and the queue send atomically. The unique `NULL_FILTERED` index on `ReplayOf` makes healing replay idempotent. *Real instance, integration test.*
- Delivery is at least once. A message lease lasts 10 seconds and can be extended with `RENEWLEASE_<Queue>`. Receiving needs a strong read. Keep payloads under 4 KB. *Public docs.*

## Named schemas

- `CREATE SCHEMA retcon` (and `IF NOT EXISTS`), tables, interleaved tables (`INTERLEAVE IN PARENT retcon.AgentSteps ON DELETE NO ACTION`) and indexes (`STORING`, `UNIQUE`, `NULL_FILTERED`, `UNIQUE NULL_FILTERED`) apply in one `CreateDatabase` batch alongside customer named schemas such as `app`. *Real instance.*
- A default-schema table coexists with a same-named `retcon.*` table: identical primary keys, independent queries and mutations, separate `TABLE_SCHEMA` rows (`""` and `"retcon"`). *Real instance.*
- **Queues cannot live in a named schema.** `CREATE QUEUE retcon.HandoffQueue` fails with `Unimplemented: queue not yet supported in named schema`. A top-level queue interleaved in `retcon.Handoffs` fails with `InvalidArgument: ... cannot INTERLEAVE IN table retcon.Handoffs which is in a different named schema`. Retcon therefore uses a top-level, non-interleaved `retcon_HandoffQueue` and keeps it in sync with `retcon.Handoffs` through transactional `Send`/`Ack`. This works with `RECEIVE_retcon_HandoffQueue`, Go `spanner.Send`/`Ack` and Python `txn.send`/`ack`. *Real instance.*
- **`FORCE_INDEX` on a named-schema index** needs the whole qualified name in one pair of backticks (or single quotes): ``FROM retcon.RowWrites@{FORCE_INDEX=`retcon.RowWritesByRow`}``. These fail: unquoted `retcon.RowWritesByRow` (`Unrecognized name: retcon`), unqualified `RowWritesByRow` (`does not have an index called RowWritesByRow`) and split backticks `` `retcon`.`RowWritesByRow` `` (`Unrecognized name: retcon`). The working form also works with a backticked table name and with `NULL_FILTERED` indexes. *Real instance.*
- Go (`InsertMap`, `UpdateMap`, `Delete`, `ReadRow`, `Read`) and Python (`txn.insert`, `txn.update`, `txn.delete`, `snap.read`) accept schema-qualified table names such as `"retcon.AgentSteps"` and `"app.Assets"`. *Real instance.*

## Property graphs

- `CREATE PROPERTY GRAPH retcon.RetconGraph` over `retcon.*` tables works, including unaliased node tables referenced as `REFERENCES AgentSteps`. `GRAPH retcon.RetconGraph MATCH (...)` queries it. `INFORMATION_SCHEMA.PROPERTY_GRAPHS` reports `PROPERTY_GRAPH_SCHEMA = 'retcon'`, `PROPERTY_GRAPH_NAME = 'RetconGraph'`. *Real instance.*
- `GRAPH` queries on `RetconGraph` and the demo's `SupportGraph` return the expected node and edge properties. `MATCH (a:Step {StepId: @root})-[e:Fed]->{1,5}(b:Step) RETURN DISTINCT b.StepId` returns every downstream step along `TURN` edges. *Real instance.*
- Hop-by-hop queries (`MATCH (src:Step)-[:Fed]->(dst:Step)`, `MATCH (s:Step)-[:Wrote]->(w:WrittenRow)`, row-carry range scans on `StepInputsByRow`, `Handoffs`) run safely in parallel on one strong `*spanner.ReadOnlyTransaction`. *Real instance, integration test.*
- A graph can declare `RetconStepId` and `RetconCommitTs` as properties when they are `HIDDEN` columns, and GQL queries that read them work (use explicit aliases when selecting the same property from several node variables). *Real instance, demo brownfield attach.*

## Stale reads and version retention

- Reading at a commit timestamp minus 1 µs (`spanner.ReadTimestamp(commitTs.Add(-time.Microsecond))`) returns the previous version; reading at the commit timestamp returns the new one. A row absent before an `INSERT` or after a `DELETE` returns `codes.NotFound`. *Real instance.*
- On a new database with 7-day retention, a single-use `ReadRow` at a timestamp before the database existed returns `codes.NotFound`, not `FailedPrecondition` or `OutOfRange`. Do not treat `NotFound` as expired retention; test retention-expired mapping offline. *Real instance, integration test.*
- Python single-use strong reads return `results.metadata.transaction.read_timestamp` as `proto.datetime_helpers.DatetimeWithNanoseconds`. Converting to `google.api_core.datetime_helpers.DatetimeWithNanoseconds` keeps nanosecond precision when stored in a `TIMESTAMP` or passed back as `database.snapshot(read_timestamp=...)`. *Real instance.*
- Python raises `ValueError: Cannot re-use single-use snapshot` when more than one `execute_sql` runs inside `with database.snapshot() as snap:`. Multi-query reads need `database.snapshot(multi_use=True)`. *Real instance.*
- `version_retention_period` defaults to 1 hour; the 7-day window must be set explicitly. *Public docs.*

## Transactions

- With an agent paused between read and commit while containment runs, both orderings behave correctly under strict serializability. If containment quarantines first, the commit fails with `QuarantinedError` (I2). If the agent commits first, containment's confirming strong-read sweep catches the new step before marking the incident `CONTAINED` (I5). *Real instance, integration test.*
- Committing a mutation that violates a `CHECK` constraint fails with gRPC **`codes.OutOfRange`** and a message like ``Check constraint `<Table>`.`<Constraint>` is violated for key (<key>)``. Checked on a customer table and on `retcon.TablePolicies`. *Real instance.*
- When two transactions conflict, the older can abort the younger (wound-wait) and the client retries the aborted one, so the quarantine check must be inside the retried function. *Public docs.*
- After DML writes `PENDING_COMMIT_TIMESTAMP()` to a table, that table cannot be read again in the same transaction. The commit path uses buffered mutations, not DML. *Public docs.*

## Query plans and indexes

- Gate queries with the `UNNEST` key list on the left and `JOIN@{JOIN_METHOD=APPLY_JOIN} QuarantinedRows q ON q.TableName = r.TableName AND q.RowKey = r.RowKey` compile to `Distributed Cross Apply` with primary-key seeks and no full scan. Profiling showed `scanned_rows = 0` against 25 unrelated quarantined rows; an unkeyed predicate scanned every row. *Real instance, `QueryMode.PLAN` and `PROFILE`.*
- Forcing `HandoffsByStep`, `IncidentsByStep`, `QuarantinedRowsByIncident` and `StepInputsByRow` (including the batched `UNNEST` + `APPLY_JOIN` row-carry query), and leading-key `StepId IN UNNEST(@stepIDs)` on `RowWrites`, gives index or key seeks with zero `Full scan: true` nodes. A query on an unindexed column produced `Full scan: true`. This keeps containment lock footprints narrow under healthy traffic. *Real instance, `AnalyzeQuery`.*
- Forcing a `NULL_FILTERED` index (`AgentSteps@{FORCE_INDEX=AgentStepsByIncident}`) with `IN UNNEST` needs an explicit `IncidentId IS NOT NULL` predicate. Plain equality works without it. *Real instance.*

## INFORMATION_SCHEMA

- `TABLES`, `COLUMNS` and `INDEX_COLUMNS` discover business tables, non-generated columns (`IS_GENERATED = 'NEVER'`) and primary keys. *Real instance.*
- Queues appear in `TABLES` with `TABLE_SCHEMA = ''`, `TABLE_TYPE = 'QUEUE'` and `SPANNER_STATE = NULL`, so `TABLE_TYPE = 'BASE TABLE'` excludes them. *Real instance.*
- `TABLES.PARENT_TABLE_NAME` is **unqualified** even in named schemas (`app.ChildCascade` has `PARENT_TABLE_NAME = 'Parent'`, `ON_DELETE_ACTION = 'CASCADE'`; root tables have `NULL`). Spanner forbids cross-schema interleaving, so prefix `TABLE_SCHEMA || '.'` when the schema is not empty. *Real instance.*
- Foreign keys (same-schema, cross-schema, composite, `NO ACTION`, `CASCADE`) resolve with the query below. Always join on the `*_SCHEMA` columns, because constraint names repeat across schemas. *Real instance.*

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

- `TABLE_CONSTRAINTS.CONSTRAINT_TYPE` is `'FOREIGN KEY'`, `'PRIMARY KEY'` or `'CHECK'`, with `ENFORCED = 'YES'`. `REFERENTIAL_CONSTRAINTS.DELETE_RULE` is `'CASCADE'` or `'NO ACTION'`. *Real instance.*
- `COLUMN_OPTIONS` lists `allow_commit_timestamp` columns with `OPTION_NAME = 'allow_commit_timestamp'`, `OPTION_TYPE = 'BOOL'` and `OPTION_VALUE = 'TRUE'` (a `STRING`; compare case-insensitively). `TABLE_SCHEMA` is `''` for the default schema. Columns without the option have no row. *Real instance, MCP integration test.*
- `COLUMN_OPTIONS` also has a `('locality_group', 'STRING', 'default')` row for every column, so filter on `LOWER(OPTION_NAME) = 'allow_commit_timestamp'`. Joining to `TABLES` on `(TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME)` with `TABLE_TYPE = 'BASE TABLE'` excludes views, queues and system tables. *Real instance, MCP integration test.*
- `COLUMNS.SPANNER_TYPE` reports `UUID`, `TIMESTAMP`, `DATE`, `BYTES(16)`, `BOOL`, `INT64`, `STRING(32)` and `NUMERIC` as declared. *Real instance.*

## HIDDEN columns

- Nullable non-generated `HIDDEN` columns can be added to populated default-schema and named-schema tables, singly or in one `UpdateDatabaseDdl` batch, and declared in `CREATE TABLE`: *Real instance.*

  ```sql
  ALTER TABLE app.Assets ADD COLUMN RetconStepId STRING(36) HIDDEN;
  ALTER TABLE app.Assets ADD COLUMN RetconCommitTs TIMESTAMP HIDDEN OPTIONS (allow_commit_timestamp = true);
  ```

- `SELECT *` omits `HIDDEN` columns in Go and Python. Selecting them by name, or listing them in `ReadRow` / `snap.read(columns=...)`, returns them (`NULL` on rows that predate the column). *Real instance.*
- `INFORMATION_SCHEMA.COLUMNS` lists `HIDDEN` columns with `IS_GENERATED = 'NEVER'` and a `BOOL` column `IS_HIDDEN` (`true`/`false`, not `'YES'`/`'NO'`). *Real instance.*

## DDL and constraints

- The core migration and demo schemas apply in one `CreateDatabase` operation: commit-timestamp columns, queues, property graphs, `ARRAY<FLOAT32>(vector_length=>768)` and `ALTER DATABASE ... SET OPTIONS (version_retention_period = '7d')`. The portal layers `support_swarm.sql` and `support_portal.sql` (four tracked tables, `CREATE SCHEMA portal` with untracked operational tables) in the same call. *Real instance.*
- `portal.*` tables have no `RetconStepId` and are absent from `retcon.TrackedTables`, so `retcon apply` and `retcon-mcp` catalog discovery ignore them. *Real instance, `retcon apply --apply` with the portal manifest.*
- `retcon attach` and `retcon detach` DDL batches (`DROP PROPERTY GRAPH`, `DROP QUEUE`, `DROP INDEX`, interleaved and standalone `DROP TABLE`, `DROP SCHEMA`, `ALTER TABLE ... DROP COLUMN`) run through `UpdateDatabaseDdl` on populated databases without recreating the database or losing customer rows. *Real instance, integration test and demo rollout.*
- **Views.** `CREATE OR REPLACE VIEW ... SQL SECURITY INVOKER` rejects `SELECT t.*` (`Dot-star is not allowed in strict name resolution mode`). Listing the non-hidden business columns explicitly works on default-schema, named-schema and `HIDDEN`-column tables. *Real instance.*
- **Clean-view filter.** `WHERE NOT EXISTS (SELECT 1 FROM retcon.QuarantinedRows AS q WHERE q.TableName = '<canonical>' AND q.RestoredTs IS NULL AND <pkExpr> = JSON_VALUE(PARSE_JSON(q.RowKey), '$[i]'))` hides quarantined rows and shows them again once `RestoredTs` is set. Key expressions per type: `UUID` `LOWER(CAST(t.c AS STRING))`; `TIMESTAMP` `FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E*SZ', t.c, 'UTC')`; `DATE` and `INT64` `CAST(t.c AS STRING)`; `BYTES` `TO_BASE64(t.c)`; `BOOL` `CASE WHEN t.c THEN 'true' ELSE 'false' END`; `STRING` `t.c`. *Real instance.*
- **Guard rule SQL.** `TO_JSON_STRING` on `ARRAY<STRING>` fails with `Unimplemented: Unsupported function`. Compare a key column with a `RowKey` using `LOWER(CAST(a.AccountId AS STRING)) = JSON_VALUE(PARSE_JSON(rw.RowKey), '$[0]')`, the same form the clean views use. *Real instance, deployed guard job and `execute-sql`.*
- **Change streams block detach.** A `FOR ALL` stream does not appear in `CHANGE_STREAM_TABLES` or `CHANGE_STREAM_COLUMNS` and does not block `DROP TABLE`. A table-level stream (`FOR <Table>`) appears in `CHANGE_STREAM_TABLES` only and blocks `DROP TABLE` (`... is tracked by 1 Change Stream`) but not `DROP COLUMN`. A column-level stream (`FOR <Table>(<Col>)`) appears in both views and blocks `DROP COLUMN`. So `retcon detach --all` checks `CHANGE_STREAM_TABLES WHERE TABLE_SCHEMA = 'retcon'`, and `--drop-columns` checks `CHANGE_STREAM_COLUMNS` for `RetconStepId` and `RetconCommitTs`. *Real instance, throwaway database.*

## Row deletion policies

- `ROW DELETION POLICY (OLDER_THAN(CreatedAt, INTERVAL 1 DAY))` on the named-schema table `retcon.PendingTurns`, where `CreatedAt` has `allow_commit_timestamp = true`, applies through `CreateDatabase` and `UpdateDatabaseDdl` and drops cleanly with the table. *Real instance, integration test.*
- `portal.IdempotencyKeys` uses a 7-day policy and applies in the same `CreateDatabase` call as the rest of the portal schema. *Real instance.*

## Types and client libraries

- A composite key `(UUID, TIMESTAMP, DATE, BYTES(16), BOOL, INT64, STRING(32))` plus a nullable `NUMERIC` column works. *Real instance.*
- **Go:**
  - `InsertMap`, `ReadRow`, `spanner.Key` and typed `UNNEST(@arr)` slices, empty or not (`[]uuid.UUID`, `[]time.Time`, `[]civil.Date`, `[][]byte`, `[]bool`, `[]int64`, `[]string`), work. `NUMERIC` uses `big.Rat` / `spanner.NullNumeric`. *Real instance.*
  - `spanner.GenericColumnValue` passed by value to `InsertMap` and `UpdateMap` round-trips any column type (including nullable columns and 768-dimension `ARRAY<FLOAT32>`) without per-table structs. Its protobuf values encode `UUID` as a lowercase string, `TIMESTAMP` as a UTC RFC 3339 `Z` string, `DATE` as `YYYY-MM-DD`, `BYTES` as padded base64, `BOOL` as a bool, `INT64` and `NUMERIC` as strings. *Real instance, integration test.*
  - `CAST(k_bytes AS STRING)` fails on non-UTF-8 bytes; use `TO_BASE64`. *Real instance.*
  - `CAST(k_ts AS STRING)` formats in the session time zone (`America/Los_Angeles`), not UTC; use `FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E*SZ', k_ts, 'UTC')`, which trims trailing zeros. *Real instance.*
  - Scanned `TIMESTAMP` values may carry a non-canonical UTC `*time.Location`, which breaks `reflect.DeepEqual` against `time.UTC`. Normalize with `.UTC()` or compare with `Equal`. *Real instance, integration test.*
- **Python:**
  - `param_types.UUID` exists. `uuid.UUID` and `str` both work in `txn.insert`, `KeySet`, scalar params and `param_types.Array(param_types.UUID)`. *Real instance.*
  - Reads return `uuid.UUID`, `DatetimeWithNanoseconds`, `datetime.date`, `bytes`, `bool`, `int`, `str` and `decimal.Decimal`. *Real instance.*
  - **`BYTES`:** raw non-base64 `bytes` are rejected in `txn.insert`, `KeySet` and params (`ValueError: Received a bytes that is not base64 encoded`). The client expects base64-encoded `bytes` or `str` and returns base64-encoded `bytes` (`b""` for empty). Do not base64-encode returned values again. *Real instance.*
  - **`DatetimeWithNanoseconds.rfc3339()`** keeps 9-digit precision and trims trailing zeros, except when `nanosecond == 0`, where it emits `.000000Z`. Strip it explicitly when encoding row keys. *Real instance.*
- Exact KNN with `COSINE_DISTANCE(Embedding, @vec)` on `ARRAY<FLOAT32>(vector_length=>768)` works with `param_types.Array(param_types.FLOAT32)`. *Real instance.*

## Not checked yet

- None.

## References

- Spanner queues overview: https://docs.cloud.google.com/spanner/docs/queues/queues-overview
- Spanner quotas and limits: https://docs.cloud.google.com/spanner/quotas
- Spanner transactions: https://docs.cloud.google.com/spanner/docs/transactions
