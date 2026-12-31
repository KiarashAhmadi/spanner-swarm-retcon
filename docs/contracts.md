# Retcon Contracts

This is the binding contract shared by the Go control plane (`controlplane/`), the operator dashboard (`dashboard/`), the Retcon Spanner MCP server (`mcp/`) and the schema (`schema/`). Change it only together with every affected component.

The demo portal's own protocol is in [demo-portal.md](demo-portal.md).

## Row key encoding

A `RowKey` is a compact JSON array of the primary-key parts, in primary-key order, each encoded as a canonical string: `["c42"]`, `["42","a"]`.

- No HTML escaping and no extra whitespace.
  - Go: `json.Encoder` with `SetEscapeHTML(false)`, trailing newline trimmed.
  - Python: `json.dumps(parts, separators=(",", ":"), ensure_ascii=False)`.
- Seven Spanner primary-key types are supported:

| Spanner type | Canonical string | Go value | Python value |
| :--- | :--- | :--- | :--- |
| `STRING` | Raw UTF-8 string | `string` | `str` |
| `INT64` | Base-10 integer (`"-42"`, `"9007199254740993"`) | `int64` | `int` (not `bool`) |
| `BOOL` | `"true"` or `"false"` | `bool` | `bool` |
| `UUID` | Lowercase hyphenated 36-character form. Typed encoders normalize uppercase, hyphenless and braced input. | `uuid.UUID` | `uuid.UUID` or `str` |
| `DATE` | `"YYYY-MM-DD"` | `civil.Date` | `datetime.date` (not `datetime`) |
| `TIMESTAMP` | UTC RFC 3339 with `Z`, trailing fractional zeros and a trailing `.` trimmed (`"2026-12-26T12:00:00Z"`, `"2026-12-26T12:00:00.5Z"`) | `time.Time` (UTC) | `DatetimeWithNanoseconds` (UTC) |
| `BYTES` | Standard padded base64 (`""` for empty, `"3q2+7w=="`) | `[]byte` (raw) | `bytes` (base64-encoded) |

`BYTES` is never double-encoded:

- **Go** holds raw bytes and base64-encodes them for the key. When `RowKeyTyped` receives a `string` for a `BYTES` column (for example from `GenericColumnValue`), it validates the base64 and uses it as is.
- **Python** follows `google-cloud-spanner`, which takes and returns base64-encoded `bytes`. The engine validates with `base64.b64decode(v, validate=True)` and canonicalizes to `base64.b64encode(raw).decode("ascii")`.
- Python's `DatetimeWithNanoseconds.rfc3339()` emits `.000000Z` on whole seconds, so the Python encoder strips trailing zeros and `.` explicitly.

Shared golden vectors live in [rowkey_vectors.json](../schema/rowkey_vectors.json). Untyped vectors have no `types` field; typed vectors cover all seven types, normalization edge cases and a seven-column composite key. Go and Python test both encoding and decoding against them.

## Table discovery and tracking modes

A **canonical table name** is `name` for the default schema and `schema.name` for a named schema (`Entities`, `app.Assets`). In SQL, quote each segment separately: `` `app`.`Assets` ``.

Go and Python discover business tables, primary keys and columns from `INFORMATION_SCHEMA` (`TABLE_TYPE = 'BASE TABLE'`, schema not in `INFORMATION_SCHEMA`, `SPANNER_SYS` or `retcon`). The tracked set is the union of:

1. every table registered in `retcon.TrackedTables`, with its declared `TrackingMode`, and
2. any other base table that has a `RetconStepId` column, treated as `INLINE`.

| Mode | Where lineage lives | Writes | Reads |
| :--- | :--- | :--- | :--- |
| `INLINE` | Two columns on the business table: `RetconStepId STRING(36)` (last writer step) and `RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)`. They may be `HIDDEN`. | The business mutation sets both columns. | `RetconStepId` is read with the row. |
| `SIDECAR` | `retcon.RowHeads(TableName, RowKey, LastStepId, LastCommitTs)`. The business table has no tracking columns. | In the same transaction as the business mutation and lineage (I1): `INSERT`/`UPDATE` upsert the `RowHeads` row with `LastCommitTs = PENDING_COMMIT_TIMESTAMP()`; `DELETE` deletes it. | `LastStepId` is batch-read from `RowHeads` at the same snapshot timestamp. Absent rows read as `'untracked'`. |

Generated columns are skipped when reading and restoring. Tracking columns never count in column diffs.

The Go catalog (`store.Table`) also discovers referential topology from `INFORMATION_SCHEMA`:

| Field | Meaning |
| :--- | :--- |
| `ParentTable` | Canonical `INTERLEAVE IN PARENT` target. `PARENT_TABLE_NAME` is unqualified, so `TABLE_SCHEMA || '.'` is prefixed when the schema is not empty. |
| `OnDeleteAction` | `"CASCADE"`, `"NO ACTION"` or `""`. |
| `ForeignKeys` | Outgoing foreign keys, resolved with a schema-matched join of `REFERENTIAL_CONSTRAINTS` and `KEY_COLUMN_USAGE`. |
| `ReferencingChildren` | Incoming `INTERLEAVE` and `FOREIGN_KEY` edges from **all** non-system, non-`retcon` base tables, including untracked ones. `ChildTracked` says whether the child is tracked. |

The Python catalog (`TableSchema`) exposes `schema`, `raw_name`, `name`, `tracking_mode` and the table's recovery `policy`.

Tables are onboarded with `retcon attach` or declared in `retcon.yaml` and reconciled with `retcon apply`; see [controlplane/README.md](../controlplane/README.md).

## Schema

The core DDL is [0001_retcon_core.sql](../schema/migrations/0001_retcon_core.sql). [schema/README.md](../schema/README.md) describes every table and how to apply it.

- `schema/migrations/` holds only domain-neutral Retcon metadata. Workload schemas live elsewhere.
- Statements are separated by `;` and use `--` comments. The loader replaces `${DATABASE}` with the target database ID.
- All migrations, plus any extra workload DDL, are applied in one create-database call so that tables, indexes, the queue and the property graph are created together.
- `controlplane/internal/migrate/core_schema.sql` is a byte-identical embedded copy, so the control-plane image builds from `controlplane/` alone.
- There is no upgrade path. A database gets the current schema from `migrate` (new database) or `retcon attach` (existing database).

**Namespace rules** (checked on a real instance, see [spanner-notes.md](spanner-notes.md#named-schemas)):

- Core tables, indexes and the property graph `retcon.RetconGraph` live in the `retcon` named schema. A customer table `Incidents` coexists with `retcon.Incidents`.
- The queue `retcon_HandoffQueue` is top-level and not interleaved, because Spanner supports neither queues in named schemas nor cross-schema interleaving. Its payload is `{"to_agent": "..."}` only.
- `TableName` columns are `STRING(260)` to fit `schema.table`. All are `NOT NULL` except `retcon.Alerts.TableName`.
- `FORCE_INDEX` on a named-schema index wraps the whole qualified name in one pair of backticks: ``@{FORCE_INDEX=`retcon.RowWritesByRow`}``. Keep `<col> IS NOT NULL` predicates when forcing a `NULL_FILTERED` index.
- The database sets `version_retention_period = '7d'`.

**Enumerated values:**

| Column | Values |
| :--- | :--- |
| `AgentSteps.Kind` | `AGENT`, `HUMAN`, `RETCON`, `IMPORT` |
| `AgentSteps.Status` | `CLEAN`, `QUARANTINED` |
| `RowWrites.Op` | `INSERT`, `UPDATE`, `DELETE` |
| `StepInputs.Kind` | `READ` (row key), `TURN` (previous step), `HANDOFF` (handoff ID). `SourceStepId` is `'untracked'` when no writer is known. |
| `StepScopes.Kind` | `GET`, `QUERY`, `AGGREGATE`, `VECTOR`, `SQL` |
| `Handoffs.Status` | `QUEUED`, `CONSUMED`, `CANCELLED` |
| `Incidents.Phase` | `FLAGGED`, `CONTAINING`, `CONTAINED`, `RESOLVING`, `REVIEW`, `RESOLVED` |
| `ReviewItems.Reason` | `OVERLAP`, `EDITED_INSERT`, `RETENTION_EXPIRED`, `REFERENTIAL_CONFLICT`, `POLICY_REVIEW`, `CONSTRAINT_VIOLATION` |
| `ReviewItems.Status` / `Choice` | `OPEN`, `RESOLVED` / `keep_current`, `restore_base`, `apply_policy` |
| `TablePolicies.Policy` | `MVCC_RESTORE`, `APPEND_REVERSAL`, `DELTA_RECONCILE`, `REVIEW_ALWAYS`, `READ_ONLY_TRACKED` |
| `TrackedTables.TrackingMode` | `INLINE`, `SIDECAR` |
| `GuardRules.Mode` | `CONTAIN`, `PREVIEW` |
| `Alerts.Kind` | `GUARD_BREACH` |
| `PendingTurns.Status` | `OPEN`, `COMMITTED` |

Demo schemas live outside `schema/` in `demo/schema/` and are described in [demo-portal.md](demo-portal.md).

## Contamination rules

Starting from the flagged step, repeat until nothing new is added:

1. **Step edge:** any step with a `retcon.StepInputs` row whose `SourceStepId` is contaminated.
2. **Row carry:** any step with a `READ` input on a `(TableName, RowKey)` that a contaminated step wrote, where `SnapshotTs >=` that write's `CommitTs` and, if the incident already recorded a `RestoredTs` for the row, `SnapshotTs < RestoredTs`. This catches readers after a clean partial update overwrote `RetconStepId` while poisoned columns remained.

A clean step that blindly updates a poisoned row without reading it is **not** contaminated. It is a healthy edit protected by I7.

Blast-radius traversal is a hop-by-hop breadth-first search over `retcon.RetconGraph`, not a quantified path pattern (which would enumerate walks).

**Limit:** a reader of a scope from which poison *removed* a row is not detected. Scopes are recorded in `retcon.StepScopes` but not matched.

## Commit gate

Each attempt of the serializable read-write commit transaction first runs the pending-turn participant (see [MCP server](#mcp-server)). It checks ownership and turn state, returns the earlier result for a committed turn, or buffers completion for a valid open turn. The gate then runs before any business or lineage write. A rejection also rolls back the buffered completion.

The commit is rejected with `QuarantinedError` if any of these holds:

1. A read source step (`SourceStepId`), the agent's previous turn (`PrevStepId`) or the consumed handoff's sender step has `Status = 'QUARANTINED'`.
2. The consumed handoff is missing or `CANCELLED`.
3. A row read has a `retcon.QuarantinedRows` entry with `PoisonTs <= SnapshotTs AND (RestoredTs IS NULL OR SnapshotTs < RestoredTs)`.

An already consumed handoff raises `HandoffConsumedError`. The transaction also rereads `retcon.TablePolicies` and rejects writes to `READ_ONLY_TRACKED` tables with `ReadOnlyTableError`.

The half-open interval `[PoisonTs, RestoredTs)` means a slow agent that read poisoned data is still rejected after undo, while an agent that read the clean pre-poison or post-restore version is not.

## Containment protocol

1. Quarantine the flagged step alone first.
2. Compute the blast radius on a fresh strong read-only transaction. Queries for one search level run concurrently on that transaction.
3. Quarantine pending steps in batches (default 25 steps), one read-write transaction per batch. Already quarantined steps are included if their queued handoffs still need cancellation or the incident's row intervals are missing or start too late.
4. Repeat from step 2. Stop only when a strong-read search finds nothing new (I5), then mark the incident `CONTAINED` with `ContainedAt`.

Each batch transaction atomically (I4):

- sets `Status = 'QUARANTINED'`, `IncidentId` and `QuarantinedAt` on `retcon.AgentSteps`, never overwriting another incident's `IncidentId`;
- upserts `retcon.QuarantinedRows` for rows the batch wrote, keeping the minimum `PoisonTs`;
- sets `QUEUED` handoffs from the batch to `CANCELLED` with `IncidentId` and acks their `retcon_HandoffQueue` messages.

Every step is idempotent. Coordinator instances need no leases or locks (I8).

## Resolution and review

Resolution restores each row written by the contaminated cone. Preview (`POST /v1/preview`) and resolve share one pure planner, `PlanRow`.

### Inputs per row

For each `(TableName, RowKey)` with contaminated commit timestamps C1 < C2 < … < Cn:

| Name | Definition |
| :--- | :--- |
| `base` | The row at C1 − 1 µs. |
| `poisonCols` | Union of column diffs `row@(Ci − 1µs) → row@Ci` for every i. |
| `healthyCols` | Union of column diffs `row@Ci → row@(Ci+1 − 1µs)` for i < n, plus `row@Cn → current`. Diffing against `current` also catches writes that bypassed `retcon-mcp`. |
| `cleanWriteAfterPoison` | True when ``retcon.RowWrites@{FORCE_INDEX=`retcon.RowWritesByRow`}`` has a write to the row after C1 by a step outside the cone. Read in the same transaction as `current`. |

Tracking columns are excluded from every diff. Missing history outside version retention routes to `RETENTION_EXPIRED` before any policy applies.

### `MVCC_RESTORE` (default policy)

| `base` | `current` | Condition | Action |
| :--- | :--- | :--- | :--- |
| absent | present | `healthyCols` empty and no clean write after poison | Delete the row, unless a live child row (interleaved or FK, tracked or untracked) outside the delete set references it. Then review as `REFERENTIAL_CONFLICT`; the demotion propagates upward within the batch. |
| absent | present | `healthyCols` non-empty or clean write after poison | Review as `EDITED_INSERT`. |
| present | absent (deleted by poison) | `healthyCols` empty | Re-insert `base`. |
| present | absent (deleted by poison) | `healthyCols` non-empty | Review as `OVERLAP`. |
| absent | absent, or a healthy delete left it absent | — | `NOOP`. |
| present | present | no poisoned column changes | `NOOP`. |
| present | present | `healthyCols` empty, `poisonCols` non-empty, clean write after poison | Review as `OVERLAP` with `ConflictColumns = poisonCols`, so a clean same-value write is not silently reverted. |
| present | present | `poisonCols ∩ healthyCols = ∅` | Set `poisonCols` to `base` values and keep `healthyCols` (`RESTORE` / `MERGE`). |
| present | present | `poisonCols ∩ healthyCols ≠ ∅` | Review as `OVERLAP`. |

A row sent to review stays untouched and quarantined.

**Limit:** `retcon.RowWrites` does not record column names. If a clean write repeats a poisoned value in one column while changing another, only the changed column shows up in `healthyCols`.

### Other policies

Each table's policy comes from `retcon.TablePolicies` (default `MVCC_RESTORE`).

| Policy | Behavior |
| :--- | :--- |
| `APPEND_REVERSAL` | A clean poisoned insert plans `REVERSE`: insert a compensating row described by `ReversalConfig` (`mode: "ROW"`, with `negate_columns`, `key_columns`, `set_columns`, `reference_column`, `incident_column`). The poisoned row's business columns never change; its tracking metadata is restamped to a clean `RETCON` step (`retcon.RowHeads` only, for `SIDECAR`). Reversal, `RowWrites` and `RestoredTs` commit atomically (I8). Edited inserts route to `EDITED_INSERT`; poisoned updates and deletes route to `POLICY_REVIEW`. |
| `DELTA_RECONCILE` | When `base` and `current` exist and poison touched a configured `DeltaColumns` column, set it to `current − Σ(after_i − before_i)` using exact `INT64`/`NUMERIC` arithmetic. Non-delta columns get the normal overlap checks. Falls back to `MVCC_RESTORE` when `base` or `current` is absent; routes to review when a delta cannot be computed (for example `NULL`). |
| `REVIEW_ALWAYS` | Any row with something to undo routes to `POLICY_REVIEW`. No-op rows close without a review item. |
| `READ_ONLY_TRACKED` | Any recorded write routes to `POLICY_REVIEW`. The resolver never writes the table. |

`REVERSE` and `RECONCILE` rows each run in their own single-row transaction. A `CHECK` violation (`codes.OutOfRange`) opens a `CONSTRAINT_VIOLATION` review item in a follow-up transaction and leaves the row untouched and quarantined.

### Execution

- Historical MVCC images are immutable and may be read outside the write transaction.
- `current` is read inside the read-write transaction that writes the undo. A preliminary strong read may assign tentative phases, but every batch rereads and replans in its write transaction (I7, I8).
- Rows run in three phases, ordered by `Parent → Child` edges from `INTERLEAVE IN PARENT` and `FOREIGN KEY`, with Tarjan strongly connected components and topological depth:
  1. `REINSERT`, parents before children.
  2. `RESTORE`, `MERGE`, `NOOP`, `REVIEW`.
  3. `DELETE`, children before parents.
- Self-referencing foreign keys are ordered row by row. A multi-table cycle stays in one batch (up to 1000 rows). Batches (default 25 rows) respect phase and component boundaries.
- Before buffering deletes, each write transaction runs a fixed-point live-child check across `ReferencingChildren`, including untracked child tables and skipping FKs with a `NULL` referenced column. A parent with a surviving child outside the delete set is demoted to `REFERENTIAL_CONFLICT`. This prevents both `ON DELETE CASCADE` destroying healthy rows (I6, I7) and `NO ACTION` aborts.
- Each undo write is recorded as a step with `AgentId = 'retcon'` and `Kind = 'RETCON'`, its `retcon.RowWrites`, updated tracking columns (`INLINE`) and `retcon.QuarantinedRows.RestoredTs = PENDING_COMMIT_TIMESTAMP()`, all in one transaction.

**Sidecar tables.** Historical reads skip `retcon.RowHeads`. `DELETE` removes the business row and its `RowHeads` row. `REINSERT`, `RESTORE` and `MERGE` write business columns and upsert `RowHeads`. A `NOOP` whose current writer is in the cone, and a `keep_current` review choice, insert a `RETCON` step with no `RowWrites`, upsert `RowHeads` to that step and close `RestoredTs`. The business table is not touched.

### Review choices

`POST /v1/incidents/{id}/reviews` takes `{table, row_key, choice, resolved_by}`.

| Choice | Behavior |
| :--- | :--- |
| `keep_current` | Keep the business columns as they are. If the current writer is quarantined, restamp the row to a clean `RETCON` step so later reads pass the gate. |
| `restore_base` | Write `base`, following the phase rules above. If `base` is absent (delete), the live-child check runs in the transaction and returns `409` while a blocking child remains. Returns `409` on `APPEND_REVERSAL` and `READ_ONLY_TRACKED` tables. |
| `apply_policy` | Run `APPEND_REVERSAL` or `DELTA_RECONCILE` under human approval. For `DELTA_RECONCILE`, the current row is reread and `PlanRow` runs again in the write transaction. Only a `RECONCILE` plan is applied, with the `RETCON` step, `RowWrites` and `RestoredTs`; a `CHECK` violation rolls back and leaves the item `OPEN`. Any other plan changes nothing and returns `409` asking for `keep_current` or `restore_base` (I7). |

For an open `RETENTION_EXPIRED` item, `restore_base` and the `DELTA_RECONCILE` `apply_policy` cannot use the missing history. Repeating a recorded choice is idempotent; changing it returns `409`.

## Healing replay

For a `RESOLVED` incident (`POST /v1/incidents/{id}/replay` with `{include_root}`):

- Find handoffs consumed by contaminated steps whose sender is outside the cone. The handoff consumed by `FlaggedStepId` is excluded unless `include_root` is true.
- Skip handoffs already replayed. If any remain, one transaction creates a `RETCON` step, inserts new `retcon.Handoffs` rows with `ReplayOf = <original HandoffId>` and sends their `retcon_HandoffQueue` messages.
- The unique index `retcon.HandoffsByReplayOf` makes replay idempotent.
- Replay creates internal handoffs only. It never sends or reverses external requests; applications own deduplication and compensation for external effects.

## Clean views and direct writes

**Clean views.** `retcon views --tables=... | --all-tracked [--dry-run | --apply]`, or `clean_view: true` in `retcon.yaml`, generates `<Table>_Clean` views (`CREATE OR REPLACE VIEW ... SQL SECURITY INVOKER`). Each view lists the non-hidden business columns explicitly and hides rows with an open `retcon.QuarantinedRows` entry. All seven key types are supported.

**Direct writes.** Writes that bypass `retcon-mcp` carry no lineage and are not monitored. During resolution, MVCC diffing against `current` still detects them on quarantined rows and protects them (I7).

**Detach and change streams.** `retcon detach --all` refuses while any change stream explicitly watches a `retcon.*` table, and `--drop-columns` refuses while a stream explicitly tracks `RetconStepId` or `RetconCommitTs`. Retcon never drops a stream on the user's behalf.

## Coordinator HTTP API

The coordinator (`cmd/coordinator`) serves JSON on `PORT` (default `8080`). `/healthz` is reserved by Cloud Run, so health is `/health`.

**Targets.** There is no default database. The coordinator reads `RETCON_REGISTRY` (inline JSON array of `{id, project, instance, database, service_account}`) or `RETCON_REGISTRY_FILE`. Without either it falls back to `RETCON_SPANNER_PROJECT`, `RETCON_SPANNER_INSTANCE` and `RETCON_DATABASE`, with `id = RETCON_DATABASE`. Each database gets its own Spanner client, optionally impersonating its `service_account`.

**Routing.** `/v1/db/{id}/<rest>` routes to `/v1/<rest>` on database `{id}` (`404` if unknown). Unprefixed `/v1/<rest>` goes to the first registry entry, except `POST /v1/resume`, which covers every database.

### Recovery endpoints

| Route | Body | Result |
| :--- | :--- | :--- |
| `GET /health` | — | `200` |
| `GET /v1/databases` | — | `{databases: [{id, default}]}` in registry order; the first has `default: true`. |
| `POST /v1/incidents` | `{step_id, reason, flagged_by}` | Runs containment synchronously. Returns `{incident_id, phase, steps, sweeps, created_at, contained_at}`. Flagging the same step again returns the existing incident. |
| `GET /v1/incidents/{id}` | — | The incident. |
| `POST /v1/preview` | `{step_id}` | Read-only plan (I12). The summary includes `rows_to_reverse` and `rows_to_reconcile`; each row includes `policy`. |
| `POST /v1/incidents/{id}/resolve` | — | Runs [resolution](#resolution-and-review). |
| `GET /v1/incidents/{id}/reviews` | — | Review items. |
| `POST /v1/incidents/{id}/reviews` | `{table, row_key, choice, resolved_by}` | See [review choices](#review-choices). |
| `GET /v1/policies` | — | `{policies: [{table, policy, delta_columns, reversal_config}]}` for every discovered table merged with explicit `retcon.TablePolicies` rows. |
| `POST /v1/incidents/{id}/replay` | `{include_root}` | Runs [healing replay](#healing-replay). |
| `POST /v1/triggers` | See below | Guard trigger. |
| `POST /v1/resume` | — | Resumes every incident in `FLAGGED`, `CONTAINING` or `RESOLVING` on every database. Returns `{databases: {<id>: ResumeResult}, resumed, contained, resolved, errors?}`. `POST /v1/db/{id}/resume` resumes one database. |

**Triggers.** `POST /v1/triggers` takes `{source, mode, reason?, dedupe_key?, alert_channels?}` plus exactly one locator: `step_id`, `(agent_id, run_id, turn_seq)` or `(table, row_key)`. `mode: "contain"` runs containment with `FlaggedBy = "guard:<source>"`; `mode: "preview"` runs a read-only preview (I12). Either way the coordinator records a `retcon.GuardTriggers` row keyed by `(source, dedupe_key)` (default `dedupe_key` is the step ID) and a deterministic `GUARD_BREACH` row in `retcon.Alerts`. A repeat returns the first result with `deduplicated: true`. See [guardrails.md](guardrails.md).

**Startup.** Before serving, the coordinator runs `Resume` once per database in registry order. The resume itself has no deadline, so long recovery is not cut short. One error class is retried at startup only: an IAM impersonation `403` (`iam.serviceAccounts.getAccessToken`, wrapped as gRPC `Unauthenticated`) that appears while new IAM bindings propagate. Retries share a 180 s budget with 1–10 s exponential backoff and up to 25% jitter, reset per database; the Terraform module's startup probe allows for this. Databases that already succeeded are not rerun. Every other error is not retried. Exhausting the budget or a fatal error exits with status `1` after checking the remaining databases. Retry logs carry only the database ID, permission, attempt, elapsed time and backoff.

### Dashboard read endpoints

These endpoints are read-only (I6, I12). They use lock-free strong reads: one single-use read for `GET /v1/steps`, one shared read-only transaction for multi-query endpoints, and two single-use MVCC reads for `diff`.

Conventions:

- Timestamps are UTC. Empty lists encode as `[]`, never `null`.
- List endpoints take `limit` (default 50, maximum 200) and `offset` (default 0) and return `has_more` and `next_offset`.
- `{table}` must be a canonical name (`store.IsValidTableName`) present in the catalog (`404` otherwise). Each segment is quoted separately.
- Numeric vector columns longer than 8 elements are summarized as `{"__retcon_vector__": true, "length": N, "element_type": "FLOAT32"|"FLOAT64"}`.

| Route | Result |
| :--- | :--- |
| `GET /v1/overview` | `{as_of, incidents_by_phase, open_reviews, active_quarantined_rows, open_alerts, total_steps, quarantined_steps}` |
| `GET /v1/alerts?kind=` | `{alerts: [{alert_id, kind, severity, table, row_key, commit_ts, incident_id, step_id, transaction_tag, source, detail, notified_at, created_at}], has_more, next_offset}`, newest first. `kind` may be `GUARD_BREACH`; any other value is `400`. |
| `GET /v1/incidents?phase=` | `{incidents, has_more, next_offset}`. Each incident adds `open_reviews`; `steps` is counted via `retcon.AgentStepsByIncident`. Newest first. |
| `GET /v1/steps?agent_id=&run_id=&kind=&status=&incident_id=` | `{steps, has_more, next_offset}`, each `{step_id, agent_id, run_id, turn_seq, kind, prev_step_id, snapshot_ts, commit_ts, status, incident_id, quarantined_at}`, newest first. |
| `GET /v1/steps/{id}` | `{step, next_step_ids, inputs, scopes, writes, handoffs}` (`404` if missing). |
| `GET /v1/lineage/{step_id}?direction=both&max_depth=10&max_nodes=200` | Bounded lineage graph. `direction` is `both`, `forward` or `upstream`; `max_depth ≤ 25`, `max_nodes ≤ 500`. Returns `{root_step_id, direction, truncated, nodes, edges, rows, handoffs}`. Nodes carry `depth` (0 root, +k downstream, −k upstream) and `relation` (`root`, `downstream`, `upstream`). Edges carry `kind` (`READ`, `TURN`, `HANDOFF`, `ROW_CARRY`). Forward follows the [contamination rules](#contamination-rules); upstream walks `retcon.StepInputs` and reverse row carry. |
| `GET /v1/tables` | `{tables: [{name, tracking_mode, policy, primary_keys, columns: [{name, type, nullable, is_vector}]}]}`. `columns` lists non-generated data columns without tracking columns. |
| `GET /v1/tables/{table}/rows?pk=&step_id=&quarantined=` | `{table, primary_keys, columns, rows: [{row_key, values, retcon_step_id, retcon_commit_ts, quarantined, incident_ids}], has_more, next_offset}`. `pk` matches the exact `RowKey` or a case-insensitive substring of the first key column (`TO_BASE64` for `BYTES`, UTC `FORMAT_TIMESTAMP` for `TIMESTAMP`, `CAST(... AS STRING)` otherwise). For `SIDECAR` tables, lineage comes from `retcon.RowHeads`, and `step_id` filters through it. |
| `GET /v1/tables/{table}/history?row_key=` | `{table, row_key, quarantine_intervals: [{incident_id, poison_ts, restored_ts}], writes: [{step_id, agent_id, kind, status, incident_id, op, commit_ts}]}`, newest first. |
| `GET /v1/tables/{table}/diff?row_key=&commit_ts=` | `{table, row_key, commit_ts, retention_expired, before, after, changed_columns}` from MVCC reads at `commit_ts − 1µs` and `commit_ts`. An absent row is `null`. Expired retention returns `200` with `retention_expired: true`. Tracking columns are excluded from `changed_columns`. |

## Dashboard proxy

The dashboard (`dashboard/`) is a Go reverse proxy plus a static SPA. It has no Spanner access. It listens on `PORT` (default `8081`; Cloud Run sets `8080`).

| Route | Behavior |
| :--- | :--- |
| `GET /health` | `200 {"status":"ok"}`. Skips IAP verification, for probes. |
| `GET /api/me` | `200 {"email", "auth_mode": "iap"|"dev"}`; `401` if unauthenticated. |
| `GET /api/health` | Proxies to coordinator `GET /health`. |
| `/api/db/{db}/*` | Proxies to coordinator `/v1/db/{db}/*`. |
| Other `/api/*` | Proxies to coordinator `/v1/*` (so `GET /api/databases` reaches `GET /v1/databases`). |
| `/api/triggers`, `/api/db/{db}/triggers` | Always `403 {"error": "..."}`, not forwarded. This includes trailing-slash, double-slash, percent-encoded, dot-segment and mixed-case variants that would rewrite to a trigger path. Triggers are machine-to-machine only. |
| Other `GET`/`HEAD` | Static files from `RETCON_STATIC_DIR`, falling back to `index.html`. |

Forwarded requests lose `Authorization`, `X-Serverless-Authorization`, `Proxy-Authorization`, `Cookie` and every `X-Goog-*` header, and gain a Google OIDC ID token for the coordinator in `oidc` mode.

**Identity stamping.** On both `/api/...` and `/api/db/{db}/...`, the proxy overwrites `flagged_by` on `POST .../incidents` and `resolved_by` on `POST .../incidents/{id}/reviews` with the verified operator email, removing case-variant duplicate keys. Client values are never trusted.

| Variable | Meaning |
| :--- | :--- |
| `RETCON_COORDINATOR_URL` | Required. Coordinator base URL. |
| `RETCON_IAP_AUDIENCE` | `/projects/<PROJECT_NUMBER>/locations/<REGION>/services/retcon-dashboard`. When set, every `/api/*` request needs a valid `X-Goog-IAP-JWT-Assertion` (ES256, `iss = https://cloud.google.com/iap`, matching `aud`). |
| `RETCON_IAP_DISABLED` | `true` with an empty audience enables local dev mode. Startup fails if neither this nor the audience is set. |
| `RETCON_DEV_USER` | Dev-mode identity (default `dev@localhost`). |
| `RETCON_COORDINATOR_AUTH` | `auto` (default: OIDC on Cloud Run or `https://`), `oidc` or `none`. |
| `RETCON_STATIC_DIR` | SPA directory (default `/srv/web` in the image). |

## MCP server

`retcon-mcp` (`mcp/`) is the only tracked path to Retcon tables, for agents and for trusted `IMPORT` and `HUMAN` writers alike. It never exposes raw SQL.

### Transport and settings

| Flag | Environment | Default |
| :--- | :--- | :--- |
| `--transport http\|stdio` | `RETCON_MCP_TRANSPORT` | `http`: streamable HTTP at `/mcp` (stateless) plus `GET /health` → `200 {"status":"ok"}` |
| `--host` / `--port` | `HOST` / `PORT` | `0.0.0.0` / `8080` |
| `--project`, `--instance`, `--database` | `RETCON_SPANNER_PROJECT`, `RETCON_SPANNER_INSTANCE`, `RETCON_DATABASE` | Required |
| `--turn-ttl-seconds` | `RETCON_MCP_TURN_TTL_SECONDS` | `1800` |
| `--auth-mode cloud-run\|none` | `RETCON_MCP_AUTH_MODE` | `cloud-run` for HTTP (fail closed); `none` for stdio (principal `'local'`) |
| `--agent-bindings` | `RETCON_MCP_AGENT_BINDINGS` | `{}` (no caller is allowed) |

### Caller identity (I13)

- **Bindings** map a bare, lowercased caller email to `{"agents": ["<glob>", ...], "kinds": ["AGENT"|"HUMAN"|"IMPORT", ...]}`. Globs are case-sensitive. `kinds` defaults to `["AGENT"]`; `RETCON` is never allowed. IAM prefixes (`serviceAccount:`, `user:`), whitespace, `allUsers`, `allAuthenticatedUsers` and keys that collide after normalization are rejected. Malformed bindings stop the server at startup, before it opens a Spanner client.
- **Authentication** in `cloud-run` mode reads the caller email from the ID token Cloud Run already validated. `X-Serverless-Authorization` wins over `Authorization`; if it is present but empty or malformed, the call fails without falling back. Tokens with a present non-`true` `email_verified` or a missing `email` are rejected. Raw tokens never appear in errors.
- **Authorization:** `begin_turn` checks `agent_id`, `kind` and, with `handoff_id`, the handoff's `to_agent` before creating the turn. Every turn-scoped tool checks that the caller owns the turn (`PendingTurns.Principal`) and returns `UNKNOWN_TURN` otherwise. `receive_handoffs` rejects an unauthorized explicit `to_agent` with `FORBIDDEN_AGENT` and returns only handoffs addressed to agents the caller is bound to.
- **Audit:** each successful `begin_turn` and `commit_turn` writes one JSON line to the `retcon_mcp.audit` logger with `event`, `principal`, `agent_id`, `run_id`, `turn_id`, `status` and `step_id`.

### Turn lifecycle

Turn state is durable in `retcon.PendingTurns`. The server keeps no turn state or handoff cache in memory.

| Tool | Arguments | Result |
| :--- | :--- | :--- |
| `begin_turn` | `{agent_id, run_id?, handoff_id?, kind?}` (`kind` defaults to `AGENT`) | `{turn_id, agent_id, run_id, turn_seq, prev_step_id}` |
| `commit_turn` | `{turn_id}` | `{turn_id, step_id, commit_ts, run_id, turn_seq}` |
| `abort_turn` | `{turn_id}` | `{turn_id, aborted: true}` |

- `begin_turn` inserts an `OPEN` row owned by the caller with a pre-allocated `StepId`, `Version = 0` and `ExpiresAt = now + TTL`. For a consumed handoff it stores only `{handoff_id, step_id, to_agent}`, never the payload.
- `commit_turn` replays the staged operations and marks the row `COMMITTED` with `State = '{}'` inside the engine's commit transaction. It is idempotent under duplicate and concurrent calls. While a `COMMITTED` row exists, even past `ExpiresAt`, the owner gets back the original `StepId` and `UpdatedAt` as `commit_ts` without reapplying writes.
- `abort_turn` deletes the caller's `OPEN`, unexpired row.
- Reads and staged writes update the row with optimistic concurrency on `Version` (up to 3 retries) and cap `State` at 4 MiB of UTF-8.
- Expired `OPEN` turns, another caller's turns and unknown IDs return `UNKNOWN_TURN`.
- A quarantined read, or `QuarantinedError` / `HandoffConsumedError` at commit, deletes the `OPEN` row.
- The row deletion policy removes rows one day after `CreatedAt` (not `ExpiresAt`).

### Table tools

Tools are generated from `INFORMATION_SCHEMA`, `retcon.TrackedTables` and `retcon.TablePolicies`. `<S>` is the canonical name with `.` replaced by `__` (`app.Assets` → `app__Assets`).

| Tool | Arguments | Result |
| :--- | :--- | :--- |
| `get_<S>` | `{turn_id, key: {<pk>: ...}}` | `{found, row}` |
| `query_<S>` | `{turn_id, where?, order_by?, limit?}` (`limit` default 50) | `{rows, count}` |
| `aggregate_<S>` | `{turn_id, op, column?, where}`; `op` is `COUNT`, `SUM`, `MIN`, `MAX` or `AVG` | `{op, column, value}`. A non-empty `where` is required by the schema and by the engine (I11). |
| `vector_search_<S>` | `{turn_id, column?, vector, k?, where?}` (`k` default 5) | `{rows, count}`. Only for tables with `ARRAY<FLOAT32>` or `ARRAY<FLOAT64>` columns; `column` is required when more than one qualifies. |
| `insert_<S>`, `update_<S>` | `{turn_id, row}` | `{staged: true, op, table}` |
| `delete_<S>` | `{turn_id, key}` | `{staged: true, op, table}` |

Write tools are not generated for `READ_ONLY_TRACKED` tables; the engine still rejects such writes if the catalog is stale.

**Commit-timestamp marker.** A caller records the exact commit timestamp by sending the single-key object `{"$commit_timestamp": true}` as a column value:

- It is accepted only in `insert_<S>` and `update_<S>` rows, for writable, non-key, non-generated, non-tracking `TIMESTAMP` columns with `allow_commit_timestamp = true` (read from `INFORMATION_SCHEMA.COLUMN_OPTIONS`).
- Anywhere else (keys, `where`, tracking or generated columns, other column types) it is `INVALID_ARGUMENT`, as are extra keys, non-`true` values and the raw string `"spanner.commit_timestamp()"`. Inside a `JSON` column the object is ordinary data.
- The marker is staged in `PendingTurns.State` as the same object and becomes `spanner.COMMIT_TIMESTAMP` only when the mutation is built, so the stored value equals the real commit timestamp.

### Named queries

Operators declare parameterized SQL or GQL under `queries:` per database in `retcon.yaml`; `retcon apply` reconciles them into `retcon.NamedQueries`.

| Field | Rule |
| :--- | :--- |
| `name` | `^[A-Za-z][A-Za-z0-9_]{0,47}$` |
| `description` | Optional, up to 1024 characters. |
| `sql` | SQL or GQL. Aggregates and `GROUP BY` are rejected. |
| `params` | Optional scalar parameters of the 11 Spanner scalar types; `required` defaults to `true`. |
| `sources` | Non-empty. Each names a tracked table, its key columns in the result and the result column holding the writer step. `step` is required for `INLINE` and optional for `SIDECAR`. |
| `max_rows` | 1–1000, default 200. |
| `enabled` | Default `true`. |

At startup and on refresh, the server registers each valid enabled query as `run_<name>({turn_id, params?})` → `{rows, count}`. `params` is required only when a parameter is required. Invalid rows and name collisions are logged and skipped; they do not stop the server.

Each call checks turn ownership and quarantine, records `READ` inputs for every source row and an `SQL` scope with `RowLimit = MaxRows` (I1, I2). More than `MaxRows` rows returns `UNBOUNDED_QUERY` without recording lineage (I11).

### Handoffs

| Tool | Arguments | Result |
| :--- | :--- | :--- |
| `send_handoff` | `{turn_id, to_agent, payload}` | `{handoff_id, to_agent}`. Sent when the turn commits. |
| `receive_handoffs` | `{to_agent?, max_duration?, limit?}` (defaults `"1s"`, 10) | `{handoffs, count}`; each has `handoff_id`, `step_id`, `to_agent`, `payload`, `status`, `created_at`, `replay_of`. |

Receiving does not consume. Pass `handoff_id` to `begin_turn`; consumption and queue acknowledgement commit atomically with `commit_turn`.

### Structured errors

A failed tool returns `CallToolResult(is_error=True)` with JSON `{error, retryable, stop, message}`.

| `error` | Cause | `retryable` | `stop` |
| :--- | :--- | :--- | :--- |
| `UNAUTHENTICATED` | Missing or invalid caller identity. | false | true |
| `FORBIDDEN_AGENT` | Caller is not bound to the agent, kind or handoff target. | false | true |
| `QUARANTINED` | Read or commit touched quarantined state. Deletes the open turn. | false | true |
| `HANDOFF_CONSUMED` | The handoff was already consumed. Deletes the open turn. | false | true |
| `UNKNOWN_TURN` | Unknown, expired or not owned by the caller. | false | false |
| `TURN_CONFLICT` | Concurrent modification after retries. | true | false |
| `TURN_TOO_LARGE` | `State` would exceed 4 MiB. | false | false |
| `UNBOUNDED_QUERY` | Aggregate without a filter, or a named query over `MaxRows`. | false | false |
| `READ_ONLY_TABLE` | Write to a `READ_ONLY_TRACKED` table. | false | false |
| `DUPLICATE_WRITE` | Same `(table, key)` written twice in one turn. | false | false |
| `TRANSACTION_STATE` | Invalid lifecycle call. | false | false |
| `TRANSIENT_ERROR` | Spanner `Aborted`, `DeadlineExceeded` or `ServiceUnavailable`. | true | false |
| `INVALID_ARGUMENT` | Validation failure. | false | false |
| `UNKNOWN_TOOL` | No such tool. | false | false |
| `INTERNAL_ERROR` | Anything else, including permanent Spanner errors. | false | false |

### Engine rules

The snapshot, lineage, row-key, policy and commit-gate engine is private to the server (`retcon_mcp._internal`, never re-exported). Callers, including demo workers, use MCP tools.

- **One snapshot per turn (I3).** The first read is a strong single-use read that captures the timestamp. Later reads are single-use reads at that timestamp, so no transaction stays open between tool calls.
- **Early quarantine check.** Every read runs a strong quarantine check and fails with `QUARANTINED`.
- **Mutations only.** The commit uses buffered mutations, never DML, in this order: pending-turn completion check (returning early for a `COMMITTED` turn), gate reads, `CURRENT_TIMESTAMP`, then writes, with parent rows (`AgentSteps`, `Handoffs`) before interleaved children and queue sends.
- **Pending-turn participant.** Inside the same retried transaction as the gate, lineage, handoff ack/send and business mutations, it verifies `Principal`, `Status`, `Version` and `ExpiresAt > now`, then sets `Status = 'COMMITTED'`, `State = '{}'`, `Version + 1` and `UpdatedAt = COMMIT_TIMESTAMP`. A failed commit leaves no false completion.
- **Read-only tables.** Staging a write to a `READ_ONLY_TRACKED` table fails at once, and the commit rereads `retcon.TablePolicies` so a stale catalog cannot bypass it.
- **No duplicate writes.** Writing the same `(table, key)` twice in one turn raises `DUPLICATE_WRITE`.
