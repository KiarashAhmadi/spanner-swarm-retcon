# Decisions

The design choices in force today, each with the reason behind it. For how the pieces fit together, see the [design](design.md). For the guarantees these choices protect, see the [invariants](invariants.md).

## Scope

### Recover by dependency, not by time range

Retcon undoes the causal cone of a flagged step: the steps that read its output, directly or indirectly, and the rows and handoffs they produced. Restoring a time range would also discard independent work, while restoring only the first bad row would leave derived state in place.

### Repair Spanner state only

Retcon contains, repairs and replays tracked rows and handoffs in Cloud Spanner. Applications own external effects such as payments, emails and webhooks, including their deduplication and compensation, because Retcon cannot observe or reliably reverse other systems.

### Healing replay only

Replay returns legitimate incoming handoffs to the queue so agents redo the work against current data. It does not re-run past turns against their original inputs (forensic replay). Each step still records its snapshot timestamp, so forensic replay can be added later without a schema change.

### People and rules decide what is wrong

An operator or a guardrail trigger flags the bad step. Retcon does not judge model output; it only follows dependencies from the step it is given.

### Direct writes are not monitored

Writes made outside `retcon-mcp` have no recorded read dependencies, so Retcon cannot place them in a cone and does not watch for them. Resolution still compares row versions, so a direct edit to a quarantined row is merged or sent to review rather than overwritten.

## Tracked access

### `retcon-mcp` is the only tracked path

Agents, workers and trusted `HUMAN` or `IMPORT` writers all commit through the `retcon-mcp` server. Deployed callers hold `roles/run.invoker` on it and no Spanner IAM. Its Python engine is private to the server. One committer means one commit gate and one lineage format to keep correct.

### No raw SQL for agents

Agents read through typed table tools, bounded aggregates and operator-registered named queries stored in `retcon.NamedQueries`. Every result must map to declared source rows so its lineage can be recorded, and no tool can run an unbounded global aggregate.

### Identity comes from the verified token

In Cloud Run, `retcon-mcp` takes the caller from the Cloud Run-verified ID token, preferring `X-Serverless-Authorization` over `Authorization`. Per-caller bindings, set in Terraform, list the agent IDs and step kinds each caller may use, and a turn belongs to the caller that began it. This stops one agent from writing or receiving work under another's name.

### Turn state is durable in Spanner

An in-flight turn, with its reads and staged writes, lives in `retcon.PendingTurns`, and the HTTP transport is stateless. Any server instance can resume or commit a turn, and the model runs between tool calls with no transaction open.

### Fail early, decide in the transaction

Reading a quarantined row fails immediately to save wasted work. The authoritative check is the serializable commit gate, which runs inside the commit transaction and repeats on every retry.

## Storage

### Go and Python share only `schema/`

The Go control plane and the Python MCP server never call each other. The DDL and the row-key golden vectors in `schema/` are their only contract, so either side can change internally without coordinating releases.

### One declarative core schema

`schema/migrations/0001_retcon_core.sql` is the complete Retcon schema. New databases get it from `migrate`, and existing databases get it from `retcon attach` or `retcon apply`.

### Core objects live in the `retcon` named schema

Retcon's tables, indexes and property graph sit in the `retcon` named schema, apart from customer tables. The handoff queue, `retcon_HandoffQueue`, is top-level because Spanner does not support queues in named schemas.

### Inline or sidecar tracking

A tracked table either carries two tracking columns (`INLINE`) or keeps the customer table untouched and stores row heads in `retcon.RowHeads` (`SIDECAR`). Inline is cheapest to read; sidecar suits tables the owner cannot alter.

### Lineage stores identifiers, not payloads

Lineage rows hold step IDs, row keys, query scopes and timestamps. Spanner's version history already holds the values, so copying them would only duplicate sensitive data.

### Coordinator writes are `RETCON` steps

Every repair and replay the coordinator makes is recorded as a step of kind `RETCON`. Each row change therefore has an attributable author, and repaired rows read as clean.

## Recovery

### Restore from the version before the earliest bad write

When several contaminated steps wrote a row, the base is its MVCC version one microsecond before the earliest of them. Healthy writes in between are treated as independent edits on top of that base.

### Merge disjoint edits, send overlaps to a person

A healthy edit to columns the bad writes did not touch is kept. An edit to the same columns, an edited poisoned insert, or an unexplained same-value write goes to human review, because Retcon cannot know which value is right.

### Referential conflicts go to review

If undoing a poisoned insert would delete a parent row that still has live children, the row goes to `REFERENTIAL_CONFLICT` review instead of cascading or failing.

### Per-table recovery policies

Tables default to `MVCC_RESTORE` and can choose `APPEND_REVERSAL`, `DELTA_RECONCILE`, `REVIEW_ALWAYS` or `READ_ONLY_TRACKED`. Ledgers must never rewrite history, so `APPEND_REVERSAL` posts a reversal row and leaves the poisoned row's business columns alone. Counters receive independent increments, so `DELTA_RECONCILE` subtracts the poisoned delta even when healthy writes touched the same column.

## Operations

### One coordinator, many databases

A single coordinator serves several registered databases under `/v1/db/{id}/...`, with unprefixed `/v1/...` meaning the default database. Each database gets its own `retcon-mcp` service and guard job, so a fault or credential stays within one database.

### The dashboard has no Spanner access

The dashboard proxy verifies the operator's IAP identity, stamps `flagged_by` and `resolved_by` server-side, and calls the coordinator. It refuses the trigger routes, which are machine-to-machine only.

### Terraform is the deployment path

Reusable modules in `infra/terraform/modules/` define every deployment. The wrapper scripts build images in Cloud Build and deploy them pinned to immutable digests.

### Real Spanner only

There is no Spanner emulator. Queues, property graphs, named schemas and version history behave differently enough that only a real instance gives trustworthy results.

### The demo is a one-way consumer

The demo uses Retcon's public MCP tools, schema, images and Terraform modules. Platform code never imports or special-cases it, and the portal and dashboard keep separate proxies, so Retcon builds, tests and deploys without `demo/`.

### No backward compatibility

Retcon is a prototype that supports only the current revision. There is no upgrade tooling: contract changes update every caller, test and document together, without shims.
