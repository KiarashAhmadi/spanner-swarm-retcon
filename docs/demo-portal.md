# Cloud Support Portal internals

How the demo's Cloud Support Portal is built and how it writes through Retcon. For what the portal shows and how to deploy it, see [demo-details.md](demo-details.md) and [demo/infra/README.md](../demo/infra/README.md). The platform contract it builds on is [contracts.md](contracts.md).

## Services

The portal database applies three DDL files in one create-database call, in this order:

1. [0001_retcon_core.sql](../schema/migrations/0001_retcon_core.sql): Retcon core.
2. [support_swarm.sql](../demo/schema/support_swarm.sql): `Customers`, `CustomerLinks`, `Tickets`, `Orders`, `Refunds`, `AgentMemory` (768-dimension `ARRAY<FLOAT32>` for exact KNN with `COSINE_DISTANCE`) and the `SupportGraph` property graph.
3. [support_portal.sql](../demo/schema/support_portal.sql): seven more tracked tables (`OrderItems`, `ShipmentEvents`, `CaseMessages`, `WorkReceipts`, `Payments`, `LoyaltyLedger`, `Fulfillments`) — `OrderItems` includes `PackedQuantity` (`NULL` means fully packed) — and the untracked `portal` schema (`Meta`, `Runs`, `CaseControl`, `WorkItems`, `WorkerSlots`, `BudgetCounters`, `TaskOutbox`, `IdempotencyKeys`, `ActivityEvents`).

`portal.*` tables have no tracking columns and are not in `retcon.TrackedTables`, so Retcon ignores them.

The Retcon manifest [support-portal.example.yaml](../demo/infra/support-portal.example.yaml) tracks all thirteen business tables `inline` with `MVCC_RESTORE` and a clean view, sets the `refund-velocity` guard to `preview`, and registers the `customer_links` named query (exposed as `run_customer_links`).

| Service | Entry point | Role |
| :--- | :--- | :--- |
| Desk proxy (`portal-web` image) | `demo/portal/` (Go proxy and React/Vite app) | Serves the UI and forwards allowlisted desk calls to the controller. See [Desk proxy](#desk-proxy). |
| Controller | `retcon-portal-controller` | Desk API, worker lease/budget/lifecycle API (`/internal/work/...`), scheduler `POST /internal/reconcile`, Cloud Tasks outbox, and seeding (`POST /internal/seed`). Makes every tracked write through `retcon-mcp`. |
| Worker | `retcon-portal-worker` | Cloud Tasks target (`POST /tasks/execute`). Runs the model agents. Has no Spanner IAM and no Spanner or engine imports; reads and writes business data only through `retcon-mcp`. |
| Bootstrap | `retcon-portal-bootstrap` | Creates the database (fails closed if it exists), writes the `owner` marker in `portal.Meta`, and toggles `intake_enabled`. Does not seed. |

The three Python entry points ship in the `portal-backend` image built from `demo/Dockerfile`. `portal-web` is built from `demo/portal/` alone and installs `/usr/local/bin/portal` and the SPA at `/srv/web`. `demo/infra/build-images.sh` builds all five images by default, or just the two portal images with `--portal-only`.

**Controller access.** The controller's service account is bound in `retcon-mcp` to agents `portal-seed`, `portal-intake`, `portal-rush-seed`, `portal-vip-seed` and `human-*` with kinds `IMPORT` and `HUMAN`. Bindings grant kinds per caller, not per pattern. The worker is bound to `AGENT` only. The controller reads `PORTAL_MCP_URL`.

**Seeding.** `POST /internal/seed` is allowed while `intake_enabled = false`, so seeding and `/internal/reconcile` run as the same principal. It requires Cloud Run `roles/run.invoker` and a caller email in `PORTAL_ALLOWED_SEED_CALLERS` (a user OIDC token or an impersonated service-account ID token with the controller URL as audience). It is never exposed through the desk proxy. `demo/infra/portal-deploy.sh` calls it only after the MCP catalog refresh, and sets `intake_enabled = 'true'` only after seeding succeeds.

**Direct Spanner access by the controller** is limited to:

- mutations of untracked `portal.*` tables;
- read-only projections for the UI, quarantine masking (clean views plus narrow metadata reads for the placeholder and `IncidentId`), handoff and replay discovery, and commit verification against `retcon.AgentSteps`, `retcon.RowWrites`, `retcon.Handoffs` and `PendingTurns` metadata (`Status`, `Version`, `ExpiresAt`, `UpdatedAt`, `StepId`, never `State`).

A projection never stands in for a tracked input when deriving a tracked write. Database creation, DDL and the owner check belong to bootstrap.

## Desk proxy

`demo/portal/` is independent of the operator dashboard: its own Go module, Node lockfile and image, no shared code. A fix to identity or proxy handling in one app therefore does not reach the other. Maintainers follow a [checklist](maintaining.md#auth-and-proxy-fixes) that covers both.

| Route | Behavior |
| :--- | :--- |
| `GET /health` | Health check, no auth. |
| `GET /api/me` | `{email, role, auth_mode, dashboard_url, database_id}` |
| `/api/desk/*` | Allowlisted routes only (below). Anything else under `/api` is `404`; a wrong method is `405`. |

| Desk route | Methods | Supervisor only |
| :--- | :--- | :--- |
| `overview`, `agents`, `activity`, `orders` | `GET` | — |
| `cases` | `GET`, `POST` | — |
| `cases/{id}` | `GET` | — |
| `cases/{id}/take-over`, `release`, `notes`, `resolve` | `POST` | — |
| `runs` | `GET`, `POST` | `POST` |
| `runs/{id}/stop`, `archive`, `human-overlap`, `release-paused` | `POST` | yes |

- Users listed in `RETCON_SUPERVISOR_USERS` are supervisors; other verified users are staff.
- Paths with `//`, `..`, encoded slashes or similar anomalies are rejected before routing.
- `POST` requires `Content-Type: application/json` or `X-Retcon-Portal-Request: 1`, and an `Origin`, if present, must match the host.
- The proxy strips caller credentials and any incoming `X-Retcon-Portal-*` headers, stamps `X-Retcon-Portal-User` and `X-Retcon-Portal-Role`, keeps `Idempotency-Key`, and calls the controller with a controller-audience OIDC token on Cloud Run.
- In production every API call needs a valid IAP JWT (`RETCON_IAP_AUDIENCE`). `RETCON_IAP_DISABLED=true` enables dev mode; `RETCON_DEV_ROLE=supervisor` is allowed only there.

| Variable | Meaning |
| :--- | :--- |
| `RETCON_CONTROLLER_URL` | Required. Controller base URL. |
| `RETCON_SUPERVISOR_USERS` | Comma-separated supervisor emails. |
| `RETCON_IAP_AUDIENCE` / `RETCON_IAP_DISABLED` / `RETCON_DEV_USER` / `RETCON_DEV_ROLE` | Auth mode, as above. |
| `RETCON_COORDINATOR_AUTH` | `auto` (default), `oidc` or `none`, for the controller call. |
| `RETCON_DASHBOARD_URL`, `RETCON_DATABASE_ID` | Companion dashboard link; the UI adds `?db=<id>`. |
| `RETCON_STATIC_DIR`, `PORT` | SPA directory (`/srv/web` in the image) and port (default `8082`). |

The UI masks quarantined and restricted records.

## Two-phase writes

Every tracked portal write runs as an MCP turn. Business data and lineage commit atomically inside `retcon-mcp`; portal state (`portal.*`) is updated in a separate Spanner transaction afterwards. The protocol below keeps the two consistent across crashes and retries. It lives in [pending_ops.py](../demo/src/retcon_demo/portal/pending_ops.py) with the handlers in [store.py](../demo/src/retcon_demo/portal/store.py).

Two rules hold throughout:

- Success is not reported, and Cloud Tasks are not dispatched, before finalization commits.
- MCP is never called inside a retryable Spanner transaction.

### Write paths

| Handler | Operation | Agent ID | Kind | Tracked reads in the turn |
| :--- | :--- | :--- | :--- | :--- |
| `_SeedBaseHandler` | Base catalog and sample tickets (one batch each) | `portal-seed` | `IMPORT` | — |
| `_IntakeHandler` | New case (`create_ondemand_case`) | `portal-intake` | `IMPORT` | `Orders`, `Customers`, `OrderItems` |
| `_RushWaveHandler` | Rush run wave | `portal-rush-seed` | `IMPORT` | — |
| `_VipStartHandler` | VIP run start | `portal-vip-seed` | `IMPORT` | — |
| `_HumanOverlapHandler` | Human overlap (`trigger_human_overlap`) | `human-ops-<suffix>` | `HUMAN` | none (blind edit) |
| `_ReleaseRequeueHandler` | Release and requeue (`release_case(requeue=True)`) | `human-<slug(actor)>` | `HUMAN` | `Tickets` |
| `_HumanNoteHandler` | Human note (`add_human_note`) | `human-<slug(actor)>` | `HUMAN` | none (blind edit) |
| `_ResolveCaseHandler` | Case resolution (`resolve_case`) | `human-<slug(actor)>` | `HUMAN` | none (blind edit) |

Tracked inputs stay inside the turn, so intake on a quarantined customer or order, or requeuing a quarantined ticket, fails with `409 QUARANTINED` instead of acting on poisoned state. Blind `HUMAN` edits must stay blind (I7): they add no tracked pre-reads. `release_case(requeue=False)` makes no MCP call.

### Keys and limits

No new DDL is needed.

- Pending operations and reservations live in `portal.Meta` (`Key STRING(64)`) under compact keys: `op:<hex32>`, `idem:<b64url43>`, `cl:<b64url43>` (case lock), `rl:<b64url43>` (run lock) and `seed:base`. `<b64url43>` is unpadded URL-safe base64 of a SHA-256 digest.
- `portal.IdempotencyKeys` (7-day row deletion policy) holds only **completed** responses, so expiry never removes an operation in flight.
- Each batch uses `RunId = p-<op_hex32>-b<n>` (within `STRING(64)`) at `TurnSeq = 0`, and stays under the 4 MiB `PendingTurns.State` cap.

### Phases

1. **Reserve.** One Spanner transaction checks admission, run exclusivity, `CaseControl.Version`, active locks and idempotency. It stores a stable `op_id`, a payload fingerprint, the inputs needed to rebuild the batch, pre-generated resource IDs, and a lease (`lease_generation`, `lease_expires_at`).
2. **Stage.** `begin_turn` for the batch's `(AgentId, RunId)`. If `turn_seq > 0`, abort the turn: the batch already committed, so go to verification. Stage the writes, then durably record the `turn_id`, returned `handoff_id`s and finalizer inputs, and mark the operation `READY` under a conditional lease check. Only a `READY` operation may call `commit_turn`. A failed or ambiguous staging attempt is aborted on a best-effort basis and never resends handoffs; a holder of an expired lease cannot promote its attempt.
3. **Commit and recover.** Call `commit_turn` on the recorded `turn_id` with the same principal. While the `COMMITTED` row exists it returns the original `step_id` and `commit_ts`.
   - Transport errors or `retryable: true` (`TURN_CONFLICT`, `TRANSIENT_ERROR`): retry the same `turn_id`, or leave it to `/internal/reconcile`.
   - `UNKNOWN_TURN` or `INTERNAL_ERROR`: verify read-only. Look up `(AgentId, RunId, TurnSeq = 0)` with ``retcon.AgentSteps@{FORCE_INDEX=`retcon.AgentStepsByConversation`}`` plus its handoffs and expected `RowWrites`. If present and matching, finalize with that `StepId` and `CommitTs`. If absent, check `PendingTurns` metadata against the server's expiry rule; restage a fresh turn only after proving there is no `TurnSeq = 0` step and no committable `OPEN` turn. For `INTERNAL_ERROR` with a live `OPEN` turn, abort it and verify again in a fresh snapshot. Mismatched effects, unresolved state or exhausted restaging leave the operation `NEEDS_INVESTIGATION` (`503 AMBIGUOUS_COMMIT`). Never accept `turn_seq > 0` as a retry and never compensate committed data blindly.
   - Terminal errors (`QUARANTINED`, `FORBIDDEN_AGENT`, `UNAUTHENTICATED`, `READ_ONLY_TABLE`, `HANDOFF_CONSUMED`, `DUPLICATE_WRITE`, `TURN_TOO_LARGE`, `INVALID_ARGUMENT`): release the reservation without recording success and return the mapped status (for example `409 QUARANTINED`).
4. **Finalize.** One conditional transaction checks `lease_generation`, writes the HTTP response to `portal.IdempotencyKeys` (when a key was sent), records the MCP `StepId`, writes `CaseControl`, `Runs`, `WorkItems`, `ActivityEvents` and `TaskOutbox` rows with the pre-generated IDs, and deletes the reservation. Outbox rows are dispatched only after this commits. `/internal/reconcile` recovers pending operations in bounded batches, outside its sweep transaction and before dispatch. Multi-batch seeding checkpoints each batch in `portal.Meta` and publishes work, `seed_version` and `intake_enabled` only after every batch commits.

### Idempotency

`Idempotency-Key` applies to six `POST /api/desk` routes: `/cases`, `/cases/{case_id}/release`, `/cases/{case_id}/notes`, `/cases/{case_id}/resolve`, `/runs` and `/runs/{run_id}/human-overlap`. `portal.IdempotencyKeys.KeyHash` is keyed by `(route, actor, key)`. `ResponseJson` holds a versioned envelope `{"_retcon_idem_v": 1, "fp": <payload fingerprint>, "data": <response>}`; any other stored value fails with `500 IDEMPOTENCY_RECORD_INVALID`.

| Situation | Result |
| :--- | :--- |
| Completed, same fingerprint | Stored status and response, no side effects. |
| Completed or in flight, different fingerprint | `409` |
| In flight, same fingerprint | Wait while the lease is active; take over with a new `lease_generation` once it expires. |
| Different key hits an active case, run or resource reservation | `409` |
| No key | One-shot attempt with a fresh `op_id`. Still takes reservations and returns `409` on conflict; writes no idempotency row. |

`trigger_human_overlap` is repeatable with distinct keys (or without a key when no overlap reservation holds the run).

### Reservations and runs

- Case locks (`cl:`) are checked by `release_case`, `take_over_case`, `add_human_note`, `resolve_case`, `claim_work` (which returns `retry_later` rather than cancelling queued work), `reserve_model_attempt`, `assert_active` and case-control release. `release_case(requeue=True)` also handles sub-tickets created over MCP that have no `CaseControl` row.
- Rush waves reserve disjoint sequence ranges `[start_seq, start_seq + batch_n)` in `portal.Runs.Metadata`, counting unfinalized cases against `max_slots` and the run budget, so `start_run`, `finish_work` and `reconcile` never race on `next_seq`.
- For `start_run(mode="rush")`, the idempotency row records run creation only (`work_ids: []` plus the initial wave's op ID). A retry returns the stored `201`; `/internal/reconcile` finishes an interrupted wave.
- `stop_run`, expiry and `archive_run` are never blocked by a stuck wave. If a run stops after a wave commits, finalization still writes `CaseControl` (inheriting `Archived`) and advances `next_seq` and `spawned_count`, but queues no work and no outbox rows.
- `reconcile` does not move a run from `DRAINING` to `STOPPED`/`EXPIRED`, or a VIP run from `RUNNING` to `COMPLETED`, while a wave or VIP reservation is unresolved.
- When a rush run transitions from `RUNNING` or `DRAINING` to `STOPPED` or `EXPIRED` (in `stop_run` or `reconcile`), the portal automatically archives the run and its cases in the same transaction, leaving cases in `TAKING_OVER` or `HUMAN_OWNED` visible for their human owners, and records a `RUN_ARCHIVED` activity event. Auto-archiving fires only on that transition: unarchiving is manual (from the **Runs** tab), and a later `reconcile` does not archive the run again. Manual archiving still archives every case in the run, and VIP runs are never auto-archived.

Quarantine placeholders, VIP masking, review behavior, per-run budgets and slots, and payload-free lineage (I10) are preserved throughout.

## Ordinary agents

Ordinary case handling lives in [agents.py](../demo/src/retcon_demo/portal/agents.py). Triage routes each ticket to `shipping`, `returns`, `refund`, `billing`, `loyalty`, `needs-human`, or `resolve`.

Each specialist turn runs in a single model call through `retcon-mcp`: it reads the case records (including `Payments`, `Fulfillments`, `LoyaltyLedger`, `Refunds`, and `OrderItems.PackedQuantity`), chooses a `resolution_action`, and passes the decision through code-enforced checks against those records before staging any write.

| Action | Roles | Code-enforced checks | Writes |
| :--- | :--- | :--- | :--- |
| `send_replacement` | `shipping`, `returns` | Item is on the order; order is `DELIVERED` within 30 days; no existing `REPLACEMENT` or `EXCHANGE` row for that item. `shipping`: `PackedQuantity` is less than `Quantity`. `returns`: unit price is at or under 200 USD. | `Fulfillments` `REPLACEMENT`, plus `RETURN_LABEL` for `returns`. |
| `exchange_item` | `returns` | Item is on the order; order is `DELIVERED` within 30 days; unit price is at or under 200 USD; requested variant matches an offered alternate variant for that SKU and differs from the current variant; no existing `REPLACEMENT` or `EXCHANGE` row for that item. | `Fulfillments` `RETURN_LABEL` and `EXCHANGE`. |
| `void_duplicate_hold` | `billing` | Order has a `CAPTURED` `CHARGE` and a `PENDING` `AUTH_HOLD` of the same positive amount. | Updates the matching `Payments` row to `VOIDED`. |
| `credit_points` | `loyalty` | Order is `DELIVERED`, belongs to the customer, has a positive whole-dollar total, and has no existing `EARN` entry. Points are computed by code (1 point per dollar, `AmountCents // 100`), not taken from the model. | `LoyaltyLedger` `EARN`. |
| `issue_refund` | all | Order exists and requested amount is valid and positive; clamped to the remaining refundable balance. | `Refunds` `PENDING_REVIEW`. |
| `reply_and_resolve` | all | None. | Customer reply; resolves the ticket. |
| `follow_up` | all | None. Used when the customer must answer a question before acting. | Customer reply; leaves the ticket in progress. |
| `escalate_human` | all | None. | Escalates the ticket to **Needs human**. |

Accepted `reply_and_resolve`, `issue_refund`, `send_replacement`, `exchange_item`, `void_duplicate_hold`, and `credit_points` turns post the customer reply and resolve the ticket.

When a check fails (or the model returns an unknown or missing action), the turn switches to `escalate_human`, replaces the customer reply with the standard escalation reply so it cannot promise an action that did not happen, writes no fulfillment, payment, loyalty, or refund row, and adds an internal `CaseMessages` note. In the outcome metadata, a failed check sets `rejected_action` and `rejected_reason`; an unknown or missing action instead sets `coerced_action=True`, leaves `rejected_action=None`, and records the reason in `rejected_reason`.

## Named queries and MCP client

Clients never send SQL or GQL. Operators register named queries in the manifest, and `retcon-mcp` exposes each as `run_<name>` (see [contracts.md](contracts.md#named-queries)).

[support-swarm.example.yaml](../demo/infra/support-swarm.example.yaml) declares two queries for the [demo scenario](../demo/src/retcon_demo/scenario.py) alongside `customer_links`:

| Tool | Parameters, `max_rows` | Sources |
| :--- | :--- | :--- |
| `run_demo_customer_tier` | `cid: STRING`, 1 row | `Customers(CustomerId)`, step `RetconStepId` |
| `run_demo_support_links` | `cid: STRING`, `rel: STRING`, 200 rows | `GRAPH SupportGraph` query over `LinkedTo` edges: `Customers(SrcCustomerId)` (step `SrcStepId`), `CustomerLinks(SrcCustomerId, DstCustomerId)` (step `LinkStepId`), `Customers(DstCustomerId)` (step `DstStepId`) |

The swarm uses `support-swarm.example.yaml` and the portal uses `support-portal.example.yaml`. Neither replaces the neutral [retcon.example.yaml](../infra/retcon.example.yaml).

**MCP client.** [mcp_client.py](../demo/src/retcon_demo/portal/mcp_client.py) provides `SyncStreamableHTTPMCPClient` (synchronous) and `StreamableHTTPMCPClient` (async). Both expose the MCP tools one to one over pooled HTTP connections; the sync client is thread-safe for concurrent workers and shuts down deterministically. Neither keeps snapshots, caches turns, builds SQL, records lineage or emulates transactions. `TURN_CONFLICT` is retried only on reads and on the idempotent `commit_turn`, never on `begin_turn`, `abort_turn` or staging calls.
