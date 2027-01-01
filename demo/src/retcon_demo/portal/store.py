"""Spanner-backed store for the Cloud Support Portal controller.

Executes all tracked business writes and handoffs through ``retcon-mcp``
(``SyncMCPClient``) using the two-phase reserve/stage/commit/finalize protocol
in ``docs/demo-portal.md``, "Two-phase writes" (implemented by ``pending_ops.py``), and uses
``spanner.Database`` strictly for untracked operational state in ``portal.*``,
read-only operational projections, and quarantine-aware desk reads.

Never issues MCP calls inside a retryable Spanner transaction, and never
executes DML with ``PENDING_COMMIT_TIMESTAMP()`` before reading a table: all
``portal.*`` write paths use buffered mutations inside ``run_in_transaction``
after completing their reads.
"""

from __future__ import annotations

import datetime
import json
import logging
import re
import uuid
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, NoReturn, TypeVar

from google.cloud import spanner
from google.cloud.spanner_v1 import param_types
from google.cloud.spanner_v1.data_types import JsonObject

from retcon_demo.portal.budget import (
    case_scope_key,
    day_scope_key,
    get_budget_snapshot,
    init_counter_in_txn,
    record_usage_in_txn,
    reserve_attempt_in_txn,
    run_scope_key,
)
from retcon_demo.portal.catalog import (
    ISSUE_TYPES,
    SEED_VERSION,
    build_base_fixtures,
    build_rush_case_bundle,
    render_issue_defaults,
)
from retcon_demo.portal.config import ControllerConfig
from retcon_demo.portal.mcp_client import (
    SyncMCPClient,
    SyncStreamableHTTPMCPClient,
    encode_wire_value,
)
from retcon_demo.portal.pending_ops import (
    COMMIT_TIMESTAMP_MARKER,
    DEFAULT_SEED_MAX_STATE_BYTES,
    INDEX_HANDOFFS_BY_STEP,
    SEED_BASE_KEY,
    TABLE_HANDOFFS,
    TABLE_INCIDENTS,
    TABLE_QUARANTINED_ROWS,
    BatchSpec,
    FinalizeResult,
    OpHandler,
    OpOutcome,
    PendingOp,
    PendingOpError,
    PendingOpRunner,
    ReserveResult,
    StagedBatch,
    TerminalOpError,
    batch_run_id,
    case_lock_key,
    check_idempotency_in_txn,
    encode_row_key,
    estimate_turn_state_bytes,
    format_timestamp_rfc3339_utc,
    get_meta_json,
    has_case_lock,
    list_unresolved_run_ids_in_txn,
    new_op_id,
    normalize_timestamp,
    parse_timestamp_rfc3339,
    payload_fingerprint,
    require_no_case_lock_in_txn,
    require_no_lock_in_txn,
    run_lock_key,
    write_idempotency_in_txn,
    write_reserved_op_in_txn,
)
from retcon_demo.portal.vip_seed import build_vip_seed_bundle
from retcon_demo.seed import ScenarioIds

logger = logging.getLogger("retcon_demo.portal.store")
_T = TypeVar("_T")

QUARANTINE_PLACEHOLDER = "Restricted — under Retcon investigation"
QUARANTINED_TIER_PLACEHOLDER = "RESTRICTED"

TERMINAL_WORK_STATUSES = frozenset(
    {"COMPLETED", "FAILED", "CANCELLED", "QUARANTINED", "THROTTLED", "STOPPED"}
)
IN_FLIGHT_WORK_STATUSES = frozenset({"CLAIMED", "COMMITTING", "PAUSED"})
_HUMAN_HELD_STATES = frozenset({"TAKING_OVER", "HUMAN_OWNED"})
ORDINARY_ROLES = frozenset(
    {"triage", "shipping", "returns", "refund", "billing", "loyalty", "escalation"}
)
ALLOWED_ISSUES = frozenset({*ISSUE_TYPES, "general"})
MAX_RUN_DURATION_SECONDS = 900
MIN_RUN_DURATION_SECONDS = 60
RUSH_BATCH_SIZE = 5
PENDING_SENTINEL_PREFIX = "agent-22-pending"

_SLUG_RE = re.compile(r"[^a-z0-9]+")


class PortalError(RuntimeError):
    """Base domain error mapped directly to an HTTP status in the controller."""

    status_code: int = 400
    code: str = "BAD_REQUEST"

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message)
        if code is not None:
            self.code = code


class BadRequestError(PortalError):
    status_code = 400
    code = "BAD_REQUEST"


class NotFoundError(PortalError):
    status_code = 404
    code = "NOT_FOUND"


class ConflictError(PortalError):
    status_code = 409
    code = "CONFLICT"


class ServiceUnavailableError(PortalError):
    status_code = 503
    code = "SERVICE_UNAVAILABLE"


def _raise_portal_error(exc: PendingOpError) -> NoReturn:
    msg = str(exc)
    if exc.status_code == 400:
        raise BadRequestError(msg, code=exc.code) from exc
    if exc.status_code == 404:
        raise NotFoundError(msg, code=exc.code) from exc
    if exc.status_code == 409:
        raise ConflictError(msg, code=exc.code) from exc
    if exc.status_code == 503:
        raise ServiceUnavailableError(msg, code=exc.code) from exc
    err = PortalError(msg, code=exc.code)
    err.status_code = exc.status_code
    raise err from exc


def _encode_wire_row(
    row: Mapping[str, Any], *, commit_ts_cols: Collection[str] = ()
) -> dict[str, Any]:
    out = {k: encode_wire_value(v) for k, v in row.items()}
    for col in commit_ts_cols:
        out[col] = dict(COMMIT_TIMESTAMP_MARKER)
    return out


def _case_control_exists_in_txn(txn: Any, ticket_id: str) -> bool:
    rows = list(
        txn.execute_sql(
            "SELECT 1 FROM portal.CaseControl WHERE TicketId = @tid",
            params={"tid": ticket_id},
            param_types={"tid": param_types.STRING},
        )
    )
    return bool(rows)


def _split_catalog_inserts(
    rows_spec: Sequence[tuple[str, list[str], dict[str, Any]]],
    *,
    max_state_bytes: int,
) -> list[list[tuple[str, list[str], dict[str, Any]]]]:
    if not rows_spec:
        return []
    limit = max(1, int(max_state_bytes))
    batches: list[list[tuple[str, list[str], dict[str, Any]]]] = []
    cur_batch: list[tuple[str, list[str], dict[str, Any]]] = []
    cur_ops: list[dict[str, Any]] = []
    for entry in rows_spec:
        table, _pk_parts, wire_row = entry
        op_dict = {"op": "insert", "table": table, "row": wire_row}
        if cur_batch and estimate_turn_state_bytes(cur_ops, extra_op=op_dict) > limit:
            batches.append(cur_batch)
            cur_batch = []
            cur_ops = []
        cur_batch.append(entry)
        cur_ops.append(op_dict)
    if cur_batch:
        batches.append(cur_batch)
    return batches


def _build_seed_batches_from_inputs(
    inputs: Mapping[str, Any],
) -> tuple[list[list[tuple[str, list[str], dict[str, Any]]]], list[dict[str, Any]]]:
    pinned_now = parse_timestamp_rfc3339(str(inputs["now"]))
    fixtures = build_base_fixtures(now=pinned_now)
    want_custs = {str(x) for x in inputs.get("new_customer_ids") or ()}
    want_orders = {str(x) for x in inputs.get("new_order_ids") or ()}
    want_tickets = {str(x) for x in inputs.get("new_ticket_ids") or ()}

    catalog_rows: list[tuple[str, list[str], dict[str, Any]]] = []
    for row in fixtures["customers"]:
        if row["CustomerId"] in want_custs:
            catalog_rows.append(("Customers", [row["CustomerId"]], _encode_wire_row(row)))
    for row in fixtures["orders"]:
        if row["OrderId"] in want_orders:
            catalog_rows.append(("Orders", [row["OrderId"]], _encode_wire_row(row)))
    for row in fixtures["order_items"]:
        if row["OrderId"] in want_orders:
            catalog_rows.append(
                ("OrderItems", [row["OrderId"], row["ItemId"]], _encode_wire_row(row))
            )
    for row in fixtures["shipment_events"]:
        if row["OrderId"] in want_orders:
            catalog_rows.append(("ShipmentEvents", [row["EventId"]], _encode_wire_row(row)))
    for row in fixtures.get("payments", ()):
        if row["OrderId"] in want_orders:
            catalog_rows.append(("Payments", [row["PaymentId"]], _encode_wire_row(row)))
    for row in fixtures.get("loyalty_entries", ()):
        if row["OrderId"] in want_orders:
            catalog_rows.append(("LoyaltyLedger", [row["EntryId"]], _encode_wire_row(row)))

    max_bytes = int(inputs.get("max_state_bytes") or DEFAULT_SEED_MAX_STATE_BYTES)
    catalog_batches = _split_catalog_inserts(catalog_rows, max_state_bytes=max_bytes)
    ticket_entries = [
        entry for entry in fixtures["sample_tickets"] if entry["ticket"]["TicketId"] in want_tickets
    ]
    return catalog_batches, ticket_entries


def _read_meta_intake_enabled(txn_or_snap: Any, *, default: bool) -> bool:
    rows = list(
        txn_or_snap.execute_sql("SELECT Value FROM portal.Meta WHERE Key = 'intake_enabled'")
    )
    if not rows or rows[0][0] is None:
        return default
    return str(rows[0][0]).strip().lower() != "false"


def _pending_wave_ops_from_meta(meta: Mapping[str, Any]) -> dict[str, dict[str, int]]:
    raw = meta.get("pending_wave_ops")
    if not isinstance(raw, dict):
        return {}
    out: dict[str, dict[str, int]] = {}
    for k, v in raw.items():
        if isinstance(v, dict):
            out[str(k)] = {
                "start_seq": int(v.get("start_seq", 0)),
                "count": int(v.get("count", 0)),
            }
    return out


@dataclass(frozen=True)
class OutboxItem:
    outbox_id: str
    work_id: str
    task_name: str
    schedule_at: datetime.datetime | None = None


def _utcnow() -> datetime.datetime:
    return datetime.datetime.now(datetime.UTC)


def _ts_iso(val: Any) -> str | None:
    if val is None:
        return None
    if isinstance(val, datetime.datetime):
        return format_timestamp_rfc3339_utc(val)
    return str(val)


def _json_val(val: Any) -> JsonObject:
    if isinstance(val, JsonObject):
        return val
    return JsonObject(val)


def _decode_json(raw: Any, default: Any = None) -> Any:
    if raw is None:
        return default
    if isinstance(raw, JsonObject):
        serialized = raw.serialize()
        if serialized is None:
            return default
        try:
            return json.loads(serialized)
        except json.JSONDecodeError:
            return default
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return default
        try:
            return json.loads(stripped)
        except json.JSONDecodeError:
            return default
    return raw


def _slug(text: str, max_len: int = 32) -> str:
    cleaned = _SLUG_RE.sub("-", text.strip().lower()).strip("-")
    return (cleaned or "staff")[:max_len]


def _display_name(actor: str) -> str:
    local = actor.split("@", 1)[0].strip()
    parts = [p.capitalize() for p in re.split(r"[._-]+", local) if p]
    return " ".join(parts) if parts else "Support Staff"


def _db_now(txn: Any) -> datetime.datetime:
    rows = list(txn.execute_sql("SELECT CURRENT_TIMESTAMP()"))
    return normalize_timestamp(rows[0][0])


def _role_for_handoff(to_agent: str, payload: Any) -> str:
    if isinstance(payload, dict):
        declared = str(payload.get("role") or "").strip().lower()
        if declared in ORDINARY_ROLES or declared in {"vip_root", "vip_handoff"}:
            return declared
    lower = to_agent.strip().lower()
    if lower.startswith("agent-07"):
        return "vip_root"
    if lower.startswith(("agent-19", "agent-20", "agent-21")):
        return "vip_handoff"
    for role in ORDINARY_ROLES:
        if lower == role or lower.startswith(f"{role}-"):
            return role
    return "triage"


def _vip_agent_conv_run(to_agent: str, suffix: str) -> str:
    match = re.match(r"^agent-(\d+)", to_agent.strip().lower())
    if match:
        return f"vip-{suffix}-{match.group(1)}"
    return f"vip-{suffix}-{_slug(to_agent, 16)}"


def _vip_common_payload(ids_meta: dict[str, Any]) -> dict[str, Any]:
    return {
        "prefix": ids_meta.get("prefix", ""),
        "suffix": ids_meta.get("suffix", ""),
        "customer_id": ids_meta.get("customer_id", ""),
        "email_ticket_id": ids_meta.get("email_ticket_id", ""),
        "followup_ticket_id": ids_meta.get("followup_ticket_id", ""),
        "orders": list(ids_meta.get("orders") or []),
        "linked_customers": list(ids_meta.get("linked_customers") or []),
        "ticket_id": ids_meta.get("email_ticket_id", ""),
    }


def _insert_activity_in_txn(
    txn: Any,
    *,
    kind: str,
    summary: str,
    event_id: str | None = None,
    ticket_id: str | None = None,
    run_id: str | None = None,
    agent_id: str | None = None,
    step_id: str | None = None,
    incident_id: str | None = None,
    meta: dict[str, Any] | None = None,
) -> None:
    eid = event_id or f"ev-{uuid.uuid4().hex[:14]}"
    txn.insert(
        "portal.ActivityEvents",
        columns=[
            "EventId",
            "SeqTs",
            "Kind",
            "TicketId",
            "RunId",
            "AgentId",
            "StepId",
            "IncidentId",
            "Summary",
            "Meta",
        ],
        values=[
            [
                eid,
                spanner.COMMIT_TIMESTAMP,
                kind[:32],
                ticket_id,
                run_id,
                agent_id,
                step_id,
                incident_id,
                summary[:256],
                _json_val(meta or {}),
            ]
        ],
    )


def _insert_outbox_in_txn(
    txn: Any,
    *,
    work_id: str,
    task_name: str,
    outbox_id: str | None = None,
    schedule_at: datetime.datetime | None = None,
) -> OutboxItem:
    oid = outbox_id or f"ob-{uuid.uuid4().hex[:14]}"
    txn.insert(
        "portal.TaskOutbox",
        columns=[
            "OutboxId",
            "WorkId",
            "TaskName",
            "ScheduleAt",
            "Status",
            "Attempts",
            "CreatedAt",
            "DispatchedAt",
        ],
        values=[
            [
                oid,
                work_id,
                task_name[:128],
                schedule_at,
                "PENDING",
                0,
                spanner.COMMIT_TIMESTAMP,
                None,
            ]
        ],
    )
    return OutboxItem(
        outbox_id=oid, work_id=work_id, task_name=task_name[:128], schedule_at=schedule_at
    )


def _insert_work_item_in_txn(
    txn: Any,
    *,
    work_id: str,
    run_id: str | None,
    ticket_id: str,
    role: str,
    agent_id: str,
    conv_run_id: str,
    priority: int,
    handoff_id: str | None = None,
    depends_on_step_id: str | None = None,
    depends_on_work_ids: list[str] | None = None,
    pause_after_read: bool = False,
    payload_ref: dict[str, Any] | None = None,
    max_attempts: int = 3,
    status: str = "QUEUED",
    stage: str = "queued",
    finished_at: datetime.datetime | None = None,
) -> None:
    txn.insert(
        "portal.WorkItems",
        columns=[
            "WorkId",
            "RunId",
            "TicketId",
            "Role",
            "AgentId",
            "ConvRunId",
            "Priority",
            "Status",
            "HandoffId",
            "DependsOnStepId",
            "DependsOnWorkIds",
            "PauseAfterRead",
            "ReleaseRequested",
            "PayloadRef",
            "LeaseOwner",
            "LeaseToken",
            "LeaseExpiresAt",
            "SlotId",
            "TurnId",
            "StepId",
            "Stage",
            "AttemptCount",
            "MaxAttempts",
            "LastError",
            "CreatedAt",
            "StartedAt",
            "FinishedAt",
            "UpdatedAt",
        ],
        values=[
            [
                work_id,
                run_id,
                ticket_id,
                role[:32],
                agent_id[:64],
                conv_run_id[:64],
                int(priority),
                status,
                handoff_id,
                depends_on_step_id,
                _json_val(depends_on_work_ids) if depends_on_work_ids else None,
                bool(pause_after_read),
                False,
                _json_val(payload_ref or {}),
                None,
                None,
                None,
                None,
                None,
                None,
                stage,
                0,
                int(max_attempts),
                None,
                spanner.COMMIT_TIMESTAMP,
                None,
                finished_at,
                spanner.COMMIT_TIMESTAMP,
            ]
        ],
    )


def _insert_case_control_in_txn(
    txn: Any,
    *,
    ticket_id: str,
    run_id: str | None,
    control_state: str,
    max_model_attempts: int,
    active_work_id: str | None = None,
    assigned_human: str | None = None,
    archived: bool = False,
) -> None:
    txn.insert_or_update(
        "portal.CaseControl",
        columns=[
            "TicketId",
            "RunId",
            "Version",
            "ControlState",
            "ActiveWorkId",
            "AssignedHuman",
            "MaxModelAttempts",
            "UsedModelAttempts",
            "Archived",
            "UpdatedAt",
        ],
        values=[
            [
                ticket_id,
                run_id,
                1,
                control_state,
                active_work_id,
                assigned_human,
                int(max_model_attempts),
                0,
                bool(archived),
                spanner.COMMIT_TIMESTAMP,
            ]
        ],
    )


def _load_active_quarantines(
    snap: Any, pairs: list[tuple[str, str]]
) -> dict[tuple[str, str], dict[str, Any]]:
    unique = sorted(set(pairs))
    if not unique:
        return {}
    rows = list(
        snap.execute_sql(
            "SELECT q.TableName, q.RowKey, q.IncidentId, q.PoisonTs "
            "FROM ("
            "  SELECT t AS TableName, k AS RowKey "
            "  FROM UNNEST(@tables) AS t WITH OFFSET pos "
            "  JOIN UNNEST(@keys) AS k WITH OFFSET pos2 ON pos = pos2"
            ") r "
            f"JOIN@{{JOIN_METHOD=APPLY_JOIN}} {TABLE_QUARANTINED_ROWS} q "
            "  ON q.TableName = r.TableName AND q.RowKey = r.RowKey "
            "WHERE q.RestoredTs IS NULL",
            params={
                "tables": [t for t, _ in unique],
                "keys": [k for _, k in unique],
            },
            param_types={
                "tables": param_types.Array(param_types.STRING),
                "keys": param_types.Array(param_types.STRING),
            },
        )
    )
    out: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rows:
        pair = (str(row[0]), str(row[1]))
        if pair not in out:
            out[pair] = {
                "table": pair[0],
                "row_key": pair[1],
                "incident_id": str(row[2]),
                "poison_ts": _ts_iso(row[3]),
            }
    return out


def _empty_work_counts() -> dict[str, int]:
    return {
        "queued": 0,
        "claimed": 0,
        "committing": 0,
        "paused": 0,
        "completed": 0,
        "failed": 0,
        "cancelled": 0,
        "quarantined": 0,
        "throttled": 0,
        "stopped": 0,
    }


def _row_to_work_item(row: Any) -> dict[str, Any]:
    return {
        "work_id": str(row[0]),
        "run_id": row[1],
        "ticket_id": str(row[2]),
        "role": str(row[3]),
        "agent_id": str(row[4]),
        "conv_run_id": str(row[5]),
        "priority": int(row[6]),
        "status": str(row[7]),
        "stage": row[8] or "queued",
        "handoff_id": row[9],
        "slot_id": int(row[10]) if row[10] is not None else None,
        "turn_id": row[11],
        "step_id": row[12],
        "pause_after_read": bool(row[13]),
        "release_requested": bool(row[14]),
        "attempt_count": int(row[15]),
        "max_attempts": int(row[16]),
        "last_error": row[17],
        "created_at": _ts_iso(row[18]),
        "started_at": _ts_iso(row[19]),
        "finished_at": _ts_iso(row[20]),
        "updated_at": _ts_iso(row[21]),
    }


def _row_to_run(row: Any, work_counts: dict[str, int] | None = None) -> dict[str, Any]:
    meta = _decode_json(row[13], {})
    if not isinstance(meta, dict):
        meta = {}
    return {
        "run_id": str(row[0]),
        "mode": row[1],
        "status": row[2],
        "prefix": row[3],
        "created_by": row[4],
        "duration_seconds": int(row[5]) if row[5] is not None else None,
        "max_model_attempts": int(row[6]) if row[6] is not None else None,
        "used_model_attempts": int(row[7]),
        "target_workers": int(row[8]) if row[8] is not None else None,
        "started_at": _ts_iso(row[9]),
        "expires_at": _ts_iso(row[10]),
        "stopped_at": _ts_iso(row[11]),
        "archived": bool(row[12]),
        "metadata": meta,
        "updated_at": _ts_iso(row[14]),
        "root_step_id": meta.get("root_step_id"),
        "root_outcome": meta.get("root_outcome"),
        "work_counts": work_counts if work_counts is not None else _empty_work_counts(),
    }


_RUN_SELECT_COLS = (
    "RunId, Mode, Status, Prefix, CreatedBy, DurationSeconds, MaxModelAttempts, "
    "UsedModelAttempts, TargetWorkers, StartedAt, ExpiresAt, StoppedAt, Archived, "
    "Metadata, UpdatedAt"
)

_WORK_SELECT_COLS = (
    "WorkId, RunId, TicketId, Role, AgentId, ConvRunId, Priority, Status, Stage, "
    "HandoffId, SlotId, TurnId, StepId, PauseAfterRead, ReleaseRequested, "
    "AttemptCount, MaxAttempts, LastError, CreatedAt, StartedAt, FinishedAt, UpdatedAt"
)


class _BaseOpHandler:
    """Shared base for ``PortalStore`` two-phase MCP operation handlers."""

    op_type: str = ""

    def __init__(self, store: PortalStore) -> None:
        self.store = store

    def on_terminal_in_txn(self, txn: Any, op: PendingOp, error: BaseException) -> None:
        del txn, op, error

    def is_cancelled_in_txn(self, txn: Any, op: PendingOp) -> bool:
        del txn, op
        return False


class _SeedBaseHandler(_BaseOpHandler):
    """Multi-batch handler covering base catalog (#1) and sample ticket (#2) seeding."""

    op_type = "seed_base"

    def batch_spec(self, op: PendingOp) -> BatchSpec:
        return BatchSpec(
            agent_id="portal-seed",
            kind="IMPORT",
            run_id=batch_run_id(op.op_id, op.batch_index),
        )

    def stage_batch(self, mcp: SyncMCPClient, op: PendingOp, turn_id: str) -> StagedBatch:
        catalog_batches, ticket_entries = _build_seed_batches_from_inputs(op.inputs)
        n_cat = len(catalog_batches)
        expected: list[tuple[str, str, str]] = []
        if op.batch_index < n_cat:
            for table, pk_parts, wire_row in catalog_batches[op.batch_index]:
                mcp.insert_row(turn_id, table, wire_row)
                expected.append((table, encode_row_key(pk_parts), "INSERT"))
            return StagedBatch(handoff_ids=[], expected_writes=expected)

        t_idx = op.batch_index - n_cat
        entry = ticket_entries[t_idx]
        t_row = _encode_wire_row(entry["ticket"], commit_ts_cols=("UpdatedAt",))
        tid = str(entry["ticket"]["TicketId"])
        mcp.insert_row(turn_id, "Tickets", t_row)
        expected.append(("Tickets", encode_row_key([tid]), "INSERT"))
        for msg in entry["messages"]:
            m_row = _encode_wire_row(msg, commit_ts_cols=("CreatedAt",))
            mid = str(msg["MessageId"])
            mcp.insert_row(turn_id, "CaseMessages", m_row)
            expected.append(("CaseMessages", encode_row_key([mid]), "INSERT"))
        return StagedBatch(handoff_ids=[], expected_writes=expected)

    def finalize_in_txn(self, txn: Any, op: PendingOp) -> FinalizeResult:
        inp = op.inputs
        for tid in inp.get("new_ticket_ids") or ():
            _insert_case_control_in_txn(
                txn,
                ticket_id=str(tid),
                run_id=None,
                control_state="RESOLVED",
                max_model_attempts=self.store.config.case_budget,
                assigned_human="desk-lead@example.test",
            )
        seed_ver = str(inp.get("seed_version") or SEED_VERSION)
        meta_rows = [["seed_version", seed_ver, spanner.COMMIT_TIMESTAMP]]
        enable_intake = bool(inp.get("enable_intake"))
        if enable_intake:
            meta_rows.append(["intake_enabled", "true", spanner.COMMIT_TIMESTAMP])
        txn.insert_or_update(
            "portal.Meta",
            columns=["Key", "Value", "UpdatedAt"],
            values=meta_rows,
        )
        cust_n = len(inp.get("new_customer_ids") or ())
        ord_n = len(inp.get("new_order_ids") or ())
        tkt_n = len(inp.get("new_ticket_ids") or ())
        _insert_activity_in_txn(
            txn,
            event_id=str(inp["event_id"]),
            kind="SYSTEM",
            summary=f"Seeded Solstice Supply catalog (v{seed_ver})",
            meta={"customers": cust_n, "orders": ord_n, "tickets": tkt_n},
        )
        intake_val = (
            True
            if enable_intake
            else _read_meta_intake_enabled(txn, default=self.store.config.intake_enabled)
        )
        return FinalizeResult(
            status_code=200,
            response={
                "seeded": True,
                "already_seeded": False,
                "seed_version": seed_ver,
                "customers_created": cust_n,
                "orders_created": ord_n,
                "tickets_created": tkt_n,
                "intake_enabled": intake_val,
            },
        )


class _IntakeHandler(_BaseOpHandler):
    """On-demand case intake (#3); reads Orders/Customers/OrderItems inside the MCP turn."""

    op_type = "intake"

    def batch_spec(self, op: PendingOp) -> BatchSpec:
        return BatchSpec(
            agent_id="portal-intake",
            kind="IMPORT",
            run_id=batch_run_id(op.op_id, 0),
        )

    def stage_batch(self, mcp: SyncMCPClient, op: PendingOp, turn_id: str) -> StagedBatch:
        inp = op.inputs
        order_id = str(inp["order_id"])
        issue = str(inp["issue"])
        body = str(inp.get("body") or "")
        short = str(inp["short"])
        ticket_id = str(inp["ticket_id"])
        message_id = str(inp["message_id"])
        agent_id = str(inp["agent_id"])

        order = mcp.get_row(turn_id, "Orders", {"OrderId": order_id})
        if order is None:
            raise TerminalOpError(NotFoundError(f"Order {order_id!r} not found"))
        cid = str(order.get("CustomerId") or "")
        cust = mcp.get_row(turn_id, "Customers", {"CustomerId": cid}) if cid else None
        items = mcp.query_rows(
            turn_id,
            "OrderItems",
            where={"OrderId": order_id},
            order_by="ItemId",
            limit=1,
        )

        amount_cents = int(order.get("AmountCents") or 0)
        currency = str(order.get("Currency") or "USD")
        carrier = str(order.get("Carrier") or "carrier")
        cust_name = str((cust or {}).get("Name") or "Customer")
        cust_tier = str((cust or {}).get("Tier") or "STANDARD")
        item_title = str(items[0].get("Title") or "your item") if items else "your item"
        primary_slug = items[0].get("ImageSlug") if items else None

        subject, rendered_body, priority, _hint_queue = render_issue_defaults(
            issue,
            order_id=order_id,
            carrier=carrier,
            amount_cents=amount_cents,
            currency=currency,
            item_title=item_title,
            variant_seed=short,
            custom_body=body,
        )

        mcp.insert_row(
            turn_id,
            "Tickets",
            _encode_wire_row(
                {
                    "TicketId": ticket_id,
                    "CustomerId": cid,
                    "OrderId": order_id,
                    "Subject": subject,
                    "Body": rendered_body,
                    "Status": "OPEN",
                    "Resolution": "",
                    "Queue": "inbox",
                    "Priority": priority,
                    "Category": issue,
                    "OwnerKind": "AI",
                    "OwnerId": agent_id,
                    "RunTag": "ondemand",
                },
                commit_ts_cols=("UpdatedAt",),
            ),
        )
        mcp.insert_row(
            turn_id,
            "CaseMessages",
            _encode_wire_row(
                {
                    "MessageId": message_id,
                    "TicketId": ticket_id,
                    "AuthorKind": "CUSTOMER",
                    "AuthorId": cid,
                    "AuthorName": cust_name,
                    "Visibility": "thread",
                    "Body": rendered_body,
                    "CitedFacts": [],
                },
                commit_ts_cols=("CreatedAt",),
            ),
        )
        payload = {
            "ticket_id": ticket_id,
            "customer_id": cid,
            "order_id": order_id,
            "issue": issue,
            "role": "triage",
        }
        h_res = mcp.send_handoff(turn_id, to_agent=agent_id, payload=payload)
        handoff_id = str(h_res["handoff_id"])
        expected = [
            ("Tickets", encode_row_key([ticket_id]), "INSERT"),
            ("CaseMessages", encode_row_key([message_id]), "INSERT"),
        ]
        return StagedBatch(
            handoff_ids=[handoff_id],
            expected_writes=expected,
            stage_data={
                "customer_id": cid,
                "customer_name": cust_name,
                "customer_tier": cust_tier,
                "order_amount_cents": amount_cents,
                "order_currency": currency,
                "primary_image_slug": primary_slug,
                "subject": subject,
                "priority": priority,
                "payload": payload,
            },
        )

    def finalize_in_txn(self, txn: Any, op: PendingOp) -> FinalizeResult:
        inp = op.inputs
        cb = op.committed_batches[0]
        step_id = str(cb["step_id"])
        commit_ts = str(cb["commit_ts"])
        handoff_id = str(cb["handoff_ids"][0])
        sd = cb["stage_data"]

        ticket_id = str(inp["ticket_id"])
        work_id = str(inp["work_id"])
        outbox_id = str(inp["outbox_id"])
        event_id = str(inp["event_id"])
        agent_id = str(inp["agent_id"])
        order_id = str(inp["order_id"])
        issue = str(inp["issue"])
        actor = str(inp["actor"])
        conv_run_id = f"case-{ticket_id}"
        task_name = f"work-{work_id}-a1"

        _insert_case_control_in_txn(
            txn,
            ticket_id=ticket_id,
            run_id=None,
            control_state="AI_ACTIVE",
            max_model_attempts=self.store.config.case_budget,
            active_work_id=work_id,
        )
        _insert_work_item_in_txn(
            txn,
            work_id=work_id,
            run_id=None,
            ticket_id=ticket_id,
            role="triage",
            agent_id=agent_id,
            conv_run_id=conv_run_id,
            priority=10,
            handoff_id=handoff_id,
            payload_ref=sd["payload"],
        )
        outbox_item = _insert_outbox_in_txn(
            txn, work_id=work_id, task_name=task_name, outbox_id=outbox_id
        )
        _insert_activity_in_txn(
            txn,
            event_id=event_id,
            kind="CASE_CREATED",
            ticket_id=ticket_id,
            agent_id=agent_id,
            step_id=step_id,
            summary=f"Created case {ticket_id} ({issue}) for {order_id}",
            meta={"created_by": actor},
        )
        summary = {
            "ticket_id": ticket_id,
            "customer_id": sd["customer_id"],
            "customer_name": sd["customer_name"],
            "customer_tier": sd["customer_tier"],
            "order_id": order_id,
            "order_amount_cents": int(sd["order_amount_cents"]),
            "order_currency": sd["order_currency"],
            "primary_image_slug": sd["primary_image_slug"],
            "subject": sd["subject"],
            "status": "OPEN",
            "queue": "inbox",
            "priority": sd["priority"],
            "category": issue,
            "owner_kind": "AI",
            "owner_id": agent_id,
            "run_tag": "ondemand",
            "run_id": None,
            "updated_at": commit_ts,
            "step_id": step_id,
            "control_state": "AI_ACTIVE",
            "active_work_id": work_id,
            "assigned_human": None,
            "version": 1,
            "archived": False,
            "quarantined": False,
            "incident_id": None,
        }
        response = {
            "ticket_id": ticket_id,
            "work_id": work_id,
            "step_id": step_id,
            "handoff_id": handoff_id,
            "case": summary,
        }
        return FinalizeResult(status_code=201, response=response, outbox=[outbox_item])


class _RushWaveHandler(_BaseOpHandler):
    """Disjoint synthetic rush-shift wave batch (#4)."""

    op_type = "rush_wave"

    def batch_spec(self, op: PendingOp) -> BatchSpec:
        return BatchSpec(
            agent_id="portal-rush-seed",
            kind="IMPORT",
            run_id=batch_run_id(op.op_id, 0),
        )

    def is_cancelled_in_txn(self, txn: Any, op: PendingOp) -> bool:
        run_id = str(op.inputs["run_id"])
        run_row = self.store._get_run_row(txn, run_id)
        if run_row is None or str(run_row[2]) != "RUNNING":
            return True
        expires_at = run_row[10]
        return bool(expires_at is not None and normalize_timestamp(expires_at) <= _db_now(txn))

    def on_terminal_in_txn(self, txn: Any, op: PendingOp, error: BaseException) -> None:
        del error
        run_id = str(op.inputs["run_id"])
        run_row = self.store._get_run_row(txn, run_id)
        if run_row is None:
            return
        meta = _decode_json(run_row[13], {})
        if not isinstance(meta, dict):
            return
        pending_waves = _pending_wave_ops_from_meta(meta)
        if pending_waves.pop(op.op_id, None) is not None:
            meta["pending_wave_ops"] = pending_waves
            txn.update(
                "portal.Runs",
                columns=["RunId", "Metadata", "UpdatedAt"],
                values=[[run_id, _json_val(meta), spanner.COMMIT_TIMESTAMP]],
            )

    def stage_batch(self, mcp: SyncMCPClient, op: PendingOp, turn_id: str) -> StagedBatch:
        inp = op.inputs
        run_id = str(inp["run_id"])
        prefix = str(inp["prefix"])
        pinned_now = parse_timestamp_rfc3339(str(inp["now"]))
        expected: list[tuple[str, str, str]] = []
        handoff_ids: list[str] = []
        entries: list[dict[str, Any]] = []

        for case_spec in inp["cases"]:
            seq = int(case_spec["seq"])
            b = build_rush_case_bundle(run_id=run_id, prefix=prefix, seq=seq, now=pinned_now)
            mcp.insert_row(turn_id, "Customers", _encode_wire_row(b["customer"]))
            expected.append(("Customers", encode_row_key([b["customer"]["CustomerId"]]), "INSERT"))
            mcp.insert_row(turn_id, "Orders", _encode_wire_row(b["order"]))
            expected.append(("Orders", encode_row_key([b["order"]["OrderId"]]), "INSERT"))
            for item in b["items"]:
                mcp.insert_row(turn_id, "OrderItems", _encode_wire_row(item))
                expected.append(
                    ("OrderItems", encode_row_key([item["OrderId"], item["ItemId"]]), "INSERT")
                )
            for ev in b["shipment_events"]:
                mcp.insert_row(turn_id, "ShipmentEvents", _encode_wire_row(ev))
                expected.append(("ShipmentEvents", encode_row_key([ev["EventId"]]), "INSERT"))
            for pay in b.get("payments", []):
                mcp.insert_row(turn_id, "Payments", _encode_wire_row(pay))
                expected.append(("Payments", encode_row_key([pay["PaymentId"]]), "INSERT"))
            for loy in b.get("loyalty_entries", []):
                mcp.insert_row(turn_id, "LoyaltyLedger", _encode_wire_row(loy))
                expected.append(("LoyaltyLedger", encode_row_key([loy["EntryId"]]), "INSERT"))
            t_row = _encode_wire_row(b["ticket"], commit_ts_cols=("UpdatedAt",))
            tid = str(b["ticket"]["TicketId"])
            mcp.insert_row(turn_id, "Tickets", t_row)
            expected.append(("Tickets", encode_row_key([tid]), "INSERT"))
            m_row = _encode_wire_row(b["message"], commit_ts_cols=("CreatedAt",))
            mid = str(b["message"]["MessageId"])
            mcp.insert_row(turn_id, "CaseMessages", m_row)
            expected.append(("CaseMessages", encode_row_key([mid]), "INSERT"))

            agent_id = str(b["ticket"]["OwnerId"])
            payload = {
                "ticket_id": tid,
                "customer_id": str(b["customer"]["CustomerId"]),
                "order_id": str(b["order"]["OrderId"]),
                "issue": str(b["issue"]),
                "role": "triage",
            }
            h_res = mcp.send_handoff(turn_id, to_agent=agent_id, payload=payload)
            handoff_ids.append(str(h_res["handoff_id"]))
            entries.append(
                {
                    "ticket_id": tid,
                    "work_id": str(case_spec["work_id"]),
                    "outbox_id": str(case_spec["outbox_id"]),
                    "task_name": str(case_spec["task_name"]),
                    "agent_id": agent_id,
                    "payload": payload,
                }
            )
        return StagedBatch(
            handoff_ids=handoff_ids,
            expected_writes=expected,
            stage_data={"entries": entries},
        )

    def finalize_in_txn(self, txn: Any, op: PendingOp) -> FinalizeResult:
        inp = op.inputs
        cb = op.committed_batches[0]
        step_id = str(cb["step_id"])
        handoff_ids = list(cb["handoff_ids"])
        entries = list(cb["stage_data"]["entries"])

        run_id = str(inp["run_id"])
        start_seq = int(inp["start_seq"])
        count = int(inp["count"])
        now = _db_now(txn)
        run_row = self.store._get_run_row(txn, run_id)
        is_running = bool(
            run_row is not None
            and str(run_row[2]) == "RUNNING"
            and (run_row[10] is None or normalize_timestamp(run_row[10]) > now)
        )
        is_archived = bool(run_row[12]) if run_row is not None else False

        next_seq = start_seq + count
        spawned_count = len(entries)
        if run_row is not None:
            meta = _decode_json(run_row[13], {})
            if not isinstance(meta, dict):
                meta = {}
            pending_waves = _pending_wave_ops_from_meta(meta)
            pending_waves.pop(op.op_id, None)
            meta["pending_wave_ops"] = pending_waves
            spawned_count = int(meta.get("spawned_count", 0)) + len(entries)
            next_seq = max(int(meta.get("next_seq", 1)), start_seq + count)
            meta["spawned_count"] = spawned_count
            meta["next_seq"] = next_seq
            txn.update(
                "portal.Runs",
                columns=["RunId", "Metadata", "UpdatedAt"],
                values=[[run_id, _json_val(meta), spanner.COMMIT_TIMESTAMP]],
            )

        work_ids: list[str] = []
        outbox: list[OutboxItem] = []
        for entry, hid in zip(entries, handoff_ids, strict=True):
            tid = str(entry["ticket_id"])
            wid = str(entry["work_id"])
            _insert_case_control_in_txn(
                txn,
                ticket_id=tid,
                run_id=run_id,
                control_state="AI_ACTIVE",
                max_model_attempts=self.store.config.case_budget,
                active_work_id=wid if is_running else None,
                archived=is_archived,
            )
            if is_running:
                _insert_work_item_in_txn(
                    txn,
                    work_id=wid,
                    run_id=run_id,
                    ticket_id=tid,
                    role="triage",
                    agent_id=str(entry["agent_id"]),
                    conv_run_id=f"case-{tid}",
                    priority=5,
                    handoff_id=str(hid),
                    payload_ref=entry["payload"],
                )
                outbox.append(
                    _insert_outbox_in_txn(
                        txn,
                        work_id=wid,
                        task_name=str(entry["task_name"]),
                        outbox_id=str(entry["outbox_id"]),
                    )
                )
                work_ids.append(wid)
            else:
                _insert_work_item_in_txn(
                    txn,
                    work_id=wid,
                    run_id=run_id,
                    ticket_id=tid,
                    role="triage",
                    agent_id=str(entry["agent_id"]),
                    conv_run_id=f"case-{tid}",
                    priority=5,
                    handoff_id=str(hid),
                    payload_ref=entry["payload"],
                    status="CANCELLED",
                    stage="cancelled",
                    finished_at=now,
                )

        summary = (
            f"Queued {len(entries)} synthetic rush case(s) for {run_id}"
            if is_running
            else f"Recorded {len(entries)} late rush case(s) for {run_id} (cancelled)"
        )
        _insert_activity_in_txn(
            txn,
            event_id=str(inp["event_id"]),
            kind="RUSH_WAVE",
            run_id=run_id,
            step_id=step_id,
            summary=summary,
        )
        return FinalizeResult(
            status_code=200,
            response={
                "work_ids": work_ids,
                "next_seq": next_seq,
                "spawned_count": spawned_count,
            },
            outbox=outbox,
        )


class _VipStartHandler(_BaseOpHandler):
    """Synthetic VIP incident drill start (#5)."""

    op_type = "vip_start"

    def batch_spec(self, op: PendingOp) -> BatchSpec:
        return BatchSpec(
            agent_id="portal-vip-seed",
            kind="IMPORT",
            run_id=batch_run_id(op.op_id, 0),
        )

    def stage_batch(self, mcp: SyncMCPClient, op: PendingOp, turn_id: str) -> StagedBatch:
        inp = op.inputs
        ids = ScenarioIds(prefix=str(inp["prefix"]), run_suffix=str(inp["run_suffix"]))
        pinned_now = parse_timestamp_rfc3339(str(inp["now"]))
        bundle = build_vip_seed_bundle(run_id=str(inp["run_id"]), ids=ids, now=pinned_now)
        expected: list[tuple[str, str, str]] = []

        for row in bundle.customers:
            mcp.insert_row(turn_id, "Customers", _encode_wire_row(row))
            expected.append(("Customers", encode_row_key([row["CustomerId"]]), "INSERT"))
        for row in bundle.customer_links:
            mcp.insert_row(turn_id, "CustomerLinks", _encode_wire_row(row))
            expected.append(
                (
                    "CustomerLinks",
                    encode_row_key([row["CustomerId"], row["LinkedCustomerId"]]),
                    "INSERT",
                )
            )
        for row in bundle.orders:
            mcp.insert_row(turn_id, "Orders", _encode_wire_row(row))
            expected.append(("Orders", encode_row_key([row["OrderId"]]), "INSERT"))
        for row in bundle.order_items:
            mcp.insert_row(turn_id, "OrderItems", _encode_wire_row(row))
            expected.append(
                ("OrderItems", encode_row_key([row["OrderId"], row["ItemId"]]), "INSERT")
            )
        for row in bundle.shipment_events:
            mcp.insert_row(turn_id, "ShipmentEvents", _encode_wire_row(row))
            expected.append(("ShipmentEvents", encode_row_key([row["EventId"]]), "INSERT"))
        for row in bundle.memories:
            mcp.insert_row(turn_id, "AgentMemory", _encode_wire_row(row))
            expected.append(("AgentMemory", encode_row_key([row["MemoryId"]]), "INSERT"))
        for row in bundle.tickets:
            mcp.insert_row(turn_id, "Tickets", _encode_wire_row(row, commit_ts_cols=("UpdatedAt",)))
            expected.append(("Tickets", encode_row_key([row["TicketId"]]), "INSERT"))
        for row in bundle.messages:
            mcp.insert_row(
                turn_id, "CaseMessages", _encode_wire_row(row, commit_ts_cols=("CreatedAt",))
            )
            expected.append(("CaseMessages", encode_row_key([row["MessageId"]]), "INSERT"))

        root_h = mcp.send_handoff(
            turn_id, to_agent=bundle.root_agent_id, payload=bundle.root_handoff_payload
        )
        followup_h = mcp.send_handoff(
            turn_id, to_agent=bundle.followup_agent_id, payload=bundle.followup_handoff_payload
        )
        return StagedBatch(
            handoff_ids=[str(root_h["handoff_id"]), str(followup_h["handoff_id"])],
            expected_writes=expected,
            stage_data={
                "ids_metadata": bundle.ids_metadata,
                "email_ticket_id": bundle.ids.email_ticket,
                "followup_ticket_id": bundle.followup_ticket_id,
                "root_agent_id": bundle.root_agent_id,
            },
        )

    def finalize_in_txn(self, txn: Any, op: PendingOp) -> FinalizeResult:
        inp = op.inputs
        cb = op.committed_batches[0]
        step_id = str(cb["step_id"])
        root_handoff_id = str(cb["handoff_ids"][0])
        followup_handoff_id = str(cb["handoff_ids"][1])
        sd = cb["stage_data"]

        run_id = str(inp["run_id"])
        prefix = str(inp["prefix"])
        suffix = str(inp["run_suffix"])
        dur = int(inp["duration_seconds"])
        actor = str(inp["actor"])
        root_work_id = str(inp["root_work_id"])
        outbox_id = str(inp["outbox_id"])
        event_id = str(inp["event_id"])
        ids_metadata = sd["ids_metadata"]
        email_ticket_id = str(sd["email_ticket_id"])
        followup_ticket_id = str(sd["followup_ticket_id"])
        root_agent_id = str(sd["root_agent_id"])

        run_meta: dict[str, Any] = {
            "ids": ids_metadata,
            "root_handoff_id": root_handoff_id,
            "followup_handoff_id": followup_handoff_id,
            "seed_step_id": step_id,
            "root_step_id": None,
            "root_outcome": None,
            "human_overlap_step_id": None,
        }
        root_payload = {
            **_vip_common_payload(ids_metadata),
            "ticket_id": email_ticket_id,
            "order_id": ids_metadata["orders"][0],
        }
        now = _db_now(txn)
        expires_at = now + datetime.timedelta(seconds=dur)
        txn.insert(
            "portal.Runs",
            columns=[
                "RunId",
                "Mode",
                "Status",
                "Prefix",
                "CreatedBy",
                "DurationSeconds",
                "MaxModelAttempts",
                "UsedModelAttempts",
                "TargetWorkers",
                "StartedAt",
                "ExpiresAt",
                "StoppedAt",
                "Archived",
                "Metadata",
                "UpdatedAt",
            ],
            values=[
                [
                    run_id,
                    "vip",
                    "RUNNING",
                    prefix,
                    actor,
                    dur,
                    self.store.config.vip_budget,
                    0,
                    1,
                    now,
                    expires_at,
                    None,
                    False,
                    _json_val(run_meta),
                    spanner.COMMIT_TIMESTAMP,
                ]
            ],
        )
        init_counter_in_txn(txn, run_scope_key(run_id), self.store.config.vip_budget)
        _insert_case_control_in_txn(
            txn,
            ticket_id=email_ticket_id,
            run_id=run_id,
            control_state="AI_ACTIVE",
            max_model_attempts=self.store.config.vip_budget,
            active_work_id=root_work_id,
        )
        _insert_case_control_in_txn(
            txn,
            ticket_id=followup_ticket_id,
            run_id=run_id,
            control_state="AI_ACTIVE",
            max_model_attempts=self.store.config.case_budget,
        )
        _insert_work_item_in_txn(
            txn,
            work_id=root_work_id,
            run_id=run_id,
            ticket_id=email_ticket_id,
            role="vip_root",
            agent_id=root_agent_id,
            conv_run_id=f"vip-{suffix}-07",
            priority=15,
            handoff_id=root_handoff_id,
            payload_ref=root_payload,
        )
        outbox_item = _insert_outbox_in_txn(
            txn,
            work_id=root_work_id,
            task_name=f"work-{root_work_id}-a1",
            outbox_id=outbox_id,
        )
        _insert_activity_in_txn(
            txn,
            event_id=event_id,
            kind="RUN_STARTED",
            run_id=run_id,
            ticket_id=email_ticket_id,
            agent_id=root_agent_id,
            step_id=step_id,
            summary=f"Started synthetic VIP incident drill {run_id}",
        )
        wc = _empty_work_counts()
        wc["queued"] = 1
        run_dict = {
            "run_id": run_id,
            "mode": "vip",
            "status": "RUNNING",
            "prefix": prefix,
            "created_by": actor,
            "duration_seconds": dur,
            "max_model_attempts": self.store.config.vip_budget,
            "used_model_attempts": 0,
            "target_workers": 1,
            "started_at": _ts_iso(now),
            "expires_at": _ts_iso(expires_at),
            "stopped_at": None,
            "archived": False,
            "metadata": run_meta,
            "updated_at": _ts_iso(now),
            "root_step_id": None,
            "root_outcome": None,
            "work_counts": wc,
        }
        return FinalizeResult(
            status_code=201,
            response={"run_id": run_id, "run": run_dict, "work_ids": [root_work_id]},
            outbox=[outbox_item],
        )


class _HumanOverlapHandler(_BaseOpHandler):
    """Blind independent HUMAN update on VIP customer's Notes (#6, I7)."""

    op_type = "human_overlap"

    def batch_spec(self, op: PendingOp) -> BatchSpec:
        suffix = str(op.inputs["suffix"])
        return BatchSpec(
            agent_id=f"human-ops-{suffix}",
            kind="HUMAN",
            run_id=batch_run_id(op.op_id, 0),
        )

    def stage_batch(self, mcp: SyncMCPClient, op: PendingOp, turn_id: str) -> StagedBatch:
        cid = str(op.inputs["customer_id"])
        notes = str(op.inputs["notes"])
        # Blind update: NO prior read of Customers[cid], preserving I7 clean human lineage.
        mcp.update_row(turn_id, "Customers", {"CustomerId": cid, "Notes": notes})
        return StagedBatch(
            handoff_ids=[],
            expected_writes=[("Customers", encode_row_key([cid]), "UPDATE")],
        )

    def finalize_in_txn(self, txn: Any, op: PendingOp) -> FinalizeResult:
        inp = op.inputs
        step_id = str(op.committed_batches[0]["step_id"])
        run_id = str(inp["run_id"])
        cid = str(inp["customer_id"])
        suffix = str(inp["suffix"])
        notes = str(inp["notes"])
        r_row = self.store._get_run_row(txn, run_id)
        if r_row is not None:
            r_meta = _decode_json(r_row[13], {})
            if not isinstance(r_meta, dict):
                r_meta = {}
            r_meta["human_overlap_step_id"] = step_id
            txn.update(
                "portal.Runs",
                columns=["RunId", "Metadata", "UpdatedAt"],
                values=[[run_id, _json_val(r_meta), spanner.COMMIT_TIMESTAMP]],
            )
        _insert_activity_in_txn(
            txn,
            event_id=str(inp["event_id"]),
            kind="HUMAN_OVERLAP",
            run_id=run_id,
            ticket_id=inp.get("email_ticket_id"),
            agent_id=f"human-ops-{suffix}",
            step_id=step_id,
            summary=f"Recorded independent human correction on {cid}",
        )
        return FinalizeResult(
            status_code=200,
            response={"run_id": run_id, "customer_id": cid, "step_id": step_id, "notes": notes},
        )


class _ReleaseRequeueHandler(_BaseOpHandler):
    """Release case with requeue (#7); reads Tickets inside the HUMAN MCP turn."""

    op_type = "release_requeue"

    def batch_spec(self, op: PendingOp) -> BatchSpec:
        actor = str(op.inputs["actor"])
        return BatchSpec(
            agent_id=f"human-{_slug(actor)}",
            kind="HUMAN",
            run_id=batch_run_id(op.op_id, 0),
        )

    def stage_batch(self, mcp: SyncMCPClient, op: PendingOp, turn_id: str) -> StagedBatch:
        ticket_id = str(op.inputs["ticket_id"])
        agent_id = str(op.inputs["agent_id"])
        t_row = mcp.get_row(turn_id, "Tickets", {"TicketId": ticket_id})
        if t_row is None:
            raise TerminalOpError(NotFoundError(f"Case {ticket_id!r} not found"))
        cid = str(t_row.get("CustomerId") or "")
        oid = t_row.get("OrderId")
        category = str(t_row.get("Category") or "general")
        payload = {
            "ticket_id": ticket_id,
            "customer_id": cid,
            "order_id": oid,
            "issue": category,
            "role": "triage",
        }
        h_res = mcp.send_handoff(turn_id, to_agent=agent_id, payload=payload)
        return StagedBatch(
            handoff_ids=[str(h_res["handoff_id"])],
            expected_writes=[],
            stage_data={"payload": payload},
        )

    def finalize_in_txn(self, txn: Any, op: PendingOp) -> FinalizeResult:
        inp = op.inputs
        cb = op.committed_batches[0]
        step_id = str(cb["step_id"])
        handoff_id = str(cb["handoff_ids"][0])
        payload = cb["stage_data"]["payload"]

        ticket_id = str(inp["ticket_id"])
        actor = str(inp["actor"])
        expected_version = int(inp["expected_version"])
        new_version = expected_version + 1
        work_id = str(inp["work_id"])
        outbox_id = str(inp["outbox_id"])
        agent_id = str(inp["agent_id"])
        run_id = inp.get("run_id")

        now = _db_now(txn)
        self.store._cancel_queued_for_ticket_in_txn(txn, ticket_id, now)
        exists = _case_control_exists_in_txn(txn, ticket_id)
        self.store._upsert_case_control_in_txn(
            txn,
            ticket_id=ticket_id,
            exists=exists,
            run_id=run_id,
            version=new_version,
            control_state="AI_ACTIVE",
            active_work_id=work_id,
            assigned_human=None,
        )
        _insert_work_item_in_txn(
            txn,
            work_id=work_id,
            run_id=run_id,
            ticket_id=ticket_id,
            role="triage",
            agent_id=agent_id,
            conv_run_id=f"case-{ticket_id}",
            priority=10,
            handoff_id=handoff_id,
            payload_ref=payload,
        )
        outbox_item = _insert_outbox_in_txn(
            txn, work_id=work_id, task_name=f"work-{work_id}-a1", outbox_id=outbox_id
        )
        _insert_activity_in_txn(
            txn,
            event_id=str(inp["event_id"]),
            kind="CASE_RELEASED",
            ticket_id=ticket_id,
            step_id=step_id,
            summary=f"{_display_name(actor)} handed case back and requeued triage",
        )
        return FinalizeResult(
            status_code=200,
            response={
                "ticket_id": ticket_id,
                "version": new_version,
                "control_state": "AI_ACTIVE",
                "assigned_human": None,
                "active_work_id": work_id,
                "work_id": work_id,
            },
            outbox=[outbox_item],
        )


class _HumanNoteHandler(_BaseOpHandler):
    """Blind HUMAN note/message append (#8, I7)."""

    op_type = "human_note"

    def batch_spec(self, op: PendingOp) -> BatchSpec:
        actor = str(op.inputs["actor"])
        return BatchSpec(
            agent_id=f"human-{_slug(actor)}",
            kind="HUMAN",
            run_id=batch_run_id(op.op_id, 0),
        )

    def stage_batch(self, mcp: SyncMCPClient, op: PendingOp, turn_id: str) -> StagedBatch:
        inp = op.inputs
        ticket_id = str(inp["ticket_id"])
        mid = str(inp["message_id"])
        actor = str(inp["actor"])
        # Blind write: no tracked pre-read of Tickets/CaseMessages (I7).
        mcp.insert_row(
            turn_id,
            "CaseMessages",
            _encode_wire_row(
                {
                    "MessageId": mid,
                    "TicketId": ticket_id,
                    "AuthorKind": "HUMAN",
                    "AuthorId": actor,
                    "AuthorName": str(inp["author_name"]),
                    "Visibility": str(inp["visibility"]),
                    "Body": str(inp["body"]),
                    "CitedFacts": [],
                },
                commit_ts_cols=("CreatedAt",),
            ),
        )
        mcp.update_row(
            turn_id,
            "Tickets",
            _encode_wire_row(
                {
                    "TicketId": ticket_id,
                    "OwnerKind": "HUMAN",
                    "OwnerId": actor,
                },
                commit_ts_cols=("UpdatedAt",),
            ),
        )
        return StagedBatch(
            handoff_ids=[],
            expected_writes=[
                ("CaseMessages", encode_row_key([mid]), "INSERT"),
                ("Tickets", encode_row_key([ticket_id]), "UPDATE"),
            ],
        )

    def finalize_in_txn(self, txn: Any, op: PendingOp) -> FinalizeResult:
        inp = op.inputs
        cb = op.committed_batches[0]
        step_id = str(cb["step_id"])
        commit_ts = str(cb["commit_ts"])
        ticket_id = str(inp["ticket_id"])
        actor = str(inp["actor"])
        author_name = str(inp["author_name"])
        clean_vis = str(inp["visibility"])
        new_version = int(inp["expected_version"]) + 1

        now = _db_now(txn)
        self.store._cancel_queued_for_ticket_in_txn(txn, ticket_id, now)
        exists = _case_control_exists_in_txn(txn, ticket_id)
        self.store._upsert_case_control_in_txn(
            txn,
            ticket_id=ticket_id,
            exists=exists,
            run_id=inp.get("run_id"),
            version=new_version,
            control_state="HUMAN_OWNED",
            active_work_id=None,
            assigned_human=actor,
        )
        _insert_activity_in_txn(
            txn,
            event_id=str(inp["event_id"]),
            kind="HUMAN_NOTE",
            ticket_id=ticket_id,
            step_id=step_id,
            summary=f"{author_name} posted a {clean_vis} note",
        )
        return FinalizeResult(
            status_code=201,
            response={
                "message": {
                    "message_id": str(inp["message_id"]),
                    "ticket_id": ticket_id,
                    "author_kind": "HUMAN",
                    "author_id": actor,
                    "author_name": author_name,
                    "visibility": clean_vis,
                    "body": str(inp["body"]),
                    "cited_facts": [],
                    "created_at": commit_ts,
                    "step_id": step_id,
                    "quarantined": False,
                    "incident_id": None,
                },
                "step_id": step_id,
                "version": new_version,
                "control_state": "HUMAN_OWNED",
            },
        )


class _ResolveCaseHandler(_BaseOpHandler):
    """Blind HUMAN case resolution (#9, I7)."""

    op_type = "resolve_case"

    def batch_spec(self, op: PendingOp) -> BatchSpec:
        actor = str(op.inputs["actor"])
        return BatchSpec(
            agent_id=f"human-{_slug(actor)}",
            kind="HUMAN",
            run_id=batch_run_id(op.op_id, 0),
        )

    def stage_batch(self, mcp: SyncMCPClient, op: PendingOp, turn_id: str) -> StagedBatch:
        inp = op.inputs
        ticket_id = str(inp["ticket_id"])
        actor = str(inp["actor"])
        clean_res = str(inp["resolution"])
        mid = inp.get("message_id")
        # Blind write: no tracked pre-read of Tickets/CaseMessages (I7).
        mcp.update_row(
            turn_id,
            "Tickets",
            _encode_wire_row(
                {
                    "TicketId": ticket_id,
                    "Status": "RESOLVED",
                    "Queue": "resolved",
                    "Resolution": clean_res or "Resolved by support staff.",
                    "OwnerKind": "HUMAN",
                    "OwnerId": actor,
                },
                commit_ts_cols=("UpdatedAt",),
            ),
        )
        expected = [("Tickets", encode_row_key([ticket_id]), "UPDATE")]
        if mid:
            mid_str = str(mid)
            mcp.insert_row(
                turn_id,
                "CaseMessages",
                _encode_wire_row(
                    {
                        "MessageId": mid_str,
                        "TicketId": ticket_id,
                        "AuthorKind": "HUMAN",
                        "AuthorId": actor,
                        "AuthorName": str(inp["author_name"]),
                        "Visibility": "thread",
                        "Body": clean_res,
                        "CitedFacts": [],
                    },
                    commit_ts_cols=("CreatedAt",),
                ),
            )
            expected.append(("CaseMessages", encode_row_key([mid_str]), "INSERT"))
        return StagedBatch(handoff_ids=[], expected_writes=expected)

    def finalize_in_txn(self, txn: Any, op: PendingOp) -> FinalizeResult:
        inp = op.inputs
        step_id = str(op.committed_batches[0]["step_id"])
        ticket_id = str(inp["ticket_id"])
        actor = str(inp["actor"])
        author_name = str(inp["author_name"])
        new_version = int(inp["expected_version"]) + 1

        now = _db_now(txn)
        self.store._cancel_queued_for_ticket_in_txn(txn, ticket_id, now)
        exists = _case_control_exists_in_txn(txn, ticket_id)
        self.store._upsert_case_control_in_txn(
            txn,
            ticket_id=ticket_id,
            exists=exists,
            run_id=inp.get("run_id"),
            version=new_version,
            control_state="RESOLVED",
            active_work_id=None,
            assigned_human=actor,
        )
        _insert_activity_in_txn(
            txn,
            event_id=str(inp["event_id"]),
            kind="CASE_RESOLVED",
            ticket_id=ticket_id,
            step_id=step_id,
            summary=f"{author_name} resolved case {ticket_id}",
        )
        return FinalizeResult(
            status_code=200,
            response={
                "ticket_id": ticket_id,
                "step_id": step_id,
                "version": new_version,
                "control_state": "RESOLVED",
                "status": "RESOLVED",
            },
        )


class PortalStore:
    """Transactional persistence layer for the Cloud Support Portal controller."""

    def __init__(
        self,
        config: ControllerConfig,
        *,
        mcp_client: SyncMCPClient | None = None,
        database: Any = None,
        seed_max_state_bytes: int | None = None,
    ) -> None:
        self.config = config
        self._spanner_client: spanner.Client | None = None
        self._owns_spanner = False
        if database is not None:
            self.db = database
        else:
            self._spanner_client = spanner.Client(project=config.project)
            self.db = self._spanner_client.instance(config.instance).database(config.database)
            self._owns_spanner = True

        self._owns_mcp = False
        if mcp_client is not None:
            self.mcp: SyncMCPClient = mcp_client
        else:
            mcp_url = str(getattr(config, "mcp_url", "") or "").strip()
            if not mcp_url:
                if self._spanner_client is not None:
                    self._spanner_client.close()
                raise ValueError(
                    "PORTAL_MCP_URL (config.mcp_url) or an explicit mcp_client is required"
                )
            self.mcp = SyncStreamableHTTPMCPClient(
                mcp_url,
                auth_mode=config.auth_mode,
                client_name="retcon-portal-controller",
            )
            self._owns_mcp = True

        self._seed_max_state_bytes = (
            int(seed_max_state_bytes)
            if seed_max_state_bytes is not None
            else DEFAULT_SEED_MAX_STATE_BYTES
        )
        self._ops = PendingOpRunner(
            self.db,
            self.mcp,
            lease_seconds=config.lease_seconds,
        )
        self._handlers: dict[str, OpHandler] = {
            h.op_type: h
            for h in (
                _SeedBaseHandler(self),
                _IntakeHandler(self),
                _RushWaveHandler(self),
                _VipStartHandler(self),
                _HumanOverlapHandler(self),
                _ReleaseRequeueHandler(self),
                _HumanNoteHandler(self),
                _ResolveCaseHandler(self),
            )
        }

    def close(self) -> None:
        if self._owns_mcp:
            close_fn = getattr(self.mcp, "close", None)
            if callable(close_fn):
                close_fn()
        if self._owns_spanner and self._spanner_client is not None:
            self._spanner_client.close()

    def _run_txn(self, fn: Callable[[Any], _T]) -> _T:
        try:
            return self.db.run_in_transaction(fn)
        except PendingOpError as exc:
            _raise_portal_error(exc)

    def _execute_op(
        self,
        op_type: str,
        reserve_fn: Callable[[Any, datetime.datetime], ReserveResult],
    ) -> OpOutcome:
        try:
            return self._ops.execute(self._handlers[op_type], reserve_fn)
        except PendingOpError as exc:
            _raise_portal_error(exc)

    def _resume_op(
        self,
        op_type: str,
        op_id: str,
        *,
        owned_generation: int | None = None,
    ) -> OpOutcome:
        try:
            return self._ops.resume(
                self._handlers[op_type], op_id, owned_generation=owned_generation
            )
        except PendingOpError as exc:
            _raise_portal_error(exc)

    # ------------------------------------------------------------------
    # Internal metadata / helpers
    # ------------------------------------------------------------------

    def _is_intake_enabled(self, snap: Any) -> bool:
        if not self.config.intake_enabled:
            return False
        rows = list(snap.execute_sql("SELECT Value FROM portal.Meta WHERE Key = 'intake_enabled'"))
        if not rows or rows[0][0] is None:
            return True
        return str(rows[0][0]).strip().lower() != "false"

    def _get_run_row(self, txn_or_snap: Any, run_id: str) -> Any:
        rows = list(
            txn_or_snap.execute_sql(
                f"SELECT {_RUN_SELECT_COLS} FROM portal.Runs WHERE RunId = @rid",
                params={"rid": run_id},
                param_types={"rid": param_types.STRING},
            )
        )
        return rows[0] if rows else None

    def _work_counts_by_run(self, snap: Any, run_ids: list[str]) -> dict[str, dict[str, int]]:
        if not run_ids:
            return {}
        counts = {rid: _empty_work_counts() for rid in run_ids}
        rows = list(
            snap.execute_sql(
                "SELECT RunId, Status, COUNT(*) FROM portal.WorkItems "
                "WHERE RunId IN UNNEST(@rids) GROUP BY RunId, Status",
                params={"rids": run_ids},
                param_types={"rids": param_types.Array(param_types.STRING)},
            )
        )
        for rid, status, cnt in rows:
            bucket = str(status).lower()
            if rid in counts and bucket in counts[rid]:
                counts[rid][bucket] = int(cnt)
        return counts

    def _free_slot_in_txn(self, txn: Any, slot_id: int | None, work_id: str) -> None:
        if slot_id is None:
            return
        rows = list(
            txn.execute_sql(
                "SELECT WorkId FROM portal.WorkerSlots WHERE SlotId = @sid",
                params={"sid": int(slot_id)},
                param_types={"sid": param_types.INT64},
            )
        )
        if rows and rows[0][0] == work_id:
            txn.update(
                "portal.WorkerSlots",
                columns=[
                    "SlotId",
                    "WorkId",
                    "LeaseToken",
                    "LeaseOwner",
                    "AgentId",
                    "Role",
                    "TicketId",
                    "AcquiredAt",
                    "ExpiresAt",
                    "UpdatedAt",
                ],
                values=[
                    [
                        int(slot_id),
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        spanner.COMMIT_TIMESTAMP,
                    ]
                ],
            )

    def _cancel_queued_for_ticket_in_txn(
        self, txn: Any, ticket_id: str, now: datetime.datetime
    ) -> list[str]:
        rows = list(
            txn.execute_sql(
                "SELECT WorkId FROM portal.WorkItems@{FORCE_INDEX=`portal.WorkItemsByTicket`} "
                "WHERE TicketId = @tid AND Status = 'QUEUED'",
                params={"tid": ticket_id},
                param_types={"tid": param_types.STRING},
            )
        )
        cancelled = [str(r[0]) for r in rows]
        if not cancelled:
            return []
        for wid in cancelled:
            txn.update(
                "portal.WorkItems",
                columns=["WorkId", "Status", "Stage", "FinishedAt", "UpdatedAt"],
                values=[[wid, "CANCELLED", "cancelled", now, spanner.COMMIT_TIMESTAMP]],
            )
        ob_rows = list(
            txn.execute_sql(
                "SELECT OutboxId FROM portal.TaskOutbox "
                "WHERE WorkId IN UNNEST(@wids) AND Status = 'PENDING'",
                params={"wids": cancelled},
                param_types={"wids": param_types.Array(param_types.STRING)},
            )
        )
        for (oid,) in ob_rows:
            txn.update(
                "portal.TaskOutbox",
                columns=["OutboxId", "Status"],
                values=[[oid, "CANCELLED"]],
            )
        return cancelled

    def _in_flight_work_for_ticket_in_txn(
        self, txn: Any, ticket_id: str, *, exclude_work_id: str | None = None
    ) -> list[str]:
        rows = list(
            txn.execute_sql(
                "SELECT WorkId, Status "
                "FROM portal.WorkItems@{FORCE_INDEX=`portal.WorkItemsByTicket`} "
                "WHERE TicketId = @tid",
                params={"tid": ticket_id},
                param_types={"tid": param_types.STRING},
            )
        )
        return [
            str(r[0])
            for r in rows
            if str(r[1]) in IN_FLIGHT_WORK_STATUSES and str(r[0]) != exclude_work_id
        ]

    def _release_case_control_active_in_txn(
        self, txn: Any, ticket_id: str, work_id: str, *, quarantined: bool = False
    ) -> str | None:
        rows = list(
            txn.execute_sql(
                "SELECT Version, ControlState, ActiveWorkId, AssignedHuman "
                "FROM portal.CaseControl WHERE TicketId = @tid",
                params={"tid": ticket_id},
                param_types={"tid": param_types.STRING},
            )
        )
        if not rows:
            return None
        version, state, active_wid, _assigned = (
            int(rows[0][0]),
            str(rows[0][1]),
            rows[0][2],
            rows[0][3],
        )
        if has_case_lock(txn, ticket_id):
            return state
        other_in_flight = self._in_flight_work_for_ticket_in_txn(
            txn, ticket_id, exclude_work_id=work_id
        )
        new_active = (
            other_in_flight[0]
            if (active_wid == work_id and other_in_flight)
            else (None if active_wid == work_id else active_wid)
        )
        if quarantined and (active_wid == work_id or state == "AI_ACTIVE"):
            txn.update(
                "portal.CaseControl",
                columns=["TicketId", "ControlState", "ActiveWorkId", "Version", "UpdatedAt"],
                values=[[ticket_id, "QUARANTINED", None, version + 1, spanner.COMMIT_TIMESTAMP]],
            )
            return "QUARANTINED"
        if state == "TAKING_OVER":
            if other_in_flight:
                txn.update(
                    "portal.CaseControl",
                    columns=["TicketId", "ActiveWorkId", "UpdatedAt"],
                    values=[[ticket_id, other_in_flight[0], spanner.COMMIT_TIMESTAMP]],
                )
                return "TAKING_OVER"
            txn.update(
                "portal.CaseControl",
                columns=["TicketId", "ControlState", "ActiveWorkId", "Version", "UpdatedAt"],
                values=[[ticket_id, "HUMAN_OWNED", None, version + 1, spanner.COMMIT_TIMESTAMP]],
            )
            return "HUMAN_OWNED"
        if active_wid == work_id:
            txn.update(
                "portal.CaseControl",
                columns=["TicketId", "ActiveWorkId", "UpdatedAt"],
                values=[[ticket_id, new_active, spanner.COMMIT_TIMESTAMP]],
            )
        return state

    # ------------------------------------------------------------------
    # Bootstrap seeding (idempotent, zero LLM calls)
    # ------------------------------------------------------------------

    def seed_base_store(self, *, enable_intake: bool = False) -> dict[str, Any]:
        """Idempotently initialize worker slots and Solstice Supply base catalog via MCP."""

        # 1. Ensure worker slots 1..max_slots exist.
        def _ensure_slots(txn: Any) -> int:
            existing = {int(r[0]) for r in txn.execute_sql("SELECT SlotId FROM portal.WorkerSlots")}
            missing = [sid for sid in range(1, self.config.max_slots + 1) if sid not in existing]
            if missing:
                txn.insert(
                    "portal.WorkerSlots",
                    columns=[
                        "SlotId",
                        "WorkId",
                        "LeaseToken",
                        "LeaseOwner",
                        "AgentId",
                        "Role",
                        "TicketId",
                        "AcquiredAt",
                        "ExpiresAt",
                        "UpdatedAt",
                    ],
                    values=[
                        [
                            sid,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            spanner.COMMIT_TIMESTAMP,
                        ]
                        for sid in missing
                    ],
                )
            return len(missing)

        slots_created = self.db.run_in_transaction(_ensure_slots)
        want_enable = bool(enable_intake)

        def _reserve(txn: Any, now: datetime.datetime) -> ReserveResult:
            meta_rows = list(
                txn.execute_sql("SELECT Value FROM portal.Meta WHERE Key = 'seed_version'")
            )
            if meta_rows and str(meta_rows[0][0]) == SEED_VERSION:
                if want_enable:
                    txn.insert_or_update(
                        "portal.Meta",
                        columns=["Key", "Value", "UpdatedAt"],
                        values=[["intake_enabled", "true", spanner.COMMIT_TIMESTAMP]],
                    )
                intake_val = (
                    True
                    if want_enable
                    else _read_meta_intake_enabled(txn, default=self.config.intake_enabled)
                )
                return ReserveResult(
                    already_done=(
                        200,
                        {
                            "seeded": True,
                            "already_seeded": True,
                            "seed_version": SEED_VERSION,
                            "intake_enabled": intake_val,
                        },
                    )
                )

            lock = get_meta_json(txn, SEED_BASE_KEY)
            if lock is not None and lock.get("op_id"):
                return ReserveResult(join_op_id=str(lock["op_id"]))

            fixtures = build_base_fixtures(now=now)
            all_cids = [str(c["CustomerId"]) for c in fixtures["customers"]]
            all_oids = [str(o["OrderId"]) for o in fixtures["orders"]]
            all_tids = [str(e["ticket"]["TicketId"]) for e in fixtures["sample_tickets"]]
            existing_custs = {
                str(r[0])
                for r in txn.execute_sql(
                    "SELECT CustomerId FROM Customers WHERE CustomerId IN UNNEST(@ids)",
                    params={"ids": all_cids},
                    param_types={"ids": param_types.Array(param_types.STRING)},
                )
            }
            existing_orders = {
                str(r[0])
                for r in txn.execute_sql(
                    "SELECT OrderId FROM Orders WHERE OrderId IN UNNEST(@ids)",
                    params={"ids": all_oids},
                    param_types={"ids": param_types.Array(param_types.STRING)},
                )
            }
            existing_tickets = {
                str(r[0])
                for r in txn.execute_sql(
                    "SELECT TicketId FROM Tickets WHERE TicketId IN UNNEST(@ids)",
                    params={"ids": all_tids},
                    param_types={"ids": param_types.Array(param_types.STRING)},
                )
            }
            new_cids = [cid for cid in all_cids if cid not in existing_custs]
            new_oids = [oid for oid in all_oids if oid not in existing_orders]
            new_tids = [tid for tid in all_tids if tid not in existing_tickets]

            inputs: dict[str, Any] = {
                "seed_version": SEED_VERSION,
                "now": format_timestamp_rfc3339_utc(now),
                "enable_intake": want_enable,
                "max_state_bytes": self._seed_max_state_bytes,
                "new_customer_ids": new_cids,
                "new_order_ids": new_oids,
                "new_ticket_ids": new_tids,
                "event_id": f"ev-{uuid.uuid4().hex[:12]}",
            }
            cat_batches, tkt_entries = _build_seed_batches_from_inputs(inputs)
            batch_count = len(cat_batches) + len(tkt_entries)
            if batch_count == 0:
                meta_vals = [["seed_version", SEED_VERSION, spanner.COMMIT_TIMESTAMP]]
                if want_enable:
                    meta_vals.append(["intake_enabled", "true", spanner.COMMIT_TIMESTAMP])
                txn.insert_or_update(
                    "portal.Meta",
                    columns=["Key", "Value", "UpdatedAt"],
                    values=meta_vals,
                )
                _insert_activity_in_txn(
                    txn,
                    event_id=str(inputs["event_id"]),
                    kind="SYSTEM",
                    summary=f"Seeded Solstice Supply catalog (v{SEED_VERSION})",
                    meta={"customers": 0, "orders": 0, "tickets": 0},
                )
                intake_val = (
                    True
                    if want_enable
                    else _read_meta_intake_enabled(txn, default=self.config.intake_enabled)
                )
                return ReserveResult(
                    already_done=(
                        200,
                        {
                            "seeded": True,
                            "already_seeded": False,
                            "seed_version": SEED_VERSION,
                            "customers_created": 0,
                            "orders_created": 0,
                            "tickets_created": 0,
                            "intake_enabled": intake_val,
                        },
                    )
                )

            op = PendingOp(
                op_id=new_op_id(),
                op_type="seed_base",
                lock_keys=[SEED_BASE_KEY],
                inputs=inputs,
                batch_count=batch_count,
            )
            return ReserveResult(op=op)

        try:
            outcome = self._execute_op("seed_base", _reserve)
            resp = dict(outcome.response)
        except ServiceUnavailableError as exc:
            if exc.code != "OPERATION_IN_PROGRESS":
                raise
            with self.db.snapshot(multi_use=True) as snap:
                rows = list(
                    snap.execute_sql("SELECT Value FROM portal.Meta WHERE Key = 'seed_version'")
                )
                if not rows or str(rows[0][0]) != SEED_VERSION:
                    raise
                intake_val = _read_meta_intake_enabled(snap, default=self.config.intake_enabled)
            resp = {
                "seeded": True,
                "already_seeded": True,
                "seed_version": SEED_VERSION,
                "intake_enabled": intake_val,
            }
        resp["slots_created"] = slots_created
        if want_enable and not resp.get("intake_enabled"):

            def _enable_if_seeded(txn: Any) -> bool:
                rows = list(
                    txn.execute_sql("SELECT Value FROM portal.Meta WHERE Key = 'seed_version'")
                )
                if not rows or str(rows[0][0]) != SEED_VERSION:
                    return False
                txn.insert_or_update(
                    "portal.Meta",
                    columns=["Key", "Value", "UpdatedAt"],
                    values=[["intake_enabled", "true", spanner.COMMIT_TIMESTAMP]],
                )
                return True

            if self.db.run_in_transaction(_enable_if_seeded):
                resp["intake_enabled"] = True
        return resp

    # ------------------------------------------------------------------
    # Outbox management
    # ------------------------------------------------------------------

    def mark_outbox_dispatched(self, outbox_id: str) -> None:
        def _txn(txn: Any) -> None:
            rows = list(
                txn.execute_sql(
                    "SELECT Attempts FROM portal.TaskOutbox WHERE OutboxId = @oid",
                    params={"oid": outbox_id},
                    param_types={"oid": param_types.STRING},
                )
            )
            if not rows:
                return
            now = _db_now(txn)
            txn.update(
                "portal.TaskOutbox",
                columns=["OutboxId", "Status", "Attempts", "DispatchedAt"],
                values=[[outbox_id, "DISPATCHED", int(rows[0][0]) + 1, now]],
            )

        self.db.run_in_transaction(_txn)

    def mark_outbox_failed(self, outbox_id: str) -> None:
        def _txn(txn: Any) -> None:
            rows = list(
                txn.execute_sql(
                    "SELECT Attempts FROM portal.TaskOutbox WHERE OutboxId = @oid",
                    params={"oid": outbox_id},
                    param_types={"oid": param_types.STRING},
                )
            )
            if not rows:
                return
            attempts = int(rows[0][0]) + 1
            status = "FAILED" if attempts >= 10 else "PENDING"
            txn.update(
                "portal.TaskOutbox",
                columns=["OutboxId", "Status", "Attempts"],
                values=[[outbox_id, status, attempts]],
            )

        self.db.run_in_transaction(_txn)

    # ------------------------------------------------------------------
    # Staff / desk mutations
    # ------------------------------------------------------------------

    def create_ondemand_case(
        self,
        *,
        order_id: str,
        issue: str,
        body: str = "",
        actor: str = "staff",
        idempotency_key: str | None = None,
    ) -> tuple[dict[str, Any], list[OutboxItem], int]:
        """Create a support case, initial message, handoff, and queued work item via MCP."""
        clean_order = order_id.strip()
        clean_issue = issue.strip().lower()
        if not clean_order:
            raise BadRequestError("order_id is required")
        if clean_issue not in ALLOWED_ISSUES:
            raise BadRequestError(
                f"Unsupported issue {issue!r}; expected one of {sorted(ALLOWED_ISSUES)}"
            )

        route = "POST /api/desk/cases"
        fp = payload_fingerprint({"order_id": clean_order, "issue": clean_issue, "body": body})

        def _reserve(txn: Any, now: datetime.datetime) -> ReserveResult:
            del now
            idem = check_idempotency_in_txn(
                txn,
                route=route,
                actor=actor,
                idempotency_key=idempotency_key,
                fingerprint=fp,
            )
            if idem.hit is not None:
                return ReserveResult(already_done=idem.hit)
            if idem.pending_op_id is not None:
                return ReserveResult(join_op_id=idem.pending_op_id)
            if not self._is_intake_enabled(txn):
                raise ServiceUnavailableError(
                    "Support portal intake is currently paused.", code="INTAKE_PAUSED"
                )

            short = uuid.uuid4().hex[:10]
            ticket_id = f"tkt-{short}"
            op = PendingOp(
                op_id=new_op_id(),
                op_type="intake",
                route=route,
                actor=actor,
                idem_key_hash=idem.key_hash,
                idem_meta_key=idem.meta_key,
                fingerprint=fp,
                inputs={
                    "order_id": clean_order,
                    "issue": clean_issue,
                    "body": body,
                    "actor": actor,
                    "short": short,
                    "ticket_id": ticket_id,
                    "message_id": f"msg-{short}-1",
                    "work_id": f"wk-{uuid.uuid4().hex[:12]}",
                    "outbox_id": f"ob-{uuid.uuid4().hex[:12]}",
                    "event_id": f"ev-{uuid.uuid4().hex[:12]}",
                    "agent_id": f"triage-{short[-8:]}",
                },
            )
            return ReserveResult(op=op)

        outcome = self._execute_op("intake", _reserve)
        return outcome.response, list(outcome.outbox), outcome.status_code

    def _reserve_rush_wave_ops_in_txn(
        self,
        txn: Any,
        *,
        meta: dict[str, Any],
        run_id: str,
        prefix: str,
        count: int,
        now: datetime.datetime,
    ) -> list[PendingOp]:
        """Transactionally reserve disjoint ``[start_seq, start_seq + batch_n)`` rush waves."""
        if count <= 0:
            return []
        pending_waves = _pending_wave_ops_from_meta(meta)
        next_seq = max(int(meta.get("next_seq", 1)), int(meta.get("reserved_next_seq", 1)))
        for info in pending_waves.values():
            next_seq = max(next_seq, info["start_seq"] + info["count"])

        now_iso = format_timestamp_rfc3339_utc(now)
        ops: list[PendingOp] = []
        remaining = count
        seq = next_seq
        while remaining > 0:
            batch_n = min(RUSH_BATCH_SIZE, remaining)
            op_id = new_op_id()
            cases: list[dict[str, Any]] = []
            for i in range(batch_n):
                wid = f"wk-{uuid.uuid4().hex[:12]}"
                oid = f"ob-{uuid.uuid4().hex[:12]}"
                cases.append(
                    {
                        "seq": seq + i,
                        "work_id": wid,
                        "outbox_id": oid,
                        "task_name": f"work-{wid}-a1",
                    }
                )
            op = PendingOp(
                op_id=op_id,
                op_type="rush_wave",
                run_id=run_id,
                inputs={
                    "run_id": run_id,
                    "prefix": prefix,
                    "start_seq": seq,
                    "count": batch_n,
                    "now": now_iso,
                    "event_id": f"ev-{uuid.uuid4().hex[:12]}",
                    "cases": cases,
                },
            )
            write_reserved_op_in_txn(txn, op, now=now, lease_seconds=self.config.lease_seconds)
            pending_waves[op_id] = {"start_seq": seq, "count": batch_n}
            ops.append(op)
            seq += batch_n
            remaining -= batch_n

        meta["reserved_next_seq"] = seq
        meta["pending_wave_ops"] = pending_waves
        return ops

    def _replenish_rush_run(self, run_id: str, *, max_new: int = 20) -> list[OutboxItem]:
        def _reserve_txn(txn: Any) -> list[PendingOp]:
            now = _db_now(txn)
            run_row = self._get_run_row(txn, run_id)
            if run_row is None or str(run_row[1]) != "rush" or str(run_row[2]) != "RUNNING":
                return []
            expires_at = run_row[10]
            if expires_at is not None and normalize_timestamp(expires_at) <= now:
                return []
            run_max = int(run_row[6] or 0)
            run_used = int(run_row[7] or 0)
            meta = _decode_json(run_row[13], {})
            if not isinstance(meta, dict):
                meta = {}
            pending_waves = _pending_wave_ops_from_meta(meta)
            reserved_count = sum(info["count"] for info in pending_waves.values())
            prefix = str(run_row[3] or f"{run_id}-")

            d_key = day_scope_key(now)
            d_rows = list(
                txn.execute_sql(
                    "SELECT MaxAttempts, UsedAttempts FROM portal.BudgetCounters WHERE ScopeKey = @k",
                    params={"k": d_key},
                    param_types={"k": param_types.STRING},
                )
            )
            day_rem = (
                max(0, int(d_rows[0][0]) - int(d_rows[0][1]))
                if d_rows
                else self.config.daily_budget
            )
            run_rem = max(0, run_max - run_used)
            active_rows = list(
                txn.execute_sql(
                    "SELECT COUNT(*) FROM portal.WorkItems@{FORCE_INDEX=`portal.WorkItemsByRun`} "
                    "WHERE RunId = @rid AND Status IN ('QUEUED', 'CLAIMED', 'COMMITTING')",
                    params={"rid": run_id},
                    param_types={"rid": param_types.STRING},
                )
            )
            active_count = int(active_rows[0][0]) if active_rows else 0

            budget_rem = min(day_rem, run_rem)
            target = min(self.config.max_slots, 20)
            deficit = target - (active_count + reserved_count)
            # Keep roughly 2 model attempts headroom per newly spawned/reserved rush case.
            budget_allows = max(0, (budget_rem // 2) - reserved_count)
            to_spawn = min(max_new, deficit, budget_allows)
            if to_spawn <= 0:
                return []

            ops = self._reserve_rush_wave_ops_in_txn(
                txn,
                meta=meta,
                run_id=run_id,
                prefix=prefix,
                count=to_spawn,
                now=now,
            )
            txn.update(
                "portal.Runs",
                columns=["RunId", "Metadata", "UpdatedAt"],
                values=[[run_id, _json_val(meta), spanner.COMMIT_TIMESTAMP]],
            )
            return ops

        wave_ops = self._run_txn(_reserve_txn)
        outbox: list[OutboxItem] = []
        for wave_op in wave_ops:
            try:
                outcome = self._resume_op("rush_wave", wave_op.op_id, owned_generation=1)
            except PortalError:
                logger.warning(
                    "Rush replenishment wave op %s for %s deferred/failed",
                    wave_op.op_id,
                    run_id,
                )
                continue
            outbox.extend(outcome.outbox)
        return outbox

    def start_run(
        self,
        *,
        mode: str,
        duration_seconds: int | None = None,
        actor: str = "supervisor",
        idempotency_key: str | None = None,
    ) -> tuple[dict[str, Any], list[OutboxItem], int]:
        """Start an isolated ``rush`` shift or ``vip`` synthetic incident drill via MCP."""
        clean_mode = mode.strip().lower()
        if clean_mode not in {"rush", "vip"}:
            raise BadRequestError(f"Unsupported run mode {mode!r}; expected 'rush' or 'vip'")

        default_dur = self.config.rush_duration_seconds if clean_mode == "rush" else 600
        raw_dur = default_dur if duration_seconds is None else int(duration_seconds)
        dur = max(MIN_RUN_DURATION_SECONDS, min(MAX_RUN_DURATION_SECONDS, raw_dur))
        route = "POST /api/desk/runs"
        fp = payload_fingerprint({"mode": clean_mode, "duration_seconds": dur})

        if clean_mode == "vip":
            vip_lock = run_lock_key("mode:vip")

            def _reserve_vip(txn: Any, now: datetime.datetime) -> ReserveResult:
                idem = check_idempotency_in_txn(
                    txn,
                    route=route,
                    actor=actor,
                    idempotency_key=idempotency_key,
                    fingerprint=fp,
                )
                if idem.hit is not None:
                    return ReserveResult(already_done=idem.hit)
                if idem.pending_op_id is not None:
                    return ReserveResult(join_op_id=idem.pending_op_id)
                if not self._is_intake_enabled(txn):
                    raise ServiceUnavailableError(
                        "Support portal intake is currently paused.", code="INTAKE_PAUSED"
                    )
                require_no_lock_in_txn(
                    txn,
                    vip_lock,
                    code="RUN_ALREADY_ACTIVE",
                    message="A VIP run start is already in progress; wait and retry.",
                )
                active = list(
                    txn.execute_sql(
                        "SELECT RunId FROM portal.Runs "
                        "WHERE Mode = 'vip' AND Status IN ('RUNNING', 'DRAINING') LIMIT 1"
                    )
                )
                if active:
                    raise ConflictError(
                        f"VIP run {active[0][0]!r} is already active; stop it first.",
                        code="RUN_ALREADY_ACTIVE",
                    )

                run_id = f"vip-{uuid.uuid4().hex[:8]}"
                ids = ScenarioIds.unique("vip")
                op = PendingOp(
                    op_id=new_op_id(),
                    op_type="vip_start",
                    route=route,
                    actor=actor,
                    idem_key_hash=idem.key_hash,
                    idem_meta_key=idem.meta_key,
                    fingerprint=fp,
                    lock_keys=[vip_lock],
                    run_id=run_id,
                    inputs={
                        "run_id": run_id,
                        "prefix": ids.prefix,
                        "run_suffix": ids.run_suffix,
                        "duration_seconds": dur,
                        "actor": actor,
                        "now": format_timestamp_rfc3339_utc(now),
                        "root_work_id": f"wk-{uuid.uuid4().hex[:12]}",
                        "outbox_id": f"ob-{uuid.uuid4().hex[:12]}",
                        "event_id": f"ev-{uuid.uuid4().hex[:12]}",
                    },
                )
                return ReserveResult(op=op)

            outcome = self._execute_op("vip_start", _reserve_vip)
            return outcome.response, list(outcome.outbox), outcome.status_code

        # mode == "rush"
        def _create_rush_txn(
            txn: Any,
        ) -> tuple[dict[str, Any], int, list[PendingOp], str, bool]:
            idem = check_idempotency_in_txn(
                txn,
                route=route,
                actor=actor,
                idempotency_key=idempotency_key,
                fingerprint=fp,
            )
            if idem.hit is not None:
                return idem.hit[1], idem.hit[0], [], "", True
            if idem.pending_op_id is not None:
                raise ConflictError(
                    "An operation with this Idempotency-Key is already in progress.",
                    code="IDEMPOTENCY_CONFLICT",
                )
            if not self._is_intake_enabled(txn):
                raise ServiceUnavailableError(
                    "Support portal intake is currently paused.", code="INTAKE_PAUSED"
                )
            active = list(
                txn.execute_sql(
                    "SELECT RunId FROM portal.Runs "
                    "WHERE Mode = 'rush' AND Status IN ('RUNNING', 'DRAINING') LIMIT 1"
                )
            )
            if active:
                raise ConflictError(
                    f"Rush run {active[0][0]!r} is already active; stop it first.",
                    code="RUN_ALREADY_ACTIVE",
                )
            now = _db_now(txn)
            d_key = day_scope_key(now)
            d_rows = list(
                txn.execute_sql(
                    "SELECT MaxAttempts, UsedAttempts FROM portal.BudgetCounters WHERE ScopeKey = @k",
                    params={"k": d_key},
                    param_types={"k": param_types.STRING},
                )
            )
            day_rem = (
                max(0, int(d_rows[0][0]) - int(d_rows[0][1]))
                if d_rows
                else self.config.daily_budget
            )
            if day_rem <= 0:
                raise ConflictError(
                    "Daily UTC model-attempt budget is exhausted.", code="BUDGET_EXHAUSTED"
                )
            run_id = f"rush-{uuid.uuid4().hex[:8]}"
            prefix = f"r{uuid.uuid4().hex[:5]}"
            remaining_budget = min(day_rem, self.config.rush_budget)
            wave_size = min(self.config.max_slots, 20, max(1, remaining_budget // 2))
            expires_at = now + datetime.timedelta(seconds=dur)
            meta: dict[str, Any] = {
                "spawned_count": 0,
                "next_seq": 1,
                "reserved_next_seq": 1,
                "pending_wave_ops": {},
            }
            wave_ops = self._reserve_rush_wave_ops_in_txn(
                txn,
                meta=meta,
                run_id=run_id,
                prefix=prefix,
                count=wave_size,
                now=now,
            )
            txn.insert(
                "portal.Runs",
                columns=[
                    "RunId",
                    "Mode",
                    "Status",
                    "Prefix",
                    "CreatedBy",
                    "DurationSeconds",
                    "MaxModelAttempts",
                    "UsedModelAttempts",
                    "TargetWorkers",
                    "StartedAt",
                    "ExpiresAt",
                    "StoppedAt",
                    "Archived",
                    "Metadata",
                    "UpdatedAt",
                ],
                values=[
                    [
                        run_id,
                        "rush",
                        "RUNNING",
                        prefix,
                        actor,
                        dur,
                        self.config.rush_budget,
                        0,
                        wave_size,
                        now,
                        expires_at,
                        None,
                        False,
                        _json_val(meta),
                        spanner.COMMIT_TIMESTAMP,
                    ]
                ],
            )
            init_counter_in_txn(txn, run_scope_key(run_id), self.config.rush_budget)
            _insert_activity_in_txn(
                txn,
                kind="RUN_STARTED",
                run_id=run_id,
                summary=f"Started rush shift {run_id} ({dur}s, initial wave {wave_size})",
            )
            stored_meta = {
                "spawned_count": 0,
                "next_seq": 1,
                "reserved_next_seq": meta["reserved_next_seq"],
                "pending_wave_ops": dict(meta["pending_wave_ops"]),
            }
            run_dict = {
                "run_id": run_id,
                "mode": "rush",
                "status": "RUNNING",
                "prefix": prefix,
                "created_by": actor,
                "duration_seconds": dur,
                "max_model_attempts": self.config.rush_budget,
                "used_model_attempts": 0,
                "target_workers": wave_size,
                "started_at": _ts_iso(now),
                "expires_at": _ts_iso(expires_at),
                "stopped_at": None,
                "archived": False,
                "metadata": stored_meta,
                "updated_at": _ts_iso(now),
                "root_step_id": None,
                "root_outcome": None,
                "work_counts": _empty_work_counts(),
            }
            resp = {
                "run_id": run_id,
                "run": run_dict,
                "work_ids": [],
                "initial_wave_op_ids": [op.op_id for op in wave_ops],
            }
            write_idempotency_in_txn(
                txn,
                key_hash=idem.key_hash,
                route=route,
                actor=actor,
                status_code=201,
                response=resp,
                fingerprint=fp,
            )
            return resp, 201, wave_ops, run_id, False

        resp, status_code, wave_ops, created_run_id, replayed = self._run_txn(_create_rush_txn)
        if replayed:
            return resp, [], status_code

        work_ids: list[str] = []
        outbox_items: list[OutboxItem] = []
        max_next_seq = 1
        spawned_total = 0
        for wave_op in wave_ops:
            try:
                w_outcome = self._resume_op("rush_wave", wave_op.op_id, owned_generation=1)
            except PortalError:
                logger.warning(
                    "Initial rush wave op %s for %s deferred/failed",
                    wave_op.op_id,
                    created_run_id,
                )
                break
            work_ids.extend(str(w) for w in (w_outcome.response.get("work_ids") or ()))
            outbox_items.extend(w_outcome.outbox)
            if "next_seq" in w_outcome.response:
                max_next_seq = max(max_next_seq, int(w_outcome.response["next_seq"]))
            if "spawned_count" in w_outcome.response:
                spawned_total = max(spawned_total, int(w_outcome.response["spawned_count"]))
        resp["work_ids"] = work_ids
        resp["run"]["metadata"]["spawned_count"] = max(spawned_total, len(work_ids))
        resp["run"]["metadata"]["next_seq"] = max(max_next_seq, len(work_ids) + 1)
        resp["run"]["work_counts"]["queued"] = len(work_ids)
        return resp, outbox_items, 201

    def stop_run(self, run_id: str, *, actor: str = "supervisor") -> dict[str, Any]:
        def _txn(txn: Any) -> dict[str, Any]:
            row = self._get_run_row(txn, run_id)
            if row is None:
                raise NotFoundError(f"Run {run_id!r} not found")
            mode = str(row[1])
            old_status = str(row[2])
            now = _db_now(txn)
            w_rows = list(
                txn.execute_sql(
                    "SELECT WorkId, Status FROM portal.WorkItems@{FORCE_INDEX=`portal.WorkItemsByRun`} "
                    "WHERE RunId = @rid",
                    params={"rid": run_id},
                    param_types={"rid": param_types.STRING},
                )
            )
            queued_ids = [str(r[0]) for r in w_rows if str(r[1]) == "QUEUED"]
            in_flight = sum(1 for r in w_rows if str(r[1]) in IN_FLIGHT_WORK_STATUSES)
            for wid in queued_ids:
                txn.update(
                    "portal.WorkItems",
                    columns=["WorkId", "Status", "Stage", "FinishedAt", "UpdatedAt"],
                    values=[[wid, "CANCELLED", "cancelled", now, spanner.COMMIT_TIMESTAMP]],
                )
            if queued_ids:
                ob_rows = list(
                    txn.execute_sql(
                        "SELECT OutboxId FROM portal.TaskOutbox "
                        "WHERE WorkId IN UNNEST(@wids) AND Status = 'PENDING'",
                        params={"wids": queued_ids},
                        param_types={"wids": param_types.Array(param_types.STRING)},
                    )
                )
                for (oid,) in ob_rows:
                    txn.update(
                        "portal.TaskOutbox",
                        columns=["OutboxId", "Status"],
                        values=[[oid, "CANCELLED"]],
                    )
            new_status = "STOPPED" if in_flight == 0 else "DRAINING"
            stopped_at = now if new_status == "STOPPED" else row[11]
            txn.update(
                "portal.Runs",
                columns=["RunId", "Status", "StoppedAt", "UpdatedAt"],
                values=[[run_id, new_status, stopped_at, spanner.COMMIT_TIMESTAMP]],
            )
            _insert_activity_in_txn(
                txn,
                kind="RUN_STOPPED",
                run_id=run_id,
                summary=f"Run {run_id} -> {new_status} (cancelled {len(queued_ids)} queued)",
                meta={"actor": actor, "in_flight": in_flight},
            )
            auto_archived = (
                old_status in {"RUNNING", "DRAINING"}
                and mode == "rush"
                and new_status == "STOPPED"
            )
            if auto_archived:
                changed, kept = self._set_run_archived_in_txn(
                    txn, run_id, archived=True, keep_human_held=True
                )
                _insert_activity_in_txn(
                    txn,
                    kind="RUN_ARCHIVED",
                    run_id=run_id,
                    summary=(
                        f"Rush {run_id} archived automatically "
                        f"({changed} cases, {kept} kept for their human owners)"
                    ),
                    meta={"auto": True, "actor": actor, "changed": changed, "kept": kept},
                )
            wc = _empty_work_counts()
            for _, st in w_rows:
                bucket = "cancelled" if str(st) == "QUEUED" else str(st).lower()
                if bucket in wc:
                    wc[bucket] += 1
            run_dict = _row_to_run(row, wc)
            run_dict["status"] = new_status
            run_dict["stopped_at"] = _ts_iso(stopped_at)
            run_dict["updated_at"] = _ts_iso(now)
            if auto_archived:
                run_dict["archived"] = True
            return {"run": run_dict, "cancelled_count": len(queued_ids)}

        return self.db.run_in_transaction(_txn)

    def _set_run_archived_in_txn(
        self, txn: Any, run_id: str, *, archived: bool, keep_human_held: bool
    ) -> tuple[int, int]:
        """Set Archived on the run and its cases. Returns (changed, kept)."""
        flag = bool(archived)
        txn.update(
            "portal.Runs",
            columns=["RunId", "Archived", "UpdatedAt"],
            values=[[run_id, flag, spanner.COMMIT_TIMESTAMP]],
        )
        cc_rows = list(
            txn.execute_sql(
                "SELECT TicketId, ControlState FROM portal.CaseControl WHERE RunId = @rid",
                params={"rid": run_id},
                param_types={"rid": param_types.STRING},
            )
        )
        changed = 0
        kept = 0
        for tid, state in cc_rows:
            if keep_human_held and str(state) in _HUMAN_HELD_STATES:
                kept += 1
                continue
            txn.update(
                "portal.CaseControl",
                columns=["TicketId", "Archived", "UpdatedAt"],
                values=[[tid, flag, spanner.COMMIT_TIMESTAMP]],
            )
            changed += 1
        return changed, kept

    def archive_run(
        self, run_id: str, *, actor: str = "supervisor", archived: bool = True
    ) -> dict[str, Any]:
        del actor

        def _txn(txn: Any) -> dict[str, Any]:
            row = self._get_run_row(txn, run_id)
            if row is None:
                raise NotFoundError(f"Run {run_id!r} not found")
            self._set_run_archived_in_txn(
                txn, run_id, archived=bool(archived), keep_human_held=False
            )
            wc = self._work_counts_by_run(txn, [run_id]).get(run_id, _empty_work_counts())
            run_dict = _row_to_run(row, wc)
            run_dict["archived"] = bool(archived)
            return {"run": run_dict}

        return self.db.run_in_transaction(_txn)

    def trigger_human_overlap(
        self,
        run_id: str,
        *,
        actor: str = "supervisor",
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Run a clean blind HUMAN update on the VIP customer's Notes via MCP (I7)."""
        route = f"POST /api/desk/runs/{run_id}/human-overlap"
        fp = payload_fingerprint({"run_id": run_id})
        overlap_lock = run_lock_key(f"overlap:{run_id}")

        def _reserve(txn: Any, now: datetime.datetime) -> ReserveResult:
            del now
            idem = check_idempotency_in_txn(
                txn,
                route=route,
                actor=actor,
                idempotency_key=idempotency_key,
                fingerprint=fp,
            )
            if idem.hit is not None:
                return ReserveResult(already_done=idem.hit)
            if idem.pending_op_id is not None:
                return ReserveResult(join_op_id=idem.pending_op_id)
            require_no_lock_in_txn(
                txn,
                overlap_lock,
                code="OVERLAP_IN_PROGRESS",
                message="A human overlap update is already in progress for this run.",
            )
            row = self._get_run_row(txn, run_id)
            if row is None:
                raise NotFoundError(f"Run {run_id!r} not found")
            if str(row[1]) != "vip":
                raise BadRequestError("Human overlap is only supported on VIP incident runs")
            meta = _decode_json(row[13], {})
            ids_meta = meta.get("ids") if isinstance(meta, dict) else None
            if not isinstance(ids_meta, dict) or not ids_meta.get("customer_id"):
                raise BadRequestError("VIP run is missing seeded customer metadata")

            cid = str(ids_meta["customer_id"])
            suffix = str(ids_meta.get("suffix") or run_id[-6:])
            notes = f"Human escalation: manual fraud review in progress (logged by {actor})"
            op = PendingOp(
                op_id=new_op_id(),
                op_type="human_overlap",
                route=route,
                actor=actor,
                idem_key_hash=idem.key_hash,
                idem_meta_key=idem.meta_key,
                fingerprint=fp,
                lock_keys=[overlap_lock],
                run_id=run_id,
                inputs={
                    "run_id": run_id,
                    "customer_id": cid,
                    "suffix": suffix,
                    "email_ticket_id": ids_meta.get("email_ticket_id"),
                    "actor": actor,
                    "notes": notes,
                    "event_id": f"ev-{uuid.uuid4().hex[:12]}",
                },
            )
            return ReserveResult(op=op)

        outcome = self._execute_op("human_overlap", _reserve)
        return outcome.response

    def release_paused_work(
        self, run_id: str, *, actor: str = "supervisor"
    ) -> tuple[dict[str, Any], list[OutboxItem]]:
        outbox_holder: list[OutboxItem] = []

        def _txn(txn: Any) -> dict[str, Any]:
            outbox_holder.clear()
            row = self._get_run_row(txn, run_id)
            if row is None:
                raise NotFoundError(f"Run {run_id!r} not found")
            paused_rows = list(
                txn.execute_sql(
                    "SELECT WorkId, TicketId, AgentId FROM portal.WorkItems@{FORCE_INDEX=`portal.WorkItemsByRun`} "
                    "WHERE RunId = @rid AND Status = 'PAUSED'",
                    params={"rid": run_id},
                    param_types={"rid": param_types.STRING},
                )
            )
            released: list[str] = []
            for wid, tid, aid in paused_rows:
                w_str = str(wid)
                released.append(w_str)
                txn.update(
                    "portal.WorkItems",
                    columns=["WorkId", "ReleaseRequested", "UpdatedAt"],
                    values=[[w_str, True, spanner.COMMIT_TIMESTAMP]],
                )
                outbox_holder.append(
                    _insert_outbox_in_txn(
                        txn,
                        work_id=w_str,
                        task_name=f"work-{w_str}-rel-{uuid.uuid4().hex[:6]}",
                    )
                )
                _insert_activity_in_txn(
                    txn,
                    kind="WORK_RELEASED",
                    run_id=run_id,
                    ticket_id=str(tid),
                    agent_id=str(aid),
                    summary=f"Released paused agent {aid} for commit-gate verification",
                    meta={"actor": actor},
                )
            return {"run_id": run_id, "released_work_ids": released}

        resp = self.db.run_in_transaction(_txn)
        return resp, outbox_holder

    def _load_case_control_in_txn(
        self, txn: Any, ticket_id: str, expected_version: int
    ) -> tuple[int, str, str | None, bool, str | None]:
        """Return ``(version, state, active_work_id, exists, run_id)`` or raise 404/409.

        Supports MCP-created sub-tickets that have a ``Tickets`` row but no
        ``portal.CaseControl`` row yet (defaulting to version 1).
        """
        rows = list(
            txn.execute_sql(
                "SELECT Version, ControlState, ActiveWorkId, RunId "
                "FROM portal.CaseControl WHERE TicketId = @tid",
                params={"tid": ticket_id},
                param_types={"tid": param_types.STRING},
            )
        )
        if rows:
            version, state, active_wid, run_id = (
                int(rows[0][0]),
                str(rows[0][1]),
                rows[0][2],
                rows[0][3],
            )
            if version != int(expected_version):
                raise ConflictError("Case version mismatch; refresh and retry.")
            return version, state, active_wid, True, run_id

        t_rows = list(
            txn.execute_sql(
                "SELECT Status, RunTag FROM Tickets WHERE TicketId = @tid",
                params={"tid": ticket_id},
                param_types={"tid": param_types.STRING},
            )
        )
        if not t_rows:
            raise NotFoundError(f"Case {ticket_id!r} not found")
        if int(expected_version) != 1:
            raise ConflictError("Case version mismatch; refresh and retry.")
        default_state = "RESOLVED" if str(t_rows[0][0] or "") == "RESOLVED" else "AI_ACTIVE"
        run_tag = t_rows[0][1]
        return (
            1,
            default_state,
            None,
            False,
            run_tag if run_tag not in {None, "seed", "ondemand"} else None,
        )

    def _upsert_case_control_in_txn(
        self,
        txn: Any,
        *,
        ticket_id: str,
        exists: bool,
        run_id: str | None,
        version: int,
        control_state: str,
        active_work_id: str | None,
        assigned_human: str | None,
    ) -> None:
        if exists:
            txn.update(
                "portal.CaseControl",
                columns=[
                    "TicketId",
                    "Version",
                    "ControlState",
                    "ActiveWorkId",
                    "AssignedHuman",
                    "UpdatedAt",
                ],
                values=[
                    [
                        ticket_id,
                        version,
                        control_state,
                        active_work_id,
                        assigned_human,
                        spanner.COMMIT_TIMESTAMP,
                    ]
                ],
            )
        else:
            txn.insert(
                "portal.CaseControl",
                columns=[
                    "TicketId",
                    "RunId",
                    "Version",
                    "ControlState",
                    "ActiveWorkId",
                    "AssignedHuman",
                    "MaxModelAttempts",
                    "UsedModelAttempts",
                    "Archived",
                    "UpdatedAt",
                ],
                values=[
                    [
                        ticket_id,
                        run_id,
                        version,
                        control_state,
                        active_work_id,
                        assigned_human,
                        self.config.case_budget,
                        0,
                        False,
                        spanner.COMMIT_TIMESTAMP,
                    ]
                ],
            )

    def take_over_case(
        self, ticket_id: str, *, actor: str, expected_version: int
    ) -> dict[str, Any]:
        def _txn(txn: Any) -> dict[str, Any]:
            require_no_case_lock_in_txn(txn, ticket_id)
            version, _state, _active_wid, exists, run_id = self._load_case_control_in_txn(
                txn, ticket_id, expected_version
            )
            now = _db_now(txn)
            self._cancel_queued_for_ticket_in_txn(txn, ticket_id, now)
            in_flight = self._in_flight_work_for_ticket_in_txn(txn, ticket_id)
            has_active = bool(in_flight)

            new_state = "TAKING_OVER" if has_active else "HUMAN_OWNED"
            new_active = in_flight[0] if has_active else None
            new_version = version + 1
            self._upsert_case_control_in_txn(
                txn,
                ticket_id=ticket_id,
                exists=exists,
                run_id=run_id,
                version=new_version,
                control_state=new_state,
                active_work_id=new_active,
                assigned_human=actor,
            )
            _insert_activity_in_txn(
                txn,
                kind="CASE_TAKEOVER",
                ticket_id=ticket_id,
                summary=f"{_display_name(actor)} took over case ({new_state})",
                meta={"actor": actor},
            )
            return {
                "ticket_id": ticket_id,
                "version": new_version,
                "control_state": new_state,
                "assigned_human": actor,
                "active_work_id": new_active,
            }

        return self._run_txn(_txn)

    def release_case(
        self,
        ticket_id: str,
        *,
        actor: str,
        expected_version: int,
        requeue: bool = False,
        idempotency_key: str | None = None,
    ) -> tuple[dict[str, Any], list[OutboxItem]]:
        route = f"POST /api/desk/cases/{ticket_id}/release"
        exp_ver = int(expected_version)
        want_requeue = bool(requeue)
        fp = payload_fingerprint(
            {"ticket_id": ticket_id, "expected_version": exp_ver, "requeue": want_requeue}
        )

        if not want_requeue:

            def _txn(txn: Any) -> dict[str, Any]:
                idem = check_idempotency_in_txn(
                    txn,
                    route=route,
                    actor=actor,
                    idempotency_key=idempotency_key,
                    fingerprint=fp,
                )
                if idem.hit is not None:
                    return idem.hit[1]
                if idem.pending_op_id is not None:
                    raise ConflictError(
                        "An operation with this Idempotency-Key is already in progress.",
                        code="IDEMPOTENCY_CONFLICT",
                    )
                require_no_case_lock_in_txn(txn, ticket_id)
                version, _state, active_wid, exists, run_id = self._load_case_control_in_txn(
                    txn, ticket_id, exp_ver
                )
                new_version = version + 1
                self._upsert_case_control_in_txn(
                    txn,
                    ticket_id=ticket_id,
                    exists=exists,
                    run_id=run_id,
                    version=new_version,
                    control_state="AI_ACTIVE",
                    active_work_id=active_wid,
                    assigned_human=None,
                )
                _insert_activity_in_txn(
                    txn,
                    kind="CASE_RELEASED",
                    ticket_id=ticket_id,
                    summary=f"{_display_name(actor)} handed case back to AI desk",
                )
                resp = {
                    "ticket_id": ticket_id,
                    "version": new_version,
                    "control_state": "AI_ACTIVE",
                    "assigned_human": None,
                    "active_work_id": active_wid,
                }
                write_idempotency_in_txn(
                    txn,
                    key_hash=idem.key_hash,
                    route=route,
                    actor=actor,
                    status_code=200,
                    response=resp,
                    fingerprint=fp,
                )
                return resp

            return self._run_txn(_txn), []

        cl_key = case_lock_key(ticket_id)

        def _reserve(txn: Any, now: datetime.datetime) -> ReserveResult:
            del now
            idem = check_idempotency_in_txn(
                txn,
                route=route,
                actor=actor,
                idempotency_key=idempotency_key,
                fingerprint=fp,
            )
            if idem.hit is not None:
                return ReserveResult(already_done=idem.hit)
            if idem.pending_op_id is not None:
                return ReserveResult(join_op_id=idem.pending_op_id)
            if not self._is_intake_enabled(txn):
                raise ServiceUnavailableError(
                    "Support portal intake is currently paused.", code="INTAKE_PAUSED"
                )
            require_no_case_lock_in_txn(txn, ticket_id)
            _version, _state, _active_wid, _exists, run_id = self._load_case_control_in_txn(
                txn, ticket_id, exp_ver
            )
            if self._in_flight_work_for_ticket_in_txn(txn, ticket_id):
                raise ConflictError("Wait for in-flight AI work to finish before requeuing.")

            op = PendingOp(
                op_id=new_op_id(),
                op_type="release_requeue",
                route=route,
                actor=actor,
                idem_key_hash=idem.key_hash,
                idem_meta_key=idem.meta_key,
                fingerprint=fp,
                lock_keys=[cl_key],
                run_id=run_id,
                inputs={
                    "ticket_id": ticket_id,
                    "actor": actor,
                    "expected_version": exp_ver,
                    "run_id": run_id,
                    "work_id": f"wk-{uuid.uuid4().hex[:12]}",
                    "outbox_id": f"ob-{uuid.uuid4().hex[:12]}",
                    "event_id": f"ev-{uuid.uuid4().hex[:12]}",
                    "agent_id": f"triage-{ticket_id[-8:]}",
                },
            )
            return ReserveResult(op=op)

        outcome = self._execute_op("release_requeue", _reserve)
        return outcome.response, list(outcome.outbox)

    def add_human_note(
        self,
        ticket_id: str,
        *,
        actor: str,
        body: str,
        expected_version: int,
        visibility: str = "thread",
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        clean_body = body.strip()
        if not clean_body:
            raise BadRequestError("body is required")
        clean_vis = visibility.strip().lower()
        if clean_vis not in {"thread", "internal"}:
            raise BadRequestError("visibility must be 'thread' or 'internal'")

        exp_ver = int(expected_version)
        route = f"POST /api/desk/cases/{ticket_id}/notes"
        fp = payload_fingerprint(
            {
                "ticket_id": ticket_id,
                "body": clean_body,
                "visibility": clean_vis,
                "expected_version": exp_ver,
            }
        )
        cl_key = case_lock_key(ticket_id)

        def _reserve(txn: Any, now: datetime.datetime) -> ReserveResult:
            del now
            idem = check_idempotency_in_txn(
                txn,
                route=route,
                actor=actor,
                idempotency_key=idempotency_key,
                fingerprint=fp,
            )
            if idem.hit is not None:
                return ReserveResult(already_done=idem.hit)
            if idem.pending_op_id is not None:
                return ReserveResult(join_op_id=idem.pending_op_id)
            require_no_case_lock_in_txn(txn, ticket_id)
            # Fallback Tickets lookup stays outside the MCP turn so blind I7 updates stay blind.
            _version, state, _active_wid, _exists, run_id = self._load_case_control_in_txn(
                txn, ticket_id, exp_ver
            )
            if state == "TAKING_OVER":
                raise ConflictError("AI turn is finishing takeover; wait a moment and retry.")
            if state == "AI_ACTIVE" and self._in_flight_work_for_ticket_in_txn(txn, ticket_id):
                raise ConflictError("Take over the case before posting while AI is working.")

            op = PendingOp(
                op_id=new_op_id(),
                op_type="human_note",
                route=route,
                actor=actor,
                idem_key_hash=idem.key_hash,
                idem_meta_key=idem.meta_key,
                fingerprint=fp,
                lock_keys=[cl_key],
                run_id=run_id,
                inputs={
                    "ticket_id": ticket_id,
                    "actor": actor,
                    "author_name": _display_name(actor),
                    "body": clean_body,
                    "visibility": clean_vis,
                    "expected_version": exp_ver,
                    "run_id": run_id,
                    "message_id": f"msg-{uuid.uuid4().hex[:12]}",
                    "event_id": f"ev-{uuid.uuid4().hex[:12]}",
                },
            )
            return ReserveResult(op=op)

        outcome = self._execute_op("human_note", _reserve)
        return outcome.response

    def resolve_case(
        self,
        ticket_id: str,
        *,
        actor: str,
        resolution: str,
        expected_version: int,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        clean_res = resolution.strip()
        exp_ver = int(expected_version)
        route = f"POST /api/desk/cases/{ticket_id}/resolve"
        fp = payload_fingerprint(
            {"ticket_id": ticket_id, "resolution": clean_res, "expected_version": exp_ver}
        )
        cl_key = case_lock_key(ticket_id)

        def _reserve(txn: Any, now: datetime.datetime) -> ReserveResult:
            del now
            idem = check_idempotency_in_txn(
                txn,
                route=route,
                actor=actor,
                idempotency_key=idempotency_key,
                fingerprint=fp,
            )
            if idem.hit is not None:
                return ReserveResult(already_done=idem.hit)
            if idem.pending_op_id is not None:
                return ReserveResult(join_op_id=idem.pending_op_id)
            require_no_case_lock_in_txn(txn, ticket_id)
            # Fallback Tickets lookup stays outside the MCP turn so blind I7 updates stay blind.
            _version, state, _active_wid, _exists, run_id = self._load_case_control_in_txn(
                txn, ticket_id, exp_ver
            )
            if state in {"TAKING_OVER", "AI_ACTIVE"} and self._in_flight_work_for_ticket_in_txn(
                txn, ticket_id
            ):
                raise ConflictError("Take over and wait for AI to finish before resolving.")

            op = PendingOp(
                op_id=new_op_id(),
                op_type="resolve_case",
                route=route,
                actor=actor,
                idem_key_hash=idem.key_hash,
                idem_meta_key=idem.meta_key,
                fingerprint=fp,
                lock_keys=[cl_key],
                run_id=run_id,
                inputs={
                    "ticket_id": ticket_id,
                    "actor": actor,
                    "author_name": _display_name(actor),
                    "resolution": clean_res,
                    "expected_version": exp_ver,
                    "run_id": run_id,
                    "message_id": f"msg-{uuid.uuid4().hex[:12]}" if clean_res else None,
                    "event_id": f"ev-{uuid.uuid4().hex[:12]}",
                },
            )
            return ReserveResult(op=op)

        outcome = self._execute_op("resolve_case", _reserve)
        return outcome.response

    # ------------------------------------------------------------------
    # Clean-view & quarantine-aware desk reads
    # ------------------------------------------------------------------

    def _primary_image_slugs(self, snap: Any, order_ids: list[str]) -> dict[str, str]:
        unique = sorted({oid for oid in order_ids if oid})
        if not unique:
            return {}
        rows = list(
            snap.execute_sql(
                "SELECT OrderId, ImageSlug FROM OrderItems "
                "WHERE OrderId IN UNNEST(@oids) ORDER BY OrderId, ItemId",
                params={"oids": unique},
                param_types={"oids": param_types.Array(param_types.STRING)},
            )
        )
        out: dict[str, str] = {}
        for oid, slug in rows:
            if oid not in out and slug:
                out[str(oid)] = str(slug)
        return out

    def list_cases(
        self,
        *,
        queue: str = "all",
        search: str = "",
        run_id: str | None = None,
        include_archived: bool = False,
        actor: str = "",
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        clamped_limit = max(1, min(200, int(limit)))
        offset = int(cursor) if cursor and cursor.isdigit() else 0
        norm_queue = (queue or "all").strip().lower().replace("_", "-")
        norm_search = (search or "").strip().lower()

        where_clauses: list[str] = ["TRUE"]
        params: dict[str, Any] = {}
        ptypes: dict[str, Any] = {}

        if not include_archived:
            where_clauses.append("COALESCE(cc.Archived, r.Archived, FALSE) = FALSE")
        if run_id:
            where_clauses.append("COALESCE(cc.RunId, t.RunTag) = @run_id")
            params["run_id"] = run_id
            ptypes["run_id"] = param_types.STRING

        if norm_queue == "needs-human":
            where_clauses.append(
                "(t.Queue = 'needs-human' OR t.Status = 'NEEDS_HUMAN' "
                "OR cc.ControlState IN ('TAKING_OVER', 'QUARANTINED'))"
            )
        elif norm_queue == "mine":
            where_clauses.append(
                "(LOWER(COALESCE(cc.AssignedHuman, '')) = @actor "
                "OR (t.OwnerKind = 'HUMAN' AND LOWER(COALESCE(t.OwnerId, '')) = @actor))"
            )
            params["actor"] = actor.strip().lower()
            ptypes["actor"] = param_types.STRING
        elif norm_queue == "vip":
            where_clauses.append("(t.Queue = 'vip' OR c.Tier IN ('VIP', 'VIP_LINKED'))")
        elif norm_queue == "resolved":
            where_clauses.append("(t.Status = 'RESOLVED' OR t.Queue = 'resolved')")
        elif norm_queue not in {"all", ""}:
            where_clauses.append("t.Queue = @queue")
            params["queue"] = norm_queue
            ptypes["queue"] = param_types.STRING

        sql = (
            "SELECT t.TicketId, t.CustomerId, c.Name, c.Tier, t.OrderId, o.AmountCents, "
            "o.Currency, t.Subject, t.Status, t.Queue, t.Priority, t.Category, "
            "t.OwnerKind, t.OwnerId, t.RunTag, cc.RunId, "
            "COALESCE(t.UpdatedAt, t.RetconCommitTs) AS EffUpdatedAt, t.RetconStepId, "
            "COALESCE(cc.ControlState, CASE WHEN t.Status = 'RESOLVED' THEN 'RESOLVED' ELSE 'AI_ACTIVE' END), "
            "cc.ActiveWorkId, cc.AssignedHuman, COALESCE(cc.Version, 1), "
            "COALESCE(cc.Archived, r.Archived, FALSE) "
            "FROM Tickets t "
            "LEFT JOIN Customers c ON c.CustomerId = t.CustomerId "
            "LEFT JOIN Orders o ON o.OrderId = t.OrderId "
            "LEFT JOIN portal.CaseControl cc ON cc.TicketId = t.TicketId "
            "LEFT JOIN portal.Runs r ON r.RunId = COALESCE(cc.RunId, t.RunTag) "
            f"WHERE {' AND '.join(where_clauses)} "
            "ORDER BY EffUpdatedAt DESC, t.TicketId DESC "
            "LIMIT 500"
        )

        with self.db.snapshot(multi_use=True) as snap:
            rows = list(snap.execute_sql(sql, params=params, param_types=ptypes))
            pairs: list[tuple[str, str]] = []
            order_ids: list[str] = []
            for r in rows:
                pairs.append(("Tickets", encode_row_key([str(r[0])])))
                if r[1]:
                    pairs.append(("Customers", encode_row_key([str(r[1])])))
                if r[4]:
                    order_ids.append(str(r[4]))
            quarantines = _load_active_quarantines(snap, pairs)
            slugs = self._primary_image_slugs(snap, order_ids)

        items: list[dict[str, Any]] = []
        for r in rows:
            tid = str(r[0])
            cid = str(r[1] or "")
            q_ticket = quarantines.get(("Tickets", encode_row_key([tid])))
            q_cust = quarantines.get(("Customers", encode_row_key([cid]))) if cid else None
            is_q = q_ticket is not None or q_cust is not None
            inc_id = (q_ticket or q_cust or {}).get("incident_id")
            subject = QUARANTINE_PLACEHOLDER if is_q else str(r[7] or "")
            tier = QUARANTINED_TIER_PLACEHOLDER if q_cust is not None else str(r[3] or "STANDARD")
            cust_name = str(r[2] or "Customer")
            oid = r[4]

            if norm_search:
                haystack = " ".join(
                    [
                        tid,
                        cid,
                        cust_name,
                        str(oid or ""),
                        subject if not is_q else "",
                        str(r[11] or ""),
                    ]
                ).lower()
                if norm_search not in haystack:
                    continue

            items.append(
                {
                    "ticket_id": tid,
                    "customer_id": cid,
                    "customer_name": cust_name,
                    "customer_tier": tier,
                    "order_id": oid,
                    "order_amount_cents": int(r[5]) if r[5] is not None else None,
                    "order_currency": r[6] or "USD",
                    "primary_image_slug": slugs.get(str(oid)) if oid else None,
                    "subject": subject,
                    "status": r[8] or "OPEN",
                    "queue": r[9] or "inbox",
                    "priority": r[10] or "normal",
                    "category": r[11] or "general",
                    "owner_kind": r[12] or "UNASSIGNED",
                    "owner_id": r[13],
                    "run_tag": r[14],
                    "run_id": r[15],
                    "updated_at": _ts_iso(r[16]),
                    "step_id": r[17],
                    "control_state": str(r[18]),
                    "active_work_id": r[19],
                    "assigned_human": r[20],
                    "version": int(r[21]),
                    "archived": bool(r[22]),
                    "quarantined": is_q,
                    "incident_id": inc_id,
                }
            )

        total = len(items)
        page = items[offset : offset + clamped_limit]
        has_more = (offset + clamped_limit) < total
        next_cursor = str(offset + clamped_limit) if has_more else None
        return {
            "cases": page,
            "has_more": has_more,
            "next_cursor": next_cursor,
            "total": total,
        }

    def get_case(self, ticket_id: str) -> dict[str, Any]:
        with self.db.snapshot(multi_use=True) as snap:
            t_rows = list(
                snap.execute_sql(
                    "SELECT TicketId, CustomerId, OrderId, Subject, Body, Status, Resolution, "
                    "Queue, Priority, Category, OwnerKind, OwnerId, RunTag, "
                    "COALESCE(UpdatedAt, RetconCommitTs), RetconStepId "
                    "FROM Tickets WHERE TicketId = @tid",
                    params={"tid": ticket_id},
                    param_types={"tid": param_types.STRING},
                )
            )
            if not t_rows:
                raise NotFoundError(f"Case {ticket_id!r} not found")
            tr = t_rows[0]
            cid = str(tr[1] or "")
            oid = tr[2]

            cust_row = None
            if cid:
                c_rows = list(
                    snap.execute_sql(
                        "SELECT CustomerId, Name, Email, Tier, Notes, RetconStepId "
                        "FROM Customers WHERE CustomerId = @cid",
                        params={"cid": cid},
                        param_types={"cid": param_types.STRING},
                    )
                )
                cust_row = c_rows[0] if c_rows else None

            order_row = None
            order_items_rows: list[Any] = []
            ship_rows: list[Any] = []
            if oid:
                o_rows = list(
                    snap.execute_sql(
                        "SELECT OrderId, CustomerId, AmountCents, DiscountPct, Status, Currency, "
                        "Carrier, TrackingNumber, OrderedAt, DeliveredAt, RetconStepId "
                        "FROM Orders WHERE OrderId = @oid",
                        params={"oid": oid},
                        param_types={"oid": param_types.STRING},
                    )
                )
                order_row = o_rows[0] if o_rows else None
                order_items_rows = list(
                    snap.execute_sql(
                        "SELECT OrderId, ItemId, Sku, Title, Variant, Quantity, UnitPriceCents, "
                        "Currency, ImageSlug, PackedQuantity "
                        "FROM OrderItems WHERE OrderId = @oid ORDER BY ItemId",
                        params={"oid": oid},
                        param_types={"oid": param_types.STRING},
                    )
                )
                ship_rows = list(
                    snap.execute_sql(
                        "SELECT EventId, OrderId, Status, Location, Summary, OccurredAt "
                        "FROM ShipmentEvents@{FORCE_INDEX=ShipmentEventsByOrder} "
                        "WHERE OrderId = @oid ORDER BY OccurredAt ASC, EventId ASC",
                        params={"oid": oid},
                        param_types={"oid": param_types.STRING},
                    )
                )

            msg_rows = list(
                snap.execute_sql(
                    "SELECT MessageId, TicketId, AuthorKind, AuthorId, AuthorName, Visibility, "
                    "Body, CitedFacts, COALESCE(CreatedAt, RetconCommitTs) AS EffTs, RetconStepId "
                    "FROM CaseMessages@{FORCE_INDEX=CaseMessagesByTicket} "
                    "WHERE TicketId = @tid ORDER BY EffTs ASC, MessageId ASC",
                    params={"tid": ticket_id},
                    param_types={"tid": param_types.STRING},
                )
            )

            refund_rows: list[Any] = []
            if oid:
                refund_rows = list(
                    snap.execute_sql(
                        "SELECT RefundId, OrderId, CustomerId, AmountCents, Status, RetconStepId "
                        "FROM Refunds WHERE OrderId = @oid OR CustomerId = @cid",
                        params={"oid": oid, "cid": cid},
                        param_types={"oid": param_types.STRING, "cid": param_types.STRING},
                    )
                )
            elif cid:
                refund_rows = list(
                    snap.execute_sql(
                        "SELECT RefundId, OrderId, CustomerId, AmountCents, Status, RetconStepId "
                        "FROM Refunds@{FORCE_INDEX=RefundsByCustomer} WHERE CustomerId = @cid",
                        params={"cid": cid},
                        param_types={"cid": param_types.STRING},
                    )
                )

            payment_rows: list[Any] = []
            fulfillment_rows: list[Any] = []
            if oid:
                payment_rows = list(
                    snap.execute_sql(
                        "SELECT PaymentId, OrderId, CustomerId, Kind, AmountCents, Currency, "
                        "Status, CreatedAt, RetconStepId "
                        "FROM Payments@{FORCE_INDEX=PaymentsByOrder} "
                        "WHERE OrderId = @oid ORDER BY CreatedAt ASC, PaymentId ASC",
                        params={"oid": oid},
                        param_types={"oid": param_types.STRING},
                    )
                )
                fulfillment_rows = list(
                    snap.execute_sql(
                        "SELECT FulfillmentId, OrderId, ItemId, TicketId, Kind, Sku, Variant, "
                        "Status, COALESCE(CreatedAt, RetconCommitTs) AS EffTs, RetconStepId "
                        "FROM Fulfillments@{FORCE_INDEX=FulfillmentsByOrder} "
                        "WHERE OrderId = @oid ORDER BY EffTs ASC, FulfillmentId ASC",
                        params={"oid": oid},
                        param_types={"oid": param_types.STRING},
                    )
                )

            loyalty_rows: list[Any] = []
            if cid:
                loyalty_rows = list(
                    snap.execute_sql(
                        "SELECT EntryId, CustomerId, OrderId, Kind, Points, Note, "
                        "COALESCE(CreatedAt, RetconCommitTs) AS EffTs, RetconStepId "
                        "FROM LoyaltyLedger@{FORCE_INDEX=LoyaltyLedgerByCustomer} "
                        "WHERE CustomerId = @cid ORDER BY EffTs ASC, EntryId ASC",
                        params={"cid": cid},
                        param_types={"cid": param_types.STRING},
                    )
                )

            cc_rows = list(
                snap.execute_sql(
                    "SELECT TicketId, RunId, Version, ControlState, ActiveWorkId, AssignedHuman, "
                    "MaxModelAttempts, UsedModelAttempts, Archived, UpdatedAt "
                    "FROM portal.CaseControl WHERE TicketId = @tid",
                    params={"tid": ticket_id},
                    param_types={"tid": param_types.STRING},
                )
            )
            work_rows = list(
                snap.execute_sql(
                    f"SELECT {_WORK_SELECT_COLS} "
                    "FROM portal.WorkItems@{FORCE_INDEX=`portal.WorkItemsByTicket`} "
                    "WHERE TicketId = @tid ORDER BY CreatedAt ASC, WorkId ASC",
                    params={"tid": ticket_id},
                    param_types={"tid": param_types.STRING},
                )
            )

            related_rows: list[Any] = []
            if cid:
                related_rows = list(
                    snap.execute_sql(
                        "SELECT TicketId, Subject, Status, Queue, Priority, Category, OrderId, "
                        "OwnerKind, OwnerId, RunTag, COALESCE(UpdatedAt, RetconCommitTs) AS EffTs, "
                        "RetconStepId "
                        "FROM Tickets@{FORCE_INDEX=TicketsByCustomer} "
                        "WHERE CustomerId = @cid AND TicketId != @tid "
                        "ORDER BY EffTs DESC LIMIT 10",
                        params={"cid": cid, "tid": ticket_id},
                        param_types={"cid": param_types.STRING, "tid": param_types.STRING},
                    )
                )

            # Active quarantine lookup for ticket, customer, messages, refunds,
            # payments, loyalty ledger, fulfillments, and related tickets.
            pairs: list[tuple[str, str]] = [("Tickets", encode_row_key([ticket_id]))]
            if cid:
                pairs.append(("Customers", encode_row_key([cid])))
            for mr in msg_rows:
                pairs.append(("CaseMessages", encode_row_key([str(mr[0])])))
            for rr in refund_rows:
                pairs.append(("Refunds", encode_row_key([str(rr[0])])))
            for pr in payment_rows:
                pairs.append(("Payments", encode_row_key([str(pr[0])])))
            for lr in loyalty_rows:
                pairs.append(("LoyaltyLedger", encode_row_key([str(lr[0])])))
            for fr in fulfillment_rows:
                pairs.append(("Fulfillments", encode_row_key([str(fr[0])])))
            for rel in related_rows:
                pairs.append(("Tickets", encode_row_key([str(rel[0])])))
            quarantines = _load_active_quarantines(snap, pairs)

            incident_ids = sorted(
                {q["incident_id"] for q in quarantines.values() if q.get("incident_id")}
            )
            incidents: list[dict[str, Any]] = []
            if incident_ids:
                inc_rows = list(
                    snap.execute_sql(
                        "SELECT IncidentId, FlaggedStepId, Phase, Reason, CreatedAt, "
                        "ContainedAt, ResolvedAt "
                        f"FROM {TABLE_INCIDENTS} WHERE IncidentId IN UNNEST(@ids)",
                        params={"ids": incident_ids},
                        param_types={"ids": param_types.Array(param_types.STRING)},
                    )
                )
                for ir in inc_rows:
                    incidents.append(
                        {
                            "incident_id": str(ir[0]),
                            "flagged_step_id": str(ir[1]),
                            "phase": str(ir[2]),
                            "reason": ir[3],
                            "created_at": _ts_iso(ir[4]),
                            "contained_at": _ts_iso(ir[5]),
                            "resolved_at": _ts_iso(ir[6]),
                        }
                    )

        q_ticket = quarantines.get(("Tickets", encode_row_key([ticket_id])))
        q_cust = quarantines.get(("Customers", encode_row_key([cid]))) if cid else None
        is_case_q = q_ticket is not None or q_cust is not None
        case_inc = (q_ticket or q_cust or {}).get("incident_id")

        control = None
        if cc_rows:
            cc = cc_rows[0]
            control = {
                "ticket_id": str(cc[0]),
                "run_id": cc[1],
                "version": int(cc[2]),
                "control_state": str(cc[3]),
                "active_work_id": cc[4],
                "assigned_human": cc[5],
                "max_model_attempts": int(cc[6]),
                "used_model_attempts": int(cc[7]),
                "archived": bool(cc[8]),
                "updated_at": _ts_iso(cc[9]),
            }

        customer = None
        if cust_row is not None:
            customer = {
                "customer_id": str(cust_row[0]),
                "name": str(cust_row[1] or ""),
                "email": str(cust_row[2] or ""),
                "tier": QUARANTINED_TIER_PLACEHOLDER
                if q_cust is not None
                else str(cust_row[3] or "STANDARD"),
                "notes": QUARANTINE_PLACEHOLDER if q_cust is not None else str(cust_row[4] or ""),
                "step_id": cust_row[5],
                "quarantined": q_cust is not None,
                "incident_id": q_cust["incident_id"] if q_cust is not None else None,
            }

        items = [
            {
                "order_id": str(ir[0]),
                "item_id": str(ir[1]),
                "sku": ir[2],
                "title": ir[3],
                "variant": ir[4],
                "quantity": int(ir[5] or 1),
                "packed_quantity": int(ir[9]) if ir[9] is not None else None,
                "unit_price_cents": int(ir[6] or 0),
                "currency": ir[7] or "USD",
                "image_slug": ir[8],
            }
            for ir in order_items_rows
        ]
        order = None
        if order_row is not None:
            order = {
                "order_id": str(order_row[0]),
                "customer_id": order_row[1],
                "amount_cents": int(order_row[2] or 0),
                "discount_pct": int(order_row[3] or 0),
                "status": order_row[4],
                "currency": order_row[5] or "USD",
                "carrier": order_row[6],
                "tracking_number": order_row[7],
                "ordered_at": _ts_iso(order_row[8]),
                "delivered_at": _ts_iso(order_row[9]),
                "step_id": order_row[10],
            }

        shipment_events = [
            {
                "event_id": str(sr[0]),
                "order_id": str(sr[1]),
                "status": sr[2],
                "location": sr[3],
                "summary": sr[4],
                "occurred_at": _ts_iso(sr[5]),
            }
            for sr in ship_rows
        ]

        messages: list[dict[str, Any]] = []
        for mr in msg_rows:
            mid = str(mr[0])
            qm = quarantines.get(("CaseMessages", encode_row_key([mid])))
            raw_facts = _decode_json(mr[7], [])
            facts = [str(f) for f in raw_facts] if isinstance(raw_facts, list) else []
            messages.append(
                {
                    "message_id": mid,
                    "ticket_id": str(mr[1]),
                    "author_kind": mr[2],
                    "author_id": mr[3],
                    "author_name": mr[4],
                    "visibility": mr[5] or "thread",
                    "body": QUARANTINE_PLACEHOLDER if qm is not None else str(mr[6] or ""),
                    "cited_facts": [] if qm is not None else facts,
                    "created_at": _ts_iso(mr[8]),
                    "step_id": mr[9],
                    "quarantined": qm is not None,
                    "incident_id": qm["incident_id"] if qm is not None else None,
                }
            )

        refunds: list[dict[str, Any]] = []
        for rr in refund_rows:
            rid = str(rr[0])
            qr = quarantines.get(("Refunds", encode_row_key([rid])))
            refunds.append(
                {
                    "refund_id": rid,
                    "order_id": rr[1],
                    "customer_id": rr[2],
                    "amount_cents": int(rr[3] or 0),
                    "status": rr[4],
                    "step_id": rr[5],
                    "incident_id": qr["incident_id"] if qr is not None else None,
                    "quarantined": qr is not None,
                }
            )

        payments: list[dict[str, Any]] = []
        for pr in payment_rows:
            pid = str(pr[0])
            qp = quarantines.get(("Payments", encode_row_key([pid])))
            is_qp = qp is not None
            payments.append(
                {
                    "payment_id": pid,
                    "order_id": str(pr[1]),
                    "customer_id": pr[2],
                    "kind": None if is_qp else pr[3],
                    "amount_cents": 0 if is_qp else int(pr[4] or 0),
                    "currency": None if is_qp else (pr[5] or "USD"),
                    "status": QUARANTINED_TIER_PLACEHOLDER if is_qp else str(pr[6] or ""),
                    "created_at": None if is_qp else _ts_iso(pr[7]),
                    "step_id": pr[8],
                    "incident_id": qp["incident_id"] if qp is not None else None,
                    "quarantined": is_qp,
                }
            )

        loyalty_entries: list[dict[str, Any]] = []
        for lr in loyalty_rows:
            eid = str(lr[0])
            ql = quarantines.get(("LoyaltyLedger", encode_row_key([eid])))
            is_ql = ql is not None
            loyalty_entries.append(
                {
                    "entry_id": eid,
                    "customer_id": str(lr[1]),
                    "order_id": lr[2],
                    "kind": None if is_ql else lr[3],
                    "points": 0 if is_ql else int(lr[4] or 0),
                    "note": None if is_ql else lr[5],
                    "created_at": None if is_ql else _ts_iso(lr[6]),
                    "step_id": lr[7],
                    "incident_id": ql["incident_id"] if ql is not None else None,
                    "quarantined": is_ql,
                }
            )

        fulfillments: list[dict[str, Any]] = []
        for fr in fulfillment_rows:
            fid = str(fr[0])
            qf = quarantines.get(("Fulfillments", encode_row_key([fid])))
            is_qf = qf is not None
            fulfillments.append(
                {
                    "fulfillment_id": fid,
                    "order_id": str(fr[1]),
                    "item_id": fr[2],
                    "ticket_id": fr[3],
                    "kind": None if is_qf else fr[4],
                    "sku": None if is_qf else fr[5],
                    "variant": None if is_qf else fr[6],
                    "status": QUARANTINED_TIER_PLACEHOLDER if is_qf else str(fr[7] or ""),
                    "created_at": None if is_qf else _ts_iso(fr[8]),
                    "step_id": fr[9],
                    "incident_id": qf["incident_id"] if qf is not None else None,
                    "quarantined": is_qf,
                }
            )

        related_cases: list[dict[str, Any]] = []
        for rel in related_rows:
            rtid = str(rel[0])
            qrel = quarantines.get(("Tickets", encode_row_key([rtid]))) or q_cust
            related_cases.append(
                {
                    "ticket_id": rtid,
                    "customer_id": cid,
                    "customer_name": customer["name"] if customer else "Customer",
                    "customer_tier": customer["tier"] if customer else "STANDARD",
                    "order_id": rel[6],
                    "order_amount_cents": None,
                    "order_currency": "USD",
                    "primary_image_slug": None,
                    "subject": QUARANTINE_PLACEHOLDER if qrel is not None else str(rel[1] or ""),
                    "status": rel[2] or "OPEN",
                    "queue": rel[3] or "inbox",
                    "priority": rel[4] or "normal",
                    "category": rel[5] or "general",
                    "owner_kind": rel[7] or "UNASSIGNED",
                    "owner_id": rel[8],
                    "run_tag": rel[9],
                    "run_id": None,
                    "updated_at": _ts_iso(rel[10]),
                    "step_id": rel[11],
                    "control_state": "RESOLVED" if rel[2] == "RESOLVED" else "AI_ACTIVE",
                    "active_work_id": None,
                    "assigned_human": None,
                    "version": 1,
                    "archived": False,
                    "quarantined": qrel is not None,
                    "incident_id": qrel["incident_id"] if qrel is not None else None,
                }
            )

        case_detail = {
            "ticket_id": ticket_id,
            "customer_id": cid,
            "customer_name": customer["name"] if customer else "Customer",
            "customer_tier": customer["tier"] if customer else "STANDARD",
            "order_id": oid,
            "order_amount_cents": order["amount_cents"] if order else None,
            "order_currency": order["currency"] if order else "USD",
            "primary_image_slug": items[0]["image_slug"] if items else None,
            "subject": QUARANTINE_PLACEHOLDER if is_case_q else str(tr[3] or ""),
            "body": QUARANTINE_PLACEHOLDER if is_case_q else str(tr[4] or ""),
            "status": tr[5] or "OPEN",
            "resolution": QUARANTINE_PLACEHOLDER if q_ticket is not None else str(tr[6] or ""),
            "queue": tr[7] or "inbox",
            "priority": tr[8] or "normal",
            "category": tr[9] or "general",
            "owner_kind": tr[10] or "UNASSIGNED",
            "owner_id": tr[11],
            "run_tag": tr[12],
            "run_id": control["run_id"] if control else None,
            "updated_at": _ts_iso(tr[13]),
            "step_id": tr[14],
            "control_state": control["control_state"]
            if control
            else ("RESOLVED" if tr[5] == "RESOLVED" else "AI_ACTIVE"),
            "active_work_id": control["active_work_id"] if control else None,
            "assigned_human": control["assigned_human"] if control else None,
            "version": control["version"] if control else 1,
            "archived": control["archived"] if control else False,
            "quarantined": is_case_q,
            "incident_id": case_inc,
        }

        return {
            "case": case_detail,
            "customer": customer,
            "order": order,
            "items": items,
            "shipment_events": shipment_events,
            "messages": messages,
            "refunds": refunds,
            "payments": payments,
            "loyalty_entries": loyalty_entries,
            "fulfillments": fulfillments,
            "related_cases": related_cases,
            "work_items": [_row_to_work_item(wr) for wr in work_rows],
            "control": control,
            "quarantine": {
                "quarantined": bool(quarantines),
                "incident_id": case_inc or (incident_ids[0] if incident_ids else None),
                "rows": list(quarantines.values()),
                "incidents": incidents,
            },
        }

    def _worker_summary(self, snap: Any) -> dict[str, int]:
        rows = list(
            snap.execute_sql(
                "SELECT Status, Stage, COUNT(*) FROM portal.WorkItems "
                "WHERE Status IN ('QUEUED', 'CLAIMED', 'COMMITTING', 'PAUSED', 'THROTTLED', 'QUARANTINED') "
                "GROUP BY Status, Stage"
            )
        )
        queued = thinking = committing = paused = throttled = blocked = 0
        for status, _stage, cnt in rows:
            c = int(cnt)
            st = str(status)
            if st == "QUEUED":
                queued += c
            elif st == "CLAIMED":
                thinking += c
            elif st == "COMMITTING":
                committing += c
            elif st == "PAUSED":
                paused += c
            elif st == "THROTTLED":
                throttled += c
            elif st == "QUARANTINED":
                blocked += c

        now = _utcnow()
        slot_rows = list(
            snap.execute_sql(
                "SELECT COUNT(*) FROM portal.WorkerSlots "
                "WHERE WorkId IS NOT NULL AND (ExpiresAt IS NULL OR ExpiresAt > @now)",
                params={"now": now},
                param_types={"now": param_types.TIMESTAMP},
            )
        )
        active = int(slot_rows[0][0]) if slot_rows else 0
        ceiling = self.config.max_slots
        return {
            "ceiling": ceiling,
            "active": min(active, ceiling),
            "idle": max(0, ceiling - active),
            "queued": queued,
            "thinking": thinking,
            "committing": committing,
            "paused": paused,
            "throttled": throttled,
            "blocked": blocked,
        }

    def get_overview(self, *, actor: str = "") -> dict[str, Any]:
        with self.db.snapshot(multi_use=True) as snap:
            now = _utcnow()
            intake_enabled = self._is_intake_enabled(snap)
            workers = self._worker_summary(snap)

            t_rows = list(
                snap.execute_sql(
                    "SELECT t.TicketId, t.Status, t.Queue, t.OwnerKind, t.OwnerId, "
                    "c.Tier, cc.ControlState, cc.AssignedHuman "
                    "FROM Tickets t "
                    "LEFT JOIN Customers c ON c.CustomerId = t.CustomerId "
                    "LEFT JOIN portal.CaseControl cc ON cc.TicketId = t.TicketId "
                    "LEFT JOIN portal.Runs r ON r.RunId = COALESCE(cc.RunId, t.RunTag) "
                    "WHERE COALESCE(cc.Archived, r.Archived, FALSE) = FALSE"
                )
            )
            counts = {
                "all": len(t_rows),
                "needs_human": 0,
                "mine": 0,
                "vip": 0,
                "resolved": 0,
                "open": 0,
                "quarantined": 0,
            }
            norm_actor = actor.strip().lower()
            for _tid, status, queue, owner_kind, owner_id, tier, ctrl_state, assigned in t_rows:
                st = str(status or "OPEN")
                q = str(queue or "")
                cs = str(ctrl_state or "")
                if st == "RESOLVED" or q == "resolved":
                    counts["resolved"] += 1
                else:
                    counts["open"] += 1
                if (
                    q == "needs-human"
                    or st == "NEEDS_HUMAN"
                    or cs in {"TAKING_OVER", "QUARANTINED"}
                ):
                    counts["needs_human"] += 1
                if cs == "QUARANTINED":
                    counts["quarantined"] += 1
                if norm_actor and (
                    str(assigned or "").lower() == norm_actor
                    or (owner_kind == "HUMAN" and str(owner_id or "").lower() == norm_actor)
                ):
                    counts["mine"] += 1
                if q == "vip" or str(tier or "") in {"VIP", "VIP_LINKED"}:
                    counts["vip"] += 1

            run_rows = list(
                snap.execute_sql(
                    f"SELECT {_RUN_SELECT_COLS} FROM portal.Runs "
                    "WHERE Status IN ('RUNNING', 'DRAINING') ORDER BY StartedAt DESC"
                )
            )
            active_rids = [str(r[0]) for r in run_rows]
            wc_map = self._work_counts_by_run(snap, active_rids)
            active_runs = [_row_to_run(r, wc_map.get(str(r[0]))) for r in run_rows]
            budget = get_budget_snapshot(
                snap,
                day_max=self.config.daily_budget,
                case_max=self.config.case_budget,
                rush_max=self.config.rush_budget,
                vip_max=self.config.vip_budget,
                active_run_ids=active_rids,
                now=now,
            )

        return {
            "as_of": _ts_iso(now),
            "intake_enabled": intake_enabled,
            "counts": counts,
            "workers": workers,
            "active_run": active_runs[0] if active_runs else None,
            "active_runs": active_runs,
            "budget": budget,
        }

    def list_agents(self) -> dict[str, Any]:
        with self.db.snapshot(multi_use=True) as snap:
            now = _utcnow()
            summary = self._worker_summary(snap)
            slot_rows = list(
                snap.execute_sql(
                    "SELECT s.SlotId, s.WorkId, s.AgentId, s.Role, s.TicketId, "
                    "w.Stage, s.AcquiredAt, s.ExpiresAt "
                    "FROM portal.WorkerSlots s "
                    "LEFT JOIN portal.WorkItems w ON w.WorkId = s.WorkId "
                    "ORDER BY s.SlotId ASC"
                )
            )
            slots: list[dict[str, Any]] = []
            for sid, wid, aid, role, tid, stage, acq, exp in slot_rows:
                busy = wid is not None and (exp is None or exp > now)
                slots.append(
                    {
                        "slot_id": int(sid),
                        "status": "busy" if busy else "idle",
                        "work_id": str(wid) if busy else None,
                        "agent_id": aid if busy else None,
                        "role": role if busy else None,
                        "ticket_id": tid if busy else None,
                        "stage": (stage or "running") if busy else "idle",
                        "acquired_at": _ts_iso(acq) if busy else None,
                        "expires_at": _ts_iso(exp) if busy else None,
                    }
                )
            recent_rows = list(
                snap.execute_sql(
                    f"SELECT {_WORK_SELECT_COLS} FROM portal.WorkItems "
                    "ORDER BY UpdatedAt DESC, WorkId DESC LIMIT 40"
                )
            )
        return {
            "as_of": _ts_iso(now),
            **summary,
            "slots": slots,
            "recent_work": [_row_to_work_item(r) for r in recent_rows],
        }

    def list_activity(
        self,
        *,
        after_ts: str | None = None,
        after_id: str | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        clamped = max(1, min(200, int(limit)))
        with self.db.snapshot() as snap:
            now = _utcnow()
            if after_ts:
                ts_val = parse_timestamp_rfc3339(after_ts)
                aid_val = after_id or ""
                rows = list(
                    snap.execute_sql(
                        "SELECT EventId, SeqTs, Kind, TicketId, RunId, AgentId, StepId, "
                        "IncidentId, Summary, Meta "
                        "FROM portal.ActivityEvents "
                        "WHERE SeqTs > @ts OR (SeqTs = @ts AND EventId > @aid) "
                        "ORDER BY SeqTs ASC, EventId ASC LIMIT @lim",
                        params={"ts": ts_val, "aid": aid_val, "lim": clamped},
                        param_types={
                            "ts": param_types.TIMESTAMP,
                            "aid": param_types.STRING,
                            "lim": param_types.INT64,
                        },
                    )
                )
            else:
                rows = list(
                    snap.execute_sql(
                        "SELECT EventId, SeqTs, Kind, TicketId, RunId, AgentId, StepId, "
                        "IncidentId, Summary, Meta "
                        "FROM portal.ActivityEvents@{FORCE_INDEX=`portal.ActivityBySeq`} "
                        "ORDER BY SeqTs DESC, EventId DESC LIMIT @lim",
                        params={"lim": clamped},
                        param_types={"lim": param_types.INT64},
                    )
                )
        events = [
            {
                "event_id": str(r[0]),
                "seq_ts": _ts_iso(r[1]),
                "kind": str(r[2]),
                "ticket_id": r[3],
                "run_id": r[4],
                "agent_id": r[5],
                "step_id": r[6],
                "incident_id": r[7],
                "summary": r[8] or "",
                "meta": _decode_json(r[9], {}),
            }
            for r in rows
        ]
        return {"as_of": _ts_iso(now), "events": events}

    def list_runs(self, *, include_archived: bool = False) -> dict[str, Any]:
        with self.db.snapshot(multi_use=True) as snap:
            now = _utcnow()
            where = "" if include_archived else "WHERE Archived = FALSE"
            rows = list(
                snap.execute_sql(
                    f"SELECT {_RUN_SELECT_COLS} FROM portal.Runs {where} "
                    "ORDER BY StartedAt DESC LIMIT 50"
                )
            )
            rids = [str(r[0]) for r in rows]
            wc_map = self._work_counts_by_run(snap, rids)
            active_rids = [str(r[0]) for r in rows if str(r[2]) in {"RUNNING", "DRAINING"}]
            budget = get_budget_snapshot(
                snap,
                day_max=self.config.daily_budget,
                case_max=self.config.case_budget,
                rush_max=self.config.rush_budget,
                vip_max=self.config.vip_budget,
                active_run_ids=active_rids,
                now=now,
            )
        return {
            "as_of": _ts_iso(now),
            "runs": [_row_to_run(r, wc_map.get(str(r[0]))) for r in rows],
            "budget": budget,
        }

    def list_orders(self, *, limit: int = 50) -> dict[str, Any]:
        clamped = max(1, min(100, int(limit)))
        with self.db.snapshot(multi_use=True) as snap:
            rows = list(
                snap.execute_sql(
                    "SELECT o.OrderId, o.CustomerId, o.AmountCents, o.DiscountPct, o.Status, "
                    "o.Currency, o.Carrier, o.TrackingNumber, o.OrderedAt, o.DeliveredAt, "
                    "o.RetconStepId, c.Name, c.Tier "
                    "FROM Orders o LEFT JOIN Customers c ON c.CustomerId = o.CustomerId "
                    "WHERE o.OrderId LIKE 'ord-base-%' "
                    "ORDER BY o.OrderId ASC LIMIT @lim",
                    params={"lim": clamped},
                    param_types={"lim": param_types.INT64},
                )
            )
            oids = [str(r[0]) for r in rows]
            items_by_order: dict[str, list[dict[str, Any]]] = {}
            if oids:
                i_rows = list(
                    snap.execute_sql(
                        "SELECT OrderId, ItemId, Sku, Title, Variant, Quantity, UnitPriceCents, "
                        "Currency, ImageSlug, PackedQuantity FROM OrderItems "
                        "WHERE OrderId IN UNNEST(@oids) ORDER BY OrderId, ItemId",
                        params={"oids": oids},
                        param_types={"oids": param_types.Array(param_types.STRING)},
                    )
                )
                for ir in i_rows:
                    items_by_order.setdefault(str(ir[0]), []).append(
                        {
                            "order_id": str(ir[0]),
                            "item_id": str(ir[1]),
                            "sku": ir[2],
                            "title": ir[3],
                            "variant": ir[4],
                            "quantity": int(ir[5] or 1),
                            "packed_quantity": int(ir[9]) if ir[9] is not None else None,
                            "unit_price_cents": int(ir[6] or 0),
                            "currency": ir[7] or "USD",
                            "image_slug": ir[8],
                        }
                    )
        orders: list[dict[str, Any]] = []
        for r in rows:
            oid = str(r[0])
            o_items = items_by_order.get(oid, [])
            orders.append(
                {
                    "order_id": oid,
                    "customer_id": r[1],
                    "customer_name": str(r[11] or "Customer"),
                    "customer_tier": str(r[12] or "STANDARD"),
                    "amount_cents": int(r[2] or 0),
                    "discount_pct": int(r[3] or 0),
                    "status": r[4],
                    "currency": r[5] or "USD",
                    "carrier": r[6],
                    "tracking_number": r[7],
                    "ordered_at": _ts_iso(r[8]),
                    "delivered_at": _ts_iso(r[9]),
                    "step_id": r[10],
                    "items": o_items,
                    "primary_image_slug": o_items[0]["image_slug"] if o_items else None,
                }
            )
        return {"orders": orders}

    # ------------------------------------------------------------------
    # Worker coordination (transactional, lease-fenced, 20-slot ceiling)
    # ------------------------------------------------------------------

    def claim_work(self, work_id: str, worker_instance: str) -> dict[str, Any]:
        """Atomically claim a queued/paused/expired work item and acquire a worker slot."""

        def _txn(txn: Any) -> dict[str, Any]:
            now = _db_now(txn)
            rows = list(
                txn.execute_sql(
                    "SELECT WorkId, RunId, TicketId, Role, AgentId, ConvRunId, Status, HandoffId, "
                    "DependsOnWorkIds, PauseAfterRead, ReleaseRequested, PayloadRef, LeaseExpiresAt, "
                    "SlotId, TurnId, StepId, Stage, AttemptCount, MaxAttempts, StartedAt "
                    "FROM portal.WorkItems WHERE WorkId = @wid",
                    params={"wid": work_id},
                    param_types={"wid": param_types.STRING},
                )
            )
            if not rows:
                return {"action": "skip", "reason": "not_found", "claim": None}

            (
                _wid,
                run_id,
                ticket_id,
                role,
                agent_id,
                conv_run_id,
                status,
                handoff_id,
                deps_raw,
                pause_after_read,
                release_requested,
                payload_raw,
                lease_expires_at,
                prev_slot_id,
                turn_id,
                step_id,
                _stage,
                attempt_count,
                max_attempts,
                started_at,
            ) = rows[0]

            st = str(status)
            if st in TERMINAL_WORK_STATUSES:
                return {"action": "skip", "reason": "terminal", "claim": None}

            is_resume_paused = st == "PAUSED" and bool(release_requested)
            if st == "PAUSED" and not is_resume_paused:
                return {"action": "skip", "reason": "paused_waiting_release", "claim": None}

            is_reconcile = st == "COMMITTING" and bool(turn_id)

            if run_id and not is_resume_paused and not is_reconcile:
                r_row = self._get_run_row(txn, str(run_id))
                if r_row is not None:
                    r_status = str(r_row[2])
                    r_exp = r_row[10]
                    if r_status in {"STOPPED", "EXPIRED", "CANCELLED", "REJECTED"} or (
                        r_status == "RUNNING" and r_exp is not None and r_exp <= now
                    ):
                        txn.update(
                            "portal.WorkItems",
                            columns=["WorkId", "Status", "Stage", "FinishedAt", "UpdatedAt"],
                            values=[[work_id, "STOPPED", "stopped", now, spanner.COMMIT_TIMESTAMP]],
                        )
                        self._free_slot_in_txn(txn, prev_slot_id, work_id)
                        return {"action": "skip", "reason": "run_stopped", "claim": None}
                    if r_status == "DRAINING" and st == "QUEUED":
                        txn.update(
                            "portal.WorkItems",
                            columns=["WorkId", "Status", "Stage", "FinishedAt", "UpdatedAt"],
                            values=[
                                [work_id, "CANCELLED", "cancelled", now, spanner.COMMIT_TIMESTAMP]
                            ],
                        )
                        return {"action": "skip", "reason": "run_draining", "claim": None}

            if not is_reconcile and has_case_lock(txn, str(ticket_id)):
                return {"action": "retry_later", "reason": "case_reserved", "claim": None}

            if st == "QUEUED":
                cc_rows = list(
                    txn.execute_sql(
                        "SELECT ControlState FROM portal.CaseControl WHERE TicketId = @tid",
                        params={"tid": str(ticket_id)},
                        param_types={"tid": param_types.STRING},
                    )
                )
                if cc_rows and str(cc_rows[0][0]) in {"TAKING_OVER", "HUMAN_OWNED", "RESOLVED"}:
                    txn.update(
                        "portal.WorkItems",
                        columns=["WorkId", "Status", "Stage", "FinishedAt", "UpdatedAt"],
                        values=[[work_id, "CANCELLED", "cancelled", now, spanner.COMMIT_TIMESTAMP]],
                    )
                    return {"action": "skip", "reason": "human_owned", "claim": None}

            deps = _decode_json(deps_raw, [])
            if isinstance(deps, list) and deps:
                dep_ids = [str(d) for d in deps]
                dep_rows = list(
                    txn.execute_sql(
                        "SELECT WorkId, Status FROM portal.WorkItems WHERE WorkId IN UNNEST(@ids)",
                        params={"ids": dep_ids},
                        param_types={"ids": param_types.Array(param_types.STRING)},
                    )
                )
                dep_map = {str(r[0]): str(r[1]) for r in dep_rows}
                for did in dep_ids:
                    dst = dep_map.get(did)
                    if dst in TERMINAL_WORK_STATUSES and dst != "COMPLETED":
                        txn.update(
                            "portal.WorkItems",
                            columns=["WorkId", "Status", "Stage", "FinishedAt", "UpdatedAt"],
                            values=[
                                [work_id, "CANCELLED", "cancelled", now, spanner.COMMIT_TIMESTAMP]
                            ],
                        )
                        return {"action": "skip", "reason": "dependency_failed", "claim": None}
                    if dst != "COMPLETED":
                        return {"action": "skip", "reason": "waiting_dependency", "claim": None}

            if (
                st in {"CLAIMED", "COMMITTING"}
                and lease_expires_at is not None
                and lease_expires_at > now
            ):
                return {"action": "skip", "reason": "already_leased", "claim": None}

            # Acquire a free or expired worker slot (1..max_slots).
            slot_rows = list(
                txn.execute_sql(
                    "SELECT SlotId, WorkId, ExpiresAt FROM portal.WorkerSlots ORDER BY SlotId ASC"
                )
            )
            chosen_slot: int | None = None
            for sid, s_wid, s_exp in slot_rows:
                if s_wid is None or s_wid == work_id or (s_exp is not None and s_exp <= now):
                    chosen_slot = int(sid)
                    break
            if chosen_slot is None:
                return {"action": "retry_later", "reason": "slots_full", "claim": None}

            if prev_slot_id is not None and int(prev_slot_id) != chosen_slot:
                self._free_slot_in_txn(txn, int(prev_slot_id), work_id)

            lease_token = uuid.uuid4().hex
            new_expires = now + datetime.timedelta(seconds=self.config.lease_seconds)

            if is_resume_paused:
                action = "resume_paused"
                new_status = "COMMITTING"
                new_stage = "resuming"
                new_attempts = int(attempt_count)
            elif is_reconcile:
                action = "reconcile_commit"
                new_status = "COMMITTING"
                new_stage = "committing"
                new_attempts = int(attempt_count)
            else:
                if int(attempt_count) >= int(max_attempts):
                    txn.update(
                        "portal.WorkItems",
                        columns=["WorkId", "Status", "Stage", "FinishedAt", "UpdatedAt"],
                        values=[[work_id, "FAILED", "failed", now, spanner.COMMIT_TIMESTAMP]],
                    )
                    return {"action": "skip", "reason": "max_attempts_reached", "claim": None}
                action = "run"
                new_status = "CLAIMED"
                new_stage = "reading"
                new_attempts = int(attempt_count) + 1

            txn.update(
                "portal.WorkerSlots",
                columns=[
                    "SlotId",
                    "WorkId",
                    "LeaseToken",
                    "LeaseOwner",
                    "AgentId",
                    "Role",
                    "TicketId",
                    "AcquiredAt",
                    "ExpiresAt",
                    "UpdatedAt",
                ],
                values=[
                    [
                        chosen_slot,
                        work_id,
                        lease_token,
                        worker_instance[:128],
                        str(agent_id),
                        str(role),
                        str(ticket_id),
                        now,
                        new_expires,
                        spanner.COMMIT_TIMESTAMP,
                    ]
                ],
            )
            txn.update(
                "portal.WorkItems",
                columns=[
                    "WorkId",
                    "Status",
                    "Stage",
                    "LeaseOwner",
                    "LeaseToken",
                    "LeaseExpiresAt",
                    "SlotId",
                    "AttemptCount",
                    "StartedAt",
                    "UpdatedAt",
                ],
                values=[
                    [
                        work_id,
                        new_status,
                        new_stage,
                        worker_instance[:128],
                        lease_token,
                        new_expires,
                        chosen_slot,
                        new_attempts,
                        started_at if started_at is not None else now,
                        spanner.COMMIT_TIMESTAMP,
                    ]
                ],
            )
            cc_rows = list(
                txn.execute_sql(
                    "SELECT ControlState FROM portal.CaseControl WHERE TicketId = @tid",
                    params={"tid": str(ticket_id)},
                    param_types={"tid": param_types.STRING},
                )
            )
            if cc_rows and str(cc_rows[0][0]) == "AI_ACTIVE":
                txn.update(
                    "portal.CaseControl",
                    columns=["TicketId", "ActiveWorkId", "UpdatedAt"],
                    values=[[str(ticket_id), work_id, spanner.COMMIT_TIMESTAMP]],
                )

            payload_ref = _decode_json(payload_raw, {})
            if not isinstance(payload_ref, dict):
                payload_ref = {}
            return {
                "action": action,
                "reason": None,
                "claim": {
                    "work_id": work_id,
                    "run_id": run_id,
                    "ticket_id": str(ticket_id),
                    "role": str(role),
                    "agent_id": str(agent_id),
                    "conv_run_id": str(conv_run_id),
                    "handoff_id": handoff_id,
                    "turn_id": turn_id,
                    "step_id": step_id,
                    "stage": new_stage,
                    "lease_token": lease_token,
                    "slot_id": chosen_slot,
                    "pause_after_read": bool(pause_after_read),
                    "payload_ref": payload_ref,
                    "attempt_count": new_attempts,
                },
            }

        return self.db.run_in_transaction(_txn)

    def heartbeat(self, work_id: str, lease_token: str) -> dict[str, Any]:
        def _txn(txn: Any) -> dict[str, Any]:
            rows = list(
                txn.execute_sql(
                    "SELECT Status, LeaseToken, SlotId FROM portal.WorkItems WHERE WorkId = @wid",
                    params={"wid": work_id},
                    param_types={"wid": param_types.STRING},
                )
            )
            if (
                not rows
                or rows[0][1] != lease_token
                or str(rows[0][0]) not in {"CLAIMED", "COMMITTING"}
            ):
                return {"ok": False}
            now = _db_now(txn)
            new_exp = now + datetime.timedelta(seconds=self.config.lease_seconds)
            txn.update(
                "portal.WorkItems",
                columns=["WorkId", "LeaseExpiresAt", "UpdatedAt"],
                values=[[work_id, new_exp, spanner.COMMIT_TIMESTAMP]],
            )
            if rows[0][2] is not None:
                txn.update(
                    "portal.WorkerSlots",
                    columns=["SlotId", "ExpiresAt", "UpdatedAt"],
                    values=[[int(rows[0][2]), new_exp, spanner.COMMIT_TIMESTAMP]],
                )
            return {"ok": True}

        return self.db.run_in_transaction(_txn)

    def bind_turn(self, work_id: str, lease_token: str, turn_id: str) -> dict[str, Any]:
        def _txn(txn: Any) -> dict[str, Any]:
            rows = list(
                txn.execute_sql(
                    "SELECT LeaseToken FROM portal.WorkItems WHERE WorkId = @wid",
                    params={"wid": work_id},
                    param_types={"wid": param_types.STRING},
                )
            )
            if not rows or rows[0][0] != lease_token:
                return {"ok": False}
            txn.update(
                "portal.WorkItems",
                columns=["WorkId", "TurnId", "Stage", "UpdatedAt"],
                values=[[work_id, turn_id[:64], "thinking", spanner.COMMIT_TIMESTAMP]],
            )
            return {"ok": True}

        return self.db.run_in_transaction(_txn)

    def reserve_model_attempt(
        self, work_id: str, lease_token: str, kind: str = "generate"
    ) -> dict[str, Any]:
        del kind
        limits = {
            "max_output_tokens": self.config.max_output_tokens,
            "max_prompt_chars": self.config.max_prompt_chars,
        }

        def _txn(txn: Any) -> dict[str, Any]:
            now = _db_now(txn)
            rows = list(
                txn.execute_sql(
                    "SELECT RunId, TicketId, LeaseToken, LeaseExpiresAt "
                    "FROM portal.WorkItems WHERE WorkId = @wid",
                    params={"wid": work_id},
                    param_types={"wid": param_types.STRING},
                )
            )
            if not rows or rows[0][2] != lease_token:
                return {
                    "allowed": False,
                    "reason": "lease_lost",
                    "remaining": {"day": 0, "run": None, "case": 0},
                    "limits": limits,
                }
            run_id, ticket_id = rows[0][0], str(rows[0][1])
            if has_case_lock(txn, ticket_id):
                return {
                    "allowed": False,
                    "reason": "case_reserved",
                    "remaining": {"day": 0, "run": None, "case": 0},
                    "limits": limits,
                }

            run_max: int | None = None
            run_used = 0
            if run_id:
                r_row = self._get_run_row(txn, str(run_id))
                if r_row is None or str(r_row[2]) != "RUNNING":
                    return {
                        "allowed": False,
                        "reason": "run_stopped",
                        "remaining": {"day": 0, "run": 0, "case": 0},
                        "limits": limits,
                    }
                if r_row[10] is not None and r_row[10] <= now:
                    return {
                        "allowed": False,
                        "reason": "run_stopped",
                        "remaining": {"day": 0, "run": 0, "case": 0},
                        "limits": limits,
                    }
                run_max = int(r_row[6] or 0)
                run_used = int(r_row[7] or 0)

            cc_rows = list(
                txn.execute_sql(
                    "SELECT ControlState, MaxModelAttempts, UsedModelAttempts "
                    "FROM portal.CaseControl WHERE TicketId = @tid",
                    params={"tid": ticket_id},
                    param_types={"tid": param_types.STRING},
                )
            )
            case_max = self.config.case_budget
            case_used = 0
            if cc_rows:
                c_state = str(cc_rows[0][0])
                if c_state in {"TAKING_OVER", "HUMAN_OWNED", "RESOLVED"}:
                    return {
                        "allowed": False,
                        "reason": "taking_over",
                        "remaining": {"day": 0, "run": None, "case": 0},
                        "limits": limits,
                    }
                case_max = int(cc_rows[0][1])
                case_used = int(cc_rows[0][2])

            allowed, remaining = reserve_attempt_in_txn(
                txn,
                day_key=day_scope_key(now),
                day_max=self.config.daily_budget,
                case_key=case_scope_key(ticket_id),
                case_max=case_max,
                run_key=run_scope_key(str(run_id)) if run_id else None,
                run_max=run_max,
            )
            if not allowed:
                return {
                    "allowed": False,
                    "reason": "budget_exhausted",
                    "remaining": remaining,
                    "limits": limits,
                }

            if run_id:
                txn.update(
                    "portal.Runs",
                    columns=["RunId", "UsedModelAttempts", "UpdatedAt"],
                    values=[[str(run_id), run_used + 1, spanner.COMMIT_TIMESTAMP]],
                )
            if cc_rows:
                txn.update(
                    "portal.CaseControl",
                    columns=["TicketId", "UsedModelAttempts", "UpdatedAt"],
                    values=[[ticket_id, case_used + 1, spanner.COMMIT_TIMESTAMP]],
                )
            return {
                "allowed": True,
                "reason": None,
                "remaining": remaining,
                "limits": limits,
            }

        return self.db.run_in_transaction(_txn)

    def record_usage(
        self,
        work_id: str,
        lease_token: str,
        *,
        input_tokens: int,
        output_tokens: int,
        throttled: bool = False,
        failed: bool = False,
    ) -> dict[str, Any]:
        def _txn(txn: Any) -> dict[str, Any]:
            rows = list(
                txn.execute_sql(
                    "SELECT RunId, TicketId, LeaseToken FROM portal.WorkItems WHERE WorkId = @wid",
                    params={"wid": work_id},
                    param_types={"wid": param_types.STRING},
                )
            )
            if not rows or rows[0][2] != lease_token:
                return {"ok": False}
            now = _db_now(txn)
            keys = [day_scope_key(now), case_scope_key(str(rows[0][1]))]
            if rows[0][0]:
                keys.append(run_scope_key(str(rows[0][0])))
            record_usage_in_txn(
                txn,
                scope_keys=keys,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                throttled=throttled,
                failed=failed,
            )
            return {"ok": True}

        return self.db.run_in_transaction(_txn)

    def assert_active(self, work_id: str, lease_token: str) -> dict[str, Any]:
        with self.db.snapshot(multi_use=True) as snap:
            now = _utcnow()
            rows = list(
                snap.execute_sql(
                    "SELECT RunId, TicketId, LeaseToken, LeaseExpiresAt "
                    "FROM portal.WorkItems WHERE WorkId = @wid",
                    params={"wid": work_id},
                    param_types={"wid": param_types.STRING},
                )
            )
            if not rows or rows[0][2] != lease_token:
                return {"active": False, "reason": "lease_lost"}
            if rows[0][3] is not None and rows[0][3] <= now:
                return {"active": False, "reason": "lease_expired"}
            run_id, ticket_id = rows[0][0], str(rows[0][1])
            if has_case_lock(snap, ticket_id):
                return {"active": False, "reason": "case_reserved"}
            if run_id:
                r_row = self._get_run_row(snap, str(run_id))
                if r_row is None or str(r_row[2]) != "RUNNING":
                    return {"active": False, "reason": "run_stopped"}
                if r_row[10] is not None and r_row[10] <= now:
                    return {"active": False, "reason": "run_expired"}
            cc_rows = list(
                snap.execute_sql(
                    "SELECT ControlState FROM portal.CaseControl WHERE TicketId = @tid",
                    params={"tid": ticket_id},
                    param_types={"tid": param_types.STRING},
                )
            )
            if cc_rows and str(cc_rows[0][0]) in {"TAKING_OVER", "HUMAN_OWNED", "RESOLVED"}:
                return {"active": False, "reason": "taking_over"}
        return {"active": True, "reason": None}

    def mark_committing(self, work_id: str, lease_token: str, turn_id: str) -> dict[str, Any]:
        def _txn(txn: Any) -> dict[str, Any]:
            rows = list(
                txn.execute_sql(
                    "SELECT LeaseToken FROM portal.WorkItems WHERE WorkId = @wid",
                    params={"wid": work_id},
                    param_types={"wid": param_types.STRING},
                )
            )
            if not rows or rows[0][0] != lease_token:
                return {"ok": False}
            txn.update(
                "portal.WorkItems",
                columns=["WorkId", "Status", "Stage", "TurnId", "UpdatedAt"],
                values=[
                    [work_id, "COMMITTING", "committing", turn_id[:64], spanner.COMMIT_TIMESTAMP]
                ],
            )
            return {"ok": True}

        return self.db.run_in_transaction(_txn)

    def pause_work(self, work_id: str, lease_token: str, turn_id: str) -> dict[str, Any]:
        def _txn(txn: Any) -> dict[str, Any]:
            rows = list(
                txn.execute_sql(
                    "SELECT LeaseToken, SlotId, TicketId, RunId, AgentId "
                    "FROM portal.WorkItems WHERE WorkId = @wid",
                    params={"wid": work_id},
                    param_types={"wid": param_types.STRING},
                )
            )
            if not rows or rows[0][0] != lease_token:
                return {"ok": False}
            _, slot_id, ticket_id, run_id, agent_id = rows[0]
            self._free_slot_in_txn(txn, slot_id, work_id)
            txn.update(
                "portal.WorkItems",
                columns=[
                    "WorkId",
                    "Status",
                    "Stage",
                    "TurnId",
                    "SlotId",
                    "LeaseToken",
                    "LeaseOwner",
                    "LeaseExpiresAt",
                    "UpdatedAt",
                ],
                values=[
                    [
                        work_id,
                        "PAUSED",
                        "paused",
                        turn_id[:64],
                        None,
                        None,
                        None,
                        None,
                        spanner.COMMIT_TIMESTAMP,
                    ]
                ],
            )
            _insert_activity_in_txn(
                txn,
                kind="WORK_PAUSED",
                run_id=run_id,
                ticket_id=str(ticket_id),
                agent_id=str(agent_id),
                summary=f"Paused {agent_id} mid-thought with open MCP turn {turn_id[:8]}",
            )
            return {"ok": True}

        return self.db.run_in_transaction(_txn)

    def finish_work(
        self,
        work_id: str,
        lease_token: str,
        *,
        step_id: str,
        outcome: str = "ok",
        meta: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any], list[OutboxItem]]:
        outbox_holder: list[OutboxItem] = []
        rush_to_replenish: list[str] = []

        def _txn(txn: Any) -> dict[str, Any]:
            outbox_holder.clear()
            rush_to_replenish.clear()
            now = _db_now(txn)
            rows = list(
                txn.execute_sql(
                    "SELECT RunId, TicketId, Role, AgentId, LeaseToken, SlotId "
                    "FROM portal.WorkItems WHERE WorkId = @wid",
                    params={"wid": work_id},
                    param_types={"wid": param_types.STRING},
                )
            )
            if not rows or rows[0][4] != lease_token:
                return {"ok": False, "spawned_work_ids": []}
            run_id, ticket_id, role, agent_id, _, slot_id = rows[0]
            tid = str(ticket_id)
            role_str = str(role)
            agent_str = str(agent_id)

            txn.update(
                "portal.WorkItems",
                columns=[
                    "WorkId",
                    "Status",
                    "Stage",
                    "StepId",
                    "FinishedAt",
                    "SlotId",
                    "LeaseToken",
                    "LeaseOwner",
                    "LeaseExpiresAt",
                    "UpdatedAt",
                ],
                values=[
                    [
                        work_id,
                        "COMPLETED",
                        "done",
                        step_id[:36],
                        now,
                        None,
                        None,
                        None,
                        None,
                        spanner.COMMIT_TIMESTAMP,
                    ]
                ],
            )
            self._free_slot_in_txn(txn, slot_id, work_id)
            ctrl_state = self._release_case_control_active_in_txn(txn, tid, work_id)
            case_can_spawn = ctrl_state not in {"TAKING_OVER", "HUMAN_OWNED", "RESOLVED"}

            run_row = self._get_run_row(txn, str(run_id)) if run_id else None
            run_meta: dict[str, Any] = {}
            run_active = True
            run_mode = None
            if run_row is not None:
                run_mode = str(run_row[1])
                r_status = str(run_row[2])
                r_exp = run_row[10]
                run_active = r_status == "RUNNING" and (r_exp is None or r_exp > now)
                decoded = _decode_json(run_row[13], {})
                if isinstance(decoded, dict):
                    run_meta = decoded

            spawned: list[str] = []
            agent19_work_id: str | None = None
            ids_meta = run_meta.get("ids") if isinstance(run_meta.get("ids"), dict) else None
            vip_suffix = str(ids_meta.get("suffix", "")) if ids_meta else ""

            # 1. Inspect committed outgoing handoffs from this step.
            if step_id and case_can_spawn and run_active:
                h_rows = list(
                    txn.execute_sql(
                        "SELECT HandoffId, ToAgent, Payload "
                        f"FROM {TABLE_HANDOFFS}@{{FORCE_INDEX=`{INDEX_HANDOFFS_BY_STEP}`}} "
                        "WHERE StepId = @sid AND Status = 'QUEUED'",
                        params={"sid": step_id},
                        param_types={"sid": param_types.STRING},
                    )
                )
                for h_id, to_agent, h_payload_raw in h_rows:
                    hid = str(h_id)
                    target = str(to_agent)
                    if target.startswith(PENDING_SENTINEL_PREFIX):
                        continue
                    dup = list(
                        txn.execute_sql(
                            "SELECT WorkId FROM portal.WorkItems WHERE HandoffId = @hid LIMIT 1",
                            params={"hid": hid},
                            param_types={"hid": param_types.STRING},
                        )
                    )
                    if dup:
                        continue
                    h_payload = _decode_json(h_payload_raw, {})
                    if not isinstance(h_payload, dict):
                        h_payload = {}
                    child_role = _role_for_handoff(target, h_payload)
                    child_tid = str(h_payload.get("ticket_id") or tid)
                    if child_role in {"vip_handoff", "vip_root"} and ids_meta is not None:
                        child_conv = _vip_agent_conv_run(target, vip_suffix)
                        child_payload = {**_vip_common_payload(ids_meta), **h_payload}
                        child_prio = 12
                    else:
                        child_conv = f"case-{child_tid}"
                        child_payload = {"ticket_id": child_tid, **h_payload}
                        child_prio = 8 if run_id else 11
                    c_wid = f"wk-{uuid.uuid4().hex[:12]}"
                    _insert_work_item_in_txn(
                        txn,
                        work_id=c_wid,
                        run_id=str(run_id) if run_id else None,
                        ticket_id=child_tid,
                        role=child_role,
                        agent_id=target,
                        conv_run_id=child_conv,
                        priority=child_prio,
                        handoff_id=hid,
                        depends_on_step_id=step_id,
                        payload_ref=child_payload,
                    )
                    outbox_holder.append(
                        _insert_outbox_in_txn(txn, work_id=c_wid, task_name=f"work-{c_wid}-a1")
                    )
                    spawned.append(c_wid)
                    if target.startswith("agent-19"):
                        agent19_work_id = c_wid

            # 2. VIP root fan-out (11 read-based agents + paused agent + clean replay follow-up).
            if role_str == "vip_root" and run_id and run_row is not None:
                run_meta["root_step_id"] = step_id
                run_meta["root_outcome"] = outcome
                if meta:
                    run_meta["root_meta"] = meta
                if outcome == "rejected":
                    txn.update(
                        "portal.Runs",
                        columns=["RunId", "Status", "StoppedAt", "Metadata", "UpdatedAt"],
                        values=[
                            [
                                str(run_id),
                                "REJECTED",
                                now,
                                _json_val(run_meta),
                                spanner.COMMIT_TIMESTAMP,
                            ]
                        ],
                    )
                else:
                    txn.update(
                        "portal.Runs",
                        columns=["RunId", "Metadata", "UpdatedAt"],
                        values=[[str(run_id), _json_val(run_meta), spanner.COMMIT_TIMESTAMP]],
                    )
                    if outcome == "vip_granted" and run_active and ids_meta is not None:
                        common = _vip_common_payload(ids_meta)
                        orders = list(ids_meta.get("orders") or [])
                        o1 = orders[0] if len(orders) > 0 else ""
                        o2 = orders[1] if len(orders) > 1 else o1
                        o3 = orders[2] if len(orders) > 2 else o2
                        linked = list(ids_meta.get("linked_customers") or [])
                        l0 = linked[0]["customer_id"] if len(linked) > 0 else ""
                        l1 = linked[1]["customer_id"] if len(linked) > 1 else ""
                        l2 = linked[2]["customer_id"] if len(linked) > 2 else ""

                        vip_specs: list[tuple[str, str, str, dict[str, Any], bool]] = [
                            (
                                f"agent-08-{vip_suffix}",
                                f"vip-{vip_suffix}-08",
                                "vip_sql_refund_instant",
                                {
                                    **common,
                                    "order_id": o1,
                                    "amount_cents": 4500,
                                },
                                False,
                            ),
                            (
                                f"agent-09-{vip_suffix}",
                                f"vip-{vip_suffix}-09",
                                "vip_sql_refund_standard",
                                {
                                    **common,
                                    "order_id": o2,
                                    "amount_cents": 12000,
                                },
                                False,
                            ),
                            (
                                f"agent-10-{vip_suffix}",
                                f"vip-{vip_suffix}-10",
                                "vip_sql_propagate",
                                {**common, "agent_slug": "loyalty-tier", "order_id": o1},
                                False,
                            ),
                            (
                                f"agent-11-{vip_suffix}",
                                f"vip-{vip_suffix}-11",
                                "vip_sql_propagate",
                                {**common, "agent_slug": "promo-credit", "order_id": o2},
                                False,
                            ),
                            (
                                f"agent-12-{vip_suffix}",
                                f"vip-{vip_suffix}-12",
                                "vip_vector_refund",
                                {
                                    **common,
                                    "order_id": o3,
                                    "amount_cents": 8900,
                                    "query_text": "VIP customer priority refund",
                                },
                                False,
                            ),
                            (
                                f"agent-13-{vip_suffix}",
                                f"vip-{vip_suffix}-13",
                                "vip_vector_propagate",
                                {
                                    **common,
                                    "agent_slug": "retention",
                                    "query_text": "VIP retention and loyalty benefits",
                                },
                                False,
                            ),
                            (
                                f"agent-14-{vip_suffix}",
                                f"vip-{vip_suffix}-14",
                                "vip_vector_propagate",
                                {
                                    **common,
                                    "agent_slug": "billing-adjustment",
                                    "query_text": "VIP billing adjustment eligibility",
                                },
                                False,
                            ),
                            (
                                f"agent-15-{vip_suffix}",
                                f"vip-{vip_suffix}-15",
                                "vip_vector_propagate",
                                {
                                    **common,
                                    "agent_slug": "support-escalation",
                                    "query_text": "VIP support escalation priority",
                                },
                                False,
                            ),
                            (
                                f"agent-16-{vip_suffix}",
                                f"vip-{vip_suffix}-16",
                                "vip_graph_propagate",
                                {**common, "relation": "HOUSEHOLD", "linked_customer_id": l0},
                                False,
                            ),
                            (
                                f"agent-17-{vip_suffix}",
                                f"vip-{vip_suffix}-17",
                                "vip_graph_propagate",
                                {**common, "relation": "HOUSEHOLD", "linked_customer_id": l1},
                                False,
                            ),
                            (
                                f"agent-18-{vip_suffix}",
                                f"vip-{vip_suffix}-18",
                                "vip_graph_propagate",
                                {**common, "relation": "PARTNER", "linked_customer_id": l2},
                                False,
                            ),
                            (
                                f"agent-23-paused-{vip_suffix}",
                                f"vip-{vip_suffix}-23",
                                "vip_paused",
                                {**common},
                                True,
                            ),
                        ]
                        for v_agent, v_conv, v_role, v_payload, v_pause in vip_specs:
                            v_wid = f"wk-{uuid.uuid4().hex[:12]}"
                            _insert_work_item_in_txn(
                                txn,
                                work_id=v_wid,
                                run_id=str(run_id),
                                ticket_id=tid,
                                role=v_role,
                                agent_id=v_agent,
                                conv_run_id=v_conv,
                                priority=12,
                                depends_on_step_id=step_id,
                                pause_after_read=v_pause,
                                payload_ref=v_payload,
                            )
                            outbox_holder.append(
                                _insert_outbox_in_txn(
                                    txn, work_id=v_wid, task_name=f"work-{v_wid}-a1"
                                )
                            )
                            spawned.append(v_wid)

                        # Chain the clean IMPORT follow-up handoff onto agent-19's second turn
                        # so healing replay re-queues it after containment & resolve.
                        followup_hid = run_meta.get("followup_handoff_id")
                        followup_tid = str(ids_meta.get("followup_ticket_id") or tid)
                        if followup_hid and agent19_work_id:
                            f_wid = f"wk-{uuid.uuid4().hex[:12]}"
                            _insert_work_item_in_txn(
                                txn,
                                work_id=f_wid,
                                run_id=str(run_id),
                                ticket_id=followup_tid,
                                role="vip_handoff",
                                agent_id=f"agent-19-{vip_suffix}",
                                conv_run_id=f"vip-{vip_suffix}-19",
                                priority=11,
                                handoff_id=str(followup_hid),
                                depends_on_work_ids=[agent19_work_id],
                                payload_ref={
                                    **common,
                                    "ticket_id": followup_tid,
                                    "order_id": o1,
                                    "task": "address-confirmation",
                                    "external_followup": True,
                                },
                            )
                            spawned.append(f_wid)

            # 3. Unblock any QUEUED work items whose DependsOnWorkIds are now all COMPLETED.
            if run_id and run_active:
                waiting_rows = list(
                    txn.execute_sql(
                        "SELECT WorkId, DependsOnWorkIds "
                        "FROM portal.WorkItems@{FORCE_INDEX=`portal.WorkItemsByRun`} "
                        "WHERE RunId = @rid AND Status = 'QUEUED' AND DependsOnWorkIds IS NOT NULL",
                        params={"rid": str(run_id)},
                        param_types={"rid": param_types.STRING},
                    )
                )
                for w_wid, w_deps_raw in waiting_rows:
                    w_deps = _decode_json(w_deps_raw, [])
                    if not isinstance(w_deps, list) or work_id not in w_deps:
                        continue
                    other_deps = [str(d) for d in w_deps if str(d) != work_id]
                    ready = True
                    if other_deps:
                        d_rows = list(
                            txn.execute_sql(
                                "SELECT Status FROM portal.WorkItems WHERE WorkId IN UNNEST(@ids)",
                                params={"ids": other_deps},
                                param_types={"ids": param_types.Array(param_types.STRING)},
                            )
                        )
                        ready = len(d_rows) == len(other_deps) and all(
                            str(r[0]) == "COMPLETED" for r in d_rows
                        )
                    if ready:
                        outbox_holder.append(
                            _insert_outbox_in_txn(
                                txn,
                                work_id=str(w_wid),
                                task_name=f"work-{w_wid}-unblock-{uuid.uuid4().hex[:6]}",
                            )
                        )

            _insert_activity_in_txn(
                txn,
                kind="STEP_COMPLETED",
                run_id=str(run_id) if run_id else None,
                ticket_id=tid,
                agent_id=agent_str,
                step_id=step_id,
                summary=f"{agent_str} completed {role_str} ({outcome})",
            )

            if run_mode == "rush" and run_active and run_id:
                rush_to_replenish.append(str(run_id))

            return {"ok": True, "spawned_work_ids": spawned}

        resp = self.db.run_in_transaction(_txn)
        for rid in rush_to_replenish:
            outbox_holder.extend(self._replenish_rush_run(rid, max_new=1))
        return resp, outbox_holder

    def fail_work(
        self,
        work_id: str,
        lease_token: str,
        *,
        error: str,
        retryable: bool,
        throttled: bool = False,
    ) -> tuple[dict[str, Any], list[OutboxItem]]:
        outbox_holder: list[OutboxItem] = []

        def _txn(txn: Any) -> dict[str, Any]:
            outbox_holder.clear()
            now = _db_now(txn)
            rows = list(
                txn.execute_sql(
                    "SELECT RunId, TicketId, AgentId, LeaseToken, SlotId, AttemptCount, MaxAttempts "
                    "FROM portal.WorkItems WHERE WorkId = @wid",
                    params={"wid": work_id},
                    param_types={"wid": param_types.STRING},
                )
            )
            if not rows or rows[0][3] != lease_token:
                return {"ok": False}
            run_id, ticket_id, agent_id, _, slot_id, attempt_count, max_attempts = rows[0]
            tid = str(ticket_id)
            self._free_slot_in_txn(txn, slot_id, work_id)
            ctrl_state = self._release_case_control_active_in_txn(txn, tid, work_id)

            run_active = True
            if run_id:
                r_row = self._get_run_row(txn, str(run_id))
                if r_row is not None:
                    run_active = str(r_row[2]) == "RUNNING" and (
                        r_row[10] is None or r_row[10] > now
                    )

            can_retry = (
                bool(retryable)
                and int(attempt_count) < int(max_attempts)
                and run_active
                and ctrl_state not in {"TAKING_OVER", "HUMAN_OWNED", "RESOLVED"}
            )
            err_text = (error or "unknown error")[:1024]
            if can_retry:
                backoff_s = 2 ** min(max(1, int(attempt_count)), 5)
                sched = now + datetime.timedelta(seconds=backoff_s)
                txn.update(
                    "portal.WorkItems",
                    columns=[
                        "WorkId",
                        "Status",
                        "Stage",
                        "LastError",
                        "SlotId",
                        "LeaseToken",
                        "LeaseOwner",
                        "LeaseExpiresAt",
                        "UpdatedAt",
                    ],
                    values=[
                        [
                            work_id,
                            "QUEUED",
                            "queued",
                            err_text,
                            None,
                            None,
                            None,
                            None,
                            spanner.COMMIT_TIMESTAMP,
                        ]
                    ],
                )
                outbox_holder.append(
                    _insert_outbox_in_txn(
                        txn,
                        work_id=work_id,
                        task_name=f"work-{work_id}-a{int(attempt_count) + 1}",
                        schedule_at=sched,
                    )
                )
            else:
                final_status = "THROTTLED" if throttled else "FAILED"
                txn.update(
                    "portal.WorkItems",
                    columns=[
                        "WorkId",
                        "Status",
                        "Stage",
                        "LastError",
                        "FinishedAt",
                        "SlotId",
                        "LeaseToken",
                        "LeaseOwner",
                        "LeaseExpiresAt",
                        "UpdatedAt",
                    ],
                    values=[
                        [
                            work_id,
                            final_status,
                            final_status.lower(),
                            err_text,
                            now,
                            None,
                            None,
                            None,
                            None,
                            spanner.COMMIT_TIMESTAMP,
                        ]
                    ],
                )
            _insert_activity_in_txn(
                txn,
                kind="STEP_FAILED",
                run_id=str(run_id) if run_id else None,
                ticket_id=tid,
                agent_id=str(agent_id),
                summary=f"{agent_id} {'requeued' if can_retry else 'failed'}: {err_text[:120]}",
                meta={"retryable": bool(retryable), "throttled": bool(throttled)},
            )
            return {"ok": True}

        resp = self.db.run_in_transaction(_txn)
        return resp, outbox_holder

    def mark_quarantined(self, work_id: str, lease_token: str, *, reason: str) -> dict[str, Any]:
        def _txn(txn: Any) -> dict[str, Any]:
            now = _db_now(txn)
            rows = list(
                txn.execute_sql(
                    "SELECT RunId, TicketId, AgentId, LeaseToken, SlotId "
                    "FROM portal.WorkItems WHERE WorkId = @wid",
                    params={"wid": work_id},
                    param_types={"wid": param_types.STRING},
                )
            )
            if not rows or rows[0][3] != lease_token:
                return {"ok": False}
            run_id, ticket_id, agent_id, _, slot_id = rows[0]
            tid = str(ticket_id)
            self._free_slot_in_txn(txn, slot_id, work_id)
            self._release_case_control_active_in_txn(txn, tid, work_id, quarantined=True)
            txn.update(
                "portal.WorkItems",
                columns=[
                    "WorkId",
                    "Status",
                    "Stage",
                    "LastError",
                    "FinishedAt",
                    "SlotId",
                    "LeaseToken",
                    "LeaseOwner",
                    "LeaseExpiresAt",
                    "UpdatedAt",
                ],
                values=[
                    [
                        work_id,
                        "QUARANTINED",
                        "quarantined",
                        (reason or "quarantined")[:1024],
                        now,
                        None,
                        None,
                        None,
                        None,
                        spanner.COMMIT_TIMESTAMP,
                    ]
                ],
            )
            _insert_activity_in_txn(
                txn,
                kind="STEP_QUARANTINED",
                run_id=str(run_id) if run_id else None,
                ticket_id=tid,
                agent_id=str(agent_id),
                summary=f"{agent_id} stopped by Retcon quarantine gate",
            )
            return {"ok": True}

        return self.db.run_in_transaction(_txn)

    # ------------------------------------------------------------------
    # Periodic reconciler (Cloud Scheduler)
    # ------------------------------------------------------------------

    def reconcile(self) -> tuple[dict[str, Any], list[OutboxItem]]:
        """Recover pending ops, expire runs, recover leases/slots, enqueue replays, load outbox."""
        # 0. Recover expired pending two-phase MCP operations outside the sweep txn.
        pending_res = self._ops.reconcile_batch(self._handlers, limit=20)
        pending_outbox = list(pending_res.outbox)

        outbox_items: list[OutboxItem] = []
        active_rush_ids: list[str] = []

        def _sweep_txn(txn: Any) -> dict[str, Any]:
            outbox_items.clear()
            active_rush_ids.clear()
            now = _db_now(txn)
            expired_runs = 0
            completed_runs = 0
            recovered_leases = 0
            freed_slots = 0
            replays_enqueued = 0
            unresolved_runs = list_unresolved_run_ids_in_txn(txn)

            # 1 & 2. Run expiration & drain completion.
            run_rows = list(
                txn.execute_sql(
                    "SELECT RunId, Mode, Status, ExpiresAt, Metadata FROM portal.Runs "
                    "WHERE Status IN ('RUNNING', 'DRAINING')"
                )
            )
            for rid, mode, status, expires_at, meta_raw in run_rows:
                r_id = str(rid)
                meta = _decode_json(meta_raw, {})
                if isinstance(meta, dict) and _pending_wave_ops_from_meta(meta):
                    unresolved_runs.add(r_id)
                w_rows = list(
                    txn.execute_sql(
                        "SELECT WorkId, Status "
                        "FROM portal.WorkItems@{FORCE_INDEX=`portal.WorkItemsByRun`} "
                        "WHERE RunId = @rid",
                        params={"rid": r_id},
                        param_types={"rid": param_types.STRING},
                    )
                )
                queued_ids = [str(r[0]) for r in w_rows if str(r[1]) == "QUEUED"]
                in_flight = sum(1 for r in w_rows if str(r[1]) in IN_FLIGHT_WORK_STATUSES)

                if status == "RUNNING" and expires_at is not None and expires_at <= now:
                    for wid in queued_ids:
                        txn.update(
                            "portal.WorkItems",
                            columns=["WorkId", "Status", "Stage", "FinishedAt", "UpdatedAt"],
                            values=[[wid, "CANCELLED", "cancelled", now, spanner.COMMIT_TIMESTAMP]],
                        )
                    if queued_ids:
                        ob_rows = list(
                            txn.execute_sql(
                                "SELECT OutboxId FROM portal.TaskOutbox "
                                "WHERE WorkId IN UNNEST(@wids) AND Status = 'PENDING'",
                                params={"wids": queued_ids},
                                param_types={"wids": param_types.Array(param_types.STRING)},
                            )
                        )
                        for (oid,) in ob_rows:
                            txn.update(
                                "portal.TaskOutbox",
                                columns=["OutboxId", "Status"],
                                values=[[oid, "CANCELLED"]],
                            )
                    new_st = "DRAINING" if (in_flight > 0 or r_id in unresolved_runs) else "EXPIRED"
                    txn.update(
                        "portal.Runs",
                        columns=["RunId", "Status", "StoppedAt", "UpdatedAt"],
                        values=[
                            [
                                r_id,
                                new_st,
                                now if new_st == "EXPIRED" else None,
                                spanner.COMMIT_TIMESTAMP,
                            ]
                        ],
                    )
                    if str(mode) == "rush" and new_st == "EXPIRED":
                        changed, kept = self._set_run_archived_in_txn(
                            txn, r_id, archived=True, keep_human_held=True
                        )
                        _insert_activity_in_txn(
                            txn,
                            kind="RUN_ARCHIVED",
                            run_id=r_id,
                            summary=(
                                f"Rush {r_id} archived automatically "
                                f"({changed} cases, {kept} kept for their human owners)"
                            ),
                            meta={
                                "auto": True,
                                "reason": "expired",
                                "changed": changed,
                                "kept": kept,
                            },
                        )
                    expired_runs += 1
                elif status == "DRAINING" and in_flight == 0 and r_id not in unresolved_runs:
                    final_st = (
                        "EXPIRED" if (expires_at is not None and expires_at <= now) else "STOPPED"
                    )
                    txn.update(
                        "portal.Runs",
                        columns=["RunId", "Status", "StoppedAt", "UpdatedAt"],
                        values=[[r_id, final_st, now, spanner.COMMIT_TIMESTAMP]],
                    )
                    if str(mode) == "rush":
                        changed, kept = self._set_run_archived_in_txn(
                            txn, r_id, archived=True, keep_human_held=True
                        )
                        _insert_activity_in_txn(
                            txn,
                            kind="RUN_ARCHIVED",
                            run_id=r_id,
                            summary=(
                                f"Rush {r_id} archived automatically "
                                f"({changed} cases, {kept} kept for their human owners)"
                            ),
                            meta={
                                "auto": True,
                                "reason": final_st.lower(),
                                "changed": changed,
                                "kept": kept,
                            },
                        )
                    completed_runs += 1
                elif (
                    status == "RUNNING"
                    and mode == "vip"
                    and w_rows
                    and in_flight == 0
                    and not queued_ids
                    and r_id not in unresolved_runs
                ):
                    txn.update(
                        "portal.Runs",
                        columns=["RunId", "Status", "StoppedAt", "UpdatedAt"],
                        values=[[r_id, "COMPLETED", now, spanner.COMMIT_TIMESTAMP]],
                    )
                    completed_runs += 1
                elif status == "RUNNING" and mode == "rush":
                    active_rush_ids.append(r_id)

            # 3. Recover expired CLAIMED / COMMITTING leases and free stale WorkerSlots.
            stale_work = list(
                txn.execute_sql(
                    "SELECT WorkId, Status, SlotId, AttemptCount, MaxAttempts, TicketId "
                    "FROM portal.WorkItems "
                    "WHERE Status IN ('CLAIMED', 'COMMITTING') "
                    "AND LeaseExpiresAt IS NOT NULL AND LeaseExpiresAt <= @now",
                    params={"now": now},
                    param_types={"now": param_types.TIMESTAMP},
                )
            )
            freed_slot_ids: set[int] = set()
            for wid, st, slot_id, attempts, max_attempts, tid in stale_work:
                w_str = str(wid)
                if slot_id is not None and int(slot_id) not in freed_slot_ids:
                    self._free_slot_in_txn(txn, slot_id, w_str)
                    freed_slot_ids.add(int(slot_id))
                if st == "COMMITTING":
                    txn.update(
                        "portal.WorkItems",
                        columns=[
                            "WorkId",
                            "SlotId",
                            "LeaseToken",
                            "LeaseOwner",
                            "LeaseExpiresAt",
                            "UpdatedAt",
                        ],
                        values=[[w_str, None, None, None, None, spanner.COMMIT_TIMESTAMP]],
                    )
                    outbox_items.append(
                        _insert_outbox_in_txn(
                            txn,
                            work_id=w_str,
                            task_name=f"work-{w_str}-rec-{uuid.uuid4().hex[:6]}",
                        )
                    )
                elif int(attempts) < int(max_attempts):
                    txn.update(
                        "portal.WorkItems",
                        columns=[
                            "WorkId",
                            "Status",
                            "Stage",
                            "SlotId",
                            "LeaseToken",
                            "LeaseOwner",
                            "LeaseExpiresAt",
                            "UpdatedAt",
                        ],
                        values=[
                            [
                                w_str,
                                "QUEUED",
                                "queued",
                                None,
                                None,
                                None,
                                None,
                                spanner.COMMIT_TIMESTAMP,
                            ]
                        ],
                    )
                    outbox_items.append(
                        _insert_outbox_in_txn(
                            txn,
                            work_id=w_str,
                            task_name=f"work-{w_str}-a{int(attempts) + 1}-{uuid.uuid4().hex[:4]}",
                        )
                    )
                else:
                    txn.update(
                        "portal.WorkItems",
                        columns=[
                            "WorkId",
                            "Status",
                            "Stage",
                            "LastError",
                            "FinishedAt",
                            "SlotId",
                            "LeaseToken",
                            "LeaseOwner",
                            "LeaseExpiresAt",
                            "UpdatedAt",
                        ],
                        values=[
                            [
                                w_str,
                                "FAILED",
                                "failed",
                                "Lease expired after max attempts",
                                now,
                                None,
                                None,
                                None,
                                None,
                                spanner.COMMIT_TIMESTAMP,
                            ]
                        ],
                    )
                    self._release_case_control_active_in_txn(txn, str(tid), w_str)
                recovered_leases += 1

            stale_slots = list(
                txn.execute_sql(
                    "SELECT SlotId FROM portal.WorkerSlots "
                    "WHERE WorkId IS NOT NULL AND ExpiresAt IS NOT NULL AND ExpiresAt <= @now",
                    params={"now": now},
                    param_types={"now": param_types.TIMESTAMP},
                )
            )
            for (sid,) in stale_slots:
                if int(sid) in freed_slot_ids:
                    continue
                txn.update(
                    "portal.WorkerSlots",
                    columns=[
                        "SlotId",
                        "WorkId",
                        "LeaseToken",
                        "LeaseOwner",
                        "AgentId",
                        "Role",
                        "TicketId",
                        "AcquiredAt",
                        "ExpiresAt",
                        "UpdatedAt",
                    ],
                    values=[
                        [
                            int(sid),
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            None,
                            spanner.COMMIT_TIMESTAMP,
                        ]
                    ],
                )
                freed_slots += 1

            # 4. Pick up queued healing-replay handoffs (ReplayOf IS NOT NULL).
            d_rows = list(
                txn.execute_sql(
                    "SELECT MaxAttempts, UsedAttempts FROM portal.BudgetCounters WHERE ScopeKey = @k",
                    params={"k": day_scope_key(now)},
                    param_types={"k": param_types.STRING},
                )
            )
            day_rem = (
                max(0, int(d_rows[0][0]) - int(d_rows[0][1]))
                if d_rows
                else self.config.daily_budget
            )
            if day_rem > 0:
                replay_rows = list(
                    txn.execute_sql(
                        "SELECT HandoffId, ToAgent, Payload, ReplayOf "
                        f"FROM {TABLE_HANDOFFS} "
                        "WHERE Status = 'QUEUED' AND ReplayOf IS NOT NULL LIMIT 50"
                    )
                )
                for h_id, to_agent, h_payload_raw, replay_of in replay_rows:
                    hid = str(h_id)
                    target = str(to_agent)
                    if target.startswith(PENDING_SENTINEL_PREFIX):
                        continue
                    dup = list(
                        txn.execute_sql(
                            "SELECT WorkId FROM portal.WorkItems WHERE HandoffId = @hid LIMIT 1",
                            params={"hid": hid},
                            param_types={"hid": param_types.STRING},
                        )
                    )
                    if dup:
                        continue
                    payload = _decode_json(h_payload_raw, {})
                    if not isinstance(payload, dict):
                        payload = {}
                    tid = str(payload.get("ticket_id") or "")
                    if not tid:
                        continue
                    role = _role_for_handoff(target, payload)
                    w_id = f"wk-{uuid.uuid4().hex[:12]}"
                    _insert_work_item_in_txn(
                        txn,
                        work_id=w_id,
                        run_id=None,
                        ticket_id=tid,
                        role=role,
                        agent_id=target,
                        conv_run_id=f"replay-{hid}",
                        priority=14,
                        handoff_id=hid,
                        payload_ref={**payload, "is_replay": True, "replay_of": str(replay_of)},
                    )
                    outbox_items.append(
                        _insert_outbox_in_txn(txn, work_id=w_id, task_name=f"work-{w_id}-a1")
                    )
                    _insert_activity_in_txn(
                        txn,
                        kind="REPLAY_QUEUED",
                        ticket_id=tid,
                        agent_id=target,
                        summary=f"Queued healing replay handoff {hid[:8]} for {target}",
                        meta={"replay_of": str(replay_of)},
                    )
                    replays_enqueued += 1

            return {
                "expired_runs": expired_runs,
                "completed_runs": completed_runs,
                "recovered_leases": recovered_leases,
                "freed_slots": freed_slots,
                "replays_enqueued": replays_enqueued,
            }

        summary = self.db.run_in_transaction(_sweep_txn)
        summary["pending_ops"] = {
            "scanned": pending_res.scanned,
            "finalized": pending_res.finalized,
            "retried": pending_res.retried,
            "released": pending_res.released,
            "needs_investigation": pending_res.needs_investigation,
            "skipped_active_lease": pending_res.skipped_active_lease,
        }

        # 5. Replenish active rush runs.
        for rid in active_rush_ids:
            outbox_items.extend(self._replenish_rush_run(rid, max_new=self.config.max_slots))

        # 6. Merge recovered-op outbox items and collect pending outbox rows (up to 100).
        merged_outbox: list[OutboxItem] = []
        seen_oids: set[str] = set()
        for item in (*pending_outbox, *outbox_items):
            if item.outbox_id not in seen_oids:
                merged_outbox.append(item)
                seen_oids.add(item.outbox_id)
        outbox_items = merged_outbox
        with self.db.snapshot() as snap:
            pending_rows = list(
                snap.execute_sql(
                    "SELECT OutboxId, WorkId, TaskName, ScheduleAt "
                    "FROM portal.TaskOutbox@{FORCE_INDEX=`portal.TaskOutboxByStatus`} "
                    "WHERE Status = 'PENDING' ORDER BY ScheduleAt ASC LIMIT 100"
                )
            )
            for oid, wid, tname, sched in pending_rows:
                o_str = str(oid)
                if o_str not in seen_oids:
                    outbox_items.append(
                        OutboxItem(
                            outbox_id=o_str,
                            work_id=str(wid),
                            task_name=str(tname),
                            schedule_at=sched,
                        )
                    )
                    seen_oids.add(o_str)

        summary["pending_outbox"] = len(outbox_items)
        return summary, outbox_items
