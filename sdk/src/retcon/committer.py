"""Quarantine-gated transactional committer for agent turns (M1.2, I1, I2, I10)."""

from __future__ import annotations

import datetime
import decimal
import json
import uuid
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from google.cloud import spanner
from google.cloud.spanner_v1 import param_types
from google.cloud.spanner_v1.data_types import JsonObject

from retcon.catalog import Catalog, ColumnSchema
from retcon.errors import HandoffConsumedError, QuarantinedError, ReadOnlyTableError
from retcon.rowkey import normalize_base64_bytes
from retcon.types import (
    ACTION_PENDING,
    DEFAULT_HOLD_SECONDS,
    HANDOFF_CANCELLED,
    HANDOFF_CONSUMED,
    HANDOFF_QUEUED,
    INPUT_HANDOFF,
    INPUT_READ,
    INPUT_TURN,
    OP_DELETE,
    OP_INSERT,
    OP_UPDATE,
    POLICY_READ_ONLY_TRACKED,
    QUEUE_ACTION,
    QUEUE_HANDOFF,
    RETCON_COMMIT_TS_COL,
    RETCON_STEP_ID_COL,
    STATUS_CLEAN,
    STATUS_QUARANTINED,
    TABLE_ACTIONS,
    TABLE_AGENT_STEPS,
    TABLE_ESCROW_POLICIES,
    TABLE_HANDOFFS,
    TABLE_QUARANTINED_ROWS,
    TABLE_ROW_HEADS,
    TABLE_ROW_WRITES,
    TABLE_STEP_INPUTS,
    TABLE_STEP_SCOPES,
    TABLE_TABLE_POLICIES,
    TRACKING_MODE_SIDECAR,
    UNTRACKED_STEP_ID,
    CommitResult,
    Handoff,
    PendingAction,
    PendingHandoff,
    ReadRecord,
    ScopeRecord,
    WriteOp,
    normalize_timestamp,
    parse_date_iso,
    parse_timestamp_rfc3339,
)

# Primary-key-seeking commit-gate query against retcon.QuarantinedRows
# (PK: TableName, RowKey, IncidentId). Keeping UNNEST on the left with APPLY_JOIN locks in
# Distributed Cross Apply + KeyRangeAccumulator so Spanner never performs a full table scan
# or takes broad shared locks across retcon.QuarantinedRows.
QUARANTINED_ROWS_GATE_SQL = (
    "SELECT q.TableName, q.RowKey "
    "FROM ("
    "  SELECT t AS TableName, k AS RowKey "
    "  FROM UNNEST(@tables) AS t WITH OFFSET pos "
    "  JOIN UNNEST(@keys) AS k WITH OFFSET pos2 ON pos = pos2"
    ") r "
    f"JOIN@{{JOIN_METHOD=APPLY_JOIN}} {TABLE_QUARANTINED_ROWS} q "
    "  ON q.TableName = r.TableName AND q.RowKey = r.RowKey "
    "WHERE q.PoisonTs <= @snapshot_ts "
    "  AND (q.RestoredTs IS NULL OR @snapshot_ts < q.RestoredTs) "
    "LIMIT 1"
)


APPROVAL_REQUIRED = "REQUIRED"


def _to_json_value(value: Any) -> JsonObject:
    if isinstance(value, JsonObject):
        return value
    return JsonObject(value)


def _decode_hold_rules(raw: Any) -> list[dict[str, Any]]:
    if raw is None:
        return []
    if isinstance(raw, JsonObject):
        serialized = raw.serialize()
        if not serialized:
            return []
        try:
            raw = json.loads(serialized)
        except json.JSONDecodeError:
            return []
    elif isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return []
        try:
            raw = json.loads(stripped)
        except json.JSONDecodeError:
            return []
    if isinstance(raw, list):
        return [r for r in raw if isinstance(r, Mapping)]
    return []


def _to_decimal(val: Any) -> decimal.Decimal | None:
    if isinstance(val, bool):
        return None
    if isinstance(val, decimal.Decimal):
        return val if val.is_finite() else None
    if isinstance(val, int):
        return decimal.Decimal(val)
    if isinstance(val, float):
        d = decimal.Decimal(str(val))
        return d if d.is_finite() else None
    return None


def _lookup_payload_path(root: Any, path: str) -> tuple[Any, bool]:
    if not path:
        return None, False
    cur = root
    for seg in path.split("."):
        if not seg:
            return None, False
        if isinstance(cur, Mapping):
            if seg not in cur:
                return None, False
            cur = cur[seg]
        elif isinstance(cur, list):
            if not seg.isascii() or not seg.isdigit():
                return None, False
            idx = int(seg)
            if idx < 0 or idx >= len(cur):
                return None, False
            cur = cur[idx]
        else:
            return None, False
    return cur, True


def _json_values_equal(a: Any, b: Any) -> bool:
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    da = _to_decimal(a)
    db = _to_decimal(b)
    if da is not None or db is not None:
        return da is not None and db is not None and da == db
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a is b
    if isinstance(a, str) or isinstance(b, str):
        return isinstance(a, str) and isinstance(b, str) and a == b
    if isinstance(a, list) or isinstance(b, list):
        if not (isinstance(a, list) and isinstance(b, list)) or len(a) != len(b):
            return False
        return all(_json_values_equal(x, y) for x, y in zip(a, b, strict=True))
    if isinstance(a, Mapping) or isinstance(b, Mapping):
        if not (isinstance(a, Mapping) and isinstance(b, Mapping)) or len(a) != len(b):
            return False
        return all(k in b and _json_values_equal(v, b[k]) for k, v in a.items())
    return False


def _match_hold_rule(rule: Mapping[str, Any], root: Any) -> bool:
    path = rule.get("path")
    op = rule.get("op")
    if not isinstance(path, str) or not path or not isinstance(op, str) or not op:
        return False
    rule_val = rule.get("value")

    field_val, exists = _lookup_payload_path(root, path)
    if op == "exists":
        if not isinstance(rule_val, bool):
            return False
        return exists is rule_val

    if not exists:
        return False

    if op in (">", ">=", "<", "<="):
        lhs = _to_decimal(field_val)
        rhs = _to_decimal(rule_val)
        if lhs is None or rhs is None:
            return False
        if op == ">":
            return lhs > rhs
        if op == ">=":
            return lhs >= rhs
        if op == "<":
            return lhs < rhs
        return lhs <= rhs
    if op == "==":
        return _json_values_equal(field_val, rule_val)
    if op == "!=":
        return not _json_values_equal(field_val, rule_val)
    if op == "in":
        if not isinstance(rule_val, list):
            return False
        return any(_json_values_equal(field_val, item) for item in rule_val)
    if op == "not_in":
        if not isinstance(rule_val, list):
            return False
        return not any(_json_values_equal(field_val, item) for item in rule_val)
    return False


def evaluate_hold_rules(
    base_hold_seconds: int,
    rules: Any,
    payload: Any,
) -> tuple[int, bool]:
    """Evaluate dynamic escrow HoldRules against an action payload (M7.3, I9).

    Returns ``(effective_hold_seconds, require_approval)`` where
    ``effective_hold_seconds`` is the largest matching rule ``hold_seconds`` and
    never less than ``base_hold_seconds``. Semantics match Go's
    ``escrow.EvaluateHoldRules`` and ``schema/hold_rule_vectors.json``.
    """
    effective = max(int(base_hold_seconds), 0)
    require_approval = False
    parsed_rules = _decode_hold_rules(rules)
    if not parsed_rules:
        return effective, False

    root = payload
    if isinstance(root, JsonObject):
        serialized = root.serialize()
        root = json.loads(serialized) if serialized else None

    for rule in parsed_rules:
        if _match_hold_rule(rule, root):
            raw_hold = rule.get("hold_seconds")
            if (
                isinstance(raw_hold, int)
                and not isinstance(raw_hold, bool)
                and raw_hold > effective
            ):
                effective = raw_hold
            if rule.get("require_approval") is True:
                require_approval = True
    return effective, require_approval


def _encode_business_value(value: Any, col: ColumnSchema) -> Any:
    if value is None:
        return None
    base = col.base_type
    if base == "JSON":
        return _to_json_value(value)
    if base == "UUID":
        if isinstance(value, uuid.UUID):
            return str(value)
        if isinstance(value, str):
            return str(uuid.UUID(value))
        raise TypeError(
            f"UUID column {col.name!r} expects uuid.UUID or str, got {type(value).__name__}"
        )
    if base == "BYTES":
        return normalize_base64_bytes(value)
    if base == "TIMESTAMP":
        if value == spanner.COMMIT_TIMESTAMP:
            return value
        if isinstance(value, datetime.datetime):
            return normalize_timestamp(value)
        if isinstance(value, str):
            return parse_timestamp_rfc3339(value)
        raise TypeError(
            f"TIMESTAMP column {col.name!r} expects datetime or RFC 3339 str, "
            f"got {type(value).__name__}"
        )
    if base == "DATE":
        if isinstance(value, datetime.datetime):
            raise TypeError(f"DATE column {col.name!r} expects datetime.date, not datetime")
        if isinstance(value, datetime.date):
            return value
        if isinstance(value, str):
            return parse_date_iso(value)
        raise TypeError(
            f"DATE column {col.name!r} expects datetime.date or YYYY-MM-DD str, "
            f"got {type(value).__name__}"
        )
    if base == "NUMERIC":
        if isinstance(value, decimal.Decimal):
            return value
        if isinstance(value, bool) or not isinstance(value, (int, str)):
            raise TypeError(
                f"NUMERIC column {col.name!r} expects Decimal, int, or str, "
                f"got {type(value).__name__}"
            )
        return decimal.Decimal(value)
    if base == "ARRAY" and "FLOAT32" in col.spanner_type.upper():
        return [float(v) for v in value]
    return value


class TurnCommitter:
    """Executes the serializable quarantine gate and atomic mutations-only commit (I1, I2)."""

    def __init__(self, database: Any, catalog: Catalog) -> None:
        self._database = database
        self._catalog = catalog

    def commit(
        self,
        *,
        agent_id: str,
        run_id: str,
        turn_seq: int,
        kind: str,
        prev_step_id: str | None,
        snapshot_ts: datetime.datetime | None,
        reads: Sequence[ReadRecord],
        checked_rows: Sequence[tuple[str, str]],
        scopes: Sequence[ScopeRecord],
        writes: Sequence[WriteOp],
        pending_handoffs: Sequence[PendingHandoff],
        pending_actions: Sequence[PendingAction],
        consumed_handoff: Handoff | None,
        step_id: str | None = None,
        in_transaction: Callable[[Any], None] | None = None,
    ) -> CommitResult:
        """Run the commit gate and apply all mutations atomically in one Spanner transaction."""
        resolved_step_id = step_id or str(uuid.uuid4())
        last_txn: list[Any] = [None]

        def _txn_body(txn: Any) -> None:
            # Capture the transaction object from the latest retry attempt so we can read
            # txn.committed after run_in_transaction finishes committing.
            last_txn[0] = txn

            # Run optional caller hook before gate reads so idempotent wrappers can
            # short-circuit cleanly when already committed, while buffered mutations are
            # still aborted if a subsequent gate read raises.
            if in_transaction is not None:
                in_transaction(txn)

            # ------------------------------------------------------------------
            # 1. Commit gate reads (rerun on every Spanner abort retry; I2)
            # ------------------------------------------------------------------
            step_ids_to_check: set[str] = {
                r.source_step_id for r in reads if r.source_step_id != UNTRACKED_STEP_ID
            }
            if prev_step_id is not None:
                step_ids_to_check.add(prev_step_id)
            if consumed_handoff is not None and consumed_handoff.step_id:
                step_ids_to_check.add(consumed_handoff.step_id)

            if step_ids_to_check:
                sorted_steps = sorted(step_ids_to_check)
                bad_steps = list(
                    txn.execute_sql(
                        f"SELECT StepId FROM {TABLE_AGENT_STEPS} "
                        "WHERE StepId IN UNNEST(@step_ids) AND Status = @status "
                        "LIMIT 1",
                        params={"step_ids": sorted_steps, "status": STATUS_QUARANTINED},
                        param_types={
                            "step_ids": param_types.Array(param_types.STRING),
                            "status": param_types.STRING,
                        },
                    )
                )
                if bad_steps:
                    raise QuarantinedError(
                        f"Commit rejected: source/previous step {bad_steps[0][0]!r} is quarantined"
                    )

            handoff_sender_step_id: str | None = None
            if consumed_handoff is not None:
                handoff_rows = list(
                    txn.execute_sql(
                        f"SELECT Status, StepId FROM {TABLE_HANDOFFS} "
                        "WHERE HandoffId = @handoff_id",
                        params={"handoff_id": consumed_handoff.handoff_id},
                        param_types={"handoff_id": param_types.STRING},
                    )
                )
                if not handoff_rows:
                    raise QuarantinedError(
                        f"Commit rejected: handoff {consumed_handoff.handoff_id!r} not found"
                    )
                handoff_status, db_sender_step_id = handoff_rows[0][0], handoff_rows[0][1]
                handoff_sender_step_id = db_sender_step_id

                if db_sender_step_id and db_sender_step_id not in step_ids_to_check:
                    bad_sender = list(
                        txn.execute_sql(
                            f"SELECT StepId FROM {TABLE_AGENT_STEPS} "
                            "WHERE StepId = @step_id AND Status = @status "
                            "LIMIT 1",
                            params={"step_id": db_sender_step_id, "status": STATUS_QUARANTINED},
                            param_types={
                                "step_id": param_types.STRING,
                                "status": param_types.STRING,
                            },
                        )
                    )
                    if bad_sender:
                        raise QuarantinedError(
                            f"Commit rejected: handoff sender step {db_sender_step_id!r} "
                            "is quarantined"
                        )

                if handoff_status == HANDOFF_CANCELLED:
                    raise QuarantinedError(
                        f"Commit rejected: handoff {consumed_handoff.handoff_id!r} was cancelled"
                    )
                if handoff_status == HANDOFF_CONSUMED:
                    raise HandoffConsumedError(
                        f"Commit rejected: handoff {consumed_handoff.handoff_id!r} "
                        "was already consumed"
                    )
                if handoff_status != HANDOFF_QUEUED:
                    raise HandoffConsumedError(
                        f"Commit rejected: handoff {consumed_handoff.handoff_id!r} "
                        f"is in unexpected status {handoff_status!r}"
                    )

            unique_checked_rows = sorted(set(checked_rows) | {(r.table, r.row_key) for r in reads})
            if unique_checked_rows and snapshot_ts is not None:
                bad_rows = list(
                    txn.execute_sql(
                        QUARANTINED_ROWS_GATE_SQL,
                        params={
                            "tables": [t for t, _ in unique_checked_rows],
                            "keys": [k for _, k in unique_checked_rows],
                            "snapshot_ts": snapshot_ts,
                        },
                        param_types={
                            "tables": param_types.Array(param_types.STRING),
                            "keys": param_types.Array(param_types.STRING),
                            "snapshot_ts": param_types.TIMESTAMP,
                        },
                    )
                )
                if bad_rows:
                    raise QuarantinedError(
                        f"Commit rejected: row ({bad_rows[0][0]}, {bad_rows[0][1]}) "
                        f"was quarantined at snapshot {snapshot_ts.isoformat()}"
                    )

            # Re-read recovery policies inside the commit transaction so writes to
            # READ_ONLY_TRACKED tables are rejected even if cached catalog is stale.
            if writes:
                written_tables = sorted({w.table for w in writes})
                read_only_hits = list(
                    txn.execute_sql(
                        f"SELECT TableName FROM {TABLE_TABLE_POLICIES} "
                        "WHERE TableName IN UNNEST(@tables) AND Policy = @policy "
                        "LIMIT 1",
                        params={"tables": written_tables, "policy": POLICY_READ_ONLY_TRACKED},
                        param_types={
                            "tables": param_types.Array(param_types.STRING),
                            "policy": param_types.STRING,
                        },
                    )
                )
                if read_only_hits:
                    raise ReadOnlyTableError(
                        f"Commit rejected: table {read_only_hits[0][0]!r} has policy "
                        f"{POLICY_READ_ONLY_TRACKED}"
                    )

            # ------------------------------------------------------------------
            # 2. Escrow policy lookup and CURRENT_TIMESTAMP()
            # ------------------------------------------------------------------
            need_now = bool(pending_actions) or (
                snapshot_ts is None and (prev_step_id is not None or consumed_handoff is not None)
            )
            now: datetime.datetime | None = None
            if need_now:
                ts_rows = list(txn.execute_sql("SELECT CURRENT_TIMESTAMP()"))
                now = normalize_timestamp(ts_rows[0][0])

            policy_map: dict[str, tuple[int, list[dict[str, Any]]]] = {}
            if pending_actions:
                action_types = sorted({a.action_type for a in pending_actions})
                policy_rows = list(
                    txn.execute_sql(
                        f"SELECT ActionType, HoldSeconds, HoldRules FROM {TABLE_ESCROW_POLICIES} "
                        "WHERE ActionType IN UNNEST(@action_types)",
                        params={"action_types": action_types},
                        param_types={"action_types": param_types.Array(param_types.STRING)},
                    )
                )
                for row in policy_rows:
                    action_type = row[0]
                    hold_seconds = int(row[1])
                    hold_rules = _decode_hold_rules(row[2]) if len(row) >= 3 else []
                    policy_map[action_type] = (hold_seconds, hold_rules)

            # ------------------------------------------------------------------
            # 3. Mutations only (no DML), strict parent-before-child ordering
            # ------------------------------------------------------------------
            # 3a. retcon.AgentSteps (parent for retcon.RowWrites and retcon.StepScopes)
            txn.insert(
                TABLE_AGENT_STEPS,
                columns=[
                    "StepId",
                    "AgentId",
                    "RunId",
                    "TurnSeq",
                    "Kind",
                    "PrevStepId",
                    "SnapshotTs",
                    "CommitTs",
                    "Status",
                    "IncidentId",
                    "QuarantinedAt",
                ],
                values=[
                    [
                        resolved_step_id,
                        agent_id,
                        run_id,
                        turn_seq,
                        kind,
                        prev_step_id,
                        snapshot_ts,
                        spanner.COMMIT_TIMESTAMP,
                        STATUS_CLEAN,
                        None,
                        None,
                    ]
                ],
            )

            # 3b. retcon.RowWrites (interleaved in retcon.AgentSteps)
            if writes:
                txn.insert(
                    TABLE_ROW_WRITES,
                    columns=["StepId", "TableName", "RowKey", "Op", "CommitTs"],
                    values=[
                        [resolved_step_id, w.table, w.row_key, w.op, spanner.COMMIT_TIMESTAMP]
                        for w in writes
                    ],
                )

            # 3c. retcon.StepInputs (deduplicated by PK)
            effective_input_ts = snapshot_ts if snapshot_ts is not None else now
            step_input_rows: list[list[Any]] = []
            seen_input_pks: set[tuple[str, str, str, str, str]] = set()

            for r in reads:
                pk = (r.source_step_id, resolved_step_id, INPUT_READ, r.table, r.row_key)
                if pk in seen_input_pks:
                    continue
                seen_input_pks.add(pk)
                step_input_rows.append(
                    [
                        r.source_step_id,
                        resolved_step_id,
                        INPUT_READ,
                        r.table,
                        r.row_key,
                        r.snapshot_ts,
                    ]
                )

            if prev_step_id is not None:
                assert effective_input_ts is not None
                pk = (prev_step_id, resolved_step_id, INPUT_TURN, "", resolved_step_id)
                if pk not in seen_input_pks:
                    seen_input_pks.add(pk)
                    step_input_rows.append(
                        [
                            prev_step_id,
                            resolved_step_id,
                            INPUT_TURN,
                            "",
                            resolved_step_id,
                            effective_input_ts,
                        ]
                    )

            if consumed_handoff is not None:
                assert effective_input_ts is not None
                sender_id = handoff_sender_step_id or consumed_handoff.step_id or UNTRACKED_STEP_ID
                pk = (
                    sender_id,
                    resolved_step_id,
                    INPUT_HANDOFF,
                    "",
                    consumed_handoff.handoff_id,
                )
                if pk not in seen_input_pks:
                    seen_input_pks.add(pk)
                    step_input_rows.append(
                        [
                            sender_id,
                            resolved_step_id,
                            INPUT_HANDOFF,
                            "",
                            consumed_handoff.handoff_id,
                            effective_input_ts,
                        ]
                    )

            if step_input_rows:
                txn.insert(
                    TABLE_STEP_INPUTS,
                    columns=[
                        "SourceStepId",
                        "StepId",
                        "Kind",
                        "TableName",
                        "RowKey",
                        "SnapshotTs",
                    ],
                    values=step_input_rows,
                )

            # 3d. retcon.StepScopes (interleaved in retcon.AgentSteps)
            if scopes:
                txn.insert(
                    TABLE_STEP_SCOPES,
                    columns=[
                        "StepId",
                        "ScopeSeq",
                        "TableName",
                        "Kind",
                        "Filters",
                        "RowLimit",
                        "SnapshotTs",
                    ],
                    values=[
                        [
                            resolved_step_id,
                            idx,
                            scope.table,
                            scope.kind,
                            _to_json_value(scope.filters),
                            scope.row_limit,
                            scope.snapshot_ts,
                        ]
                        for idx, scope in enumerate(scopes)
                    ],
                )

            # 3e. Business-table mutations (inline tracking columns or atomic retcon.RowHeads)
            for w in writes:
                table_meta = self._catalog.get_table(w.table)
                col_map = table_meta.column_map
                is_sidecar = table_meta.tracking_mode == TRACKING_MODE_SIDECAR
                if w.op == OP_INSERT:
                    assert w.row is not None
                    cols = list(w.row.keys())
                    vals = [_encode_business_value(w.row[c], col_map[c]) for c in w.row]
                    if not is_sidecar:
                        cols.extend([RETCON_STEP_ID_COL, RETCON_COMMIT_TS_COL])
                        vals.extend([resolved_step_id, spanner.COMMIT_TIMESTAMP])
                    txn.insert(w.table, columns=cols, values=[vals])
                    if is_sidecar:
                        txn.insert_or_update(
                            TABLE_ROW_HEADS,
                            columns=["TableName", "RowKey", "LastStepId", "LastCommitTs"],
                            values=[
                                [w.table, w.row_key, resolved_step_id, spanner.COMMIT_TIMESTAMP]
                            ],
                        )
                elif w.op == OP_UPDATE:
                    assert w.row is not None
                    cols = list(w.row.keys())
                    vals = [_encode_business_value(w.row[c], col_map[c]) for c in w.row]
                    if not is_sidecar:
                        cols.extend([RETCON_STEP_ID_COL, RETCON_COMMIT_TS_COL])
                        vals.extend([resolved_step_id, spanner.COMMIT_TIMESTAMP])
                    txn.update(w.table, columns=cols, values=[vals])
                    if is_sidecar:
                        txn.insert_or_update(
                            TABLE_ROW_HEADS,
                            columns=["TableName", "RowKey", "LastStepId", "LastCommitTs"],
                            values=[
                                [w.table, w.row_key, resolved_step_id, spanner.COMMIT_TIMESTAMP]
                            ],
                        )
                elif w.op == OP_DELETE:
                    txn.delete(w.table, spanner.KeySet(keys=[list(w.key_values)]))
                    if is_sidecar:
                        txn.delete(
                            TABLE_ROW_HEADS,
                            spanner.KeySet(keys=[[w.table, w.row_key]]),
                        )
                else:
                    raise ValueError(f"Unsupported WriteOp.op: {w.op!r}")

            # 3f. retcon.Handoffs + retcon_HandoffQueue send (top-level non-interleaved queue)
            for h in pending_handoffs:
                txn.insert(
                    TABLE_HANDOFFS,
                    columns=[
                        "HandoffId",
                        "StepId",
                        "ToAgent",
                        "Payload",
                        "Status",
                        "ConsumedByStepId",
                        "ReplayOf",
                        "IncidentId",
                        "CreatedAt",
                    ],
                    values=[
                        [
                            h.handoff_id,
                            resolved_step_id,
                            h.to_agent,
                            _to_json_value(h.payload),
                            HANDOFF_QUEUED,
                            None,
                            None,
                            None,
                            spanner.COMMIT_TIMESTAMP,
                        ]
                    ],
                )
                txn.send(
                    QUEUE_HANDOFF,
                    key=[h.handoff_id],
                    payload=_to_json_value({"to_agent": h.to_agent}),
                )

            # 3g. retcon.Actions + optional retcon_ActionQueue send (D23, I9)
            for a in pending_actions:
                assert now is not None
                base_hold, hold_rules = policy_map.get(a.action_type, (DEFAULT_HOLD_SECONDS, []))
                hold_seconds, require_approval = evaluate_hold_rules(
                    base_hold, hold_rules, a.payload
                )
                hold_until = now + datetime.timedelta(seconds=hold_seconds)
                approval_status = APPROVAL_REQUIRED if require_approval else None
                txn.insert(
                    TABLE_ACTIONS,
                    columns=[
                        "ActionId",
                        "StepId",
                        "ActionType",
                        "Payload",
                        "Status",
                        "ApprovalStatus",
                        "HoldUntil",
                        "SendingAt",
                        "SentAt",
                        "IncidentId",
                        "CreatedAt",
                    ],
                    values=[
                        [
                            a.action_id,
                            resolved_step_id,
                            a.action_type,
                            _to_json_value(a.payload),
                            ACTION_PENDING,
                            approval_status,
                            hold_until,
                            None,
                            None,
                            None,
                            spanner.COMMIT_TIMESTAMP,
                        ]
                    ],
                )
                if not require_approval:
                    txn.send(
                        QUEUE_ACTION,
                        key=[a.action_id],
                        payload=_to_json_value({"action_type": a.action_type}),
                        deliver_time=hold_until,
                    )

            # 3h. Consumed handoff update + ack on retcon_HandoffQueue
            if consumed_handoff is not None:
                txn.update(
                    TABLE_HANDOFFS,
                    columns=["HandoffId", "Status", "ConsumedByStepId"],
                    values=[[consumed_handoff.handoff_id, HANDOFF_CONSUMED, resolved_step_id]],
                )
                txn.ack(
                    QUEUE_HANDOFF,
                    key=[consumed_handoff.handoff_id],
                    ignore_not_found=True,
                )

        self._database.run_in_transaction(_txn_body)
        committed_ts = getattr(last_txn[0], "committed", None)
        if committed_ts is None:
            raise RuntimeError("Spanner transaction committed without a commit timestamp")
        return CommitResult(step_id=resolved_step_id, commit_ts=normalize_timestamp(committed_ts))
