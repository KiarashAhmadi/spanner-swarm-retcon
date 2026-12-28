"""Dynamic MCP tool generation and dispatch from Spanner catalog, policies, and escrow config."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import mcp.types as mcp_types
from google.cloud.spanner_v1.data_types import JsonObject
from retcon.catalog import Catalog, TableSchema
from retcon.client import Client, Turn
from retcon.committer import evaluate_hold_rules
from retcon.errors import (
    DuplicateWriteError,
    HandoffConsumedError,
    QuarantinedError,
    ReadOnlyTableError,
    TransactionStateError,
    UnboundedQueryError,
)
from retcon.types import (
    DEFAULT_HOLD_SECONDS,
    KIND_AGENT,
    POLICY_MVCC_RESTORE,
    POLICY_READ_ONLY_TRACKED,
    TABLE_ESCROW_POLICIES,
    VALID_STEP_KINDS,
    format_timestamp_rfc3339_utc,
)

from retcon_mcp.auth import (
    AUTH_MODE_NONE,
    AuthPolicy,
    ForbiddenAgentError,
    UnauthenticatedError,
    log_turn_event,
)
from retcon_mcp.queries import (
    NamedQuerySpec,
    build_named_query_input_schema,
    coerce_named_query_params,
    validate_named_query,
)
from retcon_mcp.schema import (
    coerce_key_for_table,
    coerce_row_for_table,
    coerce_where_for_table,
    data_columns,
    spanner_type_to_json_schema,
    table_tool_suffix,
    to_json_safe,
    vector_columns,
)
from retcon_mcp.turns import (
    DEFAULT_PRINCIPAL,
    TurnConflictError,
    TurnStore,
    TurnTooLargeError,
    UnknownTurnError,
)

TABLE_POLICIES_NAME = "retcon.TablePolicies"

_AGGREGATE_OPS = ("COUNT", "SUM", "MIN", "MAX", "AVG")
_logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class EscrowPolicyInfo:
    """Loaded metadata for a configured retcon.EscrowPolicies row."""

    action_type: str
    risk_tier: str
    hold_seconds: int
    hold_rules: tuple[dict[str, Any], ...] = field(default_factory=tuple)


def _decode_json_list(raw: Any) -> tuple[dict[str, Any], ...]:
    if raw is None:
        return ()
    if isinstance(raw, JsonObject):
        serialized = raw.serialize()
        if not serialized:
            return ()
        parsed = json.loads(serialized)
    elif isinstance(raw, str):
        parsed = json.loads(raw)
    else:
        parsed = raw
    if not isinstance(parsed, list):
        return ()
    return tuple(item for item in parsed if isinstance(item, dict))


def load_table_policies(database: Any, catalog: Catalog) -> dict[str, str]:
    """Return {table_name: policy} from Catalog metadata and/or retcon.TablePolicies."""
    policies: dict[str, str] = {}
    for name, table_meta in catalog.tables.items():
        attr_policy = getattr(table_meta, "policy", None)
        if attr_policy:
            policies[name] = str(attr_policy).upper()

    if database is None:
        return policies

    try:
        with database.snapshot() as snap:
            rows = list(snap.execute_sql(f"SELECT TableName, Policy FROM {TABLE_POLICIES_NAME}"))
        for table_name, policy in rows:
            policies[str(table_name)] = str(policy).upper()
    except Exception as exc:  # noqa: BLE001
        # Tolerate databases that have not applied M7 schema yet (e.g. offline mocks).
        _logger.debug("Skipping retcon.TablePolicies lookup: %s", exc)
    return policies


def load_escrow_policies(database: Any) -> dict[str, EscrowPolicyInfo]:
    """Load configured action types, holds, and hold rules from retcon.EscrowPolicies."""
    if database is None:
        return {}
    policies: dict[str, EscrowPolicyInfo] = {}
    try:
        with database.snapshot() as snap:
            rows = list(
                snap.execute_sql(
                    "SELECT ActionType, RiskTier, HoldSeconds, HoldRules "
                    f"FROM {TABLE_ESCROW_POLICIES} ORDER BY ActionType"
                )
            )
        for action_type, risk_tier, hold_seconds, hold_rules in rows:
            policies[str(action_type)] = EscrowPolicyInfo(
                action_type=str(action_type),
                risk_tier=str(risk_tier),
                hold_seconds=int(hold_seconds),
                hold_rules=_decode_json_list(hold_rules),
            )
        return policies
    except Exception as exc:  # noqa: BLE001
        _logger.debug("Retrying retcon.EscrowPolicies lookup without HoldRules: %s", exc)

    # Fallback for pre-M7 schema without HoldRules column.
    try:
        with database.snapshot() as snap:
            rows = list(
                snap.execute_sql(
                    "SELECT ActionType, RiskTier, HoldSeconds "
                    f"FROM {TABLE_ESCROW_POLICIES} ORDER BY ActionType"
                )
            )
        for action_type, risk_tier, hold_seconds in rows:
            policies[str(action_type)] = EscrowPolicyInfo(
                action_type=str(action_type),
                risk_tier=str(risk_tier),
                hold_seconds=int(hold_seconds),
            )
    except Exception as exc:  # noqa: BLE001
        _logger.debug("Skipping retcon.EscrowPolicies lookup: %s", exc)
    return policies


def _ok_result(payload: dict[str, Any]) -> mcp_types.CallToolResult:
    safe = to_json_safe(payload)
    return mcp_types.CallToolResult(
        is_error=False,
        content=[mcp_types.TextContent(type="text", text=json.dumps(safe))],
        structured_content=safe,
    )


def error_result(
    *,
    code: str,
    message: str,
    retryable: bool = False,
    stop: bool = False,
) -> mcp_types.CallToolResult:
    payload = {
        "error": code,
        "retryable": retryable,
        "stop": stop,
        "message": message,
    }
    return mcp_types.CallToolResult(
        is_error=True,
        content=[mcp_types.TextContent(type="text", text=json.dumps(payload))],
        structured_content=payload,
    )


def _build_pk_object_schema(table: TableSchema) -> dict[str, Any]:
    return {
        "type": "object",
        "properties": {
            col.name: spanner_type_to_json_schema(col.spanner_type, nullable=False)
            for col in table.pk_columns
        },
        "required": [col.name for col in table.pk_columns],
        "additionalProperties": False,
    }


def _build_where_object_schema(table: TableSchema, *, required_non_empty: bool) -> dict[str, Any]:
    schema: dict[str, Any] = {
        "type": "object",
        "properties": {
            col.name: spanner_type_to_json_schema(col.spanner_type, nullable=col.is_nullable)
            for col in data_columns(table)
        },
        "additionalProperties": False,
    }
    if required_non_empty:
        schema["minProperties"] = 1
    return schema


def _build_insert_row_schema(table: TableSchema) -> dict[str, Any]:
    cols = data_columns(table)
    return {
        "type": "object",
        "properties": {
            col.name: spanner_type_to_json_schema(col.spanner_type, nullable=col.is_nullable)
            for col in cols
        },
        "required": [col.name for col in cols if not col.is_nullable],
        "additionalProperties": False,
    }


def _build_update_row_schema(table: TableSchema) -> dict[str, Any]:
    cols = data_columns(table)
    pk_names = {col.name for col in table.pk_columns}
    return {
        "type": "object",
        "properties": {
            col.name: spanner_type_to_json_schema(
                col.spanner_type,
                nullable=(False if col.name in pk_names else col.is_nullable),
            )
            for col in cols
        },
        "required": [col.name for col in table.pk_columns],
        "additionalProperties": False,
    }


def _turn_id_arg(args: Mapping[str, Any]) -> str:
    raw = args.get("turn_id")
    return raw if isinstance(raw, str) else ""


ToolHandler = Callable[[Mapping[str, Any], str], dict[str, Any]]


class ToolRegistry:
    """Generated MCP tool definitions and handlers for a Retcon-attached Spanner database."""

    def __init__(
        self,
        *,
        client: Client,
        turns: TurnStore,
        catalog: Catalog,
        table_policies: Mapping[str, str],
        escrow_policies: Mapping[str, EscrowPolicyInfo],
        named_queries: Sequence[NamedQuerySpec] | None = None,
        auth: AuthPolicy | None = None,
    ) -> None:
        self._client = client
        self._turns = turns
        self._catalog = catalog
        self._table_policies = {k: v.upper() for k, v in table_policies.items()}
        self._escrow_policies = dict(escrow_policies)
        self._named_queries_input = tuple(named_queries) if named_queries is not None else ()
        self._named_queries: dict[str, NamedQuerySpec] = {}
        self._auth = auth if auth is not None else AuthPolicy(mode=AUTH_MODE_NONE)
        self._tools: list[mcp_types.Tool] = []
        self._handlers: dict[str, ToolHandler] = {}
        self._build()

    @property
    def table_policies(self) -> dict[str, str]:
        return dict(self._table_policies)

    @property
    def escrow_policies(self) -> dict[str, EscrowPolicyInfo]:
        return dict(self._escrow_policies)

    @property
    def named_queries(self) -> dict[str, NamedQuerySpec]:
        return dict(self._named_queries)

    def list_tools(self) -> list[mcp_types.Tool]:
        return list(self._tools)

    def _register(
        self,
        *,
        name: str,
        description: str,
        input_schema: dict[str, Any],
        handler: ToolHandler,
    ) -> None:
        self._tools.append(
            mcp_types.Tool(
                name=name,
                description=description,
                input_schema=input_schema,
            )
        )
        self._handlers[name] = handler

    def _build(self) -> None:
        self._register_lifecycle_tools()
        self._register_handoff_tools()
        self._register_action_tool()
        for table_name in sorted(self._catalog.tables):
            self._register_table_tools(self._catalog.tables[table_name])
        self._register_named_query_tools()

    # ------------------------------------------------------------------
    # Fixed lifecycle tools
    # ------------------------------------------------------------------

    def _register_lifecycle_tools(self) -> None:
        self._register(
            name="begin_turn",
            description=(
                "Start a Retcon agent turn. Returns a turn_id used by all read, write, "
                "handoff, and action tools until commit_turn or abort_turn is called."
            ),
            input_schema={
                "type": "object",
                "properties": {
                    "agent_id": {"type": "string", "minLength": 1},
                    "run_id": {"type": "string", "minLength": 1},
                    "handoff_id": {"type": "string", "minLength": 1},
                    "kind": {
                        "type": "string",
                        "enum": sorted(VALID_STEP_KINDS),
                        "default": KIND_AGENT,
                    },
                },
                "required": ["agent_id"],
                "additionalProperties": False,
            },
            handler=self._handle_begin_turn,
        )

        self._register(
            name="commit_turn",
            description=(
                "Atomically commit all staged writes, handoffs, actions, and causal lineage "
                "for turn_id through the serializable Retcon quarantine gate (I1, I2, I10)."
            ),
            input_schema={
                "type": "object",
                "properties": {
                    "turn_id": {"type": "string", "minLength": 1},
                },
                "required": ["turn_id"],
                "additionalProperties": False,
            },
            handler=self._handle_commit_turn,
        )

        self._register(
            name="abort_turn",
            description="Discard an active turn without writing anything to Cloud Spanner.",
            input_schema={
                "type": "object",
                "properties": {
                    "turn_id": {"type": "string", "minLength": 1},
                },
                "required": ["turn_id"],
                "additionalProperties": False,
            },
            handler=self._handle_abort_turn,
        )

    def _handle_begin_turn(self, args: Mapping[str, Any], principal: str) -> dict[str, Any]:
        agent_id = args.get("agent_id")
        if not isinstance(agent_id, str) or not agent_id:
            raise ValueError("agent_id must be a non-empty string")
        run_id = args.get("run_id")
        if run_id is not None and (not isinstance(run_id, str) or not run_id):
            raise ValueError("run_id must be a non-empty string when provided")
        handoff_id = args.get("handoff_id")
        if handoff_id is not None and (not isinstance(handoff_id, str) or not handoff_id):
            raise ValueError("handoff_id must be a non-empty string when provided")
        kind = args.get("kind", KIND_AGENT)
        if not isinstance(kind, str):
            raise TypeError("kind must be a string")

        self._auth.authorize_begin_turn(principal, agent_id, kind)
        handoff = None
        if handoff_id is not None:
            handoff = self._turns.resolve_handoff(handoff_id)
            self._auth.authorize_handoff_target(principal, handoff.to_agent)

        meta = self._turns.begin_turn(
            principal=principal,
            agent_id=agent_id,
            run_id=run_id,
            handoff=handoff,
            kind=kind,
        )
        log_turn_event(
            "begin_turn",
            principal=principal,
            agent_id=meta.agent_id,
            run_id=meta.run_id,
            turn_id=meta.turn_id,
            step_id=meta.step_id,
        )
        return {
            "turn_id": meta.turn_id,
            "agent_id": meta.agent_id,
            "run_id": meta.run_id,
            "turn_seq": meta.turn_seq,
            "prev_step_id": meta.prev_step_id,
        }

    def _handle_commit_turn(self, args: Mapping[str, Any], principal: str) -> dict[str, Any]:
        turn_id = args.get("turn_id")
        if not isinstance(turn_id, str) or not turn_id:
            raise ValueError("turn_id must be a non-empty string")
        meta, result = self._turns.commit_turn(turn_id, principal=principal)
        log_turn_event(
            "commit_turn",
            principal=principal,
            agent_id=meta.agent_id,
            run_id=meta.run_id,
            turn_id=meta.turn_id,
            step_id=result.step_id,
        )
        return {
            "turn_id": meta.turn_id,
            "step_id": result.step_id,
            "commit_ts": format_timestamp_rfc3339_utc(result.commit_ts),
            "run_id": meta.run_id,
            "turn_seq": meta.turn_seq,
        }

    def _handle_abort_turn(self, args: Mapping[str, Any], principal: str) -> dict[str, Any]:
        turn_id = args.get("turn_id")
        if not isinstance(turn_id, str) or not turn_id:
            raise ValueError("turn_id must be a non-empty string")
        self._turns.abort_turn(turn_id, principal=principal)
        return {"turn_id": turn_id, "aborted": True}

    # ------------------------------------------------------------------
    # Fixed handoff tools
    # ------------------------------------------------------------------

    def _register_handoff_tools(self) -> None:
        self._register(
            name="send_handoff",
            description=(
                "Stage an inter-agent handoff message to be queued atomically on commit_turn."
            ),
            input_schema={
                "type": "object",
                "properties": {
                    "turn_id": {"type": "string", "minLength": 1},
                    "to_agent": {"type": "string", "minLength": 1},
                    "payload": {"description": "JSON payload delivered to the receiving agent."},
                },
                "required": ["turn_id", "to_agent", "payload"],
                "additionalProperties": False,
            },
            handler=self._handle_send_handoff,
        )

        self._register(
            name="receive_handoffs",
            description=(
                "Receive queued handoffs from retcon_HandoffQueue. Pass a returned handoff_id "
                "to begin_turn to consume it with causal lineage."
            ),
            input_schema={
                "type": "object",
                "properties": {
                    "to_agent": {"type": "string", "minLength": 1},
                    "max_duration": {
                        "type": "string",
                        "default": "1s",
                        "description": "Receive poll duration such as '500ms' or '5s'.",
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 100,
                        "default": 10,
                    },
                },
                "additionalProperties": False,
            },
            handler=self._handle_receive_handoffs,
        )

    def _handle_send_handoff(self, args: Mapping[str, Any], principal: str) -> dict[str, Any]:
        turn_id = _turn_id_arg(args)
        to_agent = args.get("to_agent")
        if not isinstance(to_agent, str) or not to_agent:
            raise ValueError("to_agent must be a non-empty string")
        if "payload" not in args:
            raise ValueError("payload is required")
        payload = args["payload"]

        def _apply(turn: Turn) -> tuple[dict[str, Any], str]:
            handoff_id = turn.handoff(to_agent, payload)
            op = {
                "op": "handoff",
                "handoff_id": handoff_id,
                "to_agent": to_agent,
                "payload": to_json_safe(payload),
            }
            return op, handoff_id

        handoff_id = self._turns.stage_op(turn_id, principal=principal, apply_fn=_apply)
        return {"handoff_id": handoff_id, "to_agent": to_agent}

    def _handle_receive_handoffs(self, args: Mapping[str, Any], principal: str) -> dict[str, Any]:
        to_agent = args.get("to_agent")
        if to_agent is not None and (not isinstance(to_agent, str) or not to_agent):
            raise ValueError("to_agent must be a non-empty string when provided")
        max_duration = args.get("max_duration", "1s")
        limit = args.get("limit", 10)
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError("limit must be a positive integer")

        self._auth.authorize_receive_handoffs(principal, to_agent)

        received = []
        for handoff in self._client.receive_handoffs(max_duration=max_duration, to_agent=to_agent):
            if not self._auth.allows_agent(principal, handoff.to_agent):
                continue
            received.append(handoff)
            if len(received) >= limit:
                break
        return {
            "handoffs": [
                {
                    "handoff_id": h.handoff_id,
                    "step_id": h.step_id,
                    "to_agent": h.to_agent,
                    "payload": h.payload,
                    "status": h.status,
                    "created_at": (
                        format_timestamp_rfc3339_utc(h.created_at)
                        if h.created_at is not None
                        else None
                    ),
                    "replay_of": h.replay_of,
                }
                for h in received
            ],
            "count": len(received),
        }

    # ------------------------------------------------------------------
    # Escrowed action tool (from retcon.EscrowPolicies)
    # ------------------------------------------------------------------

    def _register_action_tool(self) -> None:
        configured_types = sorted(self._escrow_policies.keys())
        action_type_schema: dict[str, Any] = {"type": "string", "minLength": 1}
        if configured_types:
            action_type_schema["enum"] = configured_types

        self._register(
            name="request_action",
            description=(
                "Stage an escrowed external action to be queued atomically on commit_turn (I9). "
                "Returns the action_id, effective hold window in seconds, and whether operator "
                "approval is required."
            ),
            input_schema={
                "type": "object",
                "properties": {
                    "turn_id": {"type": "string", "minLength": 1},
                    "action_type": action_type_schema,
                    "payload": {"description": "JSON payload sent to the configured action sink."},
                },
                "required": ["turn_id", "action_type", "payload"],
                "additionalProperties": False,
            },
            handler=self._handle_request_action,
        )

    def _handle_request_action(self, args: Mapping[str, Any], principal: str) -> dict[str, Any]:
        turn_id = _turn_id_arg(args)
        action_type = args.get("action_type")
        if not isinstance(action_type, str) or not action_type:
            raise ValueError("action_type must be a non-empty string")
        if self._escrow_policies and action_type not in self._escrow_policies:
            raise ValueError(
                f"Unknown action_type {action_type!r}; configured types: "
                f"{sorted(self._escrow_policies)}"
            )
        if "payload" not in args:
            raise ValueError("payload is required")
        payload = args["payload"]

        def _apply(turn: Turn) -> tuple[dict[str, Any], str]:
            action_id = turn.action(action_type, payload)
            op = {
                "op": "action",
                "action_id": action_id,
                "action_type": action_type,
                "payload": to_json_safe(payload),
            }
            return op, action_id

        action_id = self._turns.stage_op(turn_id, principal=principal, apply_fn=_apply)

        policy = self._escrow_policies.get(action_type)
        if policy is not None:
            hold_seconds, approval_required = evaluate_hold_rules(
                policy.hold_seconds, list(policy.hold_rules), payload
            )
            risk_tier: str | None = policy.risk_tier
        else:
            hold_seconds = DEFAULT_HOLD_SECONDS
            approval_required = False
            risk_tier = None

        return {
            "action_id": action_id,
            "action_type": action_type,
            "hold_seconds": hold_seconds,
            "approval_required": approval_required,
            "risk_tier": risk_tier,
        }

    # ------------------------------------------------------------------
    # Per-table generated tools (no raw SQL tool is ever exposed)
    # ------------------------------------------------------------------

    def _register_table_tools(self, table: TableSchema) -> None:
        suffix = table_tool_suffix(table.name)
        pk_schema = _build_pk_object_schema(table)
        where_opt_schema = _build_where_object_schema(table, required_non_empty=False)
        where_req_schema = _build_where_object_schema(table, required_non_empty=True)
        col_names = [col.name for col in data_columns(table)]
        policy = self._table_policies.get(table.name, POLICY_MVCC_RESTORE)

        # 1. get_<table>
        def _handle_get(
            args: Mapping[str, Any],
            principal: str,
            *,
            _tbl: TableSchema = table,
        ) -> dict[str, Any]:
            turn_id = _turn_id_arg(args)
            key = coerce_key_for_table(_tbl, args.get("key"))
            row = self._turns.run_read(
                turn_id,
                principal=principal,
                fn=lambda turn: turn.get(_tbl.name, key),
            )
            return {"found": row is not None, "row": row}

        self._register(
            name=f"get_{suffix}",
            description=f"Fetch a single row by primary key from {table.name} at the turn snapshot.",
            input_schema={
                "type": "object",
                "properties": {
                    "turn_id": {"type": "string", "minLength": 1},
                    "key": pk_schema,
                },
                "required": ["turn_id", "key"],
                "additionalProperties": False,
            },
            handler=_handle_get,
        )

        # 2. query_<table>
        def _handle_query(
            args: Mapping[str, Any],
            principal: str,
            *,
            _tbl: TableSchema = table,
        ) -> dict[str, Any]:
            turn_id = _turn_id_arg(args)
            where = coerce_where_for_table(_tbl, args.get("where"), required=False)
            order_by = args.get("order_by")
            if order_by is not None and not isinstance(order_by, str):
                raise ValueError("order_by must be a string")
            limit = args.get("limit", 50)
            rows = self._turns.run_read(
                turn_id,
                principal=principal,
                fn=lambda turn: turn.query(_tbl.name, where=where, order_by=order_by, limit=limit),
            )
            return {"rows": rows, "count": len(rows)}

        self._register(
            name=f"query_{suffix}",
            description=(
                f"Query rows from {table.name} with optional typed equality filters and limit."
            ),
            input_schema={
                "type": "object",
                "properties": {
                    "turn_id": {"type": "string", "minLength": 1},
                    "where": where_opt_schema,
                    "order_by": {"type": "string"},
                    "limit": {"type": "integer", "minimum": 1, "default": 50},
                },
                "required": ["turn_id"],
                "additionalProperties": False,
            },
            handler=_handle_query,
        )

        # 3. aggregate_<table> (filter required in JSON Schema AND enforced by SDK; I11)
        def _handle_aggregate(
            args: Mapping[str, Any],
            principal: str,
            *,
            _tbl: TableSchema = table,
        ) -> dict[str, Any]:
            turn_id = _turn_id_arg(args)
            op = args.get("op")
            if not isinstance(op, str) or op.upper() not in _AGGREGATE_OPS:
                raise ValueError(f"op must be one of {_AGGREGATE_OPS}")
            column = args.get("column")
            if column is not None and not isinstance(column, str):
                raise ValueError("column must be a string when provided")
            where = coerce_where_for_table(_tbl, args.get("where"), required=True)
            op_upper = op.upper()
            value = self._turns.run_read(
                turn_id,
                principal=principal,
                fn=lambda turn: turn.aggregate(_tbl.name, op_upper, column=column, where=where),
            )
            return {"op": op_upper, "column": column, "value": value}

        agg_props: dict[str, Any] = {
            "turn_id": {"type": "string", "minLength": 1},
            "op": {"type": "string", "enum": list(_AGGREGATE_OPS)},
            "where": where_req_schema,
        }
        if col_names:
            agg_props["column"] = {"type": "string", "enum": col_names}
        else:
            agg_props["column"] = {"type": "string"}

        self._register(
            name=f"aggregate_{suffix}",
            description=(
                f"Run a bounded, filtered aggregate over {table.name} (non-empty where filter "
                "required; I11)."
            ),
            input_schema={
                "type": "object",
                "properties": agg_props,
                "required": ["turn_id", "op", "where"],
                "additionalProperties": False,
            },
            handler=_handle_aggregate,
        )

        # 4. vector_search_<table> (only for tables with at least one vector column)
        vec_cols = vector_columns(table)
        if vec_cols:
            vec_col_names = [col.name for col in vec_cols]
            default_vec_col = vec_col_names[0] if len(vec_col_names) == 1 else None

            def _handle_vector_search(
                args: Mapping[str, Any],
                principal: str,
                *,
                _tbl: TableSchema = table,
                _vec_names: tuple[str, ...] = tuple(vec_col_names),
                _default_col: str | None = default_vec_col,
            ) -> dict[str, Any]:
                turn_id = _turn_id_arg(args)
                column = args.get("column", _default_col)
                if not isinstance(column, str) or column not in _vec_names:
                    raise ValueError(f"column must be one of {list(_vec_names)}")
                vector = args.get("vector")
                if not isinstance(vector, list) or not vector:
                    raise ValueError("vector must be a non-empty array of numbers")
                k = args.get("k", 5)
                where = coerce_where_for_table(_tbl, args.get("where"), required=False)
                rows = self._turns.run_read(
                    turn_id,
                    principal=principal,
                    fn=lambda turn: turn.vector_search(_tbl.name, column, vector, k=k, where=where),
                )
                return {"rows": rows, "count": len(rows)}

            vec_required = ["turn_id", "vector"]
            if default_vec_col is None:
                vec_required.append("column")

            col_prop: dict[str, Any] = {"type": "string", "enum": vec_col_names}
            if default_vec_col is not None:
                col_prop["default"] = default_vec_col

            self._register(
                name=f"vector_search_{suffix}",
                description=(
                    f"Exact KNN vector search over {table.name} using COSINE_DISTANCE at the "
                    "turn snapshot."
                ),
                input_schema={
                    "type": "object",
                    "properties": {
                        "turn_id": {"type": "string", "minLength": 1},
                        "column": col_prop,
                        "vector": {
                            "type": "array",
                            "items": {"type": "number"},
                            "minItems": 1,
                        },
                        "k": {"type": "integer", "minimum": 1, "default": 5},
                        "where": where_opt_schema,
                    },
                    "required": vec_required,
                    "additionalProperties": False,
                },
                handler=_handle_vector_search,
            )

        # 5. Write tools: NOT generated for READ_ONLY_TRACKED tables (M7.1 / M8.1)
        if policy == POLICY_READ_ONLY_TRACKED:
            return

        def _handle_insert(
            args: Mapping[str, Any],
            principal: str,
            *,
            _tbl: TableSchema = table,
        ) -> dict[str, Any]:
            turn_id = _turn_id_arg(args)
            row = coerce_row_for_table(_tbl, args.get("row"), require_all_non_nullable=True)
            op = {"op": "insert", "table": _tbl.name, "row": to_json_safe(row)}

            def _apply(turn: Turn) -> tuple[dict[str, Any], None]:
                turn.insert(_tbl.name, row)
                return op, None

            self._turns.stage_op(turn_id, principal=principal, apply_fn=_apply)
            return {"staged": True, "op": "INSERT", "table": _tbl.name}

        self._register(
            name=f"insert_{suffix}",
            description=f"Stage a row insert into {table.name} for atomic commit on commit_turn.",
            input_schema={
                "type": "object",
                "properties": {
                    "turn_id": {"type": "string", "minLength": 1},
                    "row": _build_insert_row_schema(table),
                },
                "required": ["turn_id", "row"],
                "additionalProperties": False,
            },
            handler=_handle_insert,
        )

        def _handle_update(
            args: Mapping[str, Any],
            principal: str,
            *,
            _tbl: TableSchema = table,
        ) -> dict[str, Any]:
            turn_id = _turn_id_arg(args)
            row = coerce_row_for_table(_tbl, args.get("row"), require_all_non_nullable=False)
            op = {"op": "update", "table": _tbl.name, "row": to_json_safe(row)}

            def _apply(turn: Turn) -> tuple[dict[str, Any], None]:
                turn.update(_tbl.name, row)
                return op, None

            self._turns.stage_op(turn_id, principal=principal, apply_fn=_apply)
            return {"staged": True, "op": "UPDATE", "table": _tbl.name}

        self._register(
            name=f"update_{suffix}",
            description=f"Stage a row update on {table.name} for atomic commit on commit_turn.",
            input_schema={
                "type": "object",
                "properties": {
                    "turn_id": {"type": "string", "minLength": 1},
                    "row": _build_update_row_schema(table),
                },
                "required": ["turn_id", "row"],
                "additionalProperties": False,
            },
            handler=_handle_update,
        )

        def _handle_delete(
            args: Mapping[str, Any],
            principal: str,
            *,
            _tbl: TableSchema = table,
        ) -> dict[str, Any]:
            turn_id = _turn_id_arg(args)
            key = coerce_key_for_table(_tbl, args.get("key"))
            op = {"op": "delete", "table": _tbl.name, "key": to_json_safe(key)}

            def _apply(turn: Turn) -> tuple[dict[str, Any], None]:
                turn.delete(_tbl.name, key)
                return op, None

            self._turns.stage_op(turn_id, principal=principal, apply_fn=_apply)
            return {"staged": True, "op": "DELETE", "table": _tbl.name}

        self._register(
            name=f"delete_{suffix}",
            description=f"Stage a row delete on {table.name} for atomic commit on commit_turn.",
            input_schema={
                "type": "object",
                "properties": {
                    "turn_id": {"type": "string", "minLength": 1},
                    "key": pk_schema,
                },
                "required": ["turn_id", "key"],
                "additionalProperties": False,
            },
            handler=_handle_delete,
        )

    # ------------------------------------------------------------------
    # Operator-registered named query tools (retcon.NamedQueries, D32)
    # ------------------------------------------------------------------

    def _register_named_query_tools(self) -> None:
        for spec in sorted(self._named_queries_input, key=lambda s: s.name):
            if not spec.enabled:
                continue
            reason = validate_named_query(spec, self._catalog)
            if reason is not None:
                _logger.error("Skipping invalid named query %r: %s", spec.name, reason)
                continue
            tool_name = f"run_{spec.name}"
            if tool_name in self._handlers:
                _logger.error(
                    "Skipping named query %r: tool name %r is already registered",
                    spec.name,
                    tool_name,
                )
                continue
            description = (
                spec.description or f"Execute operator-registered named query {spec.name!r}."
            )

            def _handle_named_query(
                args: Mapping[str, Any],
                principal: str,
                *,
                _spec: NamedQuerySpec = spec,
            ) -> dict[str, Any]:
                turn_id = _turn_id_arg(args)
                coerced_params, p_types = coerce_named_query_params(_spec, args.get("params"))
                rows = self._turns.run_read(
                    turn_id,
                    principal=principal,
                    fn=lambda turn: turn.sql(
                        _spec.statement,
                        params=coerced_params,
                        param_types=p_types,
                        sources=_spec.sources,
                        max_rows=_spec.max_rows,
                    ),
                )
                return {"rows": rows, "count": len(rows)}

            self._register(
                name=tool_name,
                description=description,
                input_schema=build_named_query_input_schema(spec),
                handler=_handle_named_query,
            )
            self._named_queries[spec.name] = spec

    # ------------------------------------------------------------------
    # Dispatch + structured error translation
    # ------------------------------------------------------------------

    def call_tool(
        self,
        name: str,
        arguments: Mapping[str, Any] | None = None,
        *,
        principal: str = DEFAULT_PRINCIPAL,
    ) -> mcp_types.CallToolResult:
        """Execute a registered tool and return a structured MCP CallToolResult."""
        handler = self._handlers.get(name)
        if handler is None:
            return error_result(
                code="UNKNOWN_TOOL",
                message=f"Unknown tool: {name!r}",
                retryable=False,
                stop=False,
            )

        args = arguments if arguments is not None else {}
        try:
            payload = handler(args, principal)
            return _ok_result(payload)
        except UnauthenticatedError as exc:
            return error_result(
                code="UNAUTHENTICATED",
                message=str(exc),
                retryable=False,
                stop=True,
            )
        except ForbiddenAgentError as exc:
            return error_result(
                code="FORBIDDEN_AGENT",
                message=str(exc),
                retryable=False,
                stop=True,
            )
        except QuarantinedError as exc:
            return error_result(
                code="QUARANTINED",
                message=str(exc),
                retryable=False,
                stop=True,
            )
        except UnboundedQueryError as exc:
            return error_result(
                code="UNBOUNDED_QUERY",
                message=str(exc),
                retryable=False,
                stop=False,
            )
        except HandoffConsumedError as exc:
            return error_result(
                code="HANDOFF_CONSUMED",
                message=str(exc),
                retryable=False,
                stop=True,
            )
        except DuplicateWriteError as exc:
            return error_result(
                code="DUPLICATE_WRITE",
                message=str(exc),
                retryable=False,
                stop=False,
            )
        except TransactionStateError as exc:
            return error_result(
                code="TRANSACTION_STATE",
                message=str(exc),
                retryable=False,
                stop=False,
            )
        except ReadOnlyTableError as exc:
            return error_result(
                code="READ_ONLY_TABLE",
                message=str(exc),
                retryable=False,
                stop=False,
            )
        except UnknownTurnError as exc:
            return error_result(
                code="UNKNOWN_TURN",
                message=str(exc),
                retryable=False,
                stop=False,
            )
        except TurnConflictError as exc:
            return error_result(
                code="TURN_CONFLICT",
                message=str(exc),
                retryable=True,
                stop=False,
            )
        except TurnTooLargeError as exc:
            return error_result(
                code="TURN_TOO_LARGE",
                message=str(exc),
                retryable=False,
                stop=False,
            )
        except Exception as exc:  # noqa: BLE001
            if isinstance(exc, (ValueError, TypeError, KeyError)):
                return error_result(
                    code="INVALID_ARGUMENT",
                    message=str(exc),
                    retryable=False,
                    stop=False,
                )
            return error_result(
                code="INTERNAL_ERROR",
                message=f"{type(exc).__name__}: {exc}",
                retryable=False,
                stop=False,
            )
