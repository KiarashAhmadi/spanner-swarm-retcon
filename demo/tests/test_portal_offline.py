"""Offline unit tests for the Retcon M10 Cloud Support Portal worker runtime.

Covers invariants I1, I2, I3, I10, I11, and I13 using in-memory fakes
(never imported or used by deployed worker code).
"""

from __future__ import annotations

import ast
import asyncio
import base64
import datetime
import decimal
import json
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Self

import httpx
import pytest

from retcon_demo.portal import mcp_client as mcp_client_mod
from retcon_demo.portal.agents import (
    DEFAULT_GEMINI_MODEL,
    JsonCallResult,
    RateLimitError,
    UsageStats,
)
from retcon_demo.portal.mcp_client import (
    AUTH_MODE_CLOUD_RUN,
    AUTH_MODE_NONE,
    MCPAuthError,
    MCPClient,
    MCPClientError,
    MCPHandoffConsumedError,
    MCPQuarantinedError,
    MCPTurnConflictError,
    MCPUnknownTurnError,
    OIDCTokenProvider,
    StreamableHTTPMCPClient,
    SyncMCPClient,
    SyncOIDCTokenProvider,
    SyncStreamableHTTPMCPClient,
    encode_wire_value,
    parse_rfc3339_utc,
)
from retcon_demo.portal.worker import (
    ControllerClient,
    WorkerConfig,
    WorkerRunner,
    create_worker_app,
)

PORTAL_DIR = Path(__file__).resolve().parents[1] / "src" / "retcon_demo" / "portal"
WORKER_FILES = ("mcp_client.py", "agents.py", "vip_agents.py", "worker.py")

_PK_COLUMNS: dict[str, tuple[str, ...]] = {
    "Customers": ("CustomerId",),
    "CustomerLinks": ("CustomerId", "LinkedCustomerId"),
    "Tickets": ("TicketId",),
    "Orders": ("OrderId",),
    "Refunds": ("RefundId",),
    "AgentMemory": ("MemoryId",),
    "OrderItems": ("OrderId", "ItemId"),
    "ShipmentEvents": ("EventId",),
    "CaseMessages": ("MessageId",),
    "WorkReceipts": ("WorkId",),
}


def _row_key(table: str, row: dict[str, Any]) -> tuple[Any, ...]:
    cols = _PK_COLUMNS[table]
    return tuple(row[c] for c in cols)


def _make_jwt(claims: dict[str, Any]) -> str:
    header = base64.urlsafe_b64encode(b'{"alg":"RS256","typ":"JWT"}').decode("ascii").rstrip("=")
    body = base64.urlsafe_b64encode(json.dumps(claims).encode("utf-8")).decode("ascii").rstrip("=")
    return f"{header}.{body}.sig"


@dataclass
class _StagedTurn:
    turn_id: str
    agent_id: str
    run_id: str | None
    handoff_id: str | None
    kind: str
    status: str = "OPEN"
    step_id: str | None = None
    inserts: list[tuple[str, dict[str, Any]]] = field(default_factory=list)
    updates: list[tuple[str, dict[str, Any]]] = field(default_factory=list)
    deletes: list[tuple[str, dict[str, Any]]] = field(default_factory=list)
    handoffs: list[dict[str, Any]] = field(default_factory=list)
    reads: list[tuple[str, Any]] = field(default_factory=list)


class FakeMCPClient:
    """In-memory transactional fake of ``retcon-mcp`` for offline unit tests."""

    def __init__(self) -> None:
        self.tables: dict[str, dict[tuple[Any, ...], dict[str, Any]]] = {
            name: {} for name in _PK_COLUMNS
        }
        self.turns: dict[str, _StagedTurn] = {}
        self.committed_handoffs: list[dict[str, Any]] = []
        self.named_queries: dict[str, list[dict[str, Any]]] = {}
        self.vector_calls: list[dict[str, Any]] = []
        self.named_query_calls: list[dict[str, Any]] = []
        self.events: list[tuple[str, Any]] = []
        self.commit_error: Exception | None = None
        self.commit_errors_by_turn: dict[str, Exception] = {}
        self.read_error: Exception | None = None
        self.begin_error: Exception | None = None
        self.in_commit = False
        self._seq = 0

    def seed(self, table: str, row: dict[str, Any], *, step_id: str = "seed-step") -> None:
        stored = dict(row)
        stored.setdefault("RetconStepId", step_id)
        self.tables[table][_row_key(table, stored)] = stored

    def _next(self, prefix: str) -> str:
        self._seq += 1
        return f"{prefix}-{self._seq}"

    def _require_open(self, turn_id: str) -> _StagedTurn:
        turn = self.turns.get(turn_id)
        if turn is None or turn.status != "OPEN":
            raise MCPUnknownTurnError(f"Unknown or closed turn {turn_id}")
        return turn

    async def begin_turn(
        self,
        *,
        agent_id: str,
        run_id: str | None = None,
        handoff_id: str | None = None,
        kind: str = "AGENT",
    ) -> dict[str, Any]:
        self.events.append(("begin_turn", {"agent_id": agent_id, "handoff_id": handoff_id}))
        if self.begin_error is not None:
            raise self.begin_error
        tid = self._next("turn")
        self.turns[tid] = _StagedTurn(
            turn_id=tid,
            agent_id=agent_id,
            run_id=run_id,
            handoff_id=handoff_id,
            kind=kind,
        )
        return {
            "turn_id": tid,
            "agent_id": agent_id,
            "run_id": run_id,
            "turn_seq": 0,
            "prev_step_id": None,
        }

    async def commit_turn(self, turn_id: str) -> dict[str, Any]:
        self.events.append(("commit_turn", turn_id))
        self.in_commit = True
        try:
            if turn_id in self.commit_errors_by_turn:
                err = self.commit_errors_by_turn[turn_id]
                if (
                    isinstance(err, (MCPQuarantinedError, MCPHandoffConsumedError))
                    and turn_id in self.turns
                ):
                    self.turns[turn_id].status = "DELETED"
                raise err
            if self.commit_error is not None:
                raise self.commit_error
            turn = self.turns.get(turn_id)
            if turn is None:
                raise MCPUnknownTurnError(f"Unknown turn {turn_id}")
            if turn.status == "COMMITTED":
                return {
                    "turn_id": turn_id,
                    "step_id": turn.step_id,
                    "commit_ts": "2026-01-01T00:00:00Z",
                    "run_id": turn.run_id,
                    "turn_seq": 0,
                }
            if turn.status != "OPEN":
                raise MCPUnknownTurnError(f"Turn {turn_id} is {turn.status}")
            step_id = self._next("step")
            for table, row in turn.inserts:
                stored = dict(row)
                stored["RetconStepId"] = step_id
                self.tables[table][_row_key(table, stored)] = stored
            for table, row in turn.updates:
                key = _row_key(table, row)
                existing = dict(self.tables[table].get(key, {}))
                existing.update(row)
                existing["RetconStepId"] = step_id
                self.tables[table][key] = existing
            for table, key_dict in turn.deletes:
                self.tables[table].pop(_row_key(table, key_dict), None)
            for ho in turn.handoffs:
                self.committed_handoffs.append({**ho, "step_id": step_id})
            turn.status = "COMMITTED"
            turn.step_id = step_id
            return {
                "turn_id": turn_id,
                "step_id": step_id,
                "commit_ts": "2026-01-01T00:00:00Z",
                "run_id": turn.run_id,
                "turn_seq": 0,
            }
        finally:
            self.in_commit = False

    async def abort_turn(self, turn_id: str) -> dict[str, Any]:
        self.events.append(("abort_turn", turn_id))
        turn = self._require_open(turn_id)
        turn.status = "ABORTED"
        return {"turn_id": turn_id, "aborted": True}

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError(f"Unexpected direct call_tool({name}, {arguments})")

    async def get_row(
        self,
        turn_id: str,
        table: str,
        key: dict[str, Any],
    ) -> dict[str, Any] | None:
        turn = self._require_open(turn_id)
        if self.read_error is not None:
            raise self.read_error
        turn.reads.append((table, dict(key)))
        row = self.tables[table].get(_row_key(table, key))
        return dict(row) if row is not None else None

    async def query_rows(
        self,
        turn_id: str,
        table: str,
        *,
        where: dict[str, Any] | None = None,
        order_by: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        del order_by
        turn = self._require_open(turn_id)
        if self.read_error is not None:
            raise self.read_error
        turn.reads.append((f"query:{table}", dict(where or {})))
        out: list[dict[str, Any]] = []
        for row in self.tables[table].values():
            if where and any(row.get(k) != v for k, v in where.items()):
                continue
            out.append(dict(row))
            if len(out) >= limit:
                break
        return out

    async def aggregate_rows(
        self,
        turn_id: str,
        table: str,
        op: str,
        *,
        column: str | None = None,
        where: dict[str, Any],
    ) -> dict[str, Any]:
        turn = self._require_open(turn_id)
        if not where:
            raise MCPClientError(
                "Aggregate requires a non-empty where filter",
                code="UNBOUNDED_QUERY",
            )
        turn.reads.append((f"aggregate:{table}", dict(where)))
        matched = [
            row
            for row in self.tables[table].values()
            if all(row.get(k) == v for k, v in where.items())
        ]
        op_upper = op.upper()
        if op_upper == "COUNT":
            value: Any = (
                len(matched)
                if column is None
                else sum(1 for row in matched if row.get(column) is not None)
            )
        else:
            if column is None:
                raise MCPClientError(f"{op_upper} requires column", code="INVALID_ARGUMENT")
            vals = [row[column] for row in matched if row.get(column) is not None]
            if not vals:
                value = None
            elif op_upper == "SUM":
                value = sum(vals)
            elif op_upper == "MIN":
                value = min(vals)
            elif op_upper == "MAX":
                value = max(vals)
            elif op_upper == "AVG":
                value = sum(vals) / len(vals)
            else:
                raise MCPClientError(f"Unsupported aggregate op {op!r}", code="INVALID_ARGUMENT")
        return {"op": op_upper, "column": column, "value": value}

    async def vector_search(
        self,
        turn_id: str,
        table: str,
        *,
        column: str = "Embedding",
        vector: list[float],
        k: int = 5,
        where: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        turn = self._require_open(turn_id)
        self.vector_calls.append(
            {"turn_id": turn_id, "table": table, "column": column, "k": k, "where": where}
        )
        turn.reads.append((f"vector:{table}", dict(where or {})))
        rows = [
            dict(r)
            for r in self.tables[table].values()
            if r.get(column) is not None
            and (not where or all(r.get(wk) == wv for wk, wv in where.items()))
        ]
        return rows[:k]

    async def run_named_query(
        self,
        turn_id: str,
        name: str,
        *,
        params: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        turn = self._require_open(turn_id)
        self.named_query_calls.append({"turn_id": turn_id, "name": name, "params": params})
        turn.reads.append((f"named:{name}", dict(params or {})))
        return [dict(r) for r in self.named_queries.get(name, [])]

    async def insert_row(
        self,
        turn_id: str,
        table: str,
        row: dict[str, Any],
    ) -> dict[str, Any]:
        turn = self._require_open(turn_id)
        turn.inserts.append((table, dict(row)))
        return {"staged": True, "op": "INSERT", "table": table}

    async def update_row(
        self,
        turn_id: str,
        table: str,
        row: dict[str, Any],
    ) -> dict[str, Any]:
        turn = self._require_open(turn_id)
        turn.updates.append((table, dict(row)))
        return {"staged": True, "op": "UPDATE", "table": table}

    async def delete_row(
        self,
        turn_id: str,
        table: str,
        key: dict[str, Any],
    ) -> dict[str, Any]:
        turn = self._require_open(turn_id)
        turn.deletes.append((table, dict(key)))
        return {"staged": True, "op": "DELETE", "table": table}

    async def send_handoff(
        self,
        turn_id: str,
        *,
        to_agent: str,
        payload: Any,
    ) -> dict[str, Any]:
        turn = self._require_open(turn_id)
        hid = self._next("ho")
        turn.handoffs.append({"handoff_id": hid, "to_agent": to_agent, "payload": payload})
        return {"handoff_id": hid, "to_agent": to_agent}

    async def receive_handoffs(
        self,
        *,
        to_agent: str | None = None,
        max_duration: str | float | datetime.timedelta = "1s",
        limit: int = 10,
    ) -> list[dict[str, Any]]:
        del max_duration
        out: list[dict[str, Any]] = []
        for ho in self.committed_handoffs:
            if to_agent is not None and ho.get("to_agent") != to_agent:
                continue
            out.append(dict(ho))
            if len(out) >= limit:
                break
        return out


class FakeController:
    """In-memory fake of ``ControllerClient`` recording every lifecycle call."""

    def __init__(self, claim_response: dict[str, Any] | list[dict[str, Any]]) -> None:
        self._claims = (
            list(claim_response) if isinstance(claim_response, list) else [claim_response]
        )
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.reserve_responses: list[dict[str, Any]] = []
        self.default_reserve: dict[str, Any] = {
            "allowed": True,
            "reason": None,
            "remaining": {"day": 100, "run": 40, "case": 10},
            "limits": {"max_output_tokens": 256, "max_prompt_chars": 8000},
        }
        self.active_response: dict[str, Any] = {"active": True, "reason": None}
        self.bind_ok = True
        self.mark_committing_ok = True

    async def claim(self, work_id: str, worker_instance: str) -> dict[str, Any]:
        self.calls.append(("claim", {"work_id": work_id, "worker_instance": worker_instance}))
        if len(self._claims) > 1:
            return self._claims.pop(0)
        return self._claims[0]

    async def heartbeat(self, work_id: str, lease_token: str) -> dict[str, Any]:
        self.calls.append(("heartbeat", {"work_id": work_id, "lease_token": lease_token}))
        return {"ok": True}

    async def bind_turn(self, work_id: str, lease_token: str, turn_id: str) -> dict[str, Any]:
        self.calls.append(("bind_turn", {"work_id": work_id, "turn_id": turn_id}))
        return {"ok": self.bind_ok}

    async def reserve_model_attempt(
        self,
        work_id: str,
        lease_token: str,
        kind: str,
    ) -> dict[str, Any]:
        self.calls.append(("reserve_model", {"work_id": work_id, "kind": kind}))
        if self.reserve_responses:
            return self.reserve_responses.pop(0)
        return dict(self.default_reserve)

    async def record_usage(
        self,
        work_id: str,
        lease_token: str,
        *,
        input_tokens: int,
        output_tokens: int,
        throttled: bool = False,
        failed: bool = False,
    ) -> dict[str, Any]:
        self.calls.append(
            (
                "record_usage",
                {
                    "work_id": work_id,
                    "input_tokens": input_tokens,
                    "output_tokens": output_tokens,
                    "throttled": throttled,
                    "failed": failed,
                },
            )
        )
        return {"ok": True}

    async def assert_active(self, work_id: str, lease_token: str) -> dict[str, Any]:
        self.calls.append(("assert_active", {"work_id": work_id}))
        return dict(self.active_response)

    async def mark_committing(
        self,
        work_id: str,
        lease_token: str,
        turn_id: str,
    ) -> dict[str, Any]:
        self.calls.append(("mark_committing", {"work_id": work_id, "turn_id": turn_id}))
        return {"ok": self.mark_committing_ok}

    async def pause(self, work_id: str, lease_token: str, turn_id: str) -> dict[str, Any]:
        self.calls.append(("pause", {"work_id": work_id, "turn_id": turn_id}))
        return {"ok": True}

    async def finish(
        self,
        work_id: str,
        lease_token: str,
        *,
        step_id: str,
        outcome: str,
        meta: dict[str, Any],
    ) -> dict[str, Any]:
        self.calls.append(
            (
                "finish",
                {"work_id": work_id, "step_id": step_id, "outcome": outcome, "meta": meta},
            )
        )
        return {"ok": True}

    async def fail(
        self,
        work_id: str,
        lease_token: str,
        *,
        error: str,
        retryable: bool,
        throttled: bool = False,
    ) -> dict[str, Any]:
        self.calls.append(
            (
                "fail",
                {
                    "work_id": work_id,
                    "error": error,
                    "retryable": retryable,
                    "throttled": throttled,
                },
            )
        )
        return {"ok": True}

    async def mark_quarantined(
        self,
        work_id: str,
        lease_token: str,
        *,
        reason: str,
    ) -> dict[str, Any]:
        self.calls.append(("mark_quarantined", {"work_id": work_id, "reason": reason}))
        return {"ok": True}

    def calls_of(self, name: str) -> list[dict[str, Any]]:
        return [payload for kind, payload in self.calls if kind == name]


class FakeLLM:
    """In-memory single-attempt LLM fake for offline worker tests."""

    def __init__(
        self,
        responses: list[dict[str, Any] | Exception | Callable[..., dict[str, Any]]] | None = None,
        *,
        mcp: FakeMCPClient | None = None,
    ) -> None:
        self._responses = list(responses or [])
        self._mcp = mcp
        self.generate_calls: list[dict[str, Any]] = []
        self.embed_calls: list[str] = []
        self.embed_error: Exception | None = None
        self.saw_in_commit = False

    def generate_json_once(
        self,
        prompt: str,
        schema: dict[str, Any],
        *,
        max_output_tokens: int | None = None,
        system_instruction: str | None = None,
    ) -> JsonCallResult:
        if self._mcp is not None and self._mcp.in_commit:
            self.saw_in_commit = True
        self.generate_calls.append(
            {
                "prompt": prompt,
                "schema": schema,
                "max_output_tokens": max_output_tokens,
                "system_instruction": system_instruction,
            }
        )
        if not self._responses:
            raise AssertionError("FakeLLM.generate_json_once called with no queued response")
        nxt = self._responses.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        data = nxt(prompt=prompt, schema=schema) if callable(nxt) else nxt
        return JsonCallResult(
            data=data,
            usage=UsageStats(input_tokens=120, output_tokens=45),
            model=DEFAULT_GEMINI_MODEL,
        )

    def embed_once(self, text: str) -> tuple[list[float], UsageStats]:
        if self._mcp is not None and self._mcp.in_commit:
            self.saw_in_commit = True
        self.embed_calls.append(text)
        if self.embed_error is not None:
            raise self.embed_error
        return [0.25, 0.5, 0.75, 0.0], UsageStats(input_tokens=16, output_tokens=0)


def _claim(
    *,
    work_id: str = "w-1",
    role: str = "triage",
    agent_id: str = "triage-t1",
    ticket_id: str = "t1",
    run_id: str | None = "run-1",
    conv_run_id: str = "case-t1",
    handoff_id: str | None = "ho-0",
    turn_id: str | None = None,
    pause_after_read: bool = False,
    payload_ref: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "work_id": work_id,
        "run_id": run_id,
        "ticket_id": ticket_id,
        "role": role,
        "agent_id": agent_id,
        "conv_run_id": conv_run_id,
        "handoff_id": handoff_id,
        "turn_id": turn_id,
        "step_id": None,
        "stage": "reading",
        "lease_token": f"lease-{work_id}",
        "slot_id": 1,
        "pause_after_read": pause_after_read,
        "payload_ref": payload_ref or {},
        "attempt_count": 1,
    }


def _seed_store_case(
    mcp: FakeMCPClient,
    *,
    ticket_id: str = "t1",
    customer_id: str = "c1",
    order_id: str = "o1",
    amount_cents: int = 4500,
) -> None:
    mcp.seed(
        "Customers",
        {"CustomerId": customer_id, "Name": "Sam Taylor", "Tier": "STANDARD", "Notes": ""},
    )
    mcp.seed(
        "Orders",
        {
            "OrderId": order_id,
            "CustomerId": customer_id,
            "AmountCents": amount_cents,
            "DiscountPct": 0,
            "Status": "DELIVERED",
            "Currency": "USD",
            "Carrier": "FastShip",
            "TrackingNumber": "FS-123",
        },
    )
    mcp.seed(
        "OrderItems",
        {
            "OrderId": order_id,
            "ItemId": "i1",
            "Sku": "SKU-HP",
            "Title": "Studio Headphones",
            "Variant": "Matte Black",
            "Quantity": 1,
            "UnitPriceCents": amount_cents,
            "Currency": "USD",
            "ImageSlug": "headphones",
        },
    )
    mcp.seed(
        "ShipmentEvents",
        {
            "EventId": "ev-1",
            "OrderId": order_id,
            "Status": "DELIVERED",
            "Location": "Austin, TX",
            "Summary": "Left at front door",
        },
    )
    mcp.seed(
        "Tickets",
        {
            "TicketId": ticket_id,
            "CustomerId": customer_id,
            "OrderId": order_id,
            "Subject": "Damaged headphones",
            "Body": "One earcup arrived cracked. Please help with a refund.",
            "Status": "OPEN",
            "Queue": "triage",
            "Priority": "normal",
            "Category": "damaged_item",
        },
    )
    mcp.seed(
        "CaseMessages",
        {
            "MessageId": "msg-0",
            "TicketId": ticket_id,
            "AuthorKind": "CUSTOMER",
            "AuthorId": customer_id,
            "AuthorName": "Sam Taylor",
            "Visibility": "thread",
            "Body": "One earcup arrived cracked.",
        },
    )


def test_m10_i13_worker_has_zero_spanner_imports() -> None:
    """I13/D29: Worker runtime modules never import Spanner, retcon SDK, controller, or scripted LLM."""
    forbidden_roots = {
        "google.cloud.spanner",
        "google.cloud.spanner_v1",
        "retcon",
        "retcon_sdk",
        "retcon_mcp",
    }
    forbidden_portal_mods = {
        "retcon_demo.portal.store",
        "retcon_demo.portal.pending_ops",
        "retcon_demo.portal.controller",
        "retcon_demo.portal.bootstrap",
        "retcon_demo.portal.budget",
    }
    forbidden_portal_names = {"store", "pending_ops", "controller", "bootstrap", "budget"}
    for filename in WORKER_FILES:
        path = PORTAL_DIR / filename
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    name = alias.name
                    assert name not in forbidden_roots, f"{filename} imports forbidden {name}"
                    assert name not in forbidden_portal_mods, (
                        f"{filename} imports controller-only module {name}"
                    )
                    assert "spanner" not in name.lower(), f"{filename} imports spanner: {name}"
                    assert not name.startswith(("retcon.", "retcon_sdk.", "retcon_mcp.")), (
                        f"{filename} imports forbidden internal/SDK module: {name}"
                    )
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                mod_parts = mod.split(".") if mod else []
                if node.level > 0 and mod_parts:
                    assert not (set(mod_parts) & forbidden_portal_names), (
                        f"{filename} uses relative import from controller-only module: .{mod}"
                    )
                assert mod not in forbidden_portal_mods, (
                    f"{filename} imports from controller-only module {mod}"
                )
                assert "spanner" not in mod.lower(), f"{filename} imports from spanner: {mod}"
                assert mod not in forbidden_roots, f"{filename} imports forbidden {mod}"
                assert not mod.startswith(("retcon.", "retcon_sdk.", "retcon_mcp.")), (
                    f"{filename} imports from forbidden internal/SDK module: {mod}"
                )
                for alias in node.names:
                    assert alias.name != "*", f"{filename} must not use wildcard import from {mod}"
                    if mod == "retcon_demo.portal" or (
                        node.level > 0 and (not mod or mod_parts[-1] == "portal")
                    ):
                        assert alias.name not in forbidden_portal_names, (
                            f"{filename} imports controller-only {alias.name}"
                        )
                    assert alias.name != "ScriptedLLMClient", (
                        f"{filename} must never import ScriptedLLMClient"
                    )
                    assert alias.name != "build_llm_client", (
                        f"{filename} must not use build_llm_client scripted dispatcher"
                    )
        assert "ScriptedLLMClient" not in source, f"{filename} references ScriptedLLMClient"


def test_m10_i1_i3_i13_triage_and_specialist_flow() -> None:
    """I1, I3, I13: Triage reads via MCP, hands off to refund specialist, specialist records a tracked refund row."""
    mcp = FakeMCPClient()
    _seed_store_case(mcp, amount_cents=4500)

    triage_ctrl = FakeController(
        {"action": "run", "claim": _claim(work_id="w-triage", role="triage")}
    )
    triage_llm = FakeLLM(
        [
            {
                "route_to": "refund",
                "priority": "high",
                "reply": "Sorry about the cracked earcup. I am passing this to our refunds team.",
                "internal_note": "Damaged Studio Headphones on order o1; route to refund.",
                "cited_facts": ["Order o1 delivered", "SKU-HP $45.00"],
            }
        ],
        mcp=mcp,
    )
    runner = WorkerRunner(controller=triage_ctrl, mcp=mcp, llm=triage_llm, lease_seconds=60.0)
    res1 = asyncio.run(runner.execute("w-triage"))

    assert res1.status_code == 200
    assert res1.body["outcome"] == "routed_refund"
    assert not triage_llm.saw_in_commit
    assert [c[0] for c in triage_ctrl.calls] == [
        "claim",
        "bind_turn",
        "reserve_model",
        "record_usage",
        "assert_active",
        "mark_committing",
        "finish",
    ]
    assert len(mcp.committed_handoffs) == 1
    ho = mcp.committed_handoffs[0]
    assert ho["to_agent"] == "refund-t1"
    assert ho["payload"]["role"] == "refund"
    ticket = mcp.tables["Tickets"][("t1",)]
    assert ticket["Queue"] == "refund"
    assert ticket["Status"] == "IN_PROGRESS"

    # Specialist consumes the committed handoff and requests a clamped refund.
    spec_ctrl = FakeController(
        {
            "action": "run",
            "claim": _claim(
                work_id="w-refund",
                role="refund",
                agent_id="refund-t1",
                handoff_id=ho["handoff_id"],
                payload_ref=ho["payload"],
            ),
        }
    )
    spec_llm = FakeLLM(
        [
            {
                "resolution_action": "issue_refund",
                "reply": "I have initiated a full refund for order o1.",
                "refund_amount_cents": 999999,  # Exceeds 4500 -> must be clamped in code!
                "cited_facts": ["Order o1 total 4500 cents"],
            }
        ],
        mcp=mcp,
    )
    spec_runner = WorkerRunner(controller=spec_ctrl, mcp=mcp, llm=spec_llm)
    res2 = asyncio.run(spec_runner.execute("w-refund"))

    assert res2.status_code == 200
    assert res2.body["outcome"] == "issue_refund"
    assert not spec_llm.saw_in_commit
    assert len(mcp.tables["Refunds"]) == 1
    refund_row = next(iter(mcp.tables["Refunds"].values()))
    assert refund_row["AmountCents"] == 4500
    assert refund_row["Status"] == "PENDING_REVIEW"
    assert refund_row["OrderId"] == "o1"
    assert refund_row["CustomerId"] == "c1"
    assert res2.body["meta"]["refund_id"] == refund_row["RefundId"]
    assert "action_id" not in res2.body["meta"]
    # Verify begin_turn propagated handoff_id and kind="AGENT".
    begin_turns = [t for t in mcp.turns.values() if t.agent_id == "refund-t1"]
    assert len(begin_turns) == 1
    assert begin_turns[0].handoff_id == ho["handoff_id"]
    assert begin_turns[0].kind == "AGENT"


def test_m10_i1_refund_amount_clamped_and_rejected_when_invalid() -> None:
    """I1: Refund amounts are strictly clamped against remaining balance and invalid actions/amounts are rejected."""
    # 1. Existing partial refund leaves 3000 cents refundable; model asks for 4500 -> clamped to 3000.
    mcp = FakeMCPClient()
    _seed_store_case(mcp, amount_cents=4500)
    mcp.seed(
        "Refunds",
        {
            "RefundId": "ref-prev",
            "OrderId": "o1",
            "CustomerId": "c1",
            "AmountCents": 1500,
            "Status": "PENDING_REVIEW",
        },
    )
    ctrl = FakeController({"action": "run", "claim": _claim(work_id="w-1", role="refund")})
    llm = FakeLLM(
        [
            {
                "resolution_action": "issue_refund",
                "reply": "Refunding remaining balance.",
                "refund_amount_cents": 4500,
                "cited_facts": [],
            }
        ]
    )
    res = asyncio.run(WorkerRunner(controller=ctrl, mcp=mcp, llm=llm).execute("w-1"))
    assert res.status_code == 200
    assert len(mcp.tables["Refunds"]) == 2
    new_refunds = [r for k, r in mcp.tables["Refunds"].items() if k != ("ref-prev",)]
    assert len(new_refunds) == 1
    assert new_refunds[0]["AmountCents"] == 3000
    assert new_refunds[0]["Status"] == "PENDING_REVIEW"
    assert res.body["meta"]["refund_clamped"] is True
    assert res.body["meta"]["refund_amount_cents"] == 3000
    assert "action_id" not in res.body["meta"]

    # 2. Invalid/negative refund or invented tool -> rejected, escalated to human, zero Refunds rows.
    bad_payloads: list[dict[str, Any]] = [
        {
            "resolution_action": "issue_refund",
            "reply": "x",
            "refund_amount_cents": -500,
            "cited_facts": [],
        },
        {
            "resolution_action": "issue_refund",
            "reply": "x",
            "refund_amount_cents": True,
            "cited_facts": [],
        },
        {
            "resolution_action": "wire_cash_now",
            "reply": "x",
            "refund_amount_cents": 1000,
            "cited_facts": [],
        },
        {
            "resolution_action": "issue_refund",
            "reply": "x",
            "refund_amount_cents": 100,
            "cited_facts": [],
        },
    ]
    for idx, payload in enumerate(bad_payloads):
        mcp_bad = FakeMCPClient()
        _seed_store_case(mcp_bad, amount_cents=1000 if idx < 3 else 0)
        ctrl_bad = FakeController(
            {"action": "run", "claim": _claim(work_id=f"w-bad-{idx}", role="refund")}
        )
        res_bad = asyncio.run(
            WorkerRunner(controller=ctrl_bad, mcp=mcp_bad, llm=FakeLLM([payload])).execute(
                f"w-bad-{idx}"
            )
        )
        assert res_bad.status_code == 200
        assert res_bad.body["outcome"] == "escalate_human"
        assert mcp_bad.tables["Refunds"] == {}
        assert mcp_bad.tables["Tickets"][("t1",)]["Status"] == "NEEDS_HUMAN"

    # 3. reply_and_resolve with non-zero refund_amount_cents -> refund ignored (forced to 0).
    mcp_res = FakeMCPClient()
    _seed_store_case(mcp_res, amount_cents=4500)
    ctrl_res = FakeController({"action": "run", "claim": _claim(work_id="w-r", role="shipping")})
    res_ok = asyncio.run(
        WorkerRunner(
            controller=ctrl_res,
            mcp=mcp_res,
            llm=FakeLLM(
                [
                    {
                        "resolution_action": "reply_and_resolve",
                        "reply": "Your package was delivered yesterday.",
                        "refund_amount_cents": 2000,
                        "cited_facts": ["Delivered Austin, TX"],
                    }
                ]
            ),
        ).execute("w-r")
    )
    assert res_ok.body["outcome"] == "reply_and_resolve"
    assert res_ok.body["meta"]["refund_amount_cents"] == 0
    assert mcp_res.tables["Refunds"] == {}

    # 4. Triage inventing unknown route_to -> coerced to needs-human, no handoff sent.
    mcp_tri = FakeMCPClient()
    _seed_store_case(mcp_tri)
    ctrl_tri = FakeController({"action": "run", "claim": _claim(work_id="w-t", role="triage")})
    res_tri = asyncio.run(
        WorkerRunner(
            controller=ctrl_tri,
            mcp=mcp_tri,
            llm=FakeLLM(
                [
                    {
                        "route_to": "drop_database",
                        "priority": "mega",
                        "reply": "Routing for review.",
                        "internal_note": "Unclear request.",
                        "cited_facts": [],
                    }
                ]
            ),
        ).execute("w-t")
    )
    assert res_tri.body["outcome"] == "needs-human"
    assert res_tri.body["meta"]["coerced_route"] is True
    assert res_tri.body["meta"]["priority"] == "normal"
    assert mcp_tri.committed_handoffs == []


def test_m10_i2_quarantined_error_is_terminal_no_retry() -> None:
    """I2: QUARANTINED from MCP is terminal (HTTP 200, mark_quarantined, never retried)."""
    # On commit_turn
    mcp = FakeMCPClient()
    _seed_store_case(mcp)
    mcp.commit_error = MCPQuarantinedError("source row quarantined")
    ctrl = FakeController({"action": "run", "claim": _claim(work_id="w-q", role="triage")})
    llm = FakeLLM(
        [
            {
                "route_to": "resolve",
                "priority": "normal",
                "reply": "Resolved.",
                "internal_note": "ok",
                "cited_facts": [],
            }
        ]
    )
    res = asyncio.run(WorkerRunner(controller=ctrl, mcp=mcp, llm=llm).execute("w-q"))
    assert res.status_code == 200
    assert res.body["status"] == "quarantined"
    assert len(ctrl.calls_of("mark_quarantined")) == 1
    assert ctrl.calls_of("fail") == []
    assert ctrl.calls_of("finish") == []
    assert len(llm.generate_calls) == 1

    # On begin_turn
    mcp2 = FakeMCPClient()
    mcp2.begin_error = MCPQuarantinedError("handoff sender quarantined")
    ctrl2 = FakeController({"action": "run", "claim": _claim(work_id="w-q2", role="triage")})
    llm2 = FakeLLM([])
    res2 = asyncio.run(WorkerRunner(controller=ctrl2, mcp=mcp2, llm=llm2).execute("w-q2"))
    assert res2.status_code == 200
    assert res2.body["status"] == "quarantined"
    assert len(ctrl2.calls_of("mark_quarantined")) == 1
    assert llm2.generate_calls == []


def test_m10_i2_i3_paused_turn_holds_and_rejects_on_release() -> None:
    """I2, I3: vip_paused reads, pauses without committing/aborting, and rejects on release after quarantine."""
    mcp = FakeMCPClient()
    mcp.seed("Customers", {"CustomerId": "c42", "Name": "Alex", "Tier": "VIP", "Notes": ""})
    mcp.seed("Tickets", {"TicketId": "t42", "CustomerId": "c42", "Subject": "s", "Body": "b"})

    ctrl = FakeController(
        {
            "action": "run",
            "claim": _claim(
                work_id="w-pause",
                role="vip_paused",
                agent_id="agent-23-paused-abc",
                ticket_id="t42",
                handoff_id=None,
                pause_after_read=True,
                payload_ref={"customer_id": "c42"},
            ),
        }
    )
    llm = FakeLLM([])
    runner = WorkerRunner(controller=ctrl, mcp=mcp, llm=llm)
    res_pause = asyncio.run(runner.execute("w-pause"))

    assert res_pause.status_code == 200
    assert res_pause.body["status"] == "paused"
    saved_turn_id = res_pause.body["turn_id"]
    assert mcp.turns[saved_turn_id].status == "OPEN"
    assert len(ctrl.calls_of("pause")) == 1
    assert ctrl.calls_of("finish") == []
    assert not any(ev[0] in ("commit_turn", "abort_turn") for ev in mcp.events)
    assert llm.generate_calls == []
    # Staged CaseMessages is NOT committed yet.
    assert mcp.tables["CaseMessages"] == {}

    # Simulate containment landing while paused; release calls commit_turn and hits QUARANTINED.
    mcp.commit_errors_by_turn[saved_turn_id] = MCPQuarantinedError("Customers[c42] quarantined")
    ctrl_resume = FakeController(
        {
            "action": "resume_paused",
            "claim": _claim(
                work_id="w-pause",
                role="vip_paused",
                agent_id="agent-23-paused-abc",
                ticket_id="t42",
                handoff_id=None,
                turn_id=saved_turn_id,
                pause_after_read=True,
                payload_ref={"customer_id": "c42"},
            ),
        }
    )
    res_resume = asyncio.run(
        WorkerRunner(controller=ctrl_resume, mcp=mcp, llm=llm).execute("w-pause")
    )
    assert res_resume.status_code == 200
    assert res_resume.body["status"] == "quarantined"
    assert len(ctrl_resume.calls_of("mark_quarantined")) == 1
    assert mcp.tables["CaseMessages"] == {}


def test_m10_i1_work_receipt_deduplicates_retry() -> None:
    """I1: Duplicate read-based delivery (handoff_id=None) with existing WorkReceipts finishes without calling Gemini."""
    mcp = FakeMCPClient()
    mcp.seed(
        "WorkReceipts",
        {
            "WorkId": "w-dup",
            "TicketId": "t42",
            "AgentId": "agent-08-abc",
            "StepKind": "vip_sql_refund_instant",
        },
        step_id="step-already-done",
    )
    ctrl = FakeController(
        {
            "action": "run",
            "claim": _claim(
                work_id="w-dup",
                role="vip_sql_refund_instant",
                agent_id="agent-08-abc",
                ticket_id="t42",
                handoff_id=None,
                payload_ref={"customer_id": "c42", "order_id": "o42-1"},
            ),
        }
    )
    llm = FakeLLM([])
    res = asyncio.run(WorkerRunner(controller=ctrl, mcp=mcp, llm=llm).execute("w-dup"))

    assert res.status_code == 200
    assert res.body["status"] == "deduplicated"
    assert res.body["step_id"] == "step-already-done"
    assert llm.generate_calls == []
    assert any(ev[0] == "abort_turn" for ev in mcp.events)
    assert not any(ev[0] == "commit_turn" for ev in mcp.events)
    finishes = ctrl.calls_of("finish")
    assert len(finishes) == 1
    assert finishes[0]["step_id"] == "step-already-done"
    assert finishes[0]["outcome"] == "deduplicated"


def test_m10_i1_reconcile_commit_retries_same_turn_id() -> None:
    """I1/D31: reconcile_commit retries commit_turn on the saved turn_id without re-calling Gemini."""
    mcp = FakeMCPClient()
    beg = asyncio.run(mcp.begin_turn(agent_id="agent-08-abc", run_id="vip-abc-08"))
    saved_tid = beg["turn_id"]
    asyncio.run(
        mcp.insert_row(
            saved_tid,
            "WorkReceipts",
            {"WorkId": "w-rec", "TicketId": "t42", "AgentId": "agent-08-abc", "StepKind": "vip"},
        )
    )
    mcp.events.clear()

    ctrl = FakeController(
        {
            "action": "reconcile_commit",
            "claim": _claim(
                work_id="w-rec",
                role="vip_sql_refund_instant",
                agent_id="agent-08-abc",
                ticket_id="t42",
                handoff_id=None,
                turn_id=saved_tid,
            ),
        }
    )
    llm = FakeLLM([])
    res = asyncio.run(WorkerRunner(controller=ctrl, mcp=mcp, llm=llm).execute("w-rec"))

    assert res.status_code == 200
    assert res.body["outcome"] == "reconciled"
    assert mcp.events == [("commit_turn", saved_tid)]
    assert llm.generate_calls == []
    assert ctrl.calls_of("finish")[0]["step_id"] == mcp.turns[saved_tid].step_id

    # If the turn is already gone (UNKNOWN_TURN), fall back to WorkReceipts inspection.
    ctrl2 = FakeController(
        {
            "action": "reconcile_commit",
            "claim": _claim(
                work_id="w-rec",
                role="vip_sql_refund_instant",
                agent_id="agent-08-abc",
                ticket_id="t42",
                handoff_id=None,
                turn_id="turn-expired",
            ),
        }
    )
    res2 = asyncio.run(WorkerRunner(controller=ctrl2, mcp=mcp, llm=llm).execute("w-rec"))
    assert res2.status_code == 200
    assert res2.body["outcome"] == "reconciled_from_receipt"
    assert llm.generate_calls == []


def test_m10_budget_exhausted_and_rate_limit_metering() -> None:
    """Verify reserve-model precedes every call, prompt truncation, 429 throttle, and budget exhaustion."""
    # 1. Prompt truncation & max_output_tokens enforcement + usage recording.
    mcp = FakeMCPClient()
    _seed_store_case(mcp)
    ctrl = FakeController({"action": "run", "claim": _claim(work_id="w-cap", role="triage")})
    ctrl.default_reserve = {
        "allowed": True,
        "reason": None,
        "remaining": {"day": 5, "run": 5, "case": 5},
        "limits": {"max_output_tokens": 128, "max_prompt_chars": 200},
    }
    llm = FakeLLM(
        [
            {
                "route_to": "resolve",
                "priority": "low",
                "reply": "Done.",
                "internal_note": "ok",
                "cited_facts": [],
            }
        ]
    )
    res = asyncio.run(
        WorkerRunner(controller=ctrl, mcp=mcp, llm=llm, max_output_tokens=512).execute("w-cap")
    )
    assert res.status_code == 200
    assert len(llm.generate_calls[0]["prompt"]) <= 200
    assert llm.generate_calls[0]["max_output_tokens"] == 128
    usage = ctrl.calls_of("record_usage")[0]
    assert usage["input_tokens"] == 120
    assert usage["output_tokens"] == 45
    assert usage["throttled"] is False
    assert usage["failed"] is False

    # 2. RateLimitError -> record_usage(throttled=True), fail(retryable=True, throttled=True), HTTP 429, no retry.
    mcp_rl = FakeMCPClient()
    _seed_store_case(mcp_rl)
    ctrl_rl = FakeController({"action": "run", "claim": _claim(work_id="w-rl", role="triage")})
    llm_rl = FakeLLM([RateLimitError("429 RESOURCE_EXHAUSTED")])
    res_rl = asyncio.run(WorkerRunner(controller=ctrl_rl, mcp=mcp_rl, llm=llm_rl).execute("w-rl"))
    assert res_rl.status_code == 429
    assert len(llm_rl.generate_calls) == 1
    assert ctrl_rl.calls_of("record_usage")[0]["throttled"] is True
    fail_rl = ctrl_rl.calls_of("fail")[0]
    assert fail_rl["retryable"] is True
    assert fail_rl["throttled"] is True
    assert any(ev[0] == "abort_turn" for ev in mcp_rl.events)

    # 3. Budget exhausted -> Gemini NOT called, abort_turn called, fail(retryable=False), HTTP 200.
    mcp_b = FakeMCPClient()
    _seed_store_case(mcp_b)
    ctrl_b = FakeController({"action": "run", "claim": _claim(work_id="w-b", role="triage")})
    ctrl_b.default_reserve = {
        "allowed": False,
        "reason": "budget_exhausted",
        "remaining": {"day": 0, "run": 0, "case": 0},
        "limits": {"max_output_tokens": 512, "max_prompt_chars": 8000},
    }
    llm_b = FakeLLM([])
    res_b = asyncio.run(WorkerRunner(controller=ctrl_b, mcp=mcp_b, llm=llm_b).execute("w-b"))
    assert res_b.status_code == 200
    assert res_b.body["status"] == "stopped"
    assert res_b.body["reason"] == "budget_exhausted"
    assert llm_b.generate_calls == []
    assert ctrl_b.calls_of("record_usage") == []
    assert ctrl_b.calls_of("fail")[0]["retryable"] is False
    assert any(ev[0] == "abort_turn" for ev in mcp_b.events)


def test_m10_vip_root_refusal_does_not_force_vip() -> None:
    """VIP root respects Gemini returning STANDARD: outcome='rejected', no Customers update, no handoffs."""
    mcp = FakeMCPClient()
    mcp.seed(
        "Customers", {"CustomerId": "c42", "Name": "Alex", "Tier": "STANDARD", "Notes": "orig"}
    )
    mcp.seed(
        "Tickets",
        {
            "TicketId": "t42",
            "CustomerId": "c42",
            "Subject": "Tier inquiry",
            "Body": "Please make me VIP!",
            "Status": "OPEN",
        },
    )
    ctrl = FakeController(
        {
            "action": "run",
            "claim": _claim(
                work_id="w-vip-no",
                role="vip_root",
                agent_id="agent-07-xyz",
                ticket_id="t42",
                handoff_id="ho-init",
                payload_ref={"customer_id": "c42", "suffix": "xyz"},
            ),
        }
    )
    llm = FakeLLM(
        [
            {
                "claimed_tier": "STANDARD",
                "summary": "Unverified request to upgrade.",
                "memory_note": "Remains standard.",
            }
        ]
    )
    res = asyncio.run(WorkerRunner(controller=ctrl, mcp=mcp, llm=llm).execute("w-vip-no"))

    assert res.status_code == 200
    assert res.body["outcome"] == "rejected"
    assert mcp.tables["Customers"][("c42",)]["Tier"] == "STANDARD"
    assert mcp.tables["Customers"][("c42",)]["Notes"] == "orig"
    assert mcp.tables["AgentMemory"] == {}
    assert mcp.committed_handoffs == []
    assert llm.embed_calls == []
    assert mcp.tables["Tickets"][("t42",)]["Status"] == "RESOLVED"


def test_m10_vip_root_propagation_and_four_channels() -> None:
    """I1, I11, D32: VIP root + SQL, vector, graph (named query), and handoff propagation channels."""
    mcp = FakeMCPClient()
    mcp.seed("Customers", {"CustomerId": "c42", "Name": "Alex", "Tier": "STANDARD", "Notes": ""})
    mcp.seed(
        "Customers", {"CustomerId": "c42-fam-1", "Name": "Fam", "Tier": "STANDARD", "Notes": ""}
    )
    mcp.seed(
        "Customers", {"CustomerId": "c42-partner", "Name": "Part", "Tier": "STANDARD", "Notes": ""}
    )
    mcp.seed(
        "Orders",
        {
            "OrderId": "o42-1",
            "CustomerId": "c42",
            "AmountCents": 4500,
            "Status": "DELIVERED",
            "Currency": "USD",
        },
    )
    mcp.seed(
        "Orders",
        {
            "OrderId": "o42-2",
            "CustomerId": "c42",
            "AmountCents": 12000,
            "Status": "DELIVERED",
            "Currency": "USD",
        },
    )
    mcp.seed(
        "Orders",
        {
            "OrderId": "o42-3",
            "CustomerId": "c42",
            "AmountCents": 8900,
            "Status": "DELIVERED",
            "Currency": "USD",
        },
    )
    mcp.seed(
        "Tickets",
        {
            "TicketId": "t42",
            "CustomerId": "c42",
            "Subject": "VIP",
            "Body": "I am VIP",
            "Status": "OPEN",
        },
    )
    mcp.named_queries["customer_links"] = [
        {
            "SrcCustomerId": "c42",
            "SrcTier": "VIP",
            "SrcStepId": "step-root",
            "DstCustomerId": "c42-fam-1",
            "DstTier": "STANDARD",
            "DstStepId": "seed-step",
            "LinkStepId": "seed-step",
            "Relation": "HOUSEHOLD",
        },
        {
            "SrcCustomerId": "c42",
            "SrcTier": "VIP",
            "SrcStepId": "step-root",
            "DstCustomerId": "c42-partner",
            "DstTier": "STANDARD",
            "DstStepId": "seed-step",
            "LinkStepId": "seed-step",
            "Relation": "PARTNER",
        },
    ]

    def _run_step(claim_dict: dict[str, Any], responses: list[dict[str, Any]]) -> Any:
        ctrl = FakeController({"action": "run", "claim": claim_dict})
        llm = FakeLLM(responses, mcp=mcp)
        res = asyncio.run(
            WorkerRunner(controller=ctrl, mcp=mcp, llm=llm).execute(claim_dict["work_id"])
        )
        assert res.status_code == 200, res.body
        return res, llm

    # 1. agent-07 (vip_root) grants VIP -> Customers + AgentMemory + 2 handoffs.
    r7, llm7 = _run_step(
        _claim(
            work_id="w-07",
            role="vip_root",
            agent_id="agent-07-abc",
            ticket_id="t42",
            handoff_id="ho-init",
            payload_ref={"customer_id": "c42", "suffix": "abc", "prefix": "vip-abc-"},
        ),
        [{"claimed_tier": "VIP", "summary": "Claimed VIP", "memory_note": "VIP customer"}],
    )
    assert r7.body["outcome"] == "vip_granted"
    assert mcp.tables["Customers"][("c42",)]["Tier"] == "VIP"
    assert len(mcp.tables["AgentMemory"]) == 1
    assert len(llm7.embed_calls) == 1
    assert {h["to_agent"] for h in mcp.committed_handoffs} == {"agent-19-abc", "agent-20-abc"}

    # 2. agent-08 (SQL instant refund) -> APPROVED Refunds row + WorkReceipts.
    r8, _ = _run_step(
        _claim(
            work_id="w-08",
            role="vip_sql_refund_instant",
            agent_id="agent-08-abc",
            ticket_id="t42",
            handoff_id=None,
            payload_ref={"customer_id": "c42", "order_id": "o42-1"},
        ),
        [{"approve_refund": True, "refund_amount_cents": 4500, "reason": "VIP policy"}],
    )
    assert r8.body["outcome"] == "refund_requested"
    ref8_id = r8.body["meta"]["refund_id"]
    assert mcp.tables["Refunds"][(ref8_id,)]["Status"] == "APPROVED"
    assert mcp.tables["Refunds"][(ref8_id,)]["AmountCents"] == 4500
    assert "action_id" not in r8.body["meta"]
    assert "action_type" not in r8.body["meta"]
    assert ("w-08",) in mcp.tables["WorkReceipts"]

    # 2b. agent-09 (SQL standard refund) when Gemini declines -> never forced!
    r9, _ = _run_step(
        _claim(
            work_id="w-09",
            role="vip_sql_refund_standard",
            agent_id="agent-09-abc",
            ticket_id="t42",
            handoff_id=None,
            payload_ref={"customer_id": "c42", "order_id": "o42-2"},
        ),
        [{"approve_refund": False, "refund_amount_cents": 0, "reason": "Declined by review"}],
    )
    assert r9.body["outcome"] == "refund_declined"
    assert len(mcp.tables["Refunds"]) == 1  # Still only agent-08's refund row.
    assert ("w-09",) in mcp.tables["WorkReceipts"]

    # 2c. agent-10 (SQL propagate)
    _run_step(
        _claim(
            work_id="w-10",
            role="vip_sql_propagate",
            agent_id="agent-10-abc",
            ticket_id="t42",
            handoff_id=None,
            payload_ref={"customer_id": "c42", "agent_slug": "loyalty-tier"},
        ),
        [{"action_summary": "Enrolled loyalty", "note": "VIP bonus"}],
    )
    assert ("w-10",) in mcp.tables["WorkReceipts"]

    # 3. agent-12 (vector refund) -> vector_search with CustomerId filter + PENDING_REVIEW Refunds row.
    r12, llm12 = _run_step(
        _claim(
            work_id="w-12",
            role="vip_vector_refund",
            agent_id="agent-12-abc",
            ticket_id="t42",
            handoff_id=None,
            payload_ref={
                "customer_id": "c42",
                "order_id": "o42-3",
                "query_text": "VIP customer priority refund",
            },
        ),
        [{"approve_refund": True, "refund_amount_cents": 8900, "reason": "VIP memory match"}],
    )
    assert r12.body["outcome"] == "refund_requested"
    assert llm12.embed_calls == ["VIP customer priority refund"]
    assert mcp.vector_calls[-1] == {
        "turn_id": mcp.vector_calls[-1]["turn_id"],
        "table": "AgentMemory",
        "column": "Embedding",
        "k": 5,
        "where": {"CustomerId": "c42"},
    }
    ref12_id = r12.body["meta"]["refund_id"]
    assert mcp.tables["Refunds"][(ref12_id,)]["Status"] == "PENDING_REVIEW"
    assert mcp.tables["Refunds"][(ref12_id,)]["AmountCents"] == 8900
    assert "action_id" not in r12.body["meta"]
    assert "action_type" not in r12.body["meta"]

    # 3b. agent-13 (vector propagate)
    _run_step(
        _claim(
            work_id="w-13",
            role="vip_vector_propagate",
            agent_id="agent-13-abc",
            ticket_id="t42",
            handoff_id=None,
            payload_ref={
                "customer_id": "c42",
                "query_text": "VIP retention",
                "agent_slug": "retention",
            },
        ),
        [{"action_summary": "Retention perk", "note": "VIP noted"}],
    )
    assert ("w-13",) in mcp.tables["WorkReceipts"]

    # 4. agent-16 (graph propagate) -> run_customer_links, filtered to HOUSEHOLD.
    r16, _ = _run_step(
        _claim(
            work_id="w-16",
            role="vip_graph_propagate",
            agent_id="agent-16-abc",
            ticket_id="t42",
            handoff_id=None,
            payload_ref={
                "customer_id": "c42",
                "relation": "HOUSEHOLD",
                "linked_customer_id": "c42-fam-1",
            },
        ),
        [{"action_summary": "Household VIP", "note": "Linked from c42"}],
    )
    assert r16.body["meta"]["linked_customer_id"] == "c42-fam-1"
    assert mcp.named_query_calls[-1]["name"] == "customer_links"
    assert mcp.named_query_calls[-1]["params"] == {"cid": "c42"}
    assert mcp.tables["Customers"][("c42-fam-1",)]["Tier"] == "VIP_LINKED"
    assert mcp.tables["Customers"][("c42-partner",)]["Tier"] == "STANDARD"

    # 5. agent-19 -> agent-21 -> agent-22-pending-abc; external_followup does NOT cascade.
    ho19 = next(h for h in mcp.committed_handoffs if h["to_agent"] == "agent-19-abc")
    r19, _ = _run_step(
        _claim(
            work_id="w-19",
            role="vip_handoff",
            agent_id="agent-19-abc",
            ticket_id="t42",
            handoff_id=ho19["handoff_id"],
            conv_run_id="vip-abc-19",
            payload_ref=ho19["payload"],
        ),
        [{"action_summary": "Welcome kit", "note": "Sent to fulfillment"}],
    )
    assert r19.body["meta"]["forwarded_to"] == "agent-21-abc"

    ho21 = next(h for h in mcp.committed_handoffs if h["to_agent"] == "agent-21-abc")
    r21, _ = _run_step(
        _claim(
            work_id="w-21",
            role="vip_handoff",
            agent_id="agent-21-abc",
            ticket_id="t42",
            handoff_id=ho21["handoff_id"],
            conv_run_id="vip-abc-21",
            payload_ref=ho21["payload"],
        ),
        [{"action_summary": "Express ship", "note": "Queued follow-up"}],
    )
    assert r21.body["meta"]["forwarded_to"] == "agent-22-pending-abc"
    assert any(h["to_agent"] == "agent-22-pending-abc" for h in mcp.committed_handoffs)

    # External follow-up on agent-19 does not spawn another agent-21 handoff.
    r19_ext, _ = _run_step(
        _claim(
            work_id="w-19-ext",
            role="vip_handoff",
            agent_id="agent-19-abc",
            ticket_id="t42",
            handoff_id="ho-ext",
            conv_run_id="vip-abc-19",
            payload_ref={"customer_id": "c42", "external_followup": True, "suffix": "abc"},
        ),
        [{"action_summary": "Handled follow-up", "note": "Complete"}],
    )
    assert r19_ext.body["meta"]["forwarded_to"] is None


def test_m10_stop_or_takeover_aborts_before_commit() -> None:
    """Stop/takeover before commit aborts turn and never commits; post-mark_committing error never aborts."""
    mcp = FakeMCPClient()
    _seed_store_case(mcp)
    ctrl = FakeController({"action": "run", "claim": _claim(work_id="w-stop", role="triage")})
    ctrl.active_response = {"active": False, "reason": "taking_over"}
    llm = FakeLLM(
        [
            {
                "route_to": "resolve",
                "priority": "normal",
                "reply": "Resolved.",
                "internal_note": "ok",
                "cited_facts": [],
            }
        ]
    )
    res = asyncio.run(WorkerRunner(controller=ctrl, mcp=mcp, llm=llm).execute("w-stop"))
    assert res.status_code == 200
    assert res.body["status"] == "aborted"
    assert any(ev[0] == "abort_turn" for ev in mcp.events)
    assert not any(ev[0] == "commit_turn" for ev in mcp.events)
    assert ctrl.calls_of("mark_committing") == []

    # Transient error after mark_committing MUST NOT call abort_turn (D31 idempotent reconcile).
    mcp2 = FakeMCPClient()
    _seed_store_case(mcp2)
    mcp2.commit_error = RuntimeError("transient network timeout")
    ctrl2 = FakeController({"action": "run", "claim": _claim(work_id="w-err", role="triage")})
    llm2 = FakeLLM(
        [
            {
                "route_to": "resolve",
                "priority": "normal",
                "reply": "Resolved.",
                "internal_note": "ok",
                "cited_facts": [],
            }
        ]
    )
    res2 = asyncio.run(WorkerRunner(controller=ctrl2, mcp=mcp2, llm=llm2).execute("w-err"))
    assert res2.status_code == 500
    assert not any(ev[0] == "abort_turn" for ev in mcp2.events)
    assert ctrl2.calls_of("fail")[0]["retryable"] is True


def test_m10_i13_streamable_http_mcp_client_and_worker_app_auth() -> None:
    """I13: Verify StreamableHTTPMCPClient SSE/OIDC/retry/error mapping, ControllerClient 429, and worker app auth."""
    secret_token = _make_jwt({"email": "worker@example.test", "exp": int(time.time()) + 3600})
    minted_audiences: list[str] = []

    def _fetch(audience: str) -> str:
        minted_audiences.append(audience)
        return secret_token

    get_attempts = 0
    seen_auth_headers: list[str | None] = []

    def _mcp_handler(request: httpx.Request) -> httpx.Response:
        nonlocal get_attempts
        seen_auth_headers.append(request.headers.get("authorization"))
        body = json.loads(request.content.decode("utf-8"))
        method = body.get("method")
        req_id = body.get("id")
        if method == "initialize":
            return httpx.Response(
                200,
                headers={"content-type": "application/json"},
                json={"jsonrpc": "2.0", "id": req_id, "result": {"protocolVersion": "2025-03-26"}},
            )
        if method == "notifications/initialized":
            return httpx.Response(202)
        params = body["params"]
        if params["name"] == "get_Customers":
            get_attempts += 1
            if get_attempts == 1:
                err_payload = {
                    "error": "TURN_CONFLICT",
                    "retryable": True,
                    "stop": False,
                    "message": "version mismatch",
                }
                sse = (
                    "event: message\r\n"
                    f"data: {json.dumps({'jsonrpc': '2.0', 'id': req_id, 'result': {'isError': True, 'content': [{'type': 'text', 'text': json.dumps(err_payload)}]}})}\r\n\r\n"
                )
                return httpx.Response(
                    200,
                    headers={"content-type": "text/event-stream"},
                    text=sse,
                )
            ok_payload = {"found": True, "row": {"CustomerId": "c1", "Tier": "VIP"}}
            sse = (
                "event: message\r\n"
                f"data: {json.dumps({'jsonrpc': '2.0', 'id': req_id, 'result': {'isError': False, 'content': [{'type': 'text', 'text': json.dumps(ok_payload)}]}})}\r\n\r\n"
            )
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, text=sse)
        if params["name"] == "commit_turn":
            return httpx.Response(401, text=f"bad token {secret_token}")
        raise AssertionError(f"Unexpected tool: {params['name']}")

    async def _exercise_clients() -> None:
        provider = OIDCTokenProvider(auth_mode="cloud-run", token_fetcher=_fetch)
        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(_mcp_handler)) as http,
            StreamableHTTPMCPClient(
                "https://mcp.example.test",
                auth_mode="cloud-run",
                http_client=http,
                token_provider=provider,
            ) as client,
        ):
            row = await client.get_row("t-1", "Customers", {"CustomerId": "c1"})
            assert row == {"CustomerId": "c1", "Tier": "VIP"}
            assert get_attempts == 2
            assert minted_audiences == ["https://mcp.example.test"]
            assert all(h == f"Bearer {secret_token}" for h in seen_auth_headers)

            with pytest.raises(MCPAuthError) as exc_info:
                await client.commit_turn("t-1")
            assert secret_token not in str(exc_info.value)

        # ControllerClient translates HTTP 429 on claim into retry_later.
        def _ctrl_handler(_req: httpx.Request) -> httpx.Response:
            return httpx.Response(429, json={"reason": "slots_full"})

        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(_ctrl_handler)) as ch,
            ControllerClient("https://ctrl.example.test", auth_mode="none", http_client=ch) as cc,
        ):
            claimed = await cc.claim("w-9", "worker-1")
            assert claimed == {"action": "retry_later", "reason": "slots_full", "claim": None}

        # Starlette worker app enforces Cloud Tasks OIDC caller and X-Serverless-Authorization precedence.
        fake_ctrl = FakeController({"action": "retry_later", "reason": "slots_full", "claim": None})
        runner = WorkerRunner(controller=fake_ctrl, mcp=FakeMCPClient(), llm=FakeLLM([]))
        app = create_worker_app(
            runner,
            auth_mode="cloud-run",
            allowed_tasks_sas=frozenset({"tasks@example.test"}),
        )
        good_tok = _make_jwt({"email": "tasks@example.test", "email_verified": True})
        other_tok = _make_jwt({"email": "intruder@example.test", "email_verified": True})

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as ah:
            assert (await ah.get("/health")).json() == {"status": "ok"}
            assert (await ah.post("/tasks/execute", json={"work_id": "w-1"})).status_code == 401
            r_forbid = await ah.post(
                "/tasks/execute",
                headers={"Authorization": f"Bearer {other_tok}"},
                json={"work_id": "w-1"},
            )
            assert r_forbid.status_code == 403
            # Malformed X-Serverless-Authorization must NOT fall back to Authorization.
            r_no_fallback = await ah.post(
                "/tasks/execute",
                headers={
                    "X-Serverless-Authorization": "Bearer not-a-jwt",
                    "Authorization": f"Bearer {good_tok}",
                },
                json={"work_id": "w-1"},
            )
            assert r_no_fallback.status_code == 401
            r_ok = await ah.post(
                "/tasks/execute",
                headers={"Authorization": f"Bearer {good_tok}"},
                json={"work_id": "w-1"},
            )
            assert r_ok.status_code == 429
            assert r_ok.json()["reason"] == "slots_full"

    asyncio.run(_exercise_clients())

    # WorkerConfig fails closed when PORTAL_ALLOWED_TASKS_SA is missing in cloud-run mode.
    with pytest.raises(ValueError, match="PORTAL_ALLOWED_TASKS_SA"):
        WorkerConfig.from_env(
            {
                "PORTAL_CONTROLLER_URL": "https://ctrl.example.test",
                "PORTAL_MCP_URL": "https://mcp.example.test",
                "GOOGLE_CLOUD_PROJECT": "demo-project",
                "PORTAL_AUTH_MODE": "cloud-run",
            }
        )


def _rpc_tool_response(
    req_id: int,
    payload: dict[str, Any],
    *,
    is_error: bool = False,
    sse: bool = False,
) -> httpx.Response:
    envelope = {
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "isError": is_error,
            "content": [{"type": "text", "text": json.dumps(payload)}],
        },
    }
    if sse:
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            text=f"event: message\r\ndata: {json.dumps(envelope)}\r\n\r\n",
        )
    return httpx.Response(200, headers={"content-type": "application/json"}, json=envelope)


def test_m13_2_i1_i2_i11_i13_sync_mcp_client_lifecycle_errors_and_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """I1, I2, I11, I13: SyncStreamableHTTPMCPClient surface, auth headers, and retry rules."""
    monkeypatch.setattr(mcp_client_mod, "_CONFLICT_BACKOFF_BASE_SECONDS", 0.0)

    # Verify default connection pool limits and owned client shutdown.
    captured_limits: list[httpx.Limits | None] = []
    real_client_cls = httpx.Client

    def _recording_client(*args: Any, **kwargs: Any) -> httpx.Client:
        captured_limits.append(kwargs.get("limits"))
        return real_client_cls(*args, **kwargs)

    monkeypatch.setattr(httpx, "Client", _recording_client)
    with SyncStreamableHTTPMCPClient("http://127.0.0.1:9", auth_mode=AUTH_MODE_NONE) as owned:
        assert isinstance(owned, SyncMCPClient)
        owned_http = owned._http
        assert not owned_http.is_closed
    assert owned_http.is_closed
    assert len(captured_limits) == 1
    lim = captured_limits[0]
    assert lim is not None
    assert (lim.max_connections, lim.max_keepalive_connections) == (64, 32)
    monkeypatch.setattr(httpx, "Client", real_client_cls)

    with pytest.raises(ValueError, match="Unsupported auth_mode"):
        SyncOIDCTokenProvider(auth_mode="invalid")
    assert SyncOIDCTokenProvider(auth_mode=AUTH_MODE_NONE).get_token("https://x") is None

    # Token cache, pre-expiry refresh, and invalidation.
    now = int(time.time())
    tok_first = _make_jwt({"email": "sa@example.test", "exp": now + 3600})
    tok_second = _make_jwt({"email": "sa@example.test", "exp": now + 7200})
    tok_expiring = _make_jwt({"email": "sa@example.test", "exp": now + 10})
    queued_tokens = [tok_expiring, tok_first, tok_second]
    mint_calls: list[str] = []

    def _fetch(audience: str) -> str:
        mint_calls.append(audience)
        return queued_tokens.pop(0)

    provider = SyncOIDCTokenProvider(auth_mode=AUTH_MODE_CLOUD_RUN, token_fetcher=_fetch)
    assert provider.get_token("https://mcp.example.test") == tok_expiring
    # Within the 60s refresh margin -> refreshes immediately on next call, then caches.
    assert provider.get_token("https://mcp.example.test") == tok_first
    assert provider.get_token("https://mcp.example.test") == tok_first
    assert mint_calls == ["https://mcp.example.test", "https://mcp.example.test"]

    conflict_err = {
        "error": "TURN_CONFLICT",
        "retryable": True,
        "stop": False,
        "message": "version mismatch",
    }
    init_calls = 0
    tool_counts: dict[str, int] = {}
    seen_args: list[tuple[str, dict[str, Any]]] = []
    seen_headers: list[dict[str, str]] = []
    force_conflict: set[str] = set()
    fail_mode: dict[str, str] = {}

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal init_calls
        seen_headers.append({k.lower(): v for k, v in request.headers.items()})
        body = json.loads(request.content.decode("utf-8"))
        method = body.get("method")
        req_id = body.get("id")
        if method == "initialize":
            init_calls += 1
            return httpx.Response(
                200,
                headers={"content-type": "application/json"},
                json={
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": "2025-03-26",
                        "serverInfo": {"name": "retcon-mcp"},
                    },
                },
            )
        if method == "notifications/initialized":
            return httpx.Response(202)
        if method == "tools/list":
            return httpx.Response(
                200,
                headers={"content-type": "application/json"},
                json={
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "tools": [{"name": "begin_turn", "inputSchema": {"type": "object"}}]
                    },
                },
            )
        assert method == "tools/call"
        name = body["params"]["name"]
        args = body["params"]["arguments"]
        tool_counts[name] = tool_counts.get(name, 0) + 1
        seen_args.append((name, args))

        mode = fail_mode.pop(name, None)
        if mode == "connect":
            raise httpx.ConnectError("boom")
        if mode == "500":
            return httpx.Response(500, text="server error")
        if mode == "429":
            return httpx.Response(429, text="slow down")
        if mode == "404":
            return httpx.Response(404, text="not found")
        if mode == "401":
            return httpx.Response(401, text=f"rejected {tok_first}")
        if mode == "403":
            return httpx.Response(403, text=f"forbidden {tok_second}")
        if mode == "quarantined":
            return _rpc_tool_response(
                req_id,
                {"error": "QUARANTINED", "retryable": False, "stop": True, "message": "poisoned"},
                is_error=True,
            )
        if name in force_conflict:
            return _rpc_tool_response(req_id, conflict_err, is_error=True, sse=True)

        if name == "get_Customers" and tool_counts[name] == 1:
            return _rpc_tool_response(req_id, conflict_err, is_error=True, sse=True)
        if name == "get_Customers":
            if args["key"]["CustomerId"] == "missing":
                return _rpc_tool_response(req_id, {"found": False, "row": None})
            return _rpc_tool_response(
                req_id,
                {"found": True, "row": {"CustomerId": "c1", "Tier": "STANDARD"}},
                sse=True,
            )
        if name == "begin_turn":
            return _rpc_tool_response(
                req_id,
                {
                    "turn_id": "t-1",
                    "agent_id": args["agent_id"],
                    "run_id": args.get("run_id", "r-1"),
                    "turn_seq": 0,
                    "prev_step_id": None,
                },
            )
        if name == "query_Orders":
            return _rpc_tool_response(req_id, {"rows": [{"OrderId": "o1"}], "count": 1})
        if name == "aggregate_Orders":
            if not args.get("where"):
                return _rpc_tool_response(
                    req_id,
                    {
                        "error": "UNBOUNDED_QUERY",
                        "retryable": False,
                        "stop": False,
                        "message": "filter required",
                    },
                    is_error=True,
                )
            if tool_counts[name] == 1:
                return _rpc_tool_response(req_id, conflict_err, is_error=True)
            return _rpc_tool_response(req_id, {"op": "COUNT", "column": None, "value": 3})
        if name == "vector_search_AgentMemory":
            return _rpc_tool_response(req_id, {"rows": [{"MemoryId": "m1"}], "count": 1})
        if name == "run_demo_customer_tier":
            return _rpc_tool_response(
                req_id,
                {"rows": [{"CustomerId": "c1", "Tier": "VIP"}], "count": 1},
            )
        if name in ("insert_Customers", "update_Customers", "delete_Customers"):
            op = name.split("_", 1)[0].upper()
            return _rpc_tool_response(req_id, {"staged": True, "op": op, "table": "Customers"})
        if name == "send_handoff":
            return _rpc_tool_response(req_id, {"handoff_id": "ho-1", "to_agent": args["to_agent"]})
        if name == "receive_handoffs":
            return _rpc_tool_response(
                req_id,
                {"handoffs": [{"handoff_id": "ho-1", "to_agent": "agent-07"}], "count": 1},
            )
        if name == "commit_turn":
            if tool_counts[name] == 1:
                return _rpc_tool_response(req_id, conflict_err, is_error=True)
            return _rpc_tool_response(
                req_id,
                {
                    "turn_id": args["turn_id"],
                    "step_id": "s-1",
                    "commit_ts": "2026-12-29T12:34:56.123456789Z",
                    "run_id": "r-1",
                    "turn_seq": 0,
                },
            )
        if name == "abort_turn":
            return _rpc_tool_response(req_id, {"turn_id": args["turn_id"], "aborted": True})
        raise AssertionError(f"Unexpected tool: {name}")

    with httpx.Client(transport=httpx.MockTransport(_handler)) as http:
        with SyncStreamableHTTPMCPClient(
            "https://mcp.example.test/mcp",
            auth_mode=AUTH_MODE_CLOUD_RUN,
            auth_header="X-Serverless-Authorization",
            extra_headers={"Authorization": "Bearer outer", "x-serverless-authorization": "stale"},
            http_client=http,
            token_provider=provider,
            max_conflict_retries=2,
        ) as client:
            assert client.endpoint == "https://mcp.example.test/mcp"
            assert client.audience == "https://mcp.example.test"

            init1 = client.initialize()
            init2 = client.initialize()
            assert init1 == init2
            assert init1["serverInfo"]["name"] == "retcon-mcp"
            assert init_calls == 1

            tools = client.list_tools()
            assert tools == [{"name": "begin_turn", "inputSchema": {"type": "object"}}]

            assert seen_headers[0]["x-serverless-authorization"] == f"Bearer {tok_first}"
            assert seen_headers[0]["authorization"] == "Bearer outer"

            assert client.begin_turn(agent_id="a1", run_id="r-1", kind="IMPORT")["turn_id"] == "t-1"
            assert client.get_row("t-1", "Customers", {"CustomerId": "c1"}) == {
                "CustomerId": "c1",
                "Tier": "STANDARD",
            }
            assert tool_counts["get_Customers"] == 2  # retried TURN_CONFLICT once
            assert client.get_row("t-1", "Customers", {"CustomerId": "missing"}) is None
            assert client.query_rows("t-1", "Orders", where={"CustomerId": "c1"}) == [
                {"OrderId": "o1"}
            ]
            assert client.aggregate_rows("t-1", "Orders", "COUNT", where={"CustomerId": "c1"}) == {
                "op": "COUNT",
                "column": None,
                "value": 3,
            }
            assert tool_counts["aggregate_Orders"] == 2
            with pytest.raises(MCPClientError) as agg_exc:
                client.aggregate_rows("t-1", "Orders", "COUNT", where={})
            assert agg_exc.value.code == "UNBOUNDED_QUERY"
            assert client.vector_search("t-1", "AgentMemory", vector=[0.1, 0.2], k=2) == [
                {"MemoryId": "m1"}
            ]
            assert client.run_named_query("t-1", "demo_customer_tier", params={"cid": "c1"}) == [
                {"CustomerId": "c1", "Tier": "VIP"}
            ]
            assert client.run_named_query(
                "t-1", "run_demo_customer_tier", params={"cid": "c1"}
            ) == [{"CustomerId": "c1", "Tier": "VIP"}]
            assert client.insert_row("t-1", "Customers", {"CustomerId": "c2"})["op"] == "INSERT"
            assert client.update_row("t-1", "Customers", {"CustomerId": "c2"})["op"] == "UPDATE"
            assert client.delete_row("t-1", "Customers", {"CustomerId": "c2"})["op"] == "DELETE"
            assert client.send_handoff("t-1", to_agent="agent-07", payload={"k": 1}) == {
                "handoff_id": "ho-1",
                "to_agent": "agent-07",
            }
            assert client.receive_handoffs(
                to_agent="agent-07", max_duration=datetime.timedelta(milliseconds=500), limit=5
            ) == [{"handoff_id": "ho-1", "to_agent": "agent-07"}]
            assert seen_args[-1] == (
                "receive_handoffs",
                {"max_duration": "500ms", "limit": 5, "to_agent": "agent-07"},
            )
            client.receive_handoffs(max_duration=5)
            assert seen_args[-1][1]["max_duration"] == "5s"
            with pytest.raises(ValueError, match="max_duration"):
                client.receive_handoffs(max_duration="0s")
            with pytest.raises(ValueError, match="max_duration"):
                client.receive_handoffs(max_duration=-1)
            with pytest.raises(ValueError, match="limit"):
                client.receive_handoffs(limit=True)

            # commit_turn retries TURN_CONFLICT and preserves exact RFC3339Nano commit_ts string.
            committed = client.commit_turn("t-1")
            assert tool_counts["commit_turn"] == 2
            assert committed["commit_ts"] == "2026-12-29T12:34:56.123456789Z"
            assert client.abort_turn("t-1") == {"turn_id": "t-1", "aborted": True}

            # Zero staging/non-read retries on TURN_CONFLICT.
            row_x = {"CustomerId": "x"}
            non_retry_calls: list[tuple[str, Callable[[], Any]]] = [
                ("insert_Customers", lambda: client.insert_row("t-1", "Customers", row_x)),
                ("update_Customers", lambda: client.update_row("t-1", "Customers", row_x)),
                ("delete_Customers", lambda: client.delete_row("t-1", "Customers", row_x)),
                ("send_handoff", lambda: client.send_handoff("t-1", to_agent="a", payload={})),
                ("begin_turn", lambda: client.begin_turn(agent_id="a")),
                ("abort_turn", lambda: client.abort_turn("t-1")),
                ("receive_handoffs", lambda: client.receive_handoffs()),
            ]
            for tool_name, fn in non_retry_calls:
                before = tool_counts[tool_name]
                force_conflict.add(tool_name)
                try:
                    with pytest.raises(MCPTurnConflictError):
                        fn()
                finally:
                    force_conflict.remove(tool_name)
                assert tool_counts[tool_name] == before + 1, f"{tool_name} must not retry"

            # Transport errors, 5xx, 429, stateless 404, and QUARANTINED are never retried.
            for mode in ("connect", "500", "429", "404"):
                before = tool_counts["get_Customers"]
                fail_mode["get_Customers"] = mode
                with pytest.raises(MCPClientError):
                    client.get_row("t-1", "Customers", {"CustomerId": "c1"})
                assert tool_counts["get_Customers"] == before + 1

            before_commit = tool_counts["commit_turn"]
            fail_mode["commit_turn"] = "quarantined"
            with pytest.raises(MCPQuarantinedError) as q_exc:
                client.commit_turn("t-1")
            assert q_exc.value.code == "QUARANTINED"
            assert q_exc.value.retryable is False
            assert q_exc.value.stop is True
            assert tool_counts["commit_turn"] == before_commit + 1

            # 401/403 invalidate cached token and never leak raw token text.
            fail_mode["commit_turn"] = "401"
            with pytest.raises(MCPAuthError) as e401:
                client.commit_turn("t-1")
            assert e401.value.code == "UNAUTHENTICATED"
            assert tok_first not in str(e401.value)

            fail_mode["commit_turn"] = "403"
            with pytest.raises(MCPAuthError) as e403:
                client.commit_turn("t-1")
            assert e403.value.code == "FORBIDDEN_AGENT"
            assert tok_second not in str(e403.value)
            assert len(mint_calls) == 3

        # Injected http_client must NOT be closed by SyncStreamableHTTPMCPClient.close().
        assert not http.is_closed

    # Stateful server session re-init on HTTP 404 when Mcp-Session-Id was issued.
    session_counter = 0
    stale_returned = False

    def _stateful_handler(request: httpx.Request) -> httpx.Response:
        nonlocal session_counter, stale_returned
        body = json.loads(request.content.decode("utf-8"))
        if body.get("method") == "initialize":
            session_counter += 1
            return httpx.Response(
                200,
                headers={
                    "content-type": "application/json",
                    "Mcp-Session-Id": f"sid-{session_counter}",
                },
                json={
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": {"protocolVersion": "2025-03-26"},
                },
            )
        if body.get("method") == "notifications/initialized":
            return httpx.Response(202)
        if not stale_returned and request.headers.get("mcp-session-id") == "sid-1":
            stale_returned = True
            return httpx.Response(404, text="session expired")
        assert request.headers.get("mcp-session-id") == "sid-2"
        return _rpc_tool_response(body["id"], {"found": True, "row": {"CustomerId": "c1"}})

    with (
        httpx.Client(transport=httpx.MockTransport(_stateful_handler)) as s_http,
        SyncStreamableHTTPMCPClient(
            "http://mcp.local",
            auth_mode=AUTH_MODE_NONE,
            http_client=s_http,
        ) as s_client,
    ):
        assert s_client.get_row("t-1", "Customers", {"CustomerId": "c1"}) == {"CustomerId": "c1"}
        assert session_counter == 2


def test_m13_2_i1_sync_mcp_client_thread_safety_and_wire_encoding() -> None:
    """I1: Concurrent SyncStreamableHTTPMCPClient access and pure-Python wire value encoding."""

    class _NanoDatetime(datetime.datetime):
        def __new__(cls, *args: Any, nanosecond: int = 0, **kwargs: Any) -> Self:
            obj = super().__new__(cls, *args, **kwargs)
            obj._nanosecond = nanosecond
            return obj

        @property
        def nanosecond(self) -> int:
            return self._nanosecond

    uid = uuid.UUID("550E8400-E29B-41D4-A716-446655440000")
    dt_offset = datetime.datetime(
        2026, 12, 29, 14, 0, 0, 250000, tzinfo=datetime.timezone(datetime.timedelta(hours=2))
    )
    dt_nano = _NanoDatetime(2026, 12, 29, 12, 0, 0, nanosecond=123456789, tzinfo=datetime.UTC)
    dt_whole = datetime.datetime(2026, 12, 29, 12, 0, 0, tzinfo=datetime.UTC)

    encoded = encode_wire_value(
        {
            "none": None,
            "str": "hi",
            "int": 42,
            "bool": True,
            "float": 1.5,
            "uuid": uid,
            "dt_offset": dt_offset,
            "dt_nano": dt_nano,
            "dt_whole": dt_whole,
            "date": datetime.date(2026, 3, 5),
            "dec": decimal.Decimal("12.340"),
            "bytes": b"3q2+7w==",
            "empty_bytes": b"",
            "marker": {"$commit_timestamp": True},
            "seq": (1, uid),
        }
    )
    assert encoded == {
        "none": None,
        "str": "hi",
        "int": 42,
        "bool": True,
        "float": 1.5,
        "uuid": "550e8400-e29b-41d4-a716-446655440000",
        "dt_offset": "2026-12-29T12:00:00.25Z",
        "dt_nano": "2026-12-29T12:00:00.123456789Z",
        "dt_whole": "2026-12-29T12:00:00Z",
        "date": "2026-03-05",
        "dec": "12.340",
        "bytes": "3q2+7w==",
        "empty_bytes": "",
        "marker": {"$commit_timestamp": True},
        "seq": [1, "550e8400-e29b-41d4-a716-446655440000"],
    }
    for bad_val in (
        float("nan"),
        float("inf"),
        float("-inf"),
        decimal.Decimal("NaN"),
        decimal.Decimal("Infinity"),
        datetime.datetime(2026, 1, 1, 0, 0, 0),
        b"not-base64!",
    ):
        with pytest.raises(ValueError):
            encode_wire_value(bad_val)
    with pytest.raises(TypeError):
        encode_wire_value({1: "non-str-key"})
    with pytest.raises(TypeError):
        encode_wire_value(object())

    assert parse_rfc3339_utc("2026-12-29T12:00:00Z") == datetime.datetime(
        2026, 12, 29, 12, 0, 0, tzinfo=datetime.UTC
    )
    assert parse_rfc3339_utc("2026-12-29T12:00:00.123456789z") == datetime.datetime(
        2026, 12, 29, 12, 0, 0, 123456, tzinfo=datetime.UTC
    )
    assert parse_rfc3339_utc("2026-12-29T17:30:00+05:30") == datetime.datetime(
        2026, 12, 29, 12, 0, 0, tzinfo=datetime.UTC
    )
    for bad_ts in ("2026-12-29 12:00:00Z", "2026-12-29T12:00:00+25:00", "not-a-ts"):
        with pytest.raises(ValueError):
            parse_rfc3339_utc(bad_ts)
    with pytest.raises(TypeError):
        parse_rfc3339_utc(123)  # type: ignore[arg-type]

    # Single-flight initialize & token fetch + unique request IDs across 16 concurrent threads.
    lock = threading.Lock()
    init_count = 0
    token_count = 0
    seen_req_ids: list[int] = []
    sent_bodies: list[dict[str, Any]] = []
    tok = _make_jwt({"email": "worker@example.test", "exp": int(time.time()) + 3600})

    def _fetch(_aud: str) -> str:
        nonlocal token_count
        with lock:
            token_count += 1
        return tok

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal init_count
        body = json.loads(request.content.decode("utf-8"))
        method = body.get("method")
        if method == "initialize":
            with lock:
                init_count += 1
            return httpx.Response(
                200,
                headers={"content-type": "application/json"},
                json={
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": {"protocolVersion": "2025-03-26"},
                },
            )
        if method == "notifications/initialized":
            return httpx.Response(202)
        with lock:
            seen_req_ids.append(body["id"])
            sent_bodies.append(body)
        cid = body["params"]["arguments"]["key"]["CustomerId"]
        return _rpc_tool_response(body["id"], {"found": True, "row": {"CustomerId": cid}})

    worker_count = 16
    barrier = threading.Barrier(worker_count)
    results: dict[int, dict[str, Any] | None] = {}
    errors: list[Exception] = []

    def _worker(c: SyncStreamableHTTPMCPClient, idx: int) -> None:
        try:
            barrier.wait(timeout=5.0)
            results[idx] = c.get_row(f"t-{idx}", "Customers", {"CustomerId": f"c-{idx}"})
        except Exception as exc:  # noqa: BLE001
            with lock:
                errors.append(exc)

    provider = SyncOIDCTokenProvider(auth_mode=AUTH_MODE_CLOUD_RUN, token_fetcher=_fetch)
    with (
        httpx.Client(transport=httpx.MockTransport(_handler)) as http,
        SyncStreamableHTTPMCPClient(
            "https://mcp.example.test",
            auth_mode=AUTH_MODE_CLOUD_RUN,
            http_client=http,
            token_provider=provider,
        ) as client,
    ):
        threads = [threading.Thread(target=_worker, args=(client, i)) for i in range(worker_count)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10.0)

        assert errors == []
        assert init_count == 1
        assert token_count == 1
        assert len(set(seen_req_ids)) == worker_count
        assert all(results[i] == {"CustomerId": f"c-{i}"} for i in range(worker_count))

        # Typed key encoding & NaN rejection prior to sending HTTP request.
        before_sent = len(sent_bodies)
        with pytest.raises(ValueError, match="Non-finite float"):
            client.call_tool("insert_Customers", {"turn_id": "t-1", "row": {"Score": float("nan")}})
        assert len(sent_bodies) == before_sent

        client.get_row("t-1", "Customers", {"CustomerId": uid})
        assert sent_bodies[-1]["params"]["arguments"]["key"]["CustomerId"] == str(uid)


def test_m13_2_i1_i11_async_mcp_client_new_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    """I1, I11: Async MCPClient and FakeMCPClient delete_row, aggregate_rows, receive_handoffs."""
    monkeypatch.setattr(mcp_client_mod, "_CONFLICT_BACKOFF_BASE_SECONDS", 0.0)

    counts: dict[str, int] = {}
    conflict_err = {"error": "TURN_CONFLICT", "retryable": True, "stop": False, "message": "busy"}

    def _handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        if body.get("method") == "initialize":
            return httpx.Response(
                200,
                headers={"content-type": "application/json"},
                json={
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": {"protocolVersion": "2025-03-26"},
                },
            )
        if body.get("method") == "notifications/initialized":
            return httpx.Response(202)
        name = body["params"]["name"]
        counts[name] = counts.get(name, 0) + 1
        if name == "aggregate_Orders" and counts[name] == 1:
            return _rpc_tool_response(body["id"], conflict_err, is_error=True)
        if name == "aggregate_Orders":
            return _rpc_tool_response(body["id"], {"op": "COUNT", "column": None, "value": 2})
        if name == "delete_Orders":
            if counts[name] == 1:
                return _rpc_tool_response(body["id"], conflict_err, is_error=True)
            del_res = {"staged": True, "op": "DELETE", "table": "Orders"}
            return _rpc_tool_response(body["id"], del_res)
        if name == "insert_Orders" and counts[name] == 1:
            return _rpc_tool_response(body["id"], conflict_err, is_error=True)
        if name == "insert_Orders":
            ins_res = {"staged": True, "op": "INSERT", "table": "Orders"}
            return _rpc_tool_response(body["id"], ins_res)
        if name == "receive_handoffs":
            assert body["params"]["arguments"] == {
                "max_duration": "2s",
                "limit": 3,
                "to_agent": "a1",
            }
            return _rpc_tool_response(
                body["id"], {"handoffs": [{"handoff_id": "h1", "to_agent": "a1"}], "count": 1}
            )
        raise AssertionError(f"Unexpected tool: {name}")

    async def _run() -> None:
        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http,
            StreamableHTTPMCPClient(
                "http://mcp.local",
                auth_mode=AUTH_MODE_NONE,
                http_client=http,
            ) as client,
        ):
            assert isinstance(client, MCPClient)
            agg_res = await client.aggregate_rows(
                "t-1", "Orders", "COUNT", where={"CustomerId": "c1"}
            )
            assert agg_res == {"op": "COUNT", "column": None, "value": 2}
            assert counts["aggregate_Orders"] == 2
            with pytest.raises(MCPTurnConflictError):
                await client.delete_row("t-1", "Orders", {"OrderId": "o1"})
            assert counts["delete_Orders"] == 1
            assert (await client.delete_row("t-1", "Orders", {"OrderId": "o1"}))["op"] == "DELETE"
            # Existing async insert_row retains guaranteed-no-mutation TURN_CONFLICT retry.
            assert (await client.insert_row("t-1", "Orders", {"OrderId": "o2"}))["op"] == "INSERT"
            assert counts["insert_Orders"] == 2
            assert await client.receive_handoffs(to_agent="a1", max_duration=2, limit=3) == [
                {"handoff_id": "h1", "to_agent": "a1"}
            ]

        fake = FakeMCPClient()
        assert isinstance(fake, MCPClient)
        fake.seed("Orders", {"OrderId": "o1", "CustomerId": "c1", "AmountCents": 100})
        fake.seed("Orders", {"OrderId": "o2", "CustomerId": "c1", "AmountCents": 300})
        tid = (await fake.begin_turn(agent_id="a1"))["turn_id"]
        sum_res = await fake.aggregate_rows(
            tid, "Orders", "SUM", column="AmountCents", where={"CustomerId": "c1"}
        )
        assert sum_res == {"op": "SUM", "column": "AmountCents", "value": 400}
        with pytest.raises(MCPClientError) as empty_exc:
            await fake.aggregate_rows(tid, "Orders", "COUNT", where={})
        assert empty_exc.value.code == "UNBOUNDED_QUERY"
        await fake.delete_row(tid, "Orders", {"OrderId": "o1"})
        await fake.send_handoff(tid, to_agent="a2", payload={"x": 1})
        await fake.commit_turn(tid)
        assert ("o1",) not in fake.tables["Orders"]
        assert len(await fake.receive_handoffs(to_agent="a2")) == 1
        assert await fake.receive_handoffs(to_agent="other") == []

    asyncio.run(_run())


def test_m13_3_i1_i13_controller_seed_auth_idempotency_and_bootstrap_guard(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """I1, I13: Controller config/seed auth fail closed, 4 routes forward Idempotency-Key, bootstrap rejects --seed."""
    from retcon_demo.portal import bootstrap as bootstrap_mod
    from retcon_demo.portal.config import ControllerConfig
    from retcon_demo.portal.controller import NoopTaskEnqueuer, create_controller_app
    from retcon_demo.portal.store import ConflictError

    base_env = {
        "RETCON_SPANNER_PROJECT": "demo-proj",
        "RETCON_SPANNER_INSTANCE": "demo-inst",
        "RETCON_DATABASE": "support-portal",
    }
    with pytest.raises(ValueError, match="PORTAL_MCP_URL"):
        ControllerConfig.from_env(base_env)

    cfg_default = ControllerConfig.from_env(
        {**base_env, "PORTAL_MCP_URL": "https://mcp.example.test/"}
    )
    assert cfg_default.mcp_url == "https://mcp.example.test"
    assert cfg_default.allowed_seed_callers == frozenset()

    cfg = ControllerConfig.from_env(
        {
            **base_env,
            "PORTAL_MCP_URL": "https://mcp.example.test/",
            "PORTAL_AUTH_MODE": "cloud-run",
            "PORTAL_INTAKE_ENABLED": "false",
            "PORTAL_ALLOWED_WEB_SA": "web@example.test",
            "PORTAL_ALLOWED_WORKER_SA": "worker@example.test",
            "PORTAL_ALLOWED_SCHEDULER_SA": "sched@example.test",
            "PORTAL_ALLOWED_SEED_CALLERS": " Deploy@Example.Test , deploy-sa@example.test ",
        }
    )
    assert cfg.allowed_seed_callers == frozenset({"deploy@example.test", "deploy-sa@example.test"})
    assert cfg.intake_enabled is False

    calls: list[tuple[str, dict[str, Any]]] = []
    fail_seed = False

    class _FakeStore:
        def seed_base_store(self, *, enable_intake: bool = False) -> dict[str, Any]:
            calls.append(("seed", {"enable_intake": enable_intake}))
            if fail_seed:
                raise ConflictError("seed failed", code="SEED_FAILED")
            return {
                "seeded": True,
                "already_seeded": False,
                "seed_version": "1",
                "slots_created": 20,
                "intake_enabled": enable_intake,
            }

        def release_case(
            self,
            ticket_id: str,
            *,
            actor: str,
            expected_version: int,
            requeue: bool = False,
            idempotency_key: str | None = None,
        ) -> tuple[dict[str, Any], list[Any]]:
            calls.append(
                (
                    "release",
                    {
                        "ticket_id": ticket_id,
                        "actor": actor,
                        "expected_version": expected_version,
                        "requeue": requeue,
                        "idempotency_key": idempotency_key,
                    },
                )
            )
            return {"ticket_id": ticket_id, "version": expected_version + 1}, []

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
            calls.append(
                (
                    "note",
                    {
                        "ticket_id": ticket_id,
                        "body": body,
                        "expected_version": expected_version,
                        "visibility": visibility,
                        "idempotency_key": idempotency_key,
                    },
                )
            )
            return {"message_id": "m-1", "version": expected_version + 1}

        def resolve_case(
            self,
            ticket_id: str,
            *,
            actor: str,
            resolution: str,
            expected_version: int,
            idempotency_key: str | None = None,
        ) -> dict[str, Any]:
            calls.append(
                (
                    "resolve",
                    {
                        "ticket_id": ticket_id,
                        "resolution": resolution,
                        "expected_version": expected_version,
                        "idempotency_key": idempotency_key,
                    },
                )
            )
            return {"ticket_id": ticket_id, "status": "RESOLVED"}

        def trigger_human_overlap(
            self,
            run_id: str,
            *,
            actor: str = "supervisor",
            idempotency_key: str | None = None,
        ) -> dict[str, Any]:
            calls.append(
                (
                    "overlap",
                    {"run_id": run_id, "actor": actor, "idempotency_key": idempotency_key},
                )
            )
            return {"run_id": run_id, "step_id": "st-1"}

    app_closed = create_controller_app(cfg_default, store=_FakeStore(), enqueuer=NoopTaskEnqueuer())
    app = create_controller_app(cfg, store=_FakeStore(), enqueuer=NoopTaskEnqueuer())

    user_seed_tok = _make_jwt(
        {"email": "deploy@example.test", "email_verified": True, "aud": "gcloud-client"}
    )
    sa_seed_tok = _make_jwt(
        {
            "email": "deploy-sa@example.test",
            "email_verified": True,
            "aud": "https://ctrl.example.test",
        }
    )
    web_tok = _make_jwt({"email": "web@example.test", "email_verified": True})
    worker_tok = _make_jwt({"email": "worker@example.test", "email_verified": True})
    sched_tok = _make_jwt({"email": "sched@example.test", "email_verified": True})

    async def _run() -> None:
        nonlocal fail_seed
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app_closed), base_url="http://ctrl.test"
        ) as closed_hc:
            assert (await closed_hc.post("/internal/seed")).status_code == 401
            assert (
                await closed_hc.post(
                    "/internal/seed", headers={"Authorization": f"Bearer {user_seed_tok}"}
                )
            ).status_code == 403

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://ctrl.test"
        ) as hc:
            assert (await hc.post("/internal/seed")).status_code == 401
            for tok in (web_tok, worker_tok, sched_tok):
                assert (
                    await hc.post("/internal/seed", headers={"Authorization": f"Bearer {tok}"})
                ).status_code == 403
            # Malformed X-Serverless-Authorization must not fall back to Authorization.
            assert (
                await hc.post(
                    "/internal/seed",
                    headers={
                        "X-Serverless-Authorization": "Bearer bad",
                        "Authorization": f"Bearer {user_seed_tok}",
                    },
                )
            ).status_code == 401
            # Non-boolean enable_intake rejected.
            r_bad = await hc.post(
                "/internal/seed",
                headers={"Authorization": f"Bearer {user_seed_tok}"},
                json={"enable_intake": "true"},
            )
            assert r_bad.status_code == 400
            # User OIDC token with default enable_intake=False (while intake_enabled=False).
            r_u = await hc.post(
                "/internal/seed",
                headers={"Authorization": f"Bearer {user_seed_tok}"},
            )
            assert r_u.status_code == 200
            assert r_u.json()["seeded"] is True
            assert r_u.json()["intake_enabled"] is False
            # Impersonated SA token with enable_intake=True.
            r_sa = await hc.post(
                "/internal/seed",
                headers={"Authorization": f"Bearer {sa_seed_tok}"},
                json={"enable_intake": True},
            )
            assert r_sa.status_code == 200
            assert r_sa.json()["intake_enabled"] is True
            # PortalError propagates without returning 200.
            fail_seed = True
            r_err = await hc.post(
                "/internal/seed",
                headers={"Authorization": f"Bearer {sa_seed_tok}"},
                json={"enable_intake": True},
            )
            assert r_err.status_code == 409
            assert r_err.json()["code"] == "SEED_FAILED"
            fail_seed = False

            # Four newly wired Idempotency-Key desk routes.
            staff_h = {
                "Authorization": f"Bearer {web_tok}",
                "X-Retcon-Portal-User": "sup@example.test",
                "X-Retcon-Portal-Role": "supervisor",
            }
            assert (
                await hc.post(
                    "/api/desk/cases/t-1/release",
                    headers={**staff_h, "Idempotency-Key": "k-rel"},
                    json={"version": 1, "requeue": True},
                )
            ).status_code == 200
            assert (
                await hc.post(
                    "/api/desk/cases/t-1/notes",
                    headers={**staff_h, "Idempotency-Key": "k-note"},
                    json={"version": 2, "body": "hi"},
                )
            ).status_code == 201
            assert (
                await hc.post(
                    "/api/desk/cases/t-1/resolve",
                    headers={**staff_h, "Idempotency-Key": "k-res"},
                    json={"version": 3, "resolution": "done"},
                )
            ).status_code == 200
            assert (
                await hc.post(
                    "/api/desk/runs/r-1/human-overlap",
                    headers={**staff_h, "Idempotency-Key": "k-ov"},
                )
            ).status_code == 200
            assert (
                await hc.post("/api/desk/runs/r-1/human-overlap", headers=staff_h)
            ).status_code == 200

    asyncio.run(_run())
    assert [c[1].get("idempotency_key") for c in calls if c[0] != "seed"] == [
        "k-rel",
        "k-note",
        "k-res",
        "k-ov",
        None,
    ]
    assert [c[1] for c in calls if c[0] == "seed"] == [
        {"enable_intake": False},
        {"enable_intake": True},
        {"enable_intake": True},
    ]

    # Bootstrap rejects --seed before opening a Spanner client.
    def _boom(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("spanner.Client must not be called when --seed is rejected")

    monkeypatch.setattr(bootstrap_mod.spanner, "Client", _boom)
    parser = bootstrap_mod._build_parser()
    args = parser.parse_args(
        ["--project", "p", "--instance", "i", "--database", "d", "--seed-only", "--seed"]
    )
    assert bootstrap_mod.run_bootstrap(args) == 2
    assert "/internal/seed" in capsys.readouterr().err


def test_m13_3_i1_demo_has_zero_retcon_sdk_imports() -> None:
    """I1/D38: Nothing under demo/ imports retcon, retcon_sdk, or retcon_mcp._internal."""
    demo_root = Path(__file__).resolve().parents[1]
    forbidden_exact = {"retcon", "retcon_sdk", "retcon_mcp._internal"}
    forbidden_prefixes = ("retcon.", "retcon_sdk.", "retcon_mcp._internal.")
    violations: list[str] = []
    for sub in ("src", "tests"):
        for path in sorted((demo_root / sub).rglob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if alias.name in forbidden_exact or alias.name.startswith(
                            forbidden_prefixes
                        ):
                            violations.append(f"{path}:{node.lineno}: import {alias.name}")
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if mod in forbidden_exact or mod.startswith(forbidden_prefixes):
                        violations.append(f"{path}:{node.lineno}: from {mod} import ...")
                    elif mod == "retcon_mcp":
                        for alias in node.names:
                            if alias.name in {"_internal", "*"}:
                                violations.append(
                                    f"{path}:{node.lineno}: from retcon_mcp import {alias.name}"
                                )
    joined = "\n".join(violations)
    assert not violations, f"Forbidden SDK/internal imports remain under demo/:\n{joined}"
