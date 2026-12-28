"""Offline unit tests for the Retcon M10 Cloud Support Portal worker runtime.

Covers invariants I1, I2, I3, I9, I10, I11, and I13 using in-memory fakes
(never imported or used by deployed worker code).
"""

from __future__ import annotations

import ast
import asyncio
import base64
import json
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest

from retcon_demo.portal.agents import (
    DEFAULT_GEMINI_MODEL,
    JsonCallResult,
    RateLimitError,
    UsageStats,
)
from retcon_demo.portal.mcp_client import (
    MCPAuthError,
    MCPHandoffConsumedError,
    MCPQuarantinedError,
    MCPUnknownTurnError,
    OIDCTokenProvider,
    StreamableHTTPMCPClient,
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
    handoffs: list[dict[str, Any]] = field(default_factory=list)
    actions: list[dict[str, Any]] = field(default_factory=list)
    reads: list[tuple[str, Any]] = field(default_factory=list)


class FakeMCPClient:
    """In-memory transactional fake of ``retcon-mcp`` for offline unit tests."""

    def __init__(self) -> None:
        self.tables: dict[str, dict[tuple[Any, ...], dict[str, Any]]] = {
            name: {} for name in _PK_COLUMNS
        }
        self.turns: dict[str, _StagedTurn] = {}
        self.committed_handoffs: list[dict[str, Any]] = []
        self.committed_actions: list[dict[str, Any]] = []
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
            for ho in turn.handoffs:
                self.committed_handoffs.append({**ho, "step_id": step_id})
            for act in turn.actions:
                self.committed_actions.append({**act, "step_id": step_id})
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

    async def request_action(
        self,
        turn_id: str,
        *,
        action_type: str,
        payload: Any,
    ) -> dict[str, Any]:
        turn = self._require_open(turn_id)
        aid = self._next("act")
        turn.actions.append({"action_id": aid, "action_type": action_type, "payload": payload})
        return {
            "action_id": aid,
            "action_type": action_type,
            "hold_seconds": 1 if action_type == "refund_instant" else 600,
            "approval_required": False,
            "risk_tier": "LOW" if action_type == "refund_instant" else "HIGH",
        }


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
    """I13/D29: Worker runtime modules never import Spanner, retcon SDK, or scripted LLM."""
    forbidden_roots = {"google.cloud.spanner", "google.cloud.spanner_v1", "retcon", "retcon_sdk"}
    for filename in WORKER_FILES:
        path = PORTAL_DIR / filename
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    name = alias.name
                    assert name not in forbidden_roots, f"{filename} imports forbidden {name}"
                    assert "spanner" not in name.lower(), f"{filename} imports spanner: {name}"
                    assert name != "retcon" and not name.startswith("retcon."), (
                        f"{filename} imports retcon SDK: {name}"
                    )
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                assert "spanner" not in mod.lower(), f"{filename} imports from spanner: {mod}"
                assert mod != "retcon" and not mod.startswith("retcon."), (
                    f"{filename} imports from retcon SDK: {mod}"
                )
                for alias in node.names:
                    assert alias.name != "ScriptedLLMClient", (
                        f"{filename} must never import ScriptedLLMClient"
                    )
                    assert alias.name != "build_llm_client", (
                        f"{filename} must not use build_llm_client scripted dispatcher"
                    )
        assert "ScriptedLLMClient" not in source, f"{filename} references ScriptedLLMClient"


def test_m10_i1_i3_i13_triage_and_specialist_flow() -> None:
    """I1, I3, I13: Triage reads via MCP, hands off to refund specialist, specialist requests escrowed refund."""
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
    assert refund_row["Status"] == "PENDING_ESCROW"
    assert len(mcp.committed_actions) == 1
    act = mcp.committed_actions[0]
    assert act["action_type"] == "refund_standard"
    assert act["payload"]["amount_cents"] == 4500
    assert act["payload"]["currency"] == "USD"
    # Verify begin_turn propagated handoff_id and kind="AGENT".
    begin_turns = [t for t in mcp.turns.values() if t.agent_id == "refund-t1"]
    assert len(begin_turns) == 1
    assert begin_turns[0].handoff_id == ho["handoff_id"]
    assert begin_turns[0].kind == "AGENT"


def test_m10_i9_refund_amount_clamped_and_rejected_when_invalid() -> None:
    """I9: Refund amounts are strictly clamped against remaining balance and invalid actions/amounts are rejected."""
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
            "Status": "PENDING_ESCROW",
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
    assert mcp.committed_actions[0]["payload"]["amount_cents"] == 3000
    assert res.body["meta"]["refund_clamped"] is True

    # 2. Invalid/negative refund or invented tool -> rejected, escalated to human, zero actions.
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
        assert mcp_bad.committed_actions == []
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
    assert mcp_res.committed_actions == []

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
    """I1, I9, I11, D32: VIP root + SQL, vector, graph (named query), and handoff propagation channels."""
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

    # 2. agent-08 (SQL instant refund) -> refund_instant + WorkReceipts.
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
    assert mcp.committed_actions[-1]["action_type"] == "refund_instant"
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
    assert len(mcp.committed_actions) == 1  # Still only agent-08's action.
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

    # 3. agent-12 (vector refund) -> vector_search with CustomerId filter + refund_standard.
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
    assert mcp.committed_actions[-1]["action_type"] == "refund_standard"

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
