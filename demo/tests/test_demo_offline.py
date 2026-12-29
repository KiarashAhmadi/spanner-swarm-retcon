"""Offline unit tests for retcon_demo (no Spanner, MCP server, or Vertex AI calls)."""

from __future__ import annotations

import ast
import inspect
import json
import math
import random
import threading
import time
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, ClassVar

import pytest

from retcon_demo import (
    DEFAULT_GEMINI_MODEL,
    DOWNSTREAM_AGENT_COUNT,
    EMBEDDING_DIMENSIONS,
    EXPECTED_DERIVED_ROWS,
    SEEDED_REFUND_AMOUNT_CENTS,
    SEEDED_REFUND_STATUS,
    GeminiLLMClient,
    HealthyTrafficRunner,
    ScenarioIds,
    ScriptedLLMClient,
    build_llm_client,
    cli,
    run_human_overlapping_edit,
    run_human_refund_note_edit,
    run_poisoned_path,
    seed_scenario,
)
from retcon_demo.healthy import _initial_stagger_seconds, _sample_think_seconds
from retcon_demo.portal.mcp_client import (
    MCPQuarantinedError,
    MCPUnknownTurnError,
    SyncMCPClient,
)

DEMO_SRC_DIR = Path(__file__).resolve().parents[1] / "src" / "retcon_demo"


def _rfc3339_utc(ts: datetime) -> str:
    rendered = ts.astimezone(UTC).isoformat()
    if rendered.endswith("+00:00"):
        return rendered[:-6] + "Z"
    return rendered


@dataclass
class _FakePendingTurn:
    turn_id: str
    agent_id: str
    run_id: str
    turn_seq: int
    prev_step_id: str | None
    kind: str
    handoff_id: str | None = None
    status: str = "OPEN"
    step_id: str | None = None
    commit_ts: str | None = None
    reads: list[tuple[str, tuple[str, ...]]] = field(default_factory=list)
    writes: list[tuple[str, str, dict[str, Any]]] = field(default_factory=list)
    handoffs: list[tuple[str, str, dict[str, Any]]] = field(default_factory=list)


class _FakeSyncMCPClient:
    """Thread-safe in-memory double implementing the flat SyncMCPClient protocol."""

    PK_COLS: ClassVar[dict[str, tuple[str, ...]]] = {
        "Customers": ("CustomerId",),
        "CustomerLinks": ("CustomerId", "LinkedCustomerId"),
        "Tickets": ("TicketId",),
        "Orders": ("OrderId",),
        "Refunds": ("RefundId",),
        "AgentMemory": ("MemoryId",),
    }

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.tables: dict[str, dict[tuple[str, ...], dict[str, Any]]] = {
            t: {} for t in self.PK_COLS
        }
        self.turns: dict[str, _FakePendingTurn] = {}
        self.steps: dict[str, dict[str, Any]] = {}
        self.conversations: dict[tuple[str, str], tuple[str, int]] = {}
        self.handoffs: dict[str, dict[str, Any]] = {}
        self.vector_search_calls: list[tuple[str, str, dict[str, Any] | None]] = []
        self.named_query_calls: list[tuple[str, str, dict[str, Any] | None]] = []
        self.receive_handoff_calls: list[dict[str, Any]] = []
        self.aborted_turns: list[str] = []
        self.get_key_types: list[type[Any]] = []
        self.quarantine_agents: set[str] = set()
        self.on_get: Any = None

    def _require_open(self, turn_id: str) -> _FakePendingTurn:
        turn = self.turns.get(turn_id)
        if turn is None or turn.status != "OPEN":
            raise MCPUnknownTurnError(f"Unknown or closed turn {turn_id!r}")
        return turn

    def _pk_tuple(self, table: str, key: Mapping[str, Any]) -> tuple[str, ...]:
        assert isinstance(key, Mapping), f"Expected dict key for {table}, got {type(key).__name__}"
        pk_cols = self.PK_COLS[table]
        assert set(key.keys()) == set(pk_cols), (
            f"Key columns {sorted(key.keys())} do not match PK {list(pk_cols)} for {table}"
        )
        return tuple(str(key[c]) for c in pk_cols)

    def begin_turn(
        self,
        *,
        agent_id: str,
        run_id: str | None = None,
        handoff_id: str | None = None,
        kind: str = "AGENT",
    ) -> dict[str, Any]:
        with self._lock:
            resolved_run_id = run_id if run_id is not None else str(uuid.uuid4())
            prev_step_id, turn_seq = self.conversations.get((agent_id, resolved_run_id), (None, 0))
            turn_id = str(uuid.uuid4())
            self.turns[turn_id] = _FakePendingTurn(
                turn_id=turn_id,
                agent_id=agent_id,
                run_id=resolved_run_id,
                turn_seq=turn_seq,
                prev_step_id=prev_step_id,
                kind=kind,
                handoff_id=handoff_id,
            )
            return {
                "turn_id": turn_id,
                "agent_id": agent_id,
                "run_id": resolved_run_id,
                "turn_seq": turn_seq,
                "prev_step_id": prev_step_id,
            }

    def commit_turn(self, turn_id: str) -> dict[str, Any]:
        with self._lock:
            turn = self.turns.get(turn_id)
            if turn is None:
                raise MCPUnknownTurnError(f"Unknown turn {turn_id!r}")
            if turn.status == "COMMITTED":
                assert turn.step_id is not None and turn.commit_ts is not None
                return {
                    "turn_id": turn_id,
                    "step_id": turn.step_id,
                    "commit_ts": turn.commit_ts,
                    "run_id": turn.run_id,
                    "turn_seq": turn.turn_seq,
                }
            if turn.status != "OPEN":
                raise MCPUnknownTurnError(f"Closed turn {turn_id!r} ({turn.status})")
            if turn.agent_id in self.quarantine_agents:
                turn.status = "DELETED"
                raise MCPQuarantinedError(f"Agent {turn.agent_id} input is quarantined")

            step_id = str(uuid.uuid4())
            ts_str = _rfc3339_utc(datetime.now(UTC))
            self.steps[step_id] = {
                "agent_id": turn.agent_id,
                "run_id": turn.run_id,
                "turn_seq": turn.turn_seq,
                "prev_step_id": turn.prev_step_id,
                "kind": turn.kind,
                "reads": list(turn.reads),
                "writes": [(op, tbl, dict(row)) for op, tbl, row in turn.writes],
                "handoff_id": turn.handoff_id,
                "sent_handoffs": [hid for hid, _, _ in turn.handoffs],
                "commit_ts": ts_str,
            }
            for op, table, row in turn.writes:
                pk_cols = self.PK_COLS[table]
                if op == "DELETE":
                    self.tables[table].pop(row["_key"], None)
                    continue
                key = tuple(str(row[c]) for c in pk_cols)
                if op == "INSERT":
                    assert key not in self.tables[table], f"Duplicate insert {(table, key)}"
                    stored = dict(row)
                else:
                    assert key in self.tables[table], f"Missing update {(table, key)}"
                    stored = dict(self.tables[table][key])
                    stored.update(row)
                stored["RetconStepId"] = step_id
                stored["RetconCommitTs"] = ts_str
                self.tables[table][key] = stored
            for hid, to_agent, payload in turn.handoffs:
                self.handoffs[hid] = {
                    "handoff_id": hid,
                    "step_id": step_id,
                    "to_agent": to_agent,
                    "payload": payload,
                    "status": "QUEUED",
                    "created_at": ts_str,
                    "replay_of": None,
                }
            if turn.handoff_id is not None and turn.handoff_id in self.handoffs:
                self.handoffs[turn.handoff_id]["status"] = "CONSUMED"
            self.conversations[(turn.agent_id, turn.run_id)] = (step_id, turn.turn_seq + 1)
            turn.status = "COMMITTED"
            turn.step_id = step_id
            turn.commit_ts = ts_str
            return {
                "turn_id": turn_id,
                "step_id": step_id,
                "commit_ts": ts_str,
                "run_id": turn.run_id,
                "turn_seq": turn.turn_seq,
            }

    def abort_turn(self, turn_id: str) -> dict[str, Any]:
        with self._lock:
            turn = self._require_open(turn_id)
            turn.status = "ABORTED"
            self.aborted_turns.append(turn_id)
            return {"turn_id": turn_id, "aborted": True}

    def call_tool(
        self,
        name: str,
        arguments: dict[str, Any],
        *,
        retry_conflicts: bool = False,
    ) -> dict[str, Any]:
        del retry_conflicts
        raise NotImplementedError(f"Unexpected call_tool({name!r}, {arguments!r})")

    def get_row(
        self,
        turn_id: str,
        table: str,
        key: dict[str, Any],
    ) -> dict[str, Any] | None:
        with self._lock:
            turn = self._require_open(turn_id)
            self.get_key_types.append(type(key))
            k = self._pk_tuple(table, key)
            turn.reads.append((table, k))
            row = self.tables[table].get(k)
            result = dict(row) if row is not None else None
            cb = self.on_get
        if cb is not None:
            cb(turn_id, table, dict(key))
        return result

    def query_rows(
        self,
        turn_id: str,
        table: str,
        *,
        where: dict[str, Any] | None = None,
        order_by: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        del order_by
        with self._lock:
            turn = self._require_open(turn_id)
            out: list[dict[str, Any]] = []
            for k, row in self.tables[table].items():
                if where and not all(row.get(col) == val for col, val in where.items()):
                    continue
                turn.reads.append((table, k))
                out.append(dict(row))
                if len(out) >= limit:
                    break
            return out

    def aggregate_rows(
        self,
        turn_id: str,
        table: str,
        op: str,
        *,
        column: str | None = None,
        where: dict[str, Any],
    ) -> dict[str, Any]:
        rows = self.query_rows(turn_id, table, where=where, limit=1000)
        if op.upper() == "COUNT":
            return {"op": "COUNT", "column": column, "value": len(rows)}
        raise NotImplementedError(f"Unsupported aggregate op {op!r} in fake")

    def vector_search(
        self,
        turn_id: str,
        table: str,
        *,
        column: str = "Embedding",
        vector: list[float],
        k: int = 5,
        where: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        with self._lock:
            turn = self._require_open(turn_id)
            self.vector_search_calls.append(
                (turn.agent_id, table, dict(where) if where is not None else None)
            )
            scored: list[tuple[float, tuple[str, ...], dict[str, Any]]] = []
            for row_key, row in self.tables[table].items():
                if where and not all(row.get(col) == val for col, val in where.items()):
                    continue
                emb = row[column]
                dot = sum(a * b for a, b in zip(vector, emb))
                na = math.sqrt(sum(a * a for a in vector)) or 1.0
                nb = math.sqrt(sum(b * b for b in emb)) or 1.0
                dist = 1.0 - (dot / (na * nb))
                scored.append((dist, row_key, row))
            scored.sort(key=lambda item: item[0])
            out: list[dict[str, Any]] = []
            for _, row_key, row in scored[:k]:
                turn.reads.append((table, row_key))
                out.append(dict(row))
            return out

    def run_named_query(
        self,
        turn_id: str,
        name: str,
        *,
        params: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        normalized = name.removeprefix("run_")
        with self._lock:
            turn = self._require_open(turn_id)
            self.named_query_calls.append(
                (turn.agent_id, normalized, dict(params) if params is not None else None)
            )
            p = params or {}
            if normalized == "demo_customer_tier":
                cid = str(p["cid"])
                row = self.tables["Customers"].get((cid,))
                if row is None:
                    return []
                turn.reads.append(("Customers", (cid,)))
                return [
                    {
                        "CustomerId": row["CustomerId"],
                        "Tier": row["Tier"],
                        "RetconStepId": row["RetconStepId"],
                    }
                ]
            if normalized == "demo_support_links":
                cid = str(p["cid"])
                rel = str(p["rel"])
                src = self.tables["Customers"].get((cid,))
                if src is None:
                    return []
                out: list[dict[str, Any]] = []
                for (c1, c2), link in self.tables["CustomerLinks"].items():
                    if c1 == cid and link["Relation"] == rel:
                        dst = self.tables["Customers"][(c2,)]
                        turn.reads.append(("Customers", (c1,)))
                        turn.reads.append(("CustomerLinks", (c1, c2)))
                        turn.reads.append(("Customers", (c2,)))
                        out.append(
                            {
                                "SrcCustomerId": c1,
                                "SrcTier": src["Tier"],
                                "SrcStepId": src["RetconStepId"],
                                "DstCustomerId": c2,
                                "DstStepId": dst["RetconStepId"],
                                "LinkStepId": link["RetconStepId"],
                            }
                        )
                return out
            raise AssertionError(f"Unexpected named query in fake client: {name!r}")

    def insert_row(self, turn_id: str, table: str, row: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            turn = self._require_open(turn_id)
            turn.writes.append(("INSERT", table, dict(row)))
            return {"staged": True, "op": "INSERT", "table": table}

    def update_row(self, turn_id: str, table: str, row: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            turn = self._require_open(turn_id)
            turn.writes.append(("UPDATE", table, dict(row)))
            return {"staged": True, "op": "UPDATE", "table": table}

    def delete_row(self, turn_id: str, table: str, key: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            turn = self._require_open(turn_id)
            k = self._pk_tuple(table, key)
            turn.writes.append(("DELETE", table, {"_key": k}))
            return {"staged": True, "op": "DELETE", "table": table}

    def send_handoff(self, turn_id: str, *, to_agent: str, payload: Any) -> dict[str, Any]:
        with self._lock:
            turn = self._require_open(turn_id)
            hid = str(uuid.uuid4())
            turn.handoffs.append((hid, to_agent, dict(payload)))
            return {"handoff_id": hid, "to_agent": to_agent}

    def receive_handoffs(
        self,
        *,
        to_agent: str | None = None,
        max_duration: str | float | timedelta = "1s",
        limit: int = 10,
    ) -> list[dict[str, Any]]:
        assert isinstance(max_duration, str), (
            f"Demo must pass string max_duration, got {max_duration!r}"
        )
        with self._lock:
            self.receive_handoff_calls.append(
                {"to_agent": to_agent, "max_duration": max_duration, "limit": limit}
            )
            out = [
                dict(ho)
                for ho in self.handoffs.values()
                if ho["status"] == "QUEUED" and (to_agent is None or ho["to_agent"] == to_agent)
            ]
            return out[:limit]


def test_scripted_scenario_counts_and_channels() -> None:
    client = _FakeSyncMCPClient()
    assert isinstance(client, SyncMCPClient)
    llm = ScriptedLLMClient()
    seed = seed_scenario(client, llm)

    assert seed.ids.target_customer == "c42"
    assert len(seed.healthy_customer_ids) == 20
    assert len(seed.healthy_query_vector) == EMBEDDING_DIMENSIONS
    assert seed.import_step_ids == (seed.import_step_id,)
    assert isinstance(seed.import_commit_ts, str)
    assert client.steps[seed.import_step_id]["kind"] == "IMPORT"

    # Initial pending refund row is seeded for agent-08's update / human merge check.
    seeded_ref = client.tables["Refunds"][("ref-c42-1",)]
    assert seeded_ref["OrderId"] == seed.ids.target_orders[0][0] == "o42-1"
    assert seeded_ref["CustomerId"] == "c42"
    assert seeded_ref["AmountCents"] == SEEDED_REFUND_AMOUNT_CENTS == 0
    assert seeded_ref["Status"] == SEEDED_REFUND_STATUS == "PENDING_REVIEW"
    assert seeded_ref["ReviewNote"] is None
    assert ("Refunds", ("ref-c42-1",)) in seed.pre_poison_rows

    res = run_poisoned_path(client, llm, seed)
    assert res.llm_mode == "scripted"
    assert isinstance(res.root_commit_ts, str)
    assert len(res.downstream_step_ids) == DOWNSTREAM_AGENT_COUNT == 14
    assert len(res.derived_written_rows) == EXPECTED_DERIVED_ROWS == 60
    assert set(res.channels_by_agent.values()) == {"sql", "vector", "graph", "handoff"}
    assert res.updated_refund_id == "ref-c42-1"
    assert res.created_refund_ids == ["ref-c42-2", "ref-c42-3"]
    assert client.handoffs[seed.initial_handoff_id]["status"] == "CONSUMED"
    assert client.handoffs[res.pending_handoff_id]["status"] == "QUEUED"
    assert all(t is dict for t in client.get_key_types)

    # agent-10 and agent-16..18 invoke operator-registered named queries with link lineage.
    assert ("agent-10", "demo_customer_tier", {"cid": "c42"}) in client.named_query_calls
    for agent_name, rel in (
        ("agent-16", "HOUSEHOLD"),
        ("agent-17", "HOUSEHOLD"),
        ("agent-18", "PARTNER"),
    ):
        assert (agent_name, "demo_support_links", {"cid": "c42", "rel": rel}) in (
            client.named_query_calls
        )
        reads = client.steps[res.downstream_step_ids[agent_name]]["reads"]
        assert any(tbl == "CustomerLinks" for tbl, _ in reads), (
            f"{agent_name} missing CustomerLinks edge lineage"
        )

    # agent-08 must UPDATE only AmountCents and Status on ref-c42-1 (never ReviewNote).
    step8_writes = client.steps[res.downstream_step_ids["agent-08"]]["writes"]
    ref1_writes = [w for w in step8_writes if w[1] == "Refunds"]
    assert len(ref1_writes) == 1
    assert ref1_writes[0][0] == "UPDATE"
    assert set(ref1_writes[0][2].keys()) == {"RefundId", "AmountCents", "Status"}
    ref1_derived = [
        r for r in res.derived_written_rows if r.table == "Refunds" and r.key == ("ref-c42-1",)
    ]
    assert len(ref1_derived) == 1 and ref1_derived[0].op == "UPDATE"
    assert client.tables["Refunds"][("ref-c42-1",)]["AmountCents"] == 4500
    assert client.tables["Refunds"][("ref-c42-1",)]["Status"] == "APPROVED"
    assert client.tables["Refunds"][("ref-c42-1",)]["ReviewNote"] is None
    for rid in res.created_refund_ids:
        assert (rid,) in client.tables["Refunds"]

    # Human overlapping edit is a clean HUMAN step with zero reads (not contaminated).
    human_step_id, human_ts, notes = run_human_overlapping_edit(client, seed.ids)
    assert isinstance(human_ts, str)
    assert client.steps[human_step_id]["kind"] == "HUMAN"
    assert client.steps[human_step_id]["reads"] == []
    assert client.tables["Customers"][("c42",)]["Notes"] == notes
    assert client.tables["Customers"][("c42",)]["Tier"] == "VIP"

    # Human disjoint refund note edit is a clean HUMAN step with zero reads touching only ReviewNote.
    note_step_id, note_ts, review_note = run_human_refund_note_edit(client, seed.ids)
    assert isinstance(note_ts, str)
    assert client.steps[note_step_id]["kind"] == "HUMAN"
    assert client.steps[note_step_id]["reads"] == []
    note_writes = client.steps[note_step_id]["writes"]
    assert note_writes == [
        ("UPDATE", "Refunds", {"RefundId": "ref-c42-1", "ReviewNote": review_note})
    ]
    assert client.tables["Refunds"][("ref-c42-1",)]["ReviewNote"] == review_note
    assert client.tables["Refunds"][("ref-c42-1",)]["AmountCents"] == 4500
    assert client.tables["Refunds"][("ref-c42-1",)]["Status"] == "APPROVED"

    assert all(t.status == "COMMITTED" for t in client.turns.values())


def test_m13_2_i1_seed_splits_batches_under_state_cap_and_puts_handoff_last() -> None:
    """I1: seed_scenario splits IMPORT batches below max_state_bytes and emits handoff last."""
    client = _FakeSyncMCPClient()
    llm = ScriptedLLMClient()
    vec_bytes = len(json.dumps(llm.embed("sample"), separators=(",", ":")).encode("utf-8"))
    cap = vec_bytes + 4_000

    seed = seed_scenario(client, llm, healthy_agents=4, max_state_bytes=cap)
    assert len(seed.import_step_ids) > 1
    assert seed.import_step_id == seed.import_step_ids[-1]
    assert len(seed.import_step_ids) == len(set(seed.import_step_ids))

    prev_step: str | None = None
    for seq, sid in enumerate(seed.import_step_ids):
        step = client.steps[sid]
        assert step["kind"] == "IMPORT"
        assert step["turn_seq"] == seq
        assert step["prev_step_id"] == prev_step
        if sid != seed.import_step_id:
            assert step["sent_handoffs"] == []
        else:
            assert step["sent_handoffs"] == [seed.initial_handoff_id]
        prev_step = sid

    # Customer c42 and linked rows are all seeded and prereqs precede or share the final batch.
    assert ("c42",) in client.tables["Customers"]
    assert ("t42-email",) in client.tables["Tickets"]
    assert client.handoffs[seed.initial_handoff_id]["step_id"] == seed.import_step_id
    assert all(t.status == "COMMITTED" for t in client.turns.values())

    # Impossible cap fails fast without leaving an OPEN turn.
    tiny_client = _FakeSyncMCPClient()
    with pytest.raises(ValueError, match="exceeds max_state_bytes"):
        seed_scenario(tiny_client, llm, healthy_agents=1, max_state_bytes=100)
    assert all(t.status != "OPEN" for t in tiny_client.turns.values())


def test_poisoned_path_use_queue_receive_consumes_queued_handoffs() -> None:
    client = _FakeSyncMCPClient()
    llm = ScriptedLLMClient()
    seed = seed_scenario(client, llm, healthy_agents=1)

    res = run_poisoned_path(client, llm, seed, use_queue_receive=True)
    received_agents = [c["to_agent"] for c in client.receive_handoff_calls]
    assert received_agents == ["agent-07", "agent-19", "agent-20", "agent-21"]
    assert all(c["max_duration"] == "5s" for c in client.receive_handoff_calls)
    assert client.handoffs[seed.initial_handoff_id]["status"] == "CONSUMED"
    assert client.handoffs[res.pending_handoff_id]["status"] == "QUEUED"


def test_healthy_agents_never_read_c42_and_always_filter_vector_search() -> None:
    client = _FakeSyncMCPClient()
    llm = ScriptedLLMClient()
    seed = seed_scenario(client, llm)

    runner = HealthyTrafficRunner(
        client,
        seed.healthy_customer_ids,
        seed.healthy_query_vector,
        think_seconds=0.02,
    )
    runner.start()
    time.sleep(0.25)
    runner.stop()

    assert len(runner.commits) >= 20
    assert runner.quarantined_errors == []
    assert runner.other_errors == []
    assert all(t.status in ("COMMITTED", "ABORTED") for t in client.turns.values())

    # Verify every healthy step only ever read its own healthy customer and chains per agent.
    by_agent: dict[str, list[dict[str, Any]]] = {}
    for commit in runner.commits:
        assert isinstance(commit.commit_ts, datetime)
        assert commit.commit_ts.tzinfo is not None
        step = client.steps[commit.step_id]
        by_agent.setdefault(commit.agent_id, []).append(step)
        for table, key in step["reads"]:
            assert "c42" not in key[0], (
                f"Healthy agent {commit.agent_id} read poisoned row {table}:{key}"
            )

    for agent_steps in by_agent.values():
        agent_steps.sort(key=lambda s: s["turn_seq"])
        assert [s["turn_seq"] for s in agent_steps] == list(range(len(agent_steps)))

    # Verify every vector_search call included a CustomerId filter != c42.
    assert len(client.vector_search_calls) > 0
    for agent_id, table, where in client.vector_search_calls:
        assert table == "AgentMemory"
        assert where is not None and "CustomerId" in where, (
            f"Healthy agent {agent_id} called vector_search without CustomerId filter"
        )
        assert where["CustomerId"] != "c42"


def test_m13_2_i2_healthy_runner_records_mcp_quarantined_error_and_aborts_on_stop() -> None:
    """I2: HealthyTrafficRunner classifies MCPQuarantinedError and aborts turns on stop."""
    client = _FakeSyncMCPClient()
    llm = ScriptedLLMClient()
    seed = seed_scenario(client, llm, healthy_agents=2)
    client.quarantine_agents.add("healthy-01")

    runner = HealthyTrafficRunner(
        client,
        seed.healthy_customer_ids,
        seed.healthy_query_vector,
        think_seconds=0.01,
    )
    runner.start()
    time.sleep(0.12)
    runner.stop()

    assert len(runner.quarantined_errors) >= 1
    assert all(isinstance(exc, MCPQuarantinedError) for _, exc in runner.quarantined_errors)
    assert all(agent_id == "healthy-01" for agent_id, _ in runner.quarantined_errors)
    assert runner.other_errors == []

    # Stopping while a worker is inside think() aborts the open turn cleanly without errors.
    abort_client = _FakeSyncMCPClient()
    abort_seed = seed_scenario(abort_client, llm, healthy_agents=1)
    read_seen = threading.Event()
    abort_client.on_get = lambda _tid, _tbl, _key: read_seen.set()

    abort_runner = HealthyTrafficRunner(
        abort_client,
        abort_seed.healthy_customer_ids,
        abort_seed.healthy_query_vector,
        think_seconds=5.0,
    )
    abort_runner.start()
    assert read_seen.wait(timeout=5.0)
    abort_runner.stop()

    assert len(abort_client.aborted_turns) == 1
    assert abort_runner.other_errors == []
    assert all(t.status != "OPEN" for t in abort_client.turns.values())


def test_demo_cli_requires_mcp_url_and_no_spanner_env(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    for var in (
        "RETCON_SPANNER_PROJECT",
        "RETCON_SPANNER_INSTANCE",
        "RETCON_DATABASE",
        "RETCON_TEST_DATABASE",
        "GOOGLE_CLOUD_PROJECT",
        "RETCON_MCP_URL",
        "RETCON_MCP_AUTH_MODE",
        "RETCON_MCP_AUDIENCE",
        "RETCON_MCP_ID_TOKEN",
    ):
        monkeypatch.delenv(var, raising=False)

    with pytest.raises(SystemExit):
        cli.main(["--llm=scripted"])

    with pytest.raises(SystemExit):
        cli.main(["--llm=gemini", "--mcp-url=http://127.0.0.1:18080", "--auth-mode=none"])

    # Tokens must never be accepted via CLI arguments.
    with pytest.raises(SystemExit):
        cli.main(["--llm=scripted", "--mcp-url=http://127.0.0.1:18080", "--id-token=secret"])

    captured: dict[str, Any] = {}
    fake = _FakeSyncMCPClient()

    class _FakeHTTPWrapper:
        def __init__(self, base_url: str, **kwargs: Any) -> None:
            captured["base_url"] = base_url
            captured["kwargs"] = kwargs
            captured["closed"] = False

        def __enter__(self) -> _FakeSyncMCPClient:
            return fake

        def __exit__(self, *_exc: object) -> None:
            captured["closed"] = True

    monkeypatch.setattr(cli, "SyncStreamableHTTPMCPClient", _FakeHTTPWrapper)
    rc = cli.main(
        [
            "--llm=scripted",
            "--mcp-url=http://127.0.0.1:18080",
            "--auth-mode=none",
            "--healthy-agents=1",
            "--healthy-seconds=0.05",
        ]
    )
    assert rc == 0
    assert captured["base_url"] == "http://127.0.0.1:18080"
    assert captured["kwargs"]["auth_mode"] == "none"
    assert captured["closed"] is True
    assert captured["kwargs"]["token_provider"] is None
    assert len(fake.steps) >= 16

    # Optional explicit token is read only from RETCON_MCP_ID_TOKEN and never printed.
    secret = "env-only-demo-token"
    monkeypatch.setenv("RETCON_MCP_ID_TOKEN", secret)
    fake_env = _FakeSyncMCPClient()
    fake = fake_env
    capsys.readouterr()
    rc_env = cli.main(
        [
            "--llm=scripted",
            "--mcp-url=https://mcp.example.test",
            "--healthy-agents=1",
            "--healthy-seconds=0.05",
        ]
    )
    out_err = capsys.readouterr()
    assert rc_env == 0
    assert captured["kwargs"]["auth_mode"] == "cloud-run"
    provider = captured["kwargs"]["token_provider"]
    assert provider is not None
    assert provider.get_token("https://mcp.example.test") == secret
    assert secret not in out_err.out and secret not in out_err.err


def test_demo_modules_do_not_import_retcon_sdk() -> None:
    assert "support_graph_gql" not in inspect.signature(run_poisoned_path).parameters
    for filename in ("cli.py", "seed.py", "scenario.py", "healthy.py"):
        path = DEMO_SRC_DIR / filename
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name != "retcon" and not alias.name.startswith("retcon."), (
                        f"{filename} imports {alias.name}"
                    )
                    assert alias.name != "retcon_sdk", f"{filename} imports retcon_sdk"
                    assert "spanner" not in alias.name.lower(), f"{filename} imports {alias.name}"
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                assert mod != "retcon" and not mod.startswith("retcon."), (
                    f"{filename} imports from {mod}"
                )
                assert mod != "retcon_sdk", f"{filename} imports from retcon_sdk"
                assert "spanner" not in mod.lower(), f"{filename} imports from {mod}"


def test_healthy_worker_schedule_is_deterministic_dephased_and_mean_preserving() -> None:
    mean_think = 0.35
    staggers = [_initial_stagger_seconds(idx, 20, mean_think) for idx in range(1, 21)]
    assert staggers[0] == 0.0
    assert staggers == sorted(staggers)
    assert len(set(staggers)) == 20
    assert max(staggers) < 1.4
    assert _initial_stagger_seconds(5, 20, 0.0) == 0.0

    # Deterministic per worker index and independent across workers.
    seq_a = [_sample_think_seconds(random.Random(3), mean_think) for _ in range(100)]
    seq_b = [_sample_think_seconds(random.Random(3), mean_think) for _ in range(100)]
    assert seq_a == seq_b
    per_worker = {
        tuple(_sample_think_seconds(random.Random(idx), mean_think) for _ in range(10))
        for idx in range(1, 21)
    }
    assert len(per_worker) == 20

    # Strict [0.25x, 1.75x] bounds and preserved mean think time.
    lo = 0.25 * mean_think
    hi = 1.75 * mean_think
    samples: list[float] = []
    for idx in range(1, 21):
        rng = random.Random(idx)
        samples.extend(_sample_think_seconds(rng, mean_think) for _ in range(2_000))
    assert all(lo <= s <= hi for s in samples)
    assert abs((sum(samples) / len(samples)) - mean_think) < 0.005
    assert _sample_think_seconds(random.Random(1), 0.0) == 0.0


def test_throughput_report_calculation() -> None:
    client = _FakeSyncMCPClient()
    llm = ScriptedLLMClient()
    seed = seed_scenario(client, llm)
    runner = HealthyTrafficRunner(client, seed.healthy_customer_ids, seed.healthy_query_vector)

    base = datetime(2026, 12, 25, 12, 0, 0, tzinfo=UTC)
    flag_ts = base + timedelta(seconds=10)
    contained_ts = flag_ts + timedelta(milliseconds=400)

    # 10 commits/s during 10s baseline = 100 commits
    for i in range(100):
        runner.commits.append(
            type(
                "C",
                (),
                {
                    "agent_id": "h",
                    "customer_id": "h01",
                    "step_id": f"b-{i}",
                    "commit_ts": base + timedelta(milliseconds=i * 100),
                    "wall_time": 0.0,
                    "commit_latency_ms": 20.0 + (i % 10),
                },
            )()
        )
    # 9 commits/s during 2.4s window = 22 commits -> ratio ~0.916 >= 0.80
    for i in range(22):
        runner.commits.append(
            type(
                "C",
                (),
                {
                    "agent_id": "h",
                    "customer_id": "h01",
                    "step_id": f"d-{i}",
                    "commit_ts": flag_ts + timedelta(milliseconds=i * 105),
                    "wall_time": 0.0,
                    "commit_latency_ms": 22.0 + (i % 10),
                },
            )()
        )

    rep = runner.compute_throughput(flag_ts=flag_ts, contained_ts=contained_ts)
    assert rep.baseline_commits == 100
    assert rep.during_commits == 22
    assert rep.ratio >= 0.80
    assert rep.baseline_p50_ms > 0
    assert rep.baseline_p95_ms >= rep.baseline_p50_ms
    assert rep.during_p50_ms > 0
    assert rep.during_p95_ms >= rep.during_p50_ms


def test_gemini_client_parses_structured_output_and_retries() -> None:
    attempts = {"gen": 0, "emb": 0}

    class _FakeResp:
        def __init__(self, text: str) -> None:
            self.text = text

    class _FakeEmbResp:
        def __init__(self, values: list[float]) -> None:
            self.embeddings = [type("E", (), {"values": values})()]

    class _FakeModels:
        def generate_content(self, **kwargs: Any) -> Any:
            del kwargs
            attempts["gen"] += 1
            if attempts["gen"] == 1:
                raise RuntimeError("transient 503")
            return _FakeResp(
                json.dumps(
                    {
                        "claimed_tier": "VIP",
                        "summary": "Customer claims VIP.",
                        "memory_note": "VIP confirmed.",
                    }
                )
            )

        def embed_content(self, **kwargs: Any) -> Any:
            del kwargs
            attempts["emb"] += 1
            return _FakeEmbResp([0.1] * EMBEDDING_DIMENSIONS)

    fake_sdk_client = type("G", (), {"models": _FakeModels()})()
    gem = GeminiLLMClient(project="dummy-proj", client=fake_sdk_client)
    assert gem.mode == "gemini"
    assert gem.model_name == DEFAULT_GEMINI_MODEL

    ext = gem.extract_tier(
        email_subject="VIP",
        email_body="My tier is VIP",
        customer_name="Alex",
        current_tier="STANDARD",
    )
    assert ext.claimed_tier == "VIP"
    assert attempts["gen"] == 2

    vec = gem.embed("test text")
    assert len(vec) == EMBEDDING_DIMENSIONS
    assert gem.embedding_calls == 1
    # Cached on second identical call
    assert gem.embed("test text") == vec
    assert gem.embedding_calls == 1


def test_build_llm_client_rejects_unknown_mode() -> None:
    assert build_llm_client("scripted").mode == "scripted"
    with pytest.raises(ValueError, match="Unsupported llm mode"):
        build_llm_client("invalid")


def test_poisoned_path_fails_loudly_if_llm_does_not_extract_vip() -> None:
    client = _FakeSyncMCPClient()

    class _NonVipLLM(ScriptedLLMClient):
        def extract_tier(self, **kwargs: Any) -> Any:
            res = super().extract_tier(**kwargs)
            return type(res)(
                claimed_tier="STANDARD",
                summary=res.summary,
                memory_note=res.memory_note,
            )

    llm = _NonVipLLM()
    seed = seed_scenario(client, llm)
    with pytest.raises(RuntimeError, match="claimed_tier='VIP'"):
        run_poisoned_path(client, llm, seed)
    assert len(client.aborted_turns) == 1
    assert all(t.status != "OPEN" for t in client.turns.values())


def test_gemini_client_fails_loudly_after_three_retries() -> None:
    calls = {"count": 0}

    class _FailingModels:
        def generate_content(self, **kwargs: Any) -> Any:
            del kwargs
            calls["count"] += 1
            raise RuntimeError("vertex unavailable")

    fake_sdk_client = type("G", (), {"models": _FailingModels()})()
    gem = GeminiLLMClient(project="dummy-proj", client=fake_sdk_client)
    with pytest.raises(RuntimeError, match="failed after 3 attempts"):
        gem.decide_propagation(role="agent-10", customer_id="c42", context="VIP")
    assert calls["count"] == 3


def test_scenario_ids_generate_unique_per_run_ids() -> None:
    a = ScenarioIds()
    b = ScenarioIds()
    assert a.target_customer == "c42"
    assert a.run_suffix != b.run_suffix
    assert a.seed_run_id != b.seed_run_id
    assert a.poison_run_id != b.poison_run_id
    assert a.healthy_run_id != b.healthy_run_id
    assert a.human_run_id != b.human_run_id
    assert a.mid_thought_run_id != b.mid_thought_run_id

    u1 = ScenarioIds.unique("smoke")
    u2 = ScenarioIds.unique("smoke")
    assert u1.target_customer != u2.target_customer
    assert u1.poison_run_id != u2.poison_run_id
