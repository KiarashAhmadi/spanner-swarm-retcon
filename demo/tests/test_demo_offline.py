"""Offline unit tests for retcon_demo (no Spanner or Vertex AI calls)."""

from __future__ import annotations

import json
import math
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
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
    run_human_overlapping_edit,
    run_human_refund_note_edit,
    run_poisoned_path,
    seed_scenario,
)


@dataclass
class _FakeCommitResult:
    step_id: str
    commit_ts: datetime


class _FakeTurn:
    def __init__(self, client: _FakeClient, agent_id: str, kind: str, handoff: Any = None) -> None:
        self._client = client
        self._agent_id = agent_id
        self._kind = kind
        self._handoff = handoff
        self.reads: list[tuple[str, tuple[str, ...]]] = []
        self.writes: list[tuple[str, str, dict[str, Any]]] = []
        self.handoffs: list[tuple[str, str, dict[str, Any]]] = []
        self.vector_wheres: list[dict[str, Any] | None] = []

    def get(self, table: str, key: list[str]) -> dict[str, Any] | None:
        k = tuple(key)
        self.reads.append((table, k))
        row = self._client.tables[table].get(k)
        return dict(row) if row is not None else None

    def query(
        self,
        table: str,
        where: dict[str, Any],
        order_by: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        del order_by
        out = []
        for k, row in self._client.tables[table].items():
            if all(row.get(col) == val for col, val in where.items()):
                self.reads.append((table, k))
                out.append(dict(row))
                if len(out) >= limit:
                    break
        return out

    def vector_search(
        self,
        table: str,
        column: str,
        vector: list[float],
        k: int = 5,
        where: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        self.vector_wheres.append(where)
        self._client.vector_search_calls.append((self._agent_id, table, where))
        scored: list[tuple[float, tuple[str, ...], dict[str, Any]]] = []
        for row_key, row in self._client.tables[table].items():
            if where and not all(row.get(col) == val for col, val in where.items()):
                continue
            emb = row[column]
            dot = sum(a * b for a, b in zip(vector, emb))
            na = math.sqrt(sum(a * a for a in vector)) or 1.0
            nb = math.sqrt(sum(b * b for b in emb)) or 1.0
            dist = 1.0 - (dot / (na * nb))
            scored.append((dist, row_key, row))
        scored.sort(key=lambda item: item[0])
        out = []
        for _, row_key, row in scored[:k]:
            self.reads.append((table, row_key))
            out.append(dict(row))
        return out

    def sql(
        self,
        statement: str,
        params: dict[str, Any],
        param_types: dict[str, Any],
        sources: list[Any],
    ) -> list[dict[str, Any]]:
        del param_types, sources
        if "GRAPH SupportGraph" in statement:
            cid = params["cid"]
            rel = params["rel"]
            src = self._client.tables["Customers"][(cid,)]
            self.reads.append(("Customers", (cid,)))
            out = []
            for (c1, c2), link in self._client.tables["CustomerLinks"].items():
                if c1 == cid and link["Relation"] == rel:
                    dst = self._client.tables["Customers"][(c2,)]
                    self.reads.append(("Customers", (c2,)))
                    out.append(
                        {
                            "SrcCustomerId": c1,
                            "SrcTier": src["Tier"],
                            "SrcStepId": src["RetconStepId"],
                            "DstCustomerId": c2,
                            "DstStepId": dst["RetconStepId"],
                        }
                    )
            return out
        if "FROM Customers" in statement:
            cid = params["cid"]
            row = self._client.tables["Customers"][(cid,)]
            self.reads.append(("Customers", (cid,)))
            return [dict(row)]
        raise AssertionError(f"Unexpected SQL in fake client: {statement}")

    def think(self, fn: Any, *args: Any, **kwargs: Any) -> Any:
        return fn(*args, **kwargs)

    def insert(self, table: str, row: dict[str, Any]) -> None:
        self.writes.append(("INSERT", table, dict(row)))

    def update(self, table: str, row: dict[str, Any]) -> None:
        self.writes.append(("UPDATE", table, dict(row)))

    def delete(self, table: str, key: list[str]) -> None:
        self.writes.append(("DELETE", table, {"_key": tuple(key)}))

    def handoff(self, to_agent: str, payload: dict[str, Any]) -> str:
        hid = str(uuid.uuid4())
        self.handoffs.append((hid, to_agent, dict(payload)))
        return hid

    def commit(self) -> _FakeCommitResult:
        return self._client._commit_turn(self)


class _FakeAgent:
    def __init__(self, client: _FakeClient, agent_id: str, kind: str) -> None:
        self._client = client
        self._agent_id = agent_id
        self._kind = kind

    def turn(self, handoff: Any = None) -> _FakeTurn:
        return _FakeTurn(self._client, self._agent_id, self._kind, handoff=handoff)


class _FakeClient:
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
        self.steps: dict[str, dict[str, Any]] = {}
        self.handoffs: dict[str, dict[str, Any]] = {}
        self.vector_search_calls: list[tuple[str, str, dict[str, Any] | None]] = []

    def agent(self, agent_id: str, run_id: str | None = None, kind: str = "AGENT") -> _FakeAgent:
        del run_id
        return _FakeAgent(self, agent_id, kind)

    def _commit_turn(self, turn: _FakeTurn) -> _FakeCommitResult:
        with self._lock:
            step_id = str(uuid.uuid4())
            ts = datetime.now(UTC)
            self.steps[step_id] = {
                "agent_id": turn._agent_id,
                "kind": turn._kind,
                "reads": list(turn.reads),
                "writes": [(op, tbl, dict(row)) for op, tbl, row in turn.writes],
                "handoff": turn._handoff,
                "commit_ts": ts,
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
                stored["RetconCommitTs"] = ts
                self.tables[table][key] = stored
            for hid, to_agent, payload in turn.handoffs:
                self.handoffs[hid] = {
                    "step_id": step_id,
                    "to_agent": to_agent,
                    "payload": payload,
                    "status": "QUEUED",
                }
            if turn._handoff is not None:
                hid = turn._handoff.handoff_id
                if hid in self.handoffs:
                    self.handoffs[hid]["status"] = "CONSUMED"
            return _FakeCommitResult(step_id=step_id, commit_ts=ts)


def test_scripted_scenario_counts_and_channels() -> None:
    client = _FakeClient()
    llm = ScriptedLLMClient()
    seed = seed_scenario(client, llm)

    assert seed.ids.target_customer == "c42"
    assert len(seed.healthy_customer_ids) == 20
    assert len(seed.healthy_query_vector) == EMBEDDING_DIMENSIONS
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
    assert len(res.downstream_step_ids) == DOWNSTREAM_AGENT_COUNT == 14
    assert len(res.derived_written_rows) == EXPECTED_DERIVED_ROWS == 60
    assert set(res.channels_by_agent.values()) == {"sql", "vector", "graph", "handoff"}
    assert res.updated_refund_id == "ref-c42-1"
    assert res.created_refund_ids == ["ref-c42-2", "ref-c42-3"]
    assert client.handoffs[res.pending_handoff_id]["status"] == "QUEUED"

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
    human_step_id, _, notes = run_human_overlapping_edit(client, seed.ids)
    assert client.steps[human_step_id]["kind"] == "HUMAN"
    assert client.steps[human_step_id]["reads"] == []
    assert client.tables["Customers"][("c42",)]["Notes"] == notes
    assert client.tables["Customers"][("c42",)]["Tier"] == "VIP"

    # Human disjoint refund note edit is a clean HUMAN step with zero reads touching only ReviewNote.
    note_step_id, _, review_note = run_human_refund_note_edit(client, seed.ids)
    assert client.steps[note_step_id]["kind"] == "HUMAN"
    assert client.steps[note_step_id]["reads"] == []
    note_writes = client.steps[note_step_id]["writes"]
    assert note_writes == [
        ("UPDATE", "Refunds", {"RefundId": "ref-c42-1", "ReviewNote": review_note})
    ]
    assert client.tables["Refunds"][("ref-c42-1",)]["ReviewNote"] == review_note
    assert client.tables["Refunds"][("ref-c42-1",)]["AmountCents"] == 4500
    assert client.tables["Refunds"][("ref-c42-1",)]["Status"] == "APPROVED"


def test_healthy_agents_never_read_c42_and_always_filter_vector_search() -> None:
    client = _FakeClient()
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

    # Verify every healthy step only ever read its own healthy customer, never c42.
    for commit in runner.commits:
        step = client.steps[commit.step_id]
        for table, key in step["reads"]:
            assert "c42" not in key[0], (
                f"Healthy agent {commit.agent_id} read poisoned row {table}:{key}"
            )

    # Verify every vector_search call included a CustomerId filter != c42.
    assert len(client.vector_search_calls) > 0
    for agent_id, table, where in client.vector_search_calls:
        assert table == "AgentMemory"
        assert where is not None and "CustomerId" in where, (
            f"Healthy agent {agent_id} called vector_search without CustomerId filter"
        )
        assert where["CustomerId"] != "c42"


def test_throughput_report_calculation() -> None:
    client = _FakeClient()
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
    client = _FakeClient()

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
