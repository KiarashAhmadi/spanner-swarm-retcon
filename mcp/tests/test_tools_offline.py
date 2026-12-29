"""Offline unit tests for retcon-mcp tool generation, schemas, coercion, and MCP protocol."""

from __future__ import annotations

import datetime
import decimal
import inspect
import json
import threading
import uuid
from collections.abc import Callable
from typing import Any, TypeVar

import anyio
import httpx
import pytest
from google.api_core import datetime_helpers
from google.api_core.exceptions import (
    Aborted,
    AlreadyExists,
    DeadlineExceeded,
    InvalidArgument,
    NotFound,
    OutOfRange,
    ServiceUnavailable,
)
from google.cloud import spanner
from google.cloud.spanner_v1.data_types import JsonObject
from mcp.client.session import ClientSession
from mcp.shared.memory import create_client_server_memory_streams

import retcon_mcp
from retcon_mcp import LegacyActionTurnError
from retcon_mcp._internal import types as retcon_types
from retcon_mcp._internal.catalog import Catalog
from retcon_mcp._internal.client import Client, Turn
from retcon_mcp._internal.committer import PendingTurnCompletion
from retcon_mcp._internal.errors import (
    DuplicateWriteError,
    HandoffConsumedError,
    QuarantinedError,
    ReadOnlyTableError,
    UnboundedQueryError,
)
from retcon_mcp._internal.types import KIND_AGENT, CommitResult, Handoff, normalize_timestamp
from retcon_mcp.schema import (
    COMMIT_TIMESTAMP_MARKER,
    COMMIT_TIMESTAMP_SENTINEL,
    coerce_key_for_table,
    coerce_row_for_table,
    coerce_typed_value,
    is_vector_column,
    spanner_type_to_json_schema,
    table_tool_suffix,
    to_json_safe,
)
from retcon_mcp.server import RetconMCPServer
from retcon_mcp.tools import (
    POLICY_MVCC_RESTORE,
    POLICY_READ_ONLY_TRACKED,
    ToolRegistry,
)
from retcon_mcp.turns import (
    DEFAULT_PRINCIPAL,
    DEFAULT_TURN_TTL_SECONDS,
    MAX_TURN_STATE_BYTES,
    SpannerTurnStore,
    TurnConflictError,
    TurnMeta,
    TurnTooLargeError,
    UnknownTurnError,
    replay_staged_op,
    serialize_turn_state,
)

T = TypeVar("T")


def _sample_catalog() -> Catalog:
    column_rows = [
        ("", "Entities", "EntityId", "STRING(64)", "NO", "NEVER"),
        ("", "Entities", "Label", "STRING(256)", "YES", "NEVER"),
        ("", "Entities", "Score", "INT64", "YES", "NEVER"),
        ("", "Entities", "Active", "BOOL", "YES", "NEVER"),
        ("", "Entities", "Computed", "STRING(64)", "YES", "ALWAYS"),
        ("", "Entities", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("", "Entities", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        ("", "Embeddings", "EmbeddingId", "STRING(64)", "NO", "NEVER"),
        ("", "Embeddings", "EntityId", "STRING(64)", "YES", "NEVER"),
        ("", "Embeddings", "Content", "STRING(MAX)", "YES", "NEVER"),
        ("", "Embeddings", "Embedding", "ARRAY<FLOAT32>(vector_length=>3)", "YES", "NEVER"),
        ("", "Embeddings", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("", "Embeddings", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        ("app", "Assets", "AssetId", "STRING(64)", "NO", "NEVER"),
        ("app", "Assets", "Status", "STRING(32)", "YES", "NEVER"),
        ("app", "Assets", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("app", "Assets", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        ("", "AuditRef", "RefId", "STRING(64)", "NO", "NEVER"),
        ("", "AuditRef", "Body", "STRING(256)", "YES", "NEVER"),
        ("", "AuditRef", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("", "AuditRef", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        ("", "TypedItems", "KeyUuid", "UUID", "NO", "NEVER"),
        ("", "TypedItems", "KeyTs", "TIMESTAMP", "NO", "NEVER"),
        ("", "TypedItems", "KeyDate", "DATE", "NO", "NEVER"),
        ("", "TypedItems", "KeyBytes", "BYTES(16)", "NO", "NEVER"),
        ("", "TypedItems", "KeyBool", "BOOL", "NO", "NEVER"),
        ("", "TypedItems", "KeyInt", "INT64", "NO", "NEVER"),
        ("", "TypedItems", "KeyStr", "STRING(32)", "NO", "NEVER"),
        ("", "TypedItems", "Amount", "NUMERIC", "YES", "NEVER"),
        ("", "TypedItems", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("", "TypedItems", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
    ]
    pk_rows = [
        ("", "Entities", "EntityId", 1),
        ("", "Embeddings", "EmbeddingId", 1),
        ("app", "Assets", "AssetId", 1),
        ("", "AuditRef", "RefId", 1),
        ("", "TypedItems", "KeyUuid", 1),
        ("", "TypedItems", "KeyTs", 2),
        ("", "TypedItems", "KeyDate", 3),
        ("", "TypedItems", "KeyBytes", 4),
        ("", "TypedItems", "KeyBool", 5),
        ("", "TypedItems", "KeyInt", 6),
        ("", "TypedItems", "KeyStr", 7),
    ]
    return Catalog.from_rows(column_rows, pk_rows)


class _FakeTurn:
    """In-memory fake SDK Turn for offline MCP protocol tests."""

    def __init__(
        self,
        *,
        turn_seq: int = 0,
        prev_step_id: str | None = None,
        quarantine_on_commit: bool = False,
        quarantine_on_read: bool = False,
        read_only_on_write: bool = False,
    ) -> None:
        self.turn_seq = turn_seq
        self.prev_step_id = prev_step_id
        self._quarantine_on_commit = quarantine_on_commit
        self._quarantine_on_read = quarantine_on_read
        self._read_only_on_write = read_only_on_write
        self.calls: list[tuple[str, Any]] = []

    def get(self, table: str, key: Any) -> dict[str, Any] | None:
        if self._quarantine_on_read:
            raise QuarantinedError("Early quarantine check rejected read")
        self.calls.append(("get", (table, key)))
        return {"EntityId": key.get("EntityId", "e1"), "Label": "Alpha", "Score": 10}

    def query(
        self,
        table: str,
        where: dict[str, Any] | None = None,
        order_by: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        self.calls.append(("query", (table, where, order_by, limit)))
        return [{"EntityId": "e1", "Label": "Alpha"}]

    def aggregate(
        self,
        table: str,
        op: str,
        column: str | None = None,
        where: dict[str, Any] | None = None,
    ) -> Any:
        if not where:
            raise UnboundedQueryError("aggregate requires non-empty where (I11)")
        self.calls.append(("aggregate", (table, op, column, where)))
        return 42

    def vector_search(
        self,
        table: str,
        column: str,
        vector: list[float],
        k: int = 5,
        where: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        self.calls.append(("vector_search", (table, column, vector, k, where)))
        return [{"EmbeddingId": "emb-1", "Content": "Match"}]

    def insert(self, table: str, row: dict[str, Any]) -> None:
        if self._read_only_on_write:
            raise ReadOnlyTableError(f"Table {table!r} is READ_ONLY_TRACKED")
        self.calls.append(("insert", (table, row)))

    def update(self, table: str, row: dict[str, Any]) -> None:
        self.calls.append(("update", (table, row)))

    def delete(self, table: str, key: dict[str, Any]) -> None:
        self.calls.append(("delete", (table, key)))

    def handoff(self, to_agent: str, payload: Any, *, handoff_id: str | None = None) -> str:
        hid = handoff_id or "ho-123"
        self.calls.append(("handoff", (to_agent, payload, hid)))
        return hid

    def commit(
        self,
        *,
        step_id: str | None = None,
        pending_turn: PendingTurnCompletion | None = None,
    ) -> CommitResult:
        if self._quarantine_on_commit:
            raise QuarantinedError("Commit rejected: source step is quarantined")
        self.calls.append(("commit", None))
        return CommitResult(
            step_id=step_id or "step-committed-1",
            commit_ts=datetime.datetime(2026, 12, 27, 1, 0, 0, tzinfo=datetime.UTC),
        )


class _InMemoryTurnStore:
    """Test-only in-memory TurnStore matching the TurnStore protocol for offline MCP tests."""

    def __init__(self, client: Any, *, handoffs: dict[str, Handoff] | None = None) -> None:
        self._client = client
        self._handoffs = dict(handoffs or {})
        self._lock = threading.Lock()
        self._turns: dict[str, tuple[TurnMeta, _FakeTurn]] = {}
        self._committed: dict[str, tuple[TurnMeta, CommitResult]] = {}

    @property
    def active_turn_count(self) -> int:
        with self._lock:
            return len(self._turns)

    def resolve_handoff(self, handoff_id: str) -> Handoff:
        if handoff_id not in self._handoffs:
            raise ValueError(f"Handoff {handoff_id!r} not found")
        return self._handoffs[handoff_id]

    def begin_turn(
        self,
        *,
        principal: str = DEFAULT_PRINCIPAL,
        agent_id: str,
        run_id: str | None = None,
        handoff_id: str | None = None,
        handoff: Handoff | None = None,
        kind: str = KIND_AGENT,
    ) -> TurnMeta:
        resolved_handoff = (
            handoff
            if handoff is not None
            else (self.resolve_handoff(handoff_id) if handoff_id else None)
        )
        agent = self._client.agent(agent_id, run_id=run_id, kind=kind)
        turn = agent.turn(handoff=resolved_handoff)
        meta = TurnMeta(
            turn_id=str(uuid.uuid4()),
            principal=principal,
            agent_id=agent.agent_id,
            run_id=agent.run_id,
            turn_seq=turn.turn_seq,
            kind=kind,
            prev_step_id=turn.prev_step_id,
            step_id="step-committed-1",
        )
        with self._lock:
            self._turns[meta.turn_id] = (meta, turn)
        return meta

    def _get_owned(self, turn_id: str, principal: str) -> tuple[TurnMeta, _FakeTurn]:
        if not isinstance(turn_id, str) or not turn_id:
            raise UnknownTurnError("turn_id must be a non-empty string")
        with self._lock:
            entry = self._turns.get(turn_id)
        if entry is None or entry[0].principal != principal:
            raise UnknownTurnError(f"Unknown or closed turn_id: {turn_id!r}")
        return entry

    def run_read(
        self,
        turn_id: str,
        *,
        principal: str = DEFAULT_PRINCIPAL,
        fn: Callable[[Any], T],
    ) -> T:
        _, turn = self._get_owned(turn_id, principal)
        try:
            return fn(turn)
        except QuarantinedError:
            with self._lock:
                self._turns.pop(turn_id, None)
            raise

    def stage_op(
        self,
        turn_id: str,
        *,
        principal: str = DEFAULT_PRINCIPAL,
        apply_fn: Callable[[Any], tuple[dict[str, Any], T]],
    ) -> T:
        _, turn = self._get_owned(turn_id, principal)
        try:
            _, result = apply_fn(turn)
            return result
        except QuarantinedError:
            with self._lock:
                self._turns.pop(turn_id, None)
            raise

    def commit_turn(
        self,
        turn_id: str,
        *,
        principal: str = DEFAULT_PRINCIPAL,
    ) -> tuple[TurnMeta, CommitResult]:
        if not isinstance(turn_id, str) or not turn_id:
            raise UnknownTurnError("turn_id must be a non-empty string")
        with self._lock:
            committed = self._committed.get(turn_id)
            if committed is not None:
                if committed[0].principal != principal:
                    raise UnknownTurnError(f"Unknown or closed turn_id: {turn_id!r}")
                return committed
            entry = self._turns.get(turn_id)
        if entry is None or entry[0].principal != principal:
            raise UnknownTurnError(f"Unknown or closed turn_id: {turn_id!r}")
        meta, turn = entry
        try:
            result = turn.commit(step_id=meta.step_id)
        except (QuarantinedError, HandoffConsumedError):
            with self._lock:
                self._turns.pop(turn_id, None)
            raise
        with self._lock:
            self._turns.pop(turn_id, None)
            self._committed[turn_id] = (meta, result)
        return meta, result

    def abort_turn(self, turn_id: str, *, principal: str = DEFAULT_PRINCIPAL) -> None:
        if not isinstance(turn_id, str) or not turn_id:
            raise UnknownTurnError("turn_id must be a non-empty string")
        with self._lock:
            entry = self._turns.get(turn_id)
            if entry is None or entry[0].principal != principal:
                raise UnknownTurnError(f"Unknown or closed turn_id: {turn_id!r}")
            self._turns.pop(turn_id, None)


class _FakeAgent:
    def __init__(self, agent_id: str, run_id: str, turn_factory: Any) -> None:
        self.agent_id = agent_id
        self.run_id = run_id
        self._turn_factory = turn_factory

    def turn(self, handoff: Handoff | None = None) -> _FakeTurn:
        return self._turn_factory(handoff=handoff)


class _FakeClient:
    def __init__(
        self,
        catalog: Catalog,
        *,
        quarantine_on_commit: bool = False,
        quarantine_on_read: bool = False,
        read_only_on_write: bool = False,
    ) -> None:
        self.catalog = catalog
        self.database = None
        self._quarantine_on_commit = quarantine_on_commit
        self._quarantine_on_read = quarantine_on_read
        self._read_only_on_write = read_only_on_write
        self.last_turn: _FakeTurn | None = None

    def agent(self, agent_id: str, run_id: str | None = None, kind: str = "AGENT") -> _FakeAgent:
        resolved_run = run_id or "run-auto-1"

        def _make_turn(handoff: Handoff | None = None) -> _FakeTurn:
            turn = _FakeTurn(
                turn_seq=0,
                prev_step_id=None,
                quarantine_on_commit=self._quarantine_on_commit,
                quarantine_on_read=self._quarantine_on_read,
                read_only_on_write=self._read_only_on_write,
            )
            self.last_turn = turn
            return turn

        return _FakeAgent(agent_id, resolved_run, _make_turn)

    def receive_handoffs(
        self,
        max_duration: str = "1s",
        *,
        to_agent: str | None = None,
    ) -> list[Handoff]:
        return [
            Handoff(
                handoff_id="ho-queued-1",
                step_id="step-sender-1",
                to_agent=to_agent or "worker-agent",
                payload={"task": "review"},
            )
        ]


def test_tool_generation_schemas_policies_and_no_raw_sql() -> None:
    """Offline check: tool naming (schema__table), vector detection, READ_ONLY_TRACKED omission, I11 schema, no raw SQL."""
    catalog = _sample_catalog()
    fake_client: Any = _FakeClient(catalog)
    srv = RetconMCPServer(
        fake_client,
        catalog=catalog,
        turn_store=_InMemoryTurnStore(fake_client),
        table_policies={
            "Entities": POLICY_MVCC_RESTORE,
            "AuditRef": POLICY_READ_ONLY_TRACKED,
        },
        named_queries=(),
    )

    tools = {t.name: t for t in srv.registry.list_tools()}

    # Fixed tools exist
    for fixed in (
        "begin_turn",
        "commit_turn",
        "abort_turn",
        "send_handoff",
        "receive_handoffs",
    ):
        assert fixed in tools
    assert "request_action" not in tools

    # No raw SQL tool is ever exposed
    assert not any("sql" in name.lower() for name in tools)

    # Default schema table tools
    for tool_name in (
        "get_Entities",
        "query_Entities",
        "aggregate_Entities",
        "insert_Entities",
        "update_Entities",
        "delete_Entities",
    ):
        assert tool_name in tools
    assert "vector_search_Entities" not in tools

    # Generated and tracking columns excluded from write/filter schemas
    ent_insert_props = tools["insert_Entities"].input_schema["properties"]["row"]["properties"]
    assert "Computed" not in ent_insert_props
    assert "RetconStepId" not in ent_insert_props
    assert "RetconCommitTs" not in ent_insert_props
    assert tools["insert_Entities"].input_schema["properties"]["row"]["required"] == ["EntityId"]

    # Named schema maps '.' -> '__'
    for tool_name in (
        "get_app__Assets",
        "query_app__Assets",
        "aggregate_app__Assets",
        "insert_app__Assets",
        "update_app__Assets",
        "delete_app__Assets",
    ):
        assert tool_name in tools

    # Vector search tool generated only for tables with a vector column
    assert "vector_search_Embeddings" in tools
    vec_schema = tools["vector_search_Embeddings"].input_schema
    assert vec_schema["properties"]["column"]["enum"] == ["Embedding"]
    assert vec_schema["properties"]["column"]["default"] == "Embedding"
    assert "vector_search_app__Assets" not in tools

    # READ_ONLY_TRACKED table keeps reads but omits insert/update/delete
    for read_tool in ("get_AuditRef", "query_AuditRef", "aggregate_AuditRef"):
        assert read_tool in tools
    for write_tool in ("insert_AuditRef", "update_AuditRef", "delete_AuditRef"):
        assert write_tool not in tools

    # I11: aggregate requires non-empty where filter in JSON Schema
    agg_schema = tools["aggregate_Entities"].input_schema
    assert "where" in agg_schema["required"]
    assert agg_schema["properties"]["where"]["minProperties"] == 1

    # Typed PK schema for all 7 Spanner PK types
    pk_props = tools["get_TypedItems"].input_schema["properties"]["key"]["properties"]
    assert pk_props["KeyUuid"]["format"] == "uuid"
    assert pk_props["KeyTs"]["format"] == "date-time"
    assert pk_props["KeyDate"]["format"] == "date"
    assert pk_props["KeyBytes"]["contentEncoding"] == "base64"
    assert pk_props["KeyBool"]["type"] == "boolean"
    assert pk_props["KeyInt"]["type"] == "integer"
    assert pk_props["KeyStr"]["type"] == "string"


def test_schema_helpers_coercion_and_json_serialization() -> None:
    """Verify wire coercion across all 7 Spanner PK types plus NUMERIC and JSON round-tripping."""
    catalog = _sample_catalog()
    typed_table = catalog.get_table("TypedItems")
    emb_table = catalog.get_table("Embeddings")

    assert table_tool_suffix("Entities") == "Entities"
    assert table_tool_suffix("app.Assets") == "app__Assets"
    assert is_vector_column(emb_table.column_map["Embedding"])
    assert not is_vector_column(emb_table.column_map["Content"])
    assert spanner_type_to_json_schema("INT64", nullable=True) == {
        "anyOf": [{"type": "integer"}, {"type": "null"}]
    }

    uid = "550e8400-e29b-41d4-a716-446655440000"
    coerced_key = coerce_key_for_table(
        typed_table,
        {
            "KeyUuid": uid,
            "KeyTs": "2026-12-27T12:00:00.5Z",
            "KeyDate": "2026-12-27",
            "KeyBytes": "3q2+7w==",
            "KeyBool": True,
            "KeyInt": 42,
            "KeyStr": "abc",
        },
    )
    assert coerced_key["KeyUuid"] == uuid.UUID(uid)
    assert isinstance(coerced_key["KeyTs"], datetime.datetime)
    assert coerced_key["KeyDate"] == datetime.date(2026, 12, 27)
    assert coerced_key["KeyBytes"] == b"3q2+7w=="
    assert coerced_key["KeyBool"] is True
    assert coerced_key["KeyInt"] == 42
    assert coerced_key["KeyStr"] == "abc"

    coerced_row = coerce_row_for_table(
        typed_table,
        {
            "KeyUuid": uid,
            "KeyTs": "2026-12-27T12:00:00Z",
            "KeyDate": "2026-12-27",
            "KeyBytes": "3q2+7w==",
            "KeyBool": False,
            "KeyInt": 1,
            "KeyStr": "k",
            "Amount": "123.45",
        },
        require_all_non_nullable=True,
    )
    assert coerced_row["Amount"] == decimal.Decimal("123.45")

    safe = to_json_safe(coerced_row)
    assert safe["KeyUuid"] == uid
    assert safe["KeyTs"] == "2026-12-27T12:00:00Z"
    assert safe["KeyDate"] == "2026-12-27"
    assert safe["KeyBytes"] == "3q2+7w=="
    assert safe["Amount"] == "123.45"


def test_structured_errors_quarantined_i11_and_read_only() -> None:
    """I2/I11/M7.1: QuarantinedError, UnboundedQueryError, and ReadOnlyTableError return structured MCP tool errors."""
    catalog = _sample_catalog()

    # 1. QuarantinedError on commit returns stop=True, retryable=False, and releases turn_id
    q_client: Any = _FakeClient(catalog, quarantine_on_commit=True)
    q_store = _InMemoryTurnStore(q_client)
    q_srv = RetconMCPServer(
        q_client,
        catalog=catalog,
        turn_store=q_store,
        table_policies={},
        named_queries=(),
    )
    turn_id = q_srv.registry.call_tool("begin_turn", {"agent_id": "a1"}).structured_content[
        "turn_id"
    ]
    assert q_store.active_turn_count == 1
    c_res = q_srv.registry.call_tool("commit_turn", {"turn_id": turn_id})
    assert c_res.is_error is True
    assert c_res.structured_content["error"] == "QUARANTINED"
    assert c_res.structured_content["retryable"] is False
    assert c_res.structured_content["stop"] is True
    assert q_store.active_turn_count == 0

    # 2. I11: empty where filter on aggregate returns UNBOUNDED_QUERY error
    ok_client: Any = _FakeClient(catalog)
    ok_store = _InMemoryTurnStore(ok_client)
    ok_srv = RetconMCPServer(
        ok_client,
        catalog=catalog,
        turn_store=ok_store,
        table_policies={},
        named_queries=(),
    )
    tid2 = ok_srv.registry.call_tool("begin_turn", {"agent_id": "a2"}).structured_content["turn_id"]
    agg_res = ok_srv.registry.call_tool(
        "aggregate_Entities",
        {"turn_id": tid2, "op": "COUNT", "where": {}},
    )
    assert agg_res.is_error is True
    assert agg_res.structured_content["error"] == "UNBOUNDED_QUERY"

    # abort_turn discards turn cleanly
    ab_res = ok_srv.registry.call_tool("abort_turn", {"turn_id": tid2})
    assert ab_res.is_error is False
    assert ab_res.structured_content == {"turn_id": tid2, "aborted": True}
    assert ok_store.active_turn_count == 0

    # 3. Stale cache hitting SDK ReadOnlyTableError returns READ_ONLY_TABLE
    ro_client: Any = _FakeClient(catalog, read_only_on_write=True)
    ro_srv = RetconMCPServer(
        ro_client,
        catalog=catalog,
        turn_store=_InMemoryTurnStore(ro_client),
        table_policies={},
        named_queries=(),
    )
    tid3 = ro_srv.registry.call_tool("begin_turn", {"agent_id": "a3"}).structured_content["turn_id"]
    ro_res = ro_srv.registry.call_tool(
        "insert_Entities",
        {"turn_id": tid3, "row": {"EntityId": "e1"}},
    )
    assert ro_res.is_error is True
    assert ro_res.structured_content["error"] == "READ_ONLY_TABLE"


def test_mcp_client_session_over_memory_streams_and_http_health() -> None:
    """Verify full MCP initialize/list_tools/call_tool over memory streams and HTTP GET /health."""
    catalog = _sample_catalog()
    fake_client: Any = _FakeClient(catalog)
    srv = RetconMCPServer(
        fake_client,
        catalog=catalog,
        turn_store=_InMemoryTurnStore(fake_client),
        table_policies={"AuditRef": POLICY_READ_ONLY_TRACKED},
        named_queries=(),
    )

    async def _run_memory_session() -> None:
        async with create_client_server_memory_streams() as (client_streams, server_streams):
            client_read, client_write = client_streams
            server_read, server_write = server_streams

            async def _run_server() -> None:
                await srv.mcp_server.run(
                    server_read,
                    server_write,
                    srv.mcp_server.create_initialization_options(),
                )

            async with anyio.create_task_group() as tg:
                tg.start_soon(_run_server)
                async with ClientSession(client_read, client_write) as session:
                    init = await session.initialize()
                    assert init.server_info.name == "retcon-mcp"

                    listed = await session.list_tools()
                    names = {t.name for t in listed.tools}
                    assert "begin_turn" in names
                    assert "get_Entities" in names
                    assert "insert_AuditRef" not in names

                    beg = await session.call_tool("begin_turn", {"agent_id": "mcp-test"})
                    assert not beg.is_error
                    beg_data = json.loads(beg.content[0].text)
                    turn_id = beg_data["turn_id"]

                    got = await session.call_tool(
                        "get_Entities", {"turn_id": turn_id, "key": {"EntityId": "e1"}}
                    )
                    assert not got.is_error
                    assert json.loads(got.content[0].text)["found"] is True

                    com = await session.call_tool("commit_turn", {"turn_id": turn_id})
                    assert not com.is_error
                    assert json.loads(com.content[0].text)["step_id"] == "step-committed-1"

                tg.cancel_scope.cancel()

    anyio.run(_run_memory_session)

    # Also verify Starlette streamable HTTP app exposes GET /health
    app = srv.streamable_http_app(host="0.0.0.0", streamable_http_path="/mcp")

    async def _check_health() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as http:
            resp = await http.get("/health")
            assert resp.status_code == 200
            assert resp.json() == {"status": "ok"}

    anyio.run(_check_health)


def test_client_type_export() -> None:
    assert Client is not None


def test_handoffs_and_cli_parser_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify receive_handoffs + begin_turn(handoff_id=...) and CLI parser defaults including --turn-ttl-seconds."""
    from retcon_mcp.__main__ import build_parser

    catalog = _sample_catalog()
    fake_client: Any = _FakeClient(catalog)
    store = _InMemoryTurnStore(
        fake_client,
        handoffs={
            "ho-queued-1": Handoff(
                handoff_id="ho-queued-1",
                step_id="step-sender-1",
                to_agent="worker-agent",
                payload={"task": "review"},
            )
        },
    )
    srv = RetconMCPServer(
        fake_client,
        catalog=catalog,
        turn_store=store,
        table_policies={},
        named_queries=(),
    )

    rec = srv.registry.call_tool("receive_handoffs", {"to_agent": "worker-agent", "limit": 5})
    assert not rec.is_error
    assert rec.structured_content["count"] == 1
    hid = rec.structured_content["handoffs"][0]["handoff_id"]

    beg = srv.registry.call_tool("begin_turn", {"agent_id": "worker-agent", "handoff_id": hid})
    assert not beg.is_error
    assert beg.structured_content["agent_id"] == "worker-agent"

    monkeypatch.delenv("RETCON_MCP_TURN_TTL_SECONDS", raising=False)
    parser = build_parser()
    parsed = parser.parse_args(["--transport", "stdio", "--port", "9090"])
    assert parsed.transport == "stdio"
    assert parsed.port == 9090
    assert parsed.turn_ttl_seconds == DEFAULT_TURN_TTL_SECONDS

    monkeypatch.setenv("RETCON_MCP_TURN_TTL_SECONDS", "600")
    assert build_parser().parse_args([]).turn_ttl_seconds == 600
    assert build_parser().parse_args(["--turn-ttl-seconds", "120"]).turn_ttl_seconds == 120


def test_turn_conflict_too_large_errors_and_principal_isolation() -> None:
    """Verify TURN_CONFLICT, TURN_TOO_LARGE, MAX_TURN_STATE_BYTES, stateless HTTP default, and principal isolation."""
    catalog = _sample_catalog()
    fake_client: Any = _FakeClient(catalog)

    # streamable_http_app defaults to stateless_http=True (D31).
    sig = inspect.signature(RetconMCPServer.streamable_http_app)
    assert sig.parameters["stateless_http"].default is True

    # serialize_turn_state enforces MAX_TURN_STATE_BYTES on UTF-8 byte length.
    overhead = len(json.dumps({"p": ""}, separators=(",", ":")).encode("utf-8"))
    exact = serialize_turn_state({"p": "a" * (MAX_TURN_STATE_BYTES - overhead)})
    assert len(exact.encode("utf-8")) == MAX_TURN_STATE_BYTES
    with pytest.raises(TurnTooLargeError):
        serialize_turn_state({"p": "a" * (MAX_TURN_STATE_BYTES - overhead + 1)})

    # Error translation in ToolRegistry.call_tool.
    class _FailingStore(_InMemoryTurnStore):
        def __init__(self, err: Exception) -> None:
            super().__init__(fake_client)
            self._err = err

        def stage_op(
            self, turn_id: str, *, principal: str = DEFAULT_PRINCIPAL, apply_fn: Any
        ) -> Any:
            raise self._err

    conflict_srv = RetconMCPServer(
        fake_client,
        catalog=catalog,
        turn_store=_FailingStore(TurnConflictError("retries exhausted")),
        table_policies={},
        named_queries=(),
    )
    c_res = conflict_srv.registry.call_tool(
        "insert_Entities", {"turn_id": "t1", "row": {"EntityId": "e1"}}
    )
    assert c_res.is_error is True
    assert c_res.structured_content["error"] == "TURN_CONFLICT"
    assert c_res.structured_content["retryable"] is True
    assert c_res.structured_content["stop"] is False

    large_srv = RetconMCPServer(
        fake_client,
        catalog=catalog,
        turn_store=_FailingStore(TurnTooLargeError("too big")),
        table_policies={},
        named_queries=(),
    )
    l_res = large_srv.registry.call_tool(
        "insert_Entities", {"turn_id": "t1", "row": {"EntityId": "e1"}}
    )
    assert l_res.is_error is True
    assert l_res.structured_content["error"] == "TURN_TOO_LARGE"
    assert l_res.structured_content["retryable"] is False
    assert l_res.structured_content["stop"] is False

    # Principal isolation on _InMemoryTurnStore via call_tool(..., principal=...).
    iso_store = _InMemoryTurnStore(fake_client)
    iso_srv = RetconMCPServer(
        fake_client,
        catalog=catalog,
        turn_store=iso_store,
        table_policies={},
        named_queries=(),
    )
    beg = iso_srv.registry.call_tool(
        "begin_turn", {"agent_id": "a1"}, principal="alice@example.com"
    )
    tid = beg.structured_content["turn_id"]
    for tool, args in (
        ("get_Entities", {"turn_id": tid, "key": {"EntityId": "e1"}}),
        ("insert_Entities", {"turn_id": tid, "row": {"EntityId": "e1"}}),
        ("commit_turn", {"turn_id": tid}),
        ("abort_turn", {"turn_id": tid}),
    ):
        res = iso_srv.registry.call_tool(tool, args, principal="bob@example.com")
        assert res.is_error is True
        assert res.structured_content["error"] == "UNKNOWN_TURN"
    ok_abort = iso_srv.registry.call_tool(
        "abort_turn", {"turn_id": tid}, principal="alice@example.com"
    )
    assert ok_abort.is_error is False


class _FakePendingTurnsDB:
    """Minimal Spanner DB double storing retcon.PendingTurns and retcon.Handoffs rows."""

    def __init__(self, now: datetime.datetime) -> None:
        self.now = normalize_timestamp(now)
        self.pending: dict[str, dict[str, Any]] = {}
        self.handoffs: dict[str, list[Any]] = {}
        self.bump_version_before_save = 0
        self.commit_before_save = False
        self.quarantined_steps: set[str] = set()
        self.committed_steps: dict[str, dict[str, Any]] = {}
        self.committed_mutations: list[tuple[Any, ...]] = []

    class _Snap:
        def __init__(self, db: _FakePendingTurnsDB) -> None:
            self._db = db

        def __enter__(self) -> _FakePendingTurnsDB._Snap:
            return self

        def __exit__(self, *args: object) -> None:
            pass

        def execute_sql(
            self, sql: str, params: dict[str, Any] | None = None, **_: Any
        ) -> list[list[Any]]:
            return self._db._query(sql, params or {})

    class _Txn:
        def __init__(self, db: _FakePendingTurnsDB) -> None:
            self._db = db
            self.committed: datetime.datetime | None = None
            self.pending_ops: list[tuple[Any, ...]] = []

        def execute_sql(
            self, sql: str, params: dict[str, Any] | None = None, **_: Any
        ) -> list[list[Any]]:
            return self._db._query(sql, params or {}, in_txn=True)

        def insert(self, table: str, columns: list[str], values: list[list[Any]]) -> None:
            self.pending_ops.append(("insert", table, columns, values))

        def update(self, table: str, columns: list[str], values: list[list[Any]]) -> None:
            self.pending_ops.append(("update", table, columns, values))

        def delete(self, table: str, keyset: Any) -> None:
            self.pending_ops.append(("delete", table, keyset.keys))

        def send(self, *args: Any, **kwargs: Any) -> None:
            self.pending_ops.append(("send", args, kwargs))

        def ack(self, *args: Any, **kwargs: Any) -> None:
            self.pending_ops.append(("ack", args, kwargs))

    def snapshot(self, read_timestamp: datetime.datetime | None = None) -> _Snap:
        return self._Snap(self)

    def _query(self, sql: str, params: dict[str, Any], *, in_txn: bool = False) -> list[list[Any]]:
        if sql.strip() == "SELECT CURRENT_TIMESTAMP()":
            return [[self.now]]
        if "FROM retcon.Handoffs WHERE HandoffId = @handoff_id" in sql:
            row = self.handoffs.get(params["handoff_id"])
            if not row:
                return []
            if sql.startswith("SELECT Status, StepId"):
                return [[row[4], row[1]]]
            return [row]
        if "FROM retcon.PendingTurns WHERE TurnId = @turn_id" in sql:
            tid = params["turn_id"]
            rec = self.pending.get(tid)
            if rec is None:
                return []
            if in_txn and self.bump_version_before_save > 0:
                self.bump_version_before_save -= 1
                rec["Version"] += 1
            if in_txn and self.commit_before_save:
                self.commit_before_save = False
                rec["Status"] = "COMMITTED"
                rec["State"] = "{}"
                rec["Version"] += 1
                rec["UpdatedAt"] = self.now
            if "SELECT TurnId, Principal" in sql:
                return [
                    [
                        rec["TurnId"],
                        rec["Principal"],
                        rec["AgentId"],
                        rec["RunId"],
                        rec["TurnSeq"],
                        rec["Kind"],
                        rec["PrevStepId"],
                        rec["StepId"],
                        rec["Status"],
                        rec["State"],
                        rec["Version"],
                        rec["UpdatedAt"],
                        rec["ExpiresAt"],
                        self.now,
                    ]
                ]
            if "SELECT Principal, Status, Version, ExpiresAt, UpdatedAt, StepId" in sql:
                return [
                    [
                        rec["Principal"],
                        rec["Status"],
                        rec["Version"],
                        rec["ExpiresAt"],
                        rec["UpdatedAt"],
                        rec["StepId"],
                        self.now,
                    ]
                ]
            if "SELECT Principal, Status, Version, ExpiresAt, CURRENT_TIMESTAMP()" in sql:
                return [
                    [rec["Principal"], rec["Status"], rec["Version"], rec["ExpiresAt"], self.now]
                ]
            if "SELECT Principal, Status, ExpiresAt, CURRENT_TIMESTAMP()" in sql:
                return [[rec["Principal"], rec["Status"], rec["ExpiresAt"], self.now]]
            if "SELECT Status FROM retcon.PendingTurns" in sql:
                return [[rec["Status"]]]
        if "FROM retcon.AgentSteps " in sql and "Status = @status" in sql:
            sids = params.get("step_ids") or []
            return [[s] for s in sids if s in self.quarantined_steps]
        if "FROM retcon.TablePolicies " in sql:
            return []
        if "retcon.QuarantinedRows" in sql:
            return []
        raise AssertionError(f"Unhandled SQL: {sql}")

    def run_in_transaction(self, func: Any) -> Any:
        txn = self._Txn(self)
        res = func(txn)
        commit_ts = self.now
        for op in txn.pending_ops:
            kind = op[0]
            if kind == "insert" and op[1] == "retcon.PendingTurns":
                cols, vals = op[2], op[3][0]
                rec = {
                    c: (commit_ts if v == spanner.COMMIT_TIMESTAMP else v)
                    for c, v in zip(cols, vals, strict=True)
                }
                self.pending[rec["TurnId"]] = rec
            elif kind == "update" and op[1] == "retcon.PendingTurns":
                cols, vals = op[2], op[3][0]
                rec = self.pending[vals[0]]
                for c, v in zip(cols, vals, strict=True):
                    rec[c] = commit_ts if v == spanner.COMMIT_TIMESTAMP else v
            elif kind == "delete" and op[1] == "retcon.PendingTurns":
                for k in op[2]:
                    self.pending.pop(k[0], None)
            elif kind == "insert" and op[1] == "retcon.AgentSteps":
                cols, vals = op[2], op[3][0]
                rec = dict(zip(cols, vals, strict=True))
                self.committed_steps[rec["StepId"]] = rec
            elif kind == "update" and op[1] == "retcon.Handoffs":
                hid, status, _ = op[3][0]
                if hid in self.handoffs:
                    self.handoffs[hid][4] = status
        self.committed_mutations.extend(txn.pending_ops)
        txn.committed = commit_ts
        return res


def test_spanner_turn_store_roundtrip_all_pk_types_bytes_and_concurrency() -> None:
    """I1, I2, I10: SpannerTurnStore offline tests for 7 PK types + BYTES (no double-base64), retries, size cap, TTL, principal, idempotency."""
    now = datetime_helpers.DatetimeWithNanoseconds(
        2026, 12, 28, 14, 0, 0, nanosecond=111222333, tzinfo=datetime.UTC
    )
    db = _FakePendingTurnsDB(now)
    catalog = _sample_catalog()
    client = Client("p", "i", "d", spanner_database=db, catalog=catalog)

    with pytest.raises(ValueError):
        SpannerTurnStore(client, ttl_seconds=0)
    with pytest.raises(ValueError):
        SpannerTurnStore(client, ttl_seconds=-5)
    with pytest.raises(ValueError):
        SpannerTurnStore(client, ttl_seconds=True)  # type: ignore[arg-type]

    db.handoffs["ho-in"] = [
        "ho-in",
        "step-sender",
        "a1",
        {"secret": "do-not-store-in-pending-turns"},
        "QUEUED",
        now,
        None,
    ]
    store = SpannerTurnStore(client, ttl_seconds=60)
    meta = store.begin_turn(principal="alice@example.com", agent_id="a1", handoff_id="ho-in")

    # PendingTurns stores only handoff metadata, never handoff payload (I10).
    stored_state = json.loads(db.pending[meta.turn_id]["State"])
    assert stored_state["handoff"] == {
        "handoff_id": "ho-in",
        "step_id": "step-sender",
        "to_agent": "a1",
    }
    assert "do-not-store-in-pending-turns" not in db.pending[meta.turn_id]["State"]

    # Stage an insert covering all 7 PK types + NUMERIC + BYTES (verify no double-base64!).
    uid = "550e8400-e29b-41d4-a716-446655440000"
    typed_table = catalog.get_table("TypedItems")
    for b64_val in ("3q2+7w==", ""):
        raw_row = {
            "KeyUuid": uid,
            "KeyTs": "2026-12-27T12:00:00.123456789Z",
            "KeyDate": "2026-12-27",
            "KeyBytes": b64_val,
            "KeyBool": True,
            "KeyInt": 42,
            "KeyStr": "k",
            "Amount": "123.45",
        }
        coerced = coerce_row_for_table(typed_table, raw_row, require_all_non_nullable=True)
        op = {"op": "insert", "table": "TypedItems", "row": to_json_safe(coerced)}
        assert op["row"]["KeyBytes"] == b64_val
        resumed = client.resume_turn(agent_id="a1", run_id=meta.run_id)
        replay_staged_op(resumed, catalog, op)
        written = resumed._writes[0]
        assert written.row is not None
        assert written.row["KeyBytes"] == b64_val.encode("ascii")
        assert written.row["KeyUuid"] == uuid.UUID(uid)
        assert written.row["KeyDate"] == datetime.date(2026, 12, 27)
        assert getattr(written.row["KeyTs"], "nanosecond", None) == 123456789
        assert written.row["Amount"] == decimal.Decimal("123.45")

    # Stage op with duplicate-write detection on replay + version conflict retry succeeding on attempt 3.
    db.bump_version_before_save = 2

    def _stage_e1(t: Any) -> tuple[dict[str, Any], None]:
        t.insert("Entities", {"EntityId": "e1"})
        return {"op": "insert", "table": "Entities", "row": {"EntityId": "e1"}}, None

    store.stage_op(meta.turn_id, principal="alice@example.com", apply_fn=_stage_e1)
    assert db.pending[meta.turn_id]["Version"] == 3

    with pytest.raises(DuplicateWriteError):
        store.stage_op(meta.turn_id, principal="alice@example.com", apply_fn=_stage_e1)

    # Oversized staged op fails with TurnTooLargeError without mutating row.
    ver_before = db.pending[meta.turn_id]["Version"]
    with pytest.raises(TurnTooLargeError):
        store.stage_op(
            meta.turn_id,
            principal="alice@example.com",
            apply_fn=lambda _t: (
                {
                    "op": "handoff",
                    "handoff_id": "h-big",
                    "to_agent": "b",
                    "payload": "x" * MAX_TURN_STATE_BYTES,
                },
                None,
            ),
        )
    assert db.pending[meta.turn_id]["Version"] == ver_before

    # Wrong principal fails with UnknownTurnError on commit/abort.
    with pytest.raises(UnknownTurnError):
        store.commit_turn(meta.turn_id, principal="bob@example.com")
    with pytest.raises(UnknownTurnError):
        store.abort_turn(meta.turn_id, principal="bob@example.com")

    # Exhausting retries (> MAX_CONFLICT_RETRIES) raises TurnConflictError.
    db.bump_version_before_save = 10
    with pytest.raises(TurnConflictError):
        store.run_read(meta.turn_id, principal="alice@example.com", fn=lambda _t: "ok")
    db.bump_version_before_save = 0

    # Commit succeeds, clears State to '{}', and is idempotent (even after handoff is CONSUMED and sender quarantined).
    _, res1 = store.commit_turn(meta.turn_id, principal="alice@example.com")
    assert db.pending[meta.turn_id]["Status"] == "COMMITTED"
    assert db.pending[meta.turn_id]["State"] == "{}"
    assert res1.step_id == meta.step_id
    db.quarantined_steps.add("step-sender")
    _, res2 = store.commit_turn(meta.turn_id, principal="alice@example.com")
    assert res2 == res1

    # In-transaction concurrent commit short-circuit (even when handoff is CONSUMED and sender quarantined).
    meta_race = store.begin_turn(principal="alice@example.com", agent_id="a1", handoff_id="ho-in")
    db.commit_before_save = True
    _, race_res = store.commit_turn(meta_race.turn_id, principal="alice@example.com")
    assert race_res.step_id == meta_race.step_id
    assert race_res.commit_ts == now
    assert meta_race.step_id not in db.committed_steps

    # QuarantinedError on read or commit deletes OPEN PendingTurns row.
    meta_q = store.begin_turn(principal="alice@example.com", agent_id="a1")

    def _raise_q(_t: Any) -> Any:
        raise QuarantinedError("poison")

    with pytest.raises(QuarantinedError):
        store.run_read(meta_q.turn_id, principal="alice@example.com", fn=_raise_q)
    assert meta_q.turn_id not in db.pending

    meta_qc = store.begin_turn(principal="alice@example.com", agent_id="a1", handoff_id="ho-in")
    with pytest.raises((QuarantinedError, HandoffConsumedError)):
        store.commit_turn(meta_qc.turn_id, principal="alice@example.com")
    assert meta_qc.turn_id not in db.pending

    # Expired OPEN turn returns UnknownTurnError.
    meta_exp = store.begin_turn(principal="alice@example.com", agent_id="a1")
    db.now = now + datetime.timedelta(seconds=61)
    with pytest.raises(UnknownTurnError):
        store.run_read(meta_exp.turn_id, principal="alice@example.com", fn=lambda _t: None)
    with pytest.raises(UnknownTurnError):
        store.commit_turn(meta_exp.turn_id, principal="alice@example.com")
    with pytest.raises(UnknownTurnError):
        store.abort_turn(meta_exp.turn_id, principal="alice@example.com")


def test_m11_3_i1_legacy_action_turn_rejected_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    """I1/D34: Legacy OPEN PendingTurns with staged action fail with LEGACY_ACTION_TURN without committing or deleting the row."""
    now = datetime_helpers.DatetimeWithNanoseconds(2026, 12, 28, 14, 0, 0, tzinfo=datetime.UTC)
    db = _FakePendingTurnsDB(now)
    catalog = _sample_catalog()
    client = Client("p", "i", "d", spanner_database=db, catalog=catalog)
    store = SpannerTurnStore(client, ttl_seconds=60)
    registry = ToolRegistry(
        client=client,
        turns=store,
        catalog=catalog,
        table_policies={},
        named_queries=(),
    )

    turn_id = str(uuid.uuid4())
    step_id = str(uuid.uuid4())
    legacy_state = json.dumps(
        {
            "handoff": None,
            "read_state": {},
            "staged_ops": [
                {
                    "op": "insert",
                    "table": "Entities",
                    "row": {"EntityId": "e-legacy", "Label": "Should-Not-Write"},
                },
                {
                    "op": "handoff",
                    "handoff_id": "ho-legacy",
                    "to_agent": "a2",
                    "payload": {"k": "v"},
                },
                {
                    "op": "action",
                    "action_id": "act-legacy",
                    "action_type": "legacy.op",
                    "payload": {"amount": 42},
                },
            ],
        }
    )
    db.pending[turn_id] = {
        "TurnId": turn_id,
        "Principal": DEFAULT_PRINCIPAL,
        "AgentId": "a1",
        "RunId": "run-legacy",
        "TurnSeq": 0,
        "Kind": KIND_AGENT,
        "PrevStepId": None,
        "StepId": step_id,
        "Status": "OPEN",
        "State": legacy_state,
        "Version": 0,
        "CreatedAt": now,
        "UpdatedAt": now,
        "ExpiresAt": now + datetime.timedelta(seconds=60),
    }

    commit_calls = 0

    def _forbid_commit(*args: Any, **kwargs: Any) -> Any:
        nonlocal commit_calls
        commit_calls += 1
        raise AssertionError("Turn.commit must not be called for legacy action turns")

    monkeypatch.setattr(Turn, "commit", _forbid_commit)

    orig_run_in_txn = db.run_in_transaction
    txn_calls = 0

    def _counting_txn(func: Any) -> Any:
        nonlocal txn_calls
        txn_calls += 1
        return orig_run_in_txn(func)

    monkeypatch.setattr(db, "run_in_transaction", _counting_txn)

    expected_msg = (
        "This turn staged an external action with an older retcon-mcp. "
        "Nothing was committed. Call abort_turn and begin a new turn."
    )
    for tool_name, args in (
        ("get_Entities", {"turn_id": turn_id, "key": {"EntityId": "e-legacy"}}),
        (
            "insert_Entities",
            {"turn_id": turn_id, "row": {"EntityId": "e-new", "Label": "Blocked"}},
        ),
        ("commit_turn", {"turn_id": turn_id}),
    ):
        res = registry.call_tool(tool_name, args)
        assert res.is_error is True, f"{tool_name} unexpectedly succeeded"
        assert res.structured_content == {
            "error": "LEGACY_ACTION_TURN",
            "retryable": False,
            "stop": True,
            "message": expected_msg,
        }

    # Defense in depth: replay_staged_op rejects staged action directly with the same error.
    resumed = client.resume_turn(agent_id="a1", run_id="run-legacy")
    with pytest.raises(LegacyActionTurnError, match=r"^" + expected_msg.replace(".", r"\.") + "$"):
        replay_staged_op(
            resumed,
            catalog,
            {"op": "action", "action_id": "act-legacy", "action_type": "legacy.op", "payload": {}},
        )

    assert commit_calls == 0
    assert txn_calls == 0
    assert db.committed_steps == {}
    assert db.pending[turn_id]["Status"] == "OPEN"
    assert db.pending[turn_id]["Version"] == 0
    assert db.pending[turn_id]["State"] == legacy_state

    aborted = registry.call_tool("abort_turn", {"turn_id": turn_id})
    assert aborted.is_error is False
    assert aborted.structured_content == {"turn_id": turn_id, "aborted": True}
    assert turn_id not in db.pending


def test_m13_3_i1_commit_timestamp_marker_schema_staging_and_rejections() -> None:
    """I1/D38: Verify write-only $commit_timestamp schema, sentinel staging, and rejections."""
    col_rows = [
        ("", "Events", "EventId", "STRING(64)", "NO", "NEVER"),
        ("", "Events", "KeyTs", "TIMESTAMP", "NO", "NEVER"),
        ("", "Events", "UpdatedAt", "TIMESTAMP", "YES", "NEVER"),
        ("", "Events", "CreatedAt", "TIMESTAMP", "NO", "NEVER"),
        ("", "Events", "PlainTs", "TIMESTAMP", "YES", "NEVER"),
        ("", "Events", "GenTs", "TIMESTAMP", "YES", "ALWAYS"),
        ("", "Events", "TsList", "ARRAY<TIMESTAMP>", "YES", "NEVER"),
        ("", "Events", "Meta", "JSON", "YES", "NEVER"),
        ("", "Events", "Label", "STRING(256)", "YES", "NEVER"),
        ("", "Events", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("", "Events", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
    ]
    pk_rows = [("", "Events", "EventId", 1), ("", "Events", "KeyTs", 2)]
    opt_rows = [
        ("", "Events", "KeyTs", "allow_commit_timestamp", "TRUE"),
        ("", "Events", "UpdatedAt", "allow_commit_timestamp", "TRUE"),
        ("", "Events", "CreatedAt", "allow_commit_timestamp", "TRUE"),
        ("", "Events", "GenTs", "allow_commit_timestamp", "TRUE"),
        ("", "Events", "RetconCommitTs", "allow_commit_timestamp", "TRUE"),
    ]
    catalog = Catalog.from_rows(col_rows, pk_rows, column_option_rows=opt_rows)

    now = datetime_helpers.DatetimeWithNanoseconds(2026, 12, 29, 12, 0, 0, tzinfo=datetime.UTC)
    db = _FakePendingTurnsDB(now)
    client = Client("p", "i", "d", spanner_database=db, catalog=catalog)
    store = SpannerTurnStore(client, ttl_seconds=120)
    registry = ToolRegistry(
        client=client,
        turns=store,
        catalog=catalog,
        table_policies={},
        named_queries=(),
    )

    tools_by_name = {t.name: t.input_schema for t in registry.list_tools()}
    ins_props = tools_by_name["insert_Events"]["properties"]["row"]["properties"]
    upd_props = tools_by_name["update_Events"]["properties"]["row"]["properties"]
    marker_branch = {
        "type": "object",
        "properties": {"$commit_timestamp": {"const": True}},
        "required": ["$commit_timestamp"],
        "additionalProperties": False,
        "description": "Write-only marker resolved to Spanner PENDING_COMMIT_TIMESTAMP().",
    }
    for props in (ins_props, upd_props):
        assert marker_branch in props["UpdatedAt"]["anyOf"]
        assert {"type": "null"} in props["UpdatedAt"]["anyOf"]
        assert marker_branch in props["CreatedAt"]["anyOf"]
        assert {"type": "null"} not in props["CreatedAt"]["anyOf"]
        assert "$commit_timestamp" not in json.dumps(props["PlainTs"])
        assert "$commit_timestamp" not in json.dumps(props["KeyTs"])
        assert "$commit_timestamp" not in json.dumps(props["TsList"])
        assert "$commit_timestamp" not in json.dumps(props["Label"])
    for read_tool in ("get_Events", "query_Events", "aggregate_Events", "delete_Events"):
        assert "$commit_timestamp" not in json.dumps(tools_by_name[read_tool])

    # Stage insert + update with marker, JSON literal, and raw string in STRING column.
    beg = registry.call_tool("begin_turn", {"agent_id": "a1"})
    assert beg.is_error is False
    tid = beg.structured_content["turn_id"]
    key_ts = "2026-12-29T10:00:00Z"

    ins1 = registry.call_tool(
        "insert_Events",
        {
            "turn_id": tid,
            "row": {
                "EventId": "e1",
                "KeyTs": key_ts,
                "UpdatedAt": dict(COMMIT_TIMESTAMP_MARKER),
                "CreatedAt": dict(COMMIT_TIMESTAMP_MARKER),
                "PlainTs": "2026-12-29T11:00:00Z",
                "Meta": {"$commit_timestamp": True},
                "Label": spanner.COMMIT_TIMESTAMP,
            },
        },
    )
    assert ins1.is_error is False, ins1.structured_content

    # Staging a second row exercises replay_staged_op during stage_op without decoding to Spanner.
    ins2 = registry.call_tool(
        "insert_Events",
        {
            "turn_id": tid,
            "row": {
                "EventId": "e2",
                "KeyTs": key_ts,
                "UpdatedAt": None,
                "CreatedAt": "2026-12-29T11:30:00Z",
            },
        },
    )
    assert ins2.is_error is False, ins2.structured_content

    upd = registry.call_tool(
        "update_Events",
        {
            "turn_id": tid,
            "row": {
                "EventId": "e3",
                "KeyTs": key_ts,
                "UpdatedAt": {"$commit_timestamp": True},
            },
        },
    )
    assert upd.is_error is False, upd.structured_content

    state_obj = json.loads(db.pending[tid]["State"])
    staged_e1 = state_obj["staged_ops"][0]["row"]
    assert staged_e1["UpdatedAt"] == {"$commit_timestamp": True}
    assert staged_e1["CreatedAt"] == {"$commit_timestamp": True}
    assert staged_e1["Meta"] == {"$commit_timestamp": True}
    assert staged_e1["Label"] == spanner.COMMIT_TIMESTAMP
    assert state_obj["staged_ops"][2]["row"]["UpdatedAt"] == {"$commit_timestamp": True}

    # replay_staged_op decodes only when decode_commit_timestamps=True.
    t_no_decode = client.resume_turn(agent_id="a1", run_id="r-nd")
    replay_staged_op(t_no_decode, catalog, state_obj["staged_ops"][0])
    assert t_no_decode._writes[0].row["UpdatedAt"] is COMMIT_TIMESTAMP_SENTINEL

    t_decode = client.resume_turn(agent_id="a1", run_id="r-d")
    replay_staged_op(
        t_decode,
        catalog,
        state_obj["staged_ops"][0],
        decode_commit_timestamps=True,
    )
    assert t_decode._writes[0].row["UpdatedAt"] == spanner.COMMIT_TIMESTAMP
    assert t_decode._writes[0].row["Meta"] == {"$commit_timestamp": True}

    # Commit writes spanner.COMMIT_TIMESTAMP for marker columns and preserves JSON literal.
    com = registry.call_tool("commit_turn", {"turn_id": tid})
    assert com.is_error is False, com.structured_content
    event_inserts = [m for m in db.committed_mutations if m[0] == "insert" and m[1] == "Events"]
    assert len(event_inserts) == 2
    e1_mut = dict(zip(event_inserts[0][2], event_inserts[0][3][0], strict=True))
    assert e1_mut["UpdatedAt"] == spanner.COMMIT_TIMESTAMP
    assert e1_mut["CreatedAt"] == spanner.COMMIT_TIMESTAMP
    assert e1_mut["Label"] == spanner.COMMIT_TIMESTAMP
    assert isinstance(e1_mut["Meta"], JsonObject)
    assert json.loads(e1_mut["Meta"].serialize()) == {"$commit_timestamp": True}
    event_updates = [m for m in db.committed_mutations if m[0] == "update" and m[1] == "Events"]
    assert len(event_updates) == 1
    e3_mut = dict(zip(event_updates[0][2], event_updates[0][3][0], strict=True))
    assert e3_mut["UpdatedAt"] == spanner.COMMIT_TIMESTAMP

    # Rejection matrix -> INVALID_ARGUMENT.
    beg2 = registry.call_tool("begin_turn", {"agent_id": "a2"})
    tid2 = beg2.structured_content["turn_id"]
    bad_markers: list[Any] = [
        {"$commit_timestamp": 1},
        {"$commit_timestamp": "true"},
        {"$commit_timestamp": False},
        {"$commit_timestamp": None},
        {"$commit_timestamp": True, "extra": 1},
        {},
        spanner.COMMIT_TIMESTAMP,
    ]
    for bad_marker in bad_markers:
        res = registry.call_tool(
            "update_Events",
            {"turn_id": tid2, "row": {"EventId": "x", "KeyTs": key_ts, "UpdatedAt": bad_marker}},
        )
        assert res.is_error is True, bad_marker
        assert res.structured_content["error"] == "INVALID_ARGUMENT", bad_marker

    marker = {"$commit_timestamp": True}
    disallowed_calls = [
        ("update_Events", {"EventId": "x", "KeyTs": key_ts, "PlainTs": marker}),
        ("update_Events", {"EventId": "x", "KeyTs": marker}),
        ("update_Events", {"EventId": "x", "KeyTs": key_ts, "GenTs": marker}),
        ("update_Events", {"EventId": "x", "KeyTs": key_ts, "RetconCommitTs": marker}),
        ("update_Events", {"EventId": "x", "KeyTs": key_ts, "Label": marker}),
        ("update_Events", {"EventId": "x", "KeyTs": key_ts, "TsList": [marker]}),
    ]
    for tool_name, row_payload in disallowed_calls:
        res = registry.call_tool(tool_name, {"turn_id": tid2, "row": row_payload})
        assert res.is_error is True, row_payload
        assert res.structured_content["error"] == "INVALID_ARGUMENT", row_payload

    for tool_name, args in (
        ("get_Events", {"turn_id": tid2, "key": {"EventId": "x", "KeyTs": marker}}),
        ("delete_Events", {"turn_id": tid2, "key": {"EventId": "x", "KeyTs": marker}}),
        ("query_Events", {"turn_id": tid2, "where": {"UpdatedAt": marker}}),
        ("aggregate_Events", {"turn_id": tid2, "op": "COUNT", "where": {"UpdatedAt": marker}}),
    ):
        res = registry.call_tool(tool_name, args)
        assert res.is_error is True, (tool_name, args)
        assert res.structured_content["error"] == "INVALID_ARGUMENT", (tool_name, args)

    with pytest.raises(ValueError, match="commit timestamp"):
        coerce_typed_value(COMMIT_TIMESTAMP_SENTINEL, "TIMESTAMP", "PlainTs")
    with pytest.raises(TypeError, match="sentinel"):
        coerce_typed_value(COMMIT_TIMESTAMP_SENTINEL, "JSON", "Meta")
    assert to_json_safe(COMMIT_TIMESTAMP_SENTINEL) == {"$commit_timestamp": True}


def test_m13_3_i8_transient_spanner_errors_are_retryable() -> None:
    """I8/D38: Transient Spanner errors map to TRANSIENT_ERROR (retryable); permanent do not."""
    catalog = _sample_catalog()
    fake_client: Any = _FakeClient(catalog)

    class _RaisingStore:
        def __init__(self, exc: Exception) -> None:
            self._exc = exc

        def resolve_handoff(self, handoff_id: str) -> Any:
            raise self._exc

        def begin_turn(self, **kwargs: Any) -> Any:
            raise self._exc

        def run_read(self, turn_id: str, **kwargs: Any) -> Any:
            raise self._exc

        def stage_op(self, turn_id: str, **kwargs: Any) -> Any:
            raise self._exc

        def commit_turn(self, turn_id: str, **kwargs: Any) -> Any:
            raise self._exc

        def abort_turn(self, turn_id: str, **kwargs: Any) -> Any:
            raise self._exc

    for transient_exc in (
        Aborted("txn aborted"),
        DeadlineExceeded("timed out"),
        ServiceUnavailable("unavailable"),
    ):
        reg = ToolRegistry(
            client=fake_client,
            turns=_RaisingStore(transient_exc),
            catalog=catalog,
            table_policies={},
            named_queries=(),
        )
        res = reg.call_tool("commit_turn", {"turn_id": "t-1"})
        assert res.is_error is True
        assert res.structured_content["error"] == "TRANSIENT_ERROR"
        assert res.structured_content["retryable"] is True
        assert res.structured_content["stop"] is False

    for perm_exc in (
        AlreadyExists("dup"),
        NotFound("missing"),
        OutOfRange("check failed"),
        InvalidArgument("bad request"),
    ):
        reg = ToolRegistry(
            client=fake_client,
            turns=_RaisingStore(perm_exc),
            catalog=catalog,
            table_policies={},
            named_queries=(),
        )
        res = reg.call_tool("commit_turn", {"turn_id": "t-1"})
        assert res.is_error is True
        assert res.structured_content["error"] == "INTERNAL_ERROR"
        assert res.structured_content["retryable"] is False
        assert res.structured_content["stop"] is False


def test_m13_4_i1_i4_removed_action_and_drift_symbols_absent() -> None:
    """I1, I4, D34-D37: Retired external-action and drift-detector engine symbols remain absent."""
    assert not hasattr(Turn, "action")
    for removed_action in (
        "ACTION_PENDING",
        "ACTION_SENDING",
        "ACTION_SENT",
        "TABLE_ACTIONS",
        "TABLE_ESCROW_POLICIES",
        "QUEUE_ACTION",
        "TVF_RECEIVE_ACTION_QUEUE",
        "PendingAction",
    ):
        assert not hasattr(retcon_mcp, removed_action), removed_action
        assert not hasattr(retcon_types, removed_action), removed_action

    for removed_drift in (
        "TABLE_DRIFT_EVENTS",
        "TABLE_DRIFT_RULES",
        "TABLE_STREAM_PARTITIONS",
        "DEFAULT_CHANGE_STREAM",
    ):
        assert not hasattr(retcon_mcp, removed_drift), removed_drift
        assert not hasattr(retcon_types, removed_drift), removed_drift

    catalog = _sample_catalog()
    fake_client: Any = _FakeClient(catalog)
    reg = ToolRegistry(
        client=fake_client,
        turns=_InMemoryTurnStore(fake_client),
        catalog=catalog,
        table_policies={},
        named_queries=(),
    )
    tool_names = {t.name for t in reg.list_tools()}
    assert "request_action" not in tool_names
    assert not any("action" in name.lower() or "drift" in name.lower() for name in tool_names)
