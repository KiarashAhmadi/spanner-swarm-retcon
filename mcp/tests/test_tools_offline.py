"""Offline unit tests for retcon-mcp tool generation, schemas, coercion, and MCP protocol."""

from __future__ import annotations

import datetime
import decimal
import json
import uuid
from typing import Any

import anyio
import httpx
from mcp.client.session import ClientSession
from mcp.shared.memory import create_client_server_memory_streams
from retcon.catalog import Catalog
from retcon.client import Client
from retcon.errors import QuarantinedError, ReadOnlyTableError, UnboundedQueryError
from retcon.types import CommitResult, Handoff

from retcon_mcp.schema import (
    coerce_key_for_table,
    coerce_row_for_table,
    is_vector_column,
    spanner_type_to_json_schema,
    table_tool_suffix,
    to_json_safe,
)
from retcon_mcp.server import RetconMCPServer
from retcon_mcp.tools import (
    POLICY_MVCC_RESTORE,
    POLICY_READ_ONLY_TRACKED,
    EscrowPolicyInfo,
    evaluate_hold_rules,
)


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

    def handoff(self, to_agent: str, payload: Any) -> str:
        self.calls.append(("handoff", (to_agent, payload)))
        return "ho-123"

    def action(self, action_type: str, payload: Any) -> str:
        self.calls.append(("action", (action_type, payload)))
        return "act-123"

    def commit(self) -> CommitResult:
        if self._quarantine_on_commit:
            raise QuarantinedError("Commit rejected: source step is quarantined")
        self.calls.append(("commit", None))
        return CommitResult(
            step_id="step-committed-1",
            commit_ts=datetime.datetime(2026, 12, 27, 1, 0, 0, tzinfo=datetime.UTC),
        )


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
    """Offline check: tool naming (schema__table), vector detection, READ_ONLY_TRACKED omission, I11 schema, escrow enum, no raw SQL."""
    catalog = _sample_catalog()
    fake_client: Any = _FakeClient(catalog)
    srv = RetconMCPServer(
        fake_client,
        catalog=catalog,
        table_policies={
            "Entities": POLICY_MVCC_RESTORE,
            "AuditRef": POLICY_READ_ONLY_TRACKED,
        },
        escrow_policies={
            "refund.issue": EscrowPolicyInfo(
                action_type="refund.issue",
                risk_tier="HIGH",
                hold_seconds=900,
                hold_rules=(
                    {
                        "path": "amount",
                        "op": ">=",
                        "value": 1000,
                        "hold_seconds": 86400,
                        "require_approval": True,
                    },
                ),
            ),
            "notify.email": EscrowPolicyInfo(
                action_type="notify.email",
                risk_tier="LOW",
                hold_seconds=60,
            ),
        },
    )

    tools = {t.name: t for t in srv.registry.list_tools()}

    # Fixed tools exist
    for fixed in (
        "begin_turn",
        "commit_turn",
        "abort_turn",
        "send_handoff",
        "receive_handoffs",
        "request_action",
    ):
        assert fixed in tools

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

    # Escrow enum populated from retcon.EscrowPolicies
    action_schema = tools["request_action"].input_schema
    assert action_schema["properties"]["action_type"]["enum"] == ["notify.email", "refund.issue"]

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


def test_evaluate_hold_rules_and_request_action_reporting() -> None:
    """Verify request_action reports effective hold and approval_required from HoldRules."""
    rules = [
        {
            "path": "amount",
            "op": ">=",
            "value": 1000,
            "hold_seconds": 86400,
            "require_approval": True,
        },
        {
            "path": "country",
            "op": "in",
            "value": ["US", "CA"],
            "hold_seconds": 1800,
            "require_approval": False,
        },
    ]
    assert evaluate_hold_rules(900, rules, {"amount": 50, "country": "GB"}) == (900, False)
    assert evaluate_hold_rules(900, rules, {"amount": 50, "country": "US"}) == (1800, False)
    assert evaluate_hold_rules(900, rules, {"amount": 1500, "country": "US"}) == (86400, True)

    catalog = _sample_catalog()
    fake_client: Any = _FakeClient(catalog)
    srv = RetconMCPServer(
        fake_client,
        catalog=catalog,
        table_policies={},
        escrow_policies={
            "refund.issue": EscrowPolicyInfo(
                action_type="refund.issue",
                risk_tier="HIGH",
                hold_seconds=900,
                hold_rules=tuple(rules),
            )
        },
    )

    t_res = srv.registry.call_tool("begin_turn", {"agent_id": "a1"})
    assert not t_res.is_error
    turn_id = t_res.structured_content["turn_id"]

    low = srv.registry.call_tool(
        "request_action",
        {"turn_id": turn_id, "action_type": "refund.issue", "payload": {"amount": 50}},
    )
    assert not low.is_error
    assert low.structured_content["hold_seconds"] == 900
    assert low.structured_content["approval_required"] is False

    high = srv.registry.call_tool(
        "request_action",
        {"turn_id": turn_id, "action_type": "refund.issue", "payload": {"amount": 2500}},
    )
    assert not high.is_error
    assert high.structured_content["hold_seconds"] == 86400
    assert high.structured_content["approval_required"] is True


def test_structured_errors_quarantined_i11_and_read_only() -> None:
    """I2/I11/M7.1: QuarantinedError, UnboundedQueryError, and ReadOnlyTableError return structured MCP tool errors."""
    catalog = _sample_catalog()

    # 1. QuarantinedError on commit returns stop=True, retryable=False, and releases turn_id
    q_client: Any = _FakeClient(catalog, quarantine_on_commit=True)
    q_srv = RetconMCPServer(q_client, catalog=catalog, table_policies={}, escrow_policies={})
    turn_id = q_srv.registry.call_tool("begin_turn", {"agent_id": "a1"}).structured_content[
        "turn_id"
    ]
    assert q_srv.turns.active_turn_count == 1
    c_res = q_srv.registry.call_tool("commit_turn", {"turn_id": turn_id})
    assert c_res.is_error is True
    assert c_res.structured_content["error"] == "QUARANTINED"
    assert c_res.structured_content["retryable"] is False
    assert c_res.structured_content["stop"] is True
    assert q_srv.turns.active_turn_count == 0

    # 2. I11: empty where filter on aggregate returns UNBOUNDED_QUERY error
    ok_client: Any = _FakeClient(catalog)
    ok_srv = RetconMCPServer(ok_client, catalog=catalog, table_policies={}, escrow_policies={})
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
    assert ok_srv.turns.active_turn_count == 0

    # 3. Stale cache hitting SDK ReadOnlyTableError returns READ_ONLY_TABLE
    ro_client: Any = _FakeClient(catalog, read_only_on_write=True)
    ro_srv = RetconMCPServer(ro_client, catalog=catalog, table_policies={}, escrow_policies={})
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
        table_policies={"AuditRef": POLICY_READ_ONLY_TRACKED},
        escrow_policies={},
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


def test_handoffs_and_cli_parser_offline() -> None:
    """Verify receive_handoffs caches handoffs for begin_turn(handoff_id=...) and CLI parser defaults."""
    from retcon_mcp.__main__ import build_parser

    catalog = _sample_catalog()
    fake_client: Any = _FakeClient(catalog)
    srv = RetconMCPServer(fake_client, catalog=catalog, table_policies={}, escrow_policies={})

    rec = srv.registry.call_tool("receive_handoffs", {"to_agent": "worker-agent", "limit": 5})
    assert not rec.is_error
    assert rec.structured_content["count"] == 1
    hid = rec.structured_content["handoffs"][0]["handoff_id"]

    beg = srv.registry.call_tool("begin_turn", {"agent_id": "worker-agent", "handoff_id": hid})
    assert not beg.is_error
    assert beg.structured_content["agent_id"] == "worker-agent"

    parser = build_parser()
    parsed = parser.parse_args(["--transport", "stdio", "--port", "9090"])
    assert parsed.transport == "stdio"
    assert parsed.port == 9090
