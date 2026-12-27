"""Real Cloud Spanner integration tests for Retcon MCP server (M8.1, I1, I3, I10, I11)."""

from __future__ import annotations

import json
import os
import socket
import threading
import time
import uuid
from typing import Any

import anyio
import httpx
import pytest
import retcon
import uvicorn
from google.cloud import spanner
from google.cloud.spanner_v1 import param_types
from google.cloud.spanner_v1.data_types import JsonObject
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client
from mcp.shared.memory import create_client_server_memory_streams

from retcon_mcp.server import RetconMCPServer


def _require_spanner_env() -> tuple[str, str, str]:
    project = os.environ.get("RETCON_SPANNER_PROJECT", "")
    instance = os.environ.get("RETCON_SPANNER_INSTANCE", "")
    database = os.environ.get("RETCON_TEST_DATABASE") or os.environ.get("RETCON_DATABASE", "")
    if not (project and instance and database):
        pytest.fail(
            "Missing RETCON_SPANNER_PROJECT, RETCON_SPANNER_INSTANCE, or RETCON_TEST_DATABASE. "
            "Run via `go run ./internal/testdb/withdb -- ...`."
        )
    return project, instance, database


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _parse_tool_json(result: Any) -> dict[str, Any]:
    return json.loads(result.content[0].text)


def _query_all(
    database: Any,
    sql: str,
    params: dict[str, Any] | None = None,
    p_types: dict[str, Any] | None = None,
) -> list[list[Any]]:
    with database.snapshot() as snap:
        return list(snap.execute_sql(sql, params=params, param_types=p_types))


@pytest.mark.integration
def test_m8_1_i1_i3_i10_i11_mcp_multi_turn_reads_writes_actions_and_lineage() -> None:
    """I1, I3, I10, I11: Drive multi-turn reads, writes, vector search, filtered aggregate, handoffs, and actions via MCP ClientSession on real Spanner."""
    project, instance, database_id = _require_spanner_env()
    uid = uuid.uuid4().hex[:8]
    eid = f"mcp-ent-{uid}"
    rid1 = f"mcp-rec-1-{uid}"
    rid2 = f"mcp-rec-2-{uid}"
    aid = f"mcp-asset-{uid}"
    emb_id = f"mcp-emb-{uid}"
    action_type = f"mcp.action.{uid}"
    agent_a = f"mcp-agent-a-{uid}"
    agent_b = f"mcp-agent-b-{uid}"
    run_id = f"mcp-run-{uid}"

    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(database_id)

    # Seed an escrow policy with dynamic HoldRules so request_action includes action_type
    # in its enum and reports dynamic hold escalation and approval_required (I9).
    def _seed_escrow(txn: Any) -> None:
        txn.insert_or_update(
            "retcon.EscrowPolicies",
            columns=["ActionType", "RiskTier", "HoldSeconds", "HoldRules"],
            values=[
                [
                    action_type,
                    "HIGH",
                    1200,
                    JsonObject(
                        [
                            {
                                "path": "amount",
                                "op": ">=",
                                "value": 1000,
                                "hold_seconds": 86400,
                                "require_approval": True,
                            }
                        ]
                    ),
                ]
            ],
        )

    database.run_in_transaction(_seed_escrow)

    with retcon.Client(project, instance, database_id) as client:
        srv = RetconMCPServer(client)

        async def _drive_mcp() -> dict[str, Any]:
            results: dict[str, Any] = {}
            async with create_client_server_memory_streams() as (client_streams, server_streams):
                client_read, client_write = client_streams
                server_read, server_write = server_streams

                async def _serve() -> None:
                    await srv.mcp_server.run(
                        server_read,
                        server_write,
                        srv.mcp_server.create_initialization_options(),
                    )

                async with anyio.create_task_group() as tg:
                    tg.start_soon(_serve)
                    async with ClientSession(client_read, client_write) as session:
                        await session.initialize()

                        listed = await session.list_tools()
                        tool_map = {t.name: t for t in listed.tools}
                        assert "get_Entities" in tool_map
                        assert "insert_app__Assets" in tool_map
                        assert "vector_search_Embeddings" in tool_map
                        assert (
                            action_type
                            in (
                                tool_map["request_action"].input_schema["properties"][
                                    "action_type"
                                ]["enum"]
                            )
                        )
                        assert not any("sql" in name.lower() for name in tool_map)

                        # Turn 1: seed Entities, Records, Embeddings, app.Assets, and send a handoff
                        t1 = _parse_tool_json(
                            await session.call_tool(
                                "begin_turn",
                                {"agent_id": agent_a, "run_id": run_id},
                            )
                        )
                        tid1 = t1["turn_id"]

                        for name, args in [
                            (
                                "insert_Entities",
                                {
                                    "turn_id": tid1,
                                    "row": {
                                        "EntityId": eid,
                                        "Label": "MCP Entity",
                                        "AttrA": "a@example.com",
                                        "AttrB": "STANDARD",
                                        "Notes": "Initial",
                                    },
                                },
                            ),
                            (
                                "insert_Records",
                                {
                                    "turn_id": tid1,
                                    "row": {
                                        "RecordId": rid1,
                                        "EntityId": eid,
                                        "Amount": 250,
                                        "Score": 5,
                                        "State": "OPEN",
                                        "Body": "First record",
                                    },
                                },
                            ),
                            (
                                "insert_app__Assets",
                                {
                                    "turn_id": tid1,
                                    "row": {
                                        "AssetId": aid,
                                        "OwnerEntityId": eid,
                                        "Status": "ACTIVE",
                                        "Value": 100,
                                    },
                                },
                            ),
                            (
                                "insert_Embeddings",
                                {
                                    "turn_id": tid1,
                                    "row": {
                                        "EmbeddingId": emb_id,
                                        "EntityId": eid,
                                        "OwnerId": eid,
                                        "Content": "Customer prefers email",
                                        "Embedding": [1.0] + [0.0] * 767,
                                    },
                                },
                            ),
                        ]:
                            r = await session.call_tool(name, args)
                            assert not r.is_error, f"{name} failed: {_parse_tool_json(r)}"

                        ho = _parse_tool_json(
                            await session.call_tool(
                                "send_handoff",
                                {
                                    "turn_id": tid1,
                                    "to_agent": agent_b,
                                    "payload": {"entity_id": eid},
                                },
                            )
                        )
                        results["handoff_id"] = ho["handoff_id"]

                        c1 = _parse_tool_json(
                            await session.call_tool("commit_turn", {"turn_id": tid1})
                        )
                        results["step1"] = c1["step_id"]

                        # Turn 2 (Agent B consuming handoff): read via get, query, filtered aggregate,
                        # vector_search, test I11 rejection, think outside txn (I3), insert derived
                        # record, update Entities, and request escrowed action.
                        t2 = _parse_tool_json(
                            await session.call_tool(
                                "begin_turn",
                                {
                                    "agent_id": agent_b,
                                    "run_id": run_id,
                                    "handoff_id": ho["handoff_id"],
                                },
                            )
                        )
                        tid2 = t2["turn_id"]

                        ent = _parse_tool_json(
                            await session.call_tool(
                                "get_Entities",
                                {"turn_id": tid2, "key": {"EntityId": eid}},
                            )
                        )
                        assert ent["found"] is True
                        assert ent["row"]["Label"] == "MCP Entity"

                        queried = _parse_tool_json(
                            await session.call_tool(
                                "query_Records",
                                {"turn_id": tid2, "where": {"EntityId": eid}},
                            )
                        )
                        assert queried["count"] == 1

                        agg_ok = _parse_tool_json(
                            await session.call_tool(
                                "aggregate_Records",
                                {
                                    "turn_id": tid2,
                                    "op": "SUM",
                                    "column": "Amount",
                                    "where": {"EntityId": eid},
                                },
                            )
                        )
                        assert agg_ok["value"] == 250

                        # I11: unbounded aggregate without filter must be rejected
                        agg_bad = await session.call_tool(
                            "aggregate_Records",
                            {"turn_id": tid2, "op": "COUNT", "where": {}},
                        )
                        assert agg_bad.is_error is True
                        assert _parse_tool_json(agg_bad)["error"] == "UNBOUNDED_QUERY"

                        vec = _parse_tool_json(
                            await session.call_tool(
                                "vector_search_Embeddings",
                                {
                                    "turn_id": tid2,
                                    "vector": [1.0] + [0.0] * 767,
                                    "k": 3,
                                    "where": {"EntityId": eid},
                                },
                            )
                        )
                        assert vec["count"] == 1
                        assert vec["rows"][0]["EmbeddingId"] == emb_id

                        # Model thinks between tool calls with no open Spanner txn (I3)
                        ins2 = await session.call_tool(
                            "insert_Records",
                            {
                                "turn_id": tid2,
                                "row": {
                                    "RecordId": rid2,
                                    "EntityId": eid,
                                    "Amount": 500,
                                    "Score": 9,
                                    "State": "DERIVED",
                                    "Body": "Derived via MCP",
                                },
                            },
                        )
                        assert not ins2.is_error

                        act = _parse_tool_json(
                            await session.call_tool(
                                "request_action",
                                {
                                    "turn_id": tid2,
                                    "action_type": action_type,
                                    "payload": {"entity_id": eid, "amount": 500},
                                },
                            )
                        )
                        assert act["hold_seconds"] == 1200
                        assert act["approval_required"] is False
                        results["action_id"] = act["action_id"]

                        act_high = _parse_tool_json(
                            await session.call_tool(
                                "request_action",
                                {
                                    "turn_id": tid2,
                                    "action_type": action_type,
                                    "payload": {"entity_id": eid, "amount": 2500},
                                },
                            )
                        )
                        assert act_high["hold_seconds"] == 86400
                        assert act_high["approval_required"] is True
                        results["high_action_id"] = act_high["action_id"]

                        c2 = _parse_tool_json(
                            await session.call_tool("commit_turn", {"turn_id": tid2})
                        )
                        results["step2"] = c2["step_id"]

                        # Turn 3 (Agent B second turn in same conversation): verifies PrevStepId chaining
                        t3 = _parse_tool_json(
                            await session.call_tool(
                                "begin_turn",
                                {"agent_id": agent_b, "run_id": run_id},
                            )
                        )
                        assert t3["turn_seq"] == 1
                        assert t3["prev_step_id"] == results["step2"]
                        tid3 = t3["turn_id"]
                        await session.call_tool(
                            "update_app__Assets",
                            {"turn_id": tid3, "row": {"AssetId": aid, "Status": "VERIFIED"}},
                        )
                        c3 = _parse_tool_json(
                            await session.call_tool("commit_turn", {"turn_id": tid3})
                        )
                        results["step3"] = c3["step_id"]

                    tg.cancel_scope.cancel()
            return results

        out = anyio.run(_drive_mcp)

    # Assert Spanner lineage rows (I1, I10)
    steps = _query_all(
        database,
        "SELECT StepId, AgentId, TurnSeq, PrevStepId, Status "
        "FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids) ORDER BY CommitTs ASC",
        {"ids": [out["step1"], out["step2"], out["step3"]]},
        {"ids": param_types.Array(param_types.STRING)},
    )
    assert len(steps) == 3
    step_by_id = {r[0]: r for r in steps}
    assert step_by_id[out["step3"]][3] == out["step2"]

    inputs_step2 = _query_all(
        database,
        "SELECT SourceStepId, Kind, TableName, RowKey FROM retcon.StepInputs WHERE StepId = @sid",
        {"sid": out["step2"]},
        {"sid": param_types.STRING},
    )
    kinds = {(r[0], r[1], r[2]) for r in inputs_step2}
    assert (out["step1"], "READ", "Entities") in kinds
    assert (out["step1"], "READ", "Records") in kinds
    assert (out["step1"], "READ", "Embeddings") in kinds
    assert (out["step1"], "HANDOFF", "") in kinds

    scopes_step2 = _query_all(
        database,
        "SELECT TableName, Kind FROM retcon.StepScopes WHERE StepId = @sid",
        {"sid": out["step2"]},
        {"sid": param_types.STRING},
    )
    scope_pairs = {(r[0], r[1]) for r in scopes_step2}
    assert ("Entities", "GET") in scope_pairs
    assert ("Records", "QUERY") in scope_pairs
    assert ("Records", "AGGREGATE") in scope_pairs
    assert ("Embeddings", "VECTOR") in scope_pairs

    writes_step2 = _query_all(
        database,
        "SELECT TableName, RowKey, Op FROM retcon.RowWrites WHERE StepId = @sid",
        {"sid": out["step2"]},
        {"sid": param_types.STRING},
    )
    assert writes_step2 == [["Records", json.dumps([rid2]), "INSERT"]]

    handoff_rows = _query_all(
        database,
        "SELECT Status, ConsumedByStepId FROM retcon.Handoffs WHERE HandoffId = @hid",
        {"hid": out["handoff_id"]},
        {"hid": param_types.STRING},
    )
    assert handoff_rows == [["CONSUMED", out["step2"]]]

    action_rows = _query_all(
        database,
        "SELECT StepId, ActionType, Status, ApprovalStatus FROM retcon.Actions WHERE ActionId = @aid",
        {"aid": out["action_id"]},
        {"aid": param_types.STRING},
    )
    assert action_rows == [[out["step2"], action_type, "PENDING", None]]

    high_action_rows = _query_all(
        database,
        "SELECT StepId, ActionType, Status, ApprovalStatus FROM retcon.Actions WHERE ActionId = @aid",
        {"aid": out["high_action_id"]},
        {"aid": param_types.STRING},
    )
    assert high_action_rows == [[out["step2"], action_type, "PENDING", "REQUIRED"]]


@pytest.mark.integration
def test_m8_1_i6_read_only_tracked_omission_and_sdk_rejection() -> None:
    """I6/M7.1: READ_ONLY_TRACKED tables omit write tools after refresh and reject stale-cache writes via SDK ReadOnlyTableError."""
    project, instance, database_id = _require_spanner_env()
    uid = uuid.uuid4().hex[:8]
    # BinaryKeys is a small tracked table in generic_fixture.sql; restore its policy in finally.
    target_table = "BinaryKeys"
    key_b64 = "3q2+7w=="

    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(database_id)

    with retcon.Client(project, instance, database_id) as client:
        # 1. Start server BEFORE policy is set (stale cache still exposes insert_BinaryKeys).
        srv = RetconMCPServer(client)
        initial_tools = {t.name for t in srv.registry.list_tools()}
        assert "insert_BinaryKeys" in initial_tools
        assert "get_BinaryKeys" in initial_tools

        try:
            # 2. Mark BinaryKeys as READ_ONLY_TRACKED in Spanner.
            def _set_ro(txn: Any) -> None:
                txn.insert_or_update(
                    "retcon.TablePolicies",
                    columns=["TableName", "Policy", "UpdatedAt"],
                    values=[[target_table, "READ_ONLY_TRACKED", spanner.COMMIT_TIMESTAMP]],
                )

            database.run_in_transaction(_set_ro)

            # 3. Stale-cache insert + commit_turn MUST fail with READ_ONLY_TABLE from SDK's in-txn check.
            beg = srv.registry.call_tool("begin_turn", {"agent_id": f"ro-agent-{uid}"})
            assert not beg.is_error
            tid = beg.structured_content["turn_id"]
            ins = srv.registry.call_tool(
                "insert_BinaryKeys",
                {"turn_id": tid, "row": {"KeyBytes": key_b64, "Label": f"ro-{uid}"}},
            )
            assert not ins.is_error
            com = srv.registry.call_tool("commit_turn", {"turn_id": tid})
            assert com.is_error is True
            assert com.structured_content["error"] == "READ_ONLY_TABLE"
            srv.registry.call_tool("abort_turn", {"turn_id": tid})

            # Confirm zero rows written.
            leaked = _query_all(
                database,
                "SELECT Label FROM BinaryKeys WHERE Label = @lbl",
                {"lbl": f"ro-{uid}"},
                {"lbl": param_types.STRING},
            )
            assert leaked == []

            # 4. After refresh(), write tools for BinaryKeys disappear while read tools stay.
            srv.refresh()
            refreshed_tools = {t.name for t in srv.registry.list_tools()}
            assert "get_BinaryKeys" in refreshed_tools
            assert "query_BinaryKeys" in refreshed_tools
            assert "aggregate_BinaryKeys" in refreshed_tools
            assert "insert_BinaryKeys" not in refreshed_tools
            assert "update_BinaryKeys" not in refreshed_tools
            assert "delete_BinaryKeys" not in refreshed_tools
        finally:

            def _clear_ro(txn: Any) -> None:
                txn.delete("retcon.TablePolicies", spanner.KeySet(keys=[[target_table]]))

            database.run_in_transaction(_clear_ro)


@pytest.mark.integration
def test_m8_1_streamable_http_transport_health_and_tool_roundtrip() -> None:
    """Verify streamable HTTP transport serves GET /health and MCP /mcp end-to-end on real Spanner."""
    project, instance, database_id = _require_spanner_env()
    uid = uuid.uuid4().hex[:8]
    eid = f"mcp-http-{uid}"
    port = _free_port()

    with retcon.Client(project, instance, database_id) as client:
        srv = RetconMCPServer(client)
        app = srv.streamable_http_app(host="127.0.0.1", streamable_http_path="/mcp")
        config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
        http_server = uvicorn.Server(config)

        thread = threading.Thread(target=http_server.run, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                try:
                    resp = httpx.get(f"http://127.0.0.1:{port}/health", timeout=1.0)
                    if resp.status_code == 200 and resp.json() == {"status": "ok"}:
                        break
                except httpx.HTTPError:
                    pass
                time.sleep(0.1)
            else:
                pytest.fail("MCP HTTP server did not become healthy")

            async def _call_over_http() -> str:
                async with (
                    streamable_http_client(f"http://127.0.0.1:{port}/mcp") as (
                        read_stream,
                        write_stream,
                    ),
                    ClientSession(read_stream, write_stream) as session,
                ):
                    await session.initialize()
                    t = _parse_tool_json(
                        await session.call_tool("begin_turn", {"agent_id": f"http-{uid}"})
                    )
                    tid = t["turn_id"]
                    ins = await session.call_tool(
                        "insert_Entities",
                        {
                            "turn_id": tid,
                            "row": {"EntityId": eid, "Label": "Via HTTP MCP"},
                        },
                    )
                    assert not ins.is_error
                    com = _parse_tool_json(await session.call_tool("commit_turn", {"turn_id": tid}))
                    return com["step_id"]

            step_id = anyio.run(_call_over_http)
            assert step_id
        finally:
            http_server.should_exit = True
            thread.join(timeout=10.0)
