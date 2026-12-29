"""Real Cloud Spanner integration tests for Retcon MCP server (M8.1, I1, I3, I10, I11)."""

from __future__ import annotations

import datetime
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
from retcon.types import format_timestamp_rfc3339_utc, normalize_timestamp

from retcon_mcp.auth import AUTH_MODE_CLOUD_RUN, AgentBinding, AuthPolicy
from retcon_mcp.server import RetconMCPServer
from retcon_mcp.turns import DEFAULT_PRINCIPAL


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
def test_m8_1_i1_i3_i10_i11_mcp_multi_turn_reads_writes_and_lineage() -> None:
    """I1, I3, I10, I11: Drive multi-turn reads, writes, vector search, filtered aggregate, and handoffs via MCP ClientSession on real Spanner."""
    project, instance, database_id = _require_spanner_env()
    uid = uuid.uuid4().hex[:8]
    eid = f"mcp-ent-{uid}"
    rid1 = f"mcp-rec-1-{uid}"
    rid2 = f"mcp-rec-2-{uid}"
    aid = f"mcp-asset-{uid}"
    emb_id = f"mcp-emb-{uid}"
    agent_a = f"mcp-agent-a-{uid}"
    agent_b = f"mcp-agent-b-{uid}"
    run_id = f"mcp-run-{uid}"

    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(database_id)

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
                        # vector_search, test I11 rejection, think outside txn (I3), and insert a derived
                        # record.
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


@pytest.mark.integration
def test_m9_1_i1_i3_i10_cross_instance_turn_lifecycle_and_snapshot() -> None:
    """I1, I3, I10: Begin on srv1, read and stage ops on srv2, commit on srv3 -> one snapshot, complete lineage, State='{}'."""
    project, instance, database_id = _require_spanner_env()
    uid = uuid.uuid4().hex[:8]
    eid1 = f"m91-ent-1-{uid}"
    eid2 = f"m91-ent-2-{uid}"
    rid = f"m91-rec-{uid}"
    agent_a = f"m91-agent-a-{uid}"
    agent_b = f"m91-agent-b-{uid}"
    run_id = f"m91-run-{uid}"

    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(database_id)

    def _seed(txn: Any) -> None:
        txn.insert(
            "Entities",
            columns=["EntityId", "Label"],
            values=[[eid1, "Initial-1"], [eid2, "Before-Snapshot-2"]],
        )

    database.run_in_transaction(_seed)

    with (
        retcon.Client(project, instance, database_id) as c1,
        retcon.Client(project, instance, database_id) as c2,
        retcon.Client(project, instance, database_id) as c3,
    ):
        srv1 = RetconMCPServer(c1)
        srv2 = RetconMCPServer(c2)
        srv3 = RetconMCPServer(c3)

        # Begin on srv1
        beg = srv1.registry.call_tool("begin_turn", {"agent_id": agent_a, "run_id": run_id})
        assert not beg.is_error, beg.structured_content
        tid = beg.structured_content["turn_id"]

        # First read on srv2 captures the turn's SnapshotTs.
        r1 = srv2.registry.call_tool("get_Entities", {"turn_id": tid, "key": {"EntityId": eid1}})
        assert not r1.is_error
        assert r1.structured_content["row"]["Label"] == "Initial-1"

        # Mutate eid2 after the first read; subsequent read on srv2 must still see the old version (I3).
        def _mutate_eid2(txn: Any) -> None:
            txn.update(
                "Entities", columns=["EntityId", "Label"], values=[[eid2, "After-Snapshot-2"]]
            )

        database.run_in_transaction(_mutate_eid2)

        r2 = srv2.registry.call_tool("get_Entities", {"turn_id": tid, "key": {"EntityId": eid2}})
        assert not r2.is_error
        assert r2.structured_content["row"]["Label"] == "Before-Snapshot-2"

        # Stage insert, update, and handoff on srv2.
        for name, args in (
            (
                "insert_Records",
                {
                    "turn_id": tid,
                    "row": {
                        "RecordId": rid,
                        "EntityId": eid1,
                        "Amount": 100,
                        "Score": 7,
                        "State": "OPEN",
                        "Body": "Cross-instance",
                    },
                },
            ),
            (
                "update_Entities",
                {"turn_id": tid, "row": {"EntityId": eid1, "Label": "Updated-1"}},
            ),
        ):
            res = srv2.registry.call_tool(name, args)
            assert not res.is_error, f"{name} failed: {res.structured_content}"

        ho = srv2.registry.call_tool(
            "send_handoff",
            {"turn_id": tid, "to_agent": agent_b, "payload": {"record_id": rid}},
        )
        assert not ho.is_error, ho.structured_content
        handoff_id = ho.structured_content["handoff_id"]

        # Commit on srv3.
        com = srv3.registry.call_tool("commit_turn", {"turn_id": tid})
        assert not com.is_error, com.structured_content
        step_id = com.structured_content["step_id"]

    # Verify single SnapshotTs, complete lineage, and PendingTurns cleared to '{}'.
    step_rows = _query_all(
        database,
        "SELECT SnapshotTs, Status FROM retcon.AgentSteps WHERE StepId = @sid",
        {"sid": step_id},
        {"sid": param_types.STRING},
    )
    assert len(step_rows) == 1
    snap_ts, status = step_rows[0]
    assert snap_ts is not None and status == "CLEAN"

    input_rows = _query_all(
        database,
        "SELECT TableName, RowKey, SnapshotTs FROM retcon.StepInputs WHERE StepId = @sid",
        {"sid": step_id},
        {"sid": param_types.STRING},
    )
    assert {(r[0], r[1]) for r in input_rows} == {
        ("Entities", json.dumps([eid1])),
        ("Entities", json.dumps([eid2])),
    }
    assert all(r[2] == snap_ts for r in input_rows)

    write_rows = _query_all(
        database,
        "SELECT TableName, RowKey, Op FROM retcon.RowWrites WHERE StepId = @sid",
        {"sid": step_id},
        {"sid": param_types.STRING},
    )
    assert {(r[0], r[1], r[2]) for r in write_rows} == {
        ("Records", json.dumps([rid]), "INSERT"),
        ("Entities", json.dumps([eid1]), "UPDATE"),
    }

    assert _query_all(
        database,
        "SELECT StepId, ToAgent, Status FROM retcon.Handoffs WHERE HandoffId = @hid",
        {"hid": handoff_id},
        {"hid": param_types.STRING},
    ) == [[step_id, agent_b, "QUEUED"]]

    pending_rows = _query_all(
        database,
        "SELECT Status, State, StepId FROM retcon.PendingTurns WHERE TurnId = @tid",
        {"tid": tid},
        {"tid": param_types.STRING},
    )
    assert pending_rows == [["COMMITTED", "{}", step_id]]


@pytest.mark.integration
def test_m9_1_i2_cross_instance_quarantine_rejects_commit_and_deletes_pending() -> None:
    """I2: Quarantine between read on srv1 and commit on srv2 rejects with QUARANTINED and deletes retcon.PendingTurns row."""
    project, instance, database_id = _require_spanner_env()
    uid = uuid.uuid4().hex[:8]
    eid = f"m91-q-ent-{uid}"
    derived_eid = f"m91-q-derived-{uid}"
    src_step_id = str(uuid.uuid4())
    run_id = f"m91-q-run-{uid}"

    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(database_id)

    def _seed(txn: Any) -> None:
        txn.insert(
            "retcon.AgentSteps",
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
                    src_step_id,
                    f"m91-q-src-{uid}",
                    f"m91-q-src-run-{uid}",
                    0,
                    "AGENT",
                    None,
                    None,
                    spanner.COMMIT_TIMESTAMP,
                    "CLEAN",
                    None,
                    None,
                ]
            ],
        )
        txn.insert(
            "Entities",
            columns=["EntityId", "Label", "RetconStepId", "RetconCommitTs"],
            values=[[eid, "Clean-Then-Poisoned", src_step_id, spanner.COMMIT_TIMESTAMP]],
        )

    database.run_in_transaction(_seed)

    with (
        retcon.Client(project, instance, database_id) as c1,
        retcon.Client(project, instance, database_id) as c2,
    ):
        srv1 = RetconMCPServer(c1)
        srv2 = RetconMCPServer(c2)

        beg = srv1.registry.call_tool(
            "begin_turn", {"agent_id": f"m91-q-reader-{uid}", "run_id": run_id}
        )
        assert not beg.is_error
        tid = beg.structured_content["turn_id"]

        r = srv1.registry.call_tool("get_Entities", {"turn_id": tid, "key": {"EntityId": eid}})
        assert not r.is_error and r.structured_content["found"] is True

        ins = srv1.registry.call_tool(
            "insert_Entities",
            {"turn_id": tid, "row": {"EntityId": derived_eid, "Label": "Should-Not-Commit"}},
        )
        assert not ins.is_error

        # Quarantine the source step before srv2 commits.
        def _quarantine(txn: Any) -> None:
            txn.update(
                "retcon.AgentSteps",
                columns=["StepId", "Status", "QuarantinedAt"],
                values=[[src_step_id, "QUARANTINED", spanner.COMMIT_TIMESTAMP]],
            )

        database.run_in_transaction(_quarantine)

        com = srv2.registry.call_tool("commit_turn", {"turn_id": tid})
        assert com.is_error is True
        assert com.structured_content["error"] == "QUARANTINED"
        assert com.structured_content["stop"] is True
        assert com.structured_content["retryable"] is False

    assert (
        _query_all(
            database,
            "SELECT TurnId FROM retcon.PendingTurns WHERE TurnId = @tid",
            {"tid": tid},
            {"tid": param_types.STRING},
        )
        == []
    )
    assert (
        _query_all(
            database,
            "SELECT EntityId FROM Entities WHERE EntityId = @eid",
            {"eid": derived_eid},
            {"eid": param_types.STRING},
        )
        == []
    )


@pytest.mark.integration
def test_m9_1_i1_idempotent_and_concurrent_commit_turn() -> None:
    """I1: Duplicate and concurrent commit_turn calls produce exactly one AgentSteps row and identical results."""
    project, instance, database_id = _require_spanner_env()
    uid = uuid.uuid4().hex[:8]
    run_id_seq = f"m91-idem-seq-{uid}"
    run_id_conc = f"m91-idem-conc-{uid}"
    eid_seq = f"m91-idem-e1-{uid}"
    eid_conc = f"m91-idem-e2-{uid}"

    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(database_id)

    with (
        retcon.Client(project, instance, database_id) as c1,
        retcon.Client(project, instance, database_id) as c2,
    ):
        srv1 = RetconMCPServer(c1)
        srv2 = RetconMCPServer(c2)

        # Sequential duplicate commit_turn
        beg1 = srv1.registry.call_tool(
            "begin_turn", {"agent_id": f"m91-idem-a-{uid}", "run_id": run_id_seq}
        )
        tid1 = beg1.structured_content["turn_id"]
        assert not srv1.registry.call_tool(
            "insert_Entities", {"turn_id": tid1, "row": {"EntityId": eid_seq, "Label": "Once"}}
        ).is_error
        first = srv1.registry.call_tool("commit_turn", {"turn_id": tid1})
        second = srv2.registry.call_tool("commit_turn", {"turn_id": tid1})
        assert not first.is_error and not second.is_error
        assert first.structured_content["step_id"] == second.structured_content["step_id"]
        assert first.structured_content["commit_ts"] == second.structured_content["commit_ts"]

        # Concurrent commit_turn across two threads and two server instances
        beg2 = srv1.registry.call_tool(
            "begin_turn", {"agent_id": f"m91-idem-b-{uid}", "run_id": run_id_conc}
        )
        tid2 = beg2.structured_content["turn_id"]
        assert not srv1.registry.call_tool(
            "insert_Entities", {"turn_id": tid2, "row": {"EntityId": eid_conc, "Label": "Race"}}
        ).is_error

        barrier = threading.Barrier(2)
        results: list[Any] = [None, None]

        def _worker(idx: int, srv: RetconMCPServer) -> None:
            barrier.wait()
            results[idx] = srv.registry.call_tool("commit_turn", {"turn_id": tid2})

        t_a = threading.Thread(target=_worker, args=(0, srv1))
        t_b = threading.Thread(target=_worker, args=(1, srv2))
        t_a.start()
        t_b.start()
        t_a.join(timeout=30.0)
        t_b.join(timeout=30.0)

        assert results[0] is not None and not results[0].is_error, results[0]
        assert results[1] is not None and not results[1].is_error, results[1]
        assert results[0].structured_content["step_id"] == results[1].structured_content["step_id"]
        assert (
            results[0].structured_content["commit_ts"] == results[1].structured_content["commit_ts"]
        )

    steps_conc = _query_all(
        database,
        "SELECT StepId FROM retcon.AgentSteps WHERE RunId = @rid",
        {"rid": run_id_conc},
        {"rid": param_types.STRING},
    )
    assert len(steps_conc) == 1


@pytest.mark.integration
def test_m9_1_expired_and_wrong_principal_return_unknown_turn() -> None:
    """Expired turns and wrong-principal calls return UNKNOWN_TURN; abort_turn deletes the row."""
    project, instance, database_id = _require_spanner_env()
    uid = uuid.uuid4().hex[:8]

    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(database_id)

    with retcon.Client(project, instance, database_id) as client:
        short_srv = RetconMCPServer(client, turn_ttl_seconds=1)
        beg_exp = short_srv.registry.call_tool(
            "begin_turn", {"agent_id": f"m91-exp-{uid}", "run_id": f"m91-exp-run-{uid}"}
        )
        assert not beg_exp.is_error
        tid_exp = beg_exp.structured_content["turn_id"]

        time.sleep(1.2)
        exp_read = short_srv.registry.call_tool(
            "get_Entities", {"turn_id": tid_exp, "key": {"EntityId": f"missing-{uid}"}}
        )
        assert exp_read.is_error is True
        assert exp_read.structured_content["error"] == "UNKNOWN_TURN"
        exp_commit = short_srv.registry.call_tool("commit_turn", {"turn_id": tid_exp})
        assert exp_commit.is_error is True
        assert exp_commit.structured_content["error"] == "UNKNOWN_TURN"

        srv = RetconMCPServer(client, turn_ttl_seconds=60)
        beg_p = srv.registry.call_tool(
            "begin_turn",
            {"agent_id": f"m91-own-{uid}", "run_id": f"m91-own-run-{uid}"},
            principal="alice@example.com",
        )
        assert not beg_p.is_error
        tid_p = beg_p.structured_content["turn_id"]

        for tool, args in (
            ("get_Entities", {"turn_id": tid_p, "key": {"EntityId": f"missing-{uid}"}}),
            ("insert_Entities", {"turn_id": tid_p, "row": {"EntityId": f"m91-no-{uid}"}}),
            ("commit_turn", {"turn_id": tid_p}),
            ("abort_turn", {"turn_id": tid_p}),
        ):
            wrong = srv.registry.call_tool(tool, args, principal="bob@example.com")
            assert wrong.is_error is True
            assert wrong.structured_content["error"] == "UNKNOWN_TURN"

        ab = srv.registry.call_tool("abort_turn", {"turn_id": tid_p}, principal="alice@example.com")
        assert ab.is_error is False
        assert ab.structured_content == {"turn_id": tid_p, "aborted": True}

    assert (
        _query_all(
            database,
            "SELECT TurnId FROM retcon.PendingTurns WHERE TurnId = @tid",
            {"tid": tid_p},
            {"tid": param_types.STRING},
        )
        == []
    )


@pytest.mark.integration
def test_m9_2_i13_caller_isolation_and_bound_agent_lineage() -> None:
    """I13: Cloud Run auth enforces bound agent/kind, cross-principal turn isolation, handoff target, and receive_handoffs filtering."""
    project, instance, database_id = _require_spanner_env()
    uid = uuid.uuid4().hex[:8]
    principal_a = f"alice-{uid}@example.com"
    principal_b = f"bob-{uid}@example.com"
    agent_a = f"m92-a-{uid}-worker"
    agent_b = f"m92-b-{uid}-worker"
    run_id = f"m92-run-{uid}"
    eid = f"m92-e-{uid}"

    auth = AuthPolicy(
        mode=AUTH_MODE_CLOUD_RUN,
        bindings={
            principal_a: AgentBinding(agents=(f"m92-a-{uid}-*",), kinds=("AGENT",)),
            principal_b: AgentBinding(agents=(f"m92-b-{uid}-*",), kinds=("AGENT",)),
        },
    )
    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(database_id)

    with retcon.Client(project, instance, database_id) as client:
        srv = RetconMCPServer(client, auth=auth)

        # Principal A cannot claim an unbound agent ID or disallowed kind.
        for bad_args in (
            {"agent_id": agent_b, "run_id": run_id},
            {"agent_id": agent_a, "run_id": run_id, "kind": "RETCON"},
            {"agent_id": agent_a, "run_id": run_id, "kind": "HUMAN"},
        ):
            denied = srv.registry.call_tool("begin_turn", bad_args, principal=principal_a)
            assert denied.is_error is True
            assert denied.structured_content["error"] == "FORBIDDEN_AGENT"
            assert denied.structured_content["stop"] is True

        # Principal A begins a turn as its bound agent, inserts a row, sends two handoffs, and commits.
        beg1 = srv.registry.call_tool(
            "begin_turn",
            {"agent_id": agent_a, "run_id": run_id},
            principal=principal_a,
        )
        assert not beg1.is_error, beg1.structured_content
        tid1 = beg1.structured_content["turn_id"]

        assert not srv.registry.call_tool(
            "insert_Entities",
            {"turn_id": tid1, "row": {"EntityId": eid, "Label": "Initial"}},
            principal=principal_a,
        ).is_error
        ho_a_res = srv.registry.call_tool(
            "send_handoff",
            {"turn_id": tid1, "to_agent": agent_a, "payload": {"for": "a"}},
            principal=principal_a,
        )
        assert not ho_a_res.is_error
        handoff_for_a = ho_a_res.structured_content["handoff_id"]
        ho_b_res = srv.registry.call_tool(
            "send_handoff",
            {"turn_id": tid1, "to_agent": agent_b, "payload": {"for": "b"}},
            principal=principal_a,
        )
        assert not ho_b_res.is_error
        handoff_for_b = ho_b_res.structured_content["handoff_id"]

        com1 = srv.registry.call_tool("commit_turn", {"turn_id": tid1}, principal=principal_a)
        assert not com1.is_error, com1.structured_content
        step_id_a = com1.structured_content["step_id"]

        # Lineage AgentId must match principal A's bound agent ID.
        step_rows = _query_all(
            database,
            "SELECT AgentId, Kind FROM retcon.AgentSteps WHERE StepId = @sid",
            {"sid": step_id_a},
            {"sid": param_types.STRING},
        )
        assert step_rows == [[agent_a, "AGENT"]]

        # Principal A cannot consume a handoff addressed to principal B's agent.
        steal_ho = srv.registry.call_tool(
            "begin_turn",
            {"agent_id": agent_a, "handoff_id": handoff_for_b},
            principal=principal_a,
        )
        assert steal_ho.is_error is True
        assert steal_ho.structured_content["error"] == "FORBIDDEN_AGENT"
        assert steal_ho.structured_content["stop"] is True

        # Principal A starts a second turn; principal B cannot read, stage, commit, or abort it.
        beg2 = srv.registry.call_tool(
            "begin_turn",
            {"agent_id": agent_a, "run_id": run_id},
            principal=principal_a,
        )
        assert not beg2.is_error
        tid2 = beg2.structured_content["turn_id"]

        read_a = srv.registry.call_tool(
            "get_Entities",
            {"turn_id": tid2, "key": {"EntityId": eid}},
            principal=principal_a,
        )
        assert not read_a.is_error and read_a.structured_content["found"] is True

        for tool, args in (
            ("get_Entities", {"turn_id": tid2, "key": {"EntityId": eid}}),
            ("update_Entities", {"turn_id": tid2, "row": {"EntityId": eid, "Label": "Hijack"}}),
            ("commit_turn", {"turn_id": tid2}),
            ("abort_turn", {"turn_id": tid2}),
        ):
            wrong = srv.registry.call_tool(tool, args, principal=principal_b)
            assert wrong.is_error is True
            assert wrong.structured_content["error"] == "UNKNOWN_TURN"

        assert not srv.registry.call_tool(
            "update_Entities",
            {"turn_id": tid2, "row": {"EntityId": eid, "Label": "Updated-By-A"}},
            principal=principal_a,
        ).is_error
        assert not srv.registry.call_tool(
            "commit_turn",
            {"turn_id": tid2},
            principal=principal_a,
        ).is_error

        # Principal B cannot explicitly receive handoffs for agent_a, and unfiltered receive omits it.
        bad_recv = srv.registry.call_tool(
            "receive_handoffs",
            {"to_agent": agent_a, "max_duration": "1s"},
            principal=principal_b,
        )
        assert bad_recv.is_error is True
        assert bad_recv.structured_content["error"] == "FORBIDDEN_AGENT"
        assert bad_recv.structured_content["stop"] is True

        seen_b_ids: set[str] = set()
        for _ in range(2):
            rec_b = srv.registry.call_tool(
                "receive_handoffs",
                {"max_duration": "3s", "limit": 20},
                principal=principal_b,
            )
            assert not rec_b.is_error, rec_b.structured_content
            for item in rec_b.structured_content["handoffs"]:
                assert item["to_agent"].startswith(f"m92-b-{uid}-")
                seen_b_ids.add(item["handoff_id"])
            if handoff_for_b in seen_b_ids:
                break
        assert handoff_for_b in seen_b_ids
        assert handoff_for_a not in seen_b_ids

        # Consume both queued handoffs cleanly under their respective authorized principals.
        for principal, agent, hid in (
            (principal_b, agent_b, handoff_for_b),
            (principal_a, agent_a, handoff_for_a),
        ):
            beg_h = srv.registry.call_tool(
                "begin_turn",
                {"agent_id": agent, "handoff_id": hid},
                principal=principal,
            )
            assert not beg_h.is_error, beg_h.structured_content
            com_h = srv.registry.call_tool(
                "commit_turn",
                {"turn_id": beg_h.structured_content["turn_id"]},
                principal=principal,
            )
            assert not com_h.is_error, com_h.structured_content


@pytest.mark.integration
def test_m9_3_i1_i2_i11_named_query_lineage_quarantine_and_bounds() -> None:
    """I1, I2, I11: Named query join records all source rows, propagates quarantine, skips aggregate/disabled queries, enforces MaxRows, and enforces principal ownership."""
    project, instance, database_id = _require_spanner_env()
    uid = uuid.uuid4().hex[:8]
    q_join = f"m93_join_{uid}"
    q_limited = f"m93_lim_{uid}"
    q_agg = f"m93_agg_{uid}"
    q_disabled = f"m93_dis_{uid}"
    eid = f"m93-e-{uid}"
    a1 = f"m93-a1-{uid}"
    a2 = f"m93-a2-{uid}"
    r_ids = [f"m93-r{i}-{uid}" for i in range(1, 4)]
    agent_id = f"m93-agent-{uid}"
    run_id = f"m93-run-{uid}"

    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(database_id)

    def _seed_queries(txn: Any) -> None:
        txn.insert_or_update(
            "retcon.NamedQueries",
            columns=[
                "QueryName",
                "Description",
                "Statement",
                "Params",
                "Sources",
                "MaxRows",
                "Enabled",
            ],
            values=[
                [
                    q_join,
                    "Join entity with owned app.Assets",
                    (
                        "SELECT e.EntityId AS EntId, e.Label AS EntLabel, "
                        "e.RetconStepId AS EntStepId, a.AssetId AS AstId, "
                        "a.Value AS AstValue, a.RetconStepId AS AstStepId "
                        "FROM Entities AS e "
                        "JOIN `app`.`Assets` AS a ON a.OwnerEntityId = e.EntityId "
                        "WHERE e.EntityId = @eid "
                        "ORDER BY a.AssetId"
                    ),
                    JsonObject([{"name": "eid", "type": "STRING", "required": True}]),
                    JsonObject(
                        [
                            {"table": "Entities", "key": ["EntId"], "step": "EntStepId"},
                            {"table": "app.Assets", "key": ["AstId"], "step": "AstStepId"},
                        ]
                    ),
                    50,
                    True,
                ],
                [
                    q_limited,
                    "Records capped at 2 rows",
                    (
                        "SELECT RecordId, Amount, RetconStepId "
                        "FROM Records WHERE EntityId = @eid ORDER BY RecordId"
                    ),
                    JsonObject([{"name": "eid", "type": "STRING", "required": True}]),
                    JsonObject([{"table": "Records", "key": ["RecordId"], "step": "RetconStepId"}]),
                    2,
                    True,
                ],
                [
                    q_agg,
                    "Disallowed aggregate query",
                    "SELECT COUNT(*) AS Cnt FROM Records WHERE EntityId = @eid",
                    JsonObject([{"name": "eid", "type": "STRING", "required": True}]),
                    JsonObject([{"table": "Records", "key": ["RecordId"], "step": "RetconStepId"}]),
                    50,
                    True,
                ],
                [
                    q_disabled,
                    "Disabled query",
                    "SELECT EntityId, RetconStepId FROM Entities WHERE EntityId = @eid",
                    JsonObject([{"name": "eid", "type": "STRING", "required": True}]),
                    JsonObject(
                        [{"table": "Entities", "key": ["EntityId"], "step": "RetconStepId"}]
                    ),
                    50,
                    False,
                ],
            ],
        )

    database.run_in_transaction(_seed_queries)
    try:
        with retcon.Client(project, instance, database_id) as client:
            srv = RetconMCPServer(client)
            tool_names = {t.name for t in srv.registry.list_tools()}
            assert f"run_{q_join}" in tool_names
            assert f"run_{q_limited}" in tool_names
            assert f"run_{q_agg}" not in tool_names
            assert f"run_{q_disabled}" not in tool_names

            # Seed Entity + 3 Records in step 1, and 2 app.Assets in step 2 (separate step for I2).
            seed_agent = client.agent(f"m93-seed-{uid}")
            t_seed1 = seed_agent.turn()
            t_seed1.insert("Entities", {"EntityId": eid, "Label": "Owner"})
            for idx, rid in enumerate(r_ids, start=1):
                t_seed1.insert("Records", {"RecordId": rid, "EntityId": eid, "Amount": idx * 10})
            ent_step_id = t_seed1.commit().step_id

            t_seed2 = seed_agent.turn()
            t_seed2.insert(
                "app.Assets",
                {"AssetId": a1, "OwnerEntityId": eid, "Status": "ACTIVE", "Value": 100},
            )
            t_seed2.insert(
                "app.Assets",
                {"AssetId": a2, "OwnerEntityId": eid, "Status": "ACTIVE", "Value": 200},
            )
            asset_step_id = t_seed2.commit().step_id

            # 1. Valid join records READ edges for every source row and SQL StepScopes with RowLimit (I1),
            #    and rejects calls from a different principal (UNKNOWN_TURN).
            alice = f"alice-m93-{uid}@example.com"
            bob = f"bob-m93-{uid}@example.com"
            beg_a = srv.registry.call_tool(
                "begin_turn", {"agent_id": agent_id, "run_id": run_id}, principal=alice
            )
            assert not beg_a.is_error, beg_a.structured_content
            tid_a = beg_a.structured_content["turn_id"]

            wrong_p = srv.registry.call_tool(
                f"run_{q_join}", {"turn_id": tid_a, "params": {"eid": eid}}, principal=bob
            )
            assert wrong_p.is_error is True
            assert wrong_p.structured_content["error"] == "UNKNOWN_TURN"

            join_res = srv.registry.call_tool(
                f"run_{q_join}", {"turn_id": tid_a, "params": {"eid": eid}}, principal=alice
            )
            assert not join_res.is_error, join_res.structured_content
            assert join_res.structured_content["count"] == 2
            assert [r["AstId"] for r in join_res.structured_content["rows"]] == [a1, a2]

            com_a = srv.registry.call_tool("commit_turn", {"turn_id": tid_a}, principal=alice)
            assert not com_a.is_error, com_a.structured_content
            step_a = com_a.structured_content["step_id"]

            read_inputs = {
                (row[0], row[1], row[2])
                for row in _query_all(
                    database,
                    "SELECT TableName, RowKey, SourceStepId FROM retcon.StepInputs "
                    "WHERE StepId = @sid AND Kind = 'READ'",
                    {"sid": step_a},
                    {"sid": param_types.STRING},
                )
            }
            assert read_inputs == {
                ("Entities", json.dumps([eid]), ent_step_id),
                ("app.Assets", json.dumps([a1]), asset_step_id),
                ("app.Assets", json.dumps([a2]), asset_step_id),
            }
            sql_scopes = {
                (row[0], row[1], row[2])
                for row in _query_all(
                    database,
                    "SELECT TableName, Kind, RowLimit FROM retcon.StepScopes WHERE StepId = @sid",
                    {"sid": step_a},
                    {"sid": param_types.STRING},
                )
            }
            assert sql_scopes == {
                ("Entities", "SQL", 50),
                ("app.Assets", "SQL", 50),
            }

            # 2. Over-limit result (3 rows > MaxRows=2) returns UNBOUNDED_QUERY and records nothing (I11).
            beg_b = srv.registry.call_tool(
                "begin_turn", {"agent_id": agent_id, "run_id": run_id}, principal=alice
            )
            tid_b = beg_b.structured_content["turn_id"]
            over_res = srv.registry.call_tool(
                f"run_{q_limited}", {"turn_id": tid_b, "params": {"eid": eid}}, principal=alice
            )
            assert over_res.is_error is True
            assert over_res.structured_content["error"] == "UNBOUNDED_QUERY"
            assert over_res.structured_content["retryable"] is False
            assert over_res.structured_content["stop"] is False

            com_b = srv.registry.call_tool("commit_turn", {"turn_id": tid_b}, principal=alice)
            assert not com_b.is_error, com_b.structured_content
            step_b = com_b.structured_content["step_id"]
            assert (
                _query_all(
                    database,
                    "SELECT TableName FROM retcon.StepInputs WHERE StepId = @sid AND Kind = 'READ'",
                    {"sid": step_b},
                    {"sid": param_types.STRING},
                )
                == []
            )
            assert (
                _query_all(
                    database,
                    "SELECT TableName FROM retcon.StepScopes WHERE StepId = @sid",
                    {"sid": step_b},
                    {"sid": param_types.STRING},
                )
                == []
            )

            # 3. Quarantining the joined app.Assets source step rejects commit with QUARANTINED (I2).
            beg_c = srv.registry.call_tool(
                "begin_turn", {"agent_id": agent_id, "run_id": run_id}, principal=alice
            )
            tid_c = beg_c.structured_content["turn_id"]
            assert not srv.registry.call_tool(
                f"run_{q_join}", {"turn_id": tid_c, "params": {"eid": eid}}, principal=alice
            ).is_error

            def _quarantine(txn: Any) -> None:
                txn.update(
                    "retcon.AgentSteps",
                    columns=["StepId", "Status", "QuarantinedAt"],
                    values=[[asset_step_id, "QUARANTINED", spanner.COMMIT_TIMESTAMP]],
                )

            database.run_in_transaction(_quarantine)
            com_c = srv.registry.call_tool("commit_turn", {"turn_id": tid_c}, principal=alice)
            assert com_c.is_error is True
            assert com_c.structured_content["error"] == "QUARANTINED"
            assert com_c.structured_content["stop"] is True
    finally:

        def _cleanup_queries(txn: Any) -> None:
            txn.delete(
                "retcon.NamedQueries",
                spanner.KeySet(keys=[[q_join], [q_limited], [q_agg], [q_disabled]]),
            )

        database.run_in_transaction(_cleanup_queries)


@pytest.mark.integration
def test_m11_3_i1_legacy_action_turn_rejected_without_partial_writes() -> None:
    """I1/D34: Legacy OPEN PendingTurns with staged action returns LEGACY_ACTION_TURN on read/write/commit with zero partial writes until abort_turn."""
    project, instance, database_id = _require_spanner_env()
    uid = uuid.uuid4().hex[:8]
    turn_id = str(uuid.uuid4())
    step_id = str(uuid.uuid4())
    handoff_id = str(uuid.uuid4())
    eid = f"m113-ent-{uid}"
    extra_eid = f"m113-extra-{uid}"
    agent_id = f"m113-agent-{uid}"
    run_id = f"m113-run-{uid}"

    legacy_state = json.dumps(
        {
            "handoff": None,
            "read_state": {},
            "staged_ops": [
                {
                    "op": "insert",
                    "table": "Entities",
                    "row": {"EntityId": eid, "Label": "Legacy-Should-Not-Write"},
                },
                {
                    "op": "handoff",
                    "handoff_id": handoff_id,
                    "to_agent": f"m113-target-{uid}",
                    "payload": {"entity_id": eid},
                },
                {
                    "op": "action",
                    "action_id": str(uuid.uuid4()),
                    "action_type": f"m113.legacy.{uid}",
                    "payload": {"entity_id": eid},
                },
            ],
        },
        separators=(",", ":"),
    )

    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(database_id)

    def _seed_legacy_turn(txn: Any) -> None:
        now_rows = list(txn.execute_sql("SELECT CURRENT_TIMESTAMP()"))
        now_ts = normalize_timestamp(now_rows[0][0])
        expires_at = now_ts + datetime.timedelta(seconds=1800)
        txn.insert(
            "retcon.PendingTurns",
            columns=[
                "TurnId",
                "Principal",
                "AgentId",
                "RunId",
                "TurnSeq",
                "Kind",
                "PrevStepId",
                "StepId",
                "Status",
                "State",
                "Version",
                "CreatedAt",
                "UpdatedAt",
                "ExpiresAt",
            ],
            values=[
                [
                    turn_id,
                    DEFAULT_PRINCIPAL,
                    agent_id,
                    run_id,
                    0,
                    "AGENT",
                    None,
                    step_id,
                    "OPEN",
                    legacy_state,
                    0,
                    spanner.COMMIT_TIMESTAMP,
                    spanner.COMMIT_TIMESTAMP,
                    expires_at,
                ]
            ],
        )

    database.run_in_transaction(_seed_legacy_turn)
    try:
        with retcon.Client(project, instance, database_id) as client:
            srv = RetconMCPServer(client)

            for tool_name, args in (
                ("get_Entities", {"turn_id": turn_id, "key": {"EntityId": eid}}),
                (
                    "insert_Entities",
                    {"turn_id": turn_id, "row": {"EntityId": extra_eid, "Label": "Blocked"}},
                ),
                ("commit_turn", {"turn_id": turn_id}),
            ):
                res = srv.registry.call_tool(tool_name, args)
                assert res.is_error is True, f"{tool_name} unexpectedly succeeded"
                assert res.structured_content["error"] == "LEGACY_ACTION_TURN"
                assert res.structured_content["retryable"] is False
                assert res.structured_content["stop"] is True

            # Zero partial writes across lineage, user table, and handoffs.
            assert (
                _query_all(
                    database,
                    "SELECT StepId FROM retcon.AgentSteps WHERE StepId = @sid",
                    {"sid": step_id},
                    {"sid": param_types.STRING},
                )
                == []
            )
            assert (
                _query_all(
                    database,
                    "SELECT EntityId FROM Entities WHERE EntityId IN UNNEST(@eids)",
                    {"eids": [eid, extra_eid]},
                    {"eids": param_types.Array(param_types.STRING)},
                )
                == []
            )
            assert (
                _query_all(
                    database,
                    "SELECT HandoffId FROM retcon.Handoffs WHERE HandoffId = @hid OR StepId = @sid",
                    {"hid": handoff_id, "sid": step_id},
                    {"hid": param_types.STRING, "sid": param_types.STRING},
                )
                == []
            )
            assert (
                _query_all(
                    database,
                    "SELECT TableName FROM retcon.RowWrites WHERE StepId = @sid",
                    {"sid": step_id},
                    {"sid": param_types.STRING},
                )
                == []
            )
            assert (
                _query_all(
                    database,
                    "SELECT TableName FROM retcon.StepInputs WHERE StepId = @sid",
                    {"sid": step_id},
                    {"sid": param_types.STRING},
                )
                == []
            )

            # Row stays OPEN until caller explicitly calls abort_turn.
            assert _query_all(
                database,
                "SELECT Status, State, Version FROM retcon.PendingTurns WHERE TurnId = @tid",
                {"tid": turn_id},
                {"tid": param_types.STRING},
            ) == [["OPEN", legacy_state, 0]]

            aborted = srv.registry.call_tool("abort_turn", {"turn_id": turn_id})
            assert aborted.is_error is False, aborted.structured_content
            assert aborted.structured_content == {"turn_id": turn_id, "aborted": True}

            assert (
                _query_all(
                    database,
                    "SELECT TurnId FROM retcon.PendingTurns WHERE TurnId = @tid",
                    {"tid": turn_id},
                    {"tid": param_types.STRING},
                )
                == []
            )
    finally:

        def _cleanup_turn(txn: Any) -> None:
            txn.delete("retcon.PendingTurns", spanner.KeySet(keys=[[turn_id]]))

        database.run_in_transaction(_cleanup_turn)


@pytest.mark.integration
def test_m13_3_i1_commit_timestamp_marker_real_spanner() -> None:
    """I1/D38: Verify COLUMN_OPTIONS discovery and exact $commit_timestamp equality on Spanner."""
    project, instance, database_id = _require_spanner_env()
    uid = uuid.uuid4().hex[:8]
    tbl = f"M13CommitTs_{uid}"
    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(database_id)

    ddl = (
        f"CREATE TABLE {tbl} ("
        "  ItemId STRING(64) NOT NULL,"
        "  UpdatedAt TIMESTAMP OPTIONS (allow_commit_timestamp = true),"
        "  PlainTs TIMESTAMP,"
        "  Meta JSON,"
        "  RetconStepId STRING(36),"
        "  RetconCommitTs TIMESTAMP OPTIONS (allow_commit_timestamp = true)"
        ") PRIMARY KEY (ItemId)"
    )
    database.update_ddl([ddl]).result(timeout=120)
    try:
        opt_rows = _query_all(
            database,
            "SELECT COLUMN_NAME, OPTION_NAME, OPTION_TYPE, OPTION_VALUE "
            "FROM INFORMATION_SCHEMA.COLUMN_OPTIONS "
            "WHERE TABLE_SCHEMA = '' AND TABLE_NAME = @tbl "
            "ORDER BY COLUMN_NAME",
            {"tbl": tbl},
            {"tbl": param_types.STRING},
        )
        opts_by_key = {(row[0], row[1]): (row[2], row[3]) for row in opt_rows}
        expected = ("BOOL", "TRUE")
        assert opts_by_key.get(("UpdatedAt", "allow_commit_timestamp")) == expected, opt_rows
        assert opts_by_key.get(("RetconCommitTs", "allow_commit_timestamp")) == expected, opt_rows
        assert ("PlainTs", "allow_commit_timestamp") not in opts_by_key, opt_rows

        with retcon.Client(project, instance, database_id) as client:
            table_meta = client.catalog.get_table(tbl)
            assert table_meta.column_map["UpdatedAt"].allow_commit_timestamp is True
            assert table_meta.column_map["PlainTs"].allow_commit_timestamp is False
            assert table_meta.column_map["Meta"].allow_commit_timestamp is False

            srv = RetconMCPServer(client)
            reg = srv.registry

            # 1. Insert with $commit_timestamp marker + identical JSON literal.
            t1 = reg.call_tool("begin_turn", {"agent_id": f"cts-{uid}", "run_id": f"r-{uid}"})
            assert t1.is_error is False
            tid1 = t1.structured_content["turn_id"]

            ins = reg.call_tool(
                f"insert_{tbl}",
                {
                    "turn_id": tid1,
                    "row": {
                        "ItemId": "i1",
                        "UpdatedAt": {"$commit_timestamp": True},
                        "PlainTs": "2026-12-29T10:00:00Z",
                        "Meta": {"$commit_timestamp": True},
                    },
                },
            )
            assert ins.is_error is False, ins.structured_content

            # PendingTurns.State stores the marker, never raw spanner.commit_timestamp().
            state_rows = _query_all(
                database,
                "SELECT State FROM retcon.PendingTurns WHERE TurnId = @tid",
                {"tid": tid1},
                {"tid": param_types.STRING},
            )
            state_raw = state_rows[0][0]
            assert spanner.COMMIT_TIMESTAMP not in state_raw
            staged_row = json.loads(state_raw)["staged_ops"][0]["row"]
            assert staged_row["UpdatedAt"] == {"$commit_timestamp": True}
            assert staged_row["Meta"] == {"$commit_timestamp": True}

            c1 = reg.call_tool("commit_turn", {"turn_id": tid1})
            assert c1.is_error is False, c1.structured_content
            step1 = c1.structured_content["step_id"]
            commit_ts1 = c1.structured_content["commit_ts"]

            row1 = _query_all(
                database,
                f"SELECT UpdatedAt, RetconCommitTs, Meta FROM {tbl} WHERE ItemId = 'i1'",
            )[0]
            step_ts1 = _query_all(
                database,
                "SELECT CommitTs FROM retcon.AgentSteps WHERE StepId = @sid",
                {"sid": step1},
                {"sid": param_types.STRING},
            )[0][0]
            assert normalize_timestamp(row1[0]) == normalize_timestamp(step_ts1)
            assert normalize_timestamp(row1[0]) == normalize_timestamp(row1[1])
            assert format_timestamp_rfc3339_utc(row1[0]) == commit_ts1
            meta_val = (
                json.loads(row1[2].serialize()) if isinstance(row1[2], JsonObject) else row1[2]
            )
            assert meta_val == {"$commit_timestamp": True}

            # 2. Update with $commit_timestamp marker advances UpdatedAt to new commit_ts.
            t2 = reg.call_tool("begin_turn", {"agent_id": f"cts-{uid}", "run_id": f"r-{uid}"})
            tid2 = t2.structured_content["turn_id"]
            upd = reg.call_tool(
                f"update_{tbl}",
                {
                    "turn_id": tid2,
                    "row": {"ItemId": "i1", "UpdatedAt": {"$commit_timestamp": True}},
                },
            )
            assert upd.is_error is False, upd.structured_content
            c2 = reg.call_tool("commit_turn", {"turn_id": tid2})
            assert c2.is_error is False, c2.structured_content
            row2 = _query_all(
                database,
                f"SELECT UpdatedAt, RetconCommitTs FROM {tbl} WHERE ItemId = 'i1'",
            )[0]
            assert normalize_timestamp(row2[0]) == normalize_timestamp(row2[1])
            assert format_timestamp_rfc3339_utc(row2[0]) == c2.structured_content["commit_ts"]
            assert normalize_timestamp(row2[0]) > normalize_timestamp(row1[0])

            # 3. Rejections: ordinary timestamp, tracking col, raw sentinel, and where predicate.
            t3 = reg.call_tool("begin_turn", {"agent_id": f"cts-{uid}", "run_id": f"r-{uid}"})
            tid3 = t3.structured_content["turn_id"]
            for tool, args in (
                (
                    f"update_{tbl}",
                    {
                        "turn_id": tid3,
                        "row": {"ItemId": "i1", "PlainTs": {"$commit_timestamp": True}},
                    },
                ),
                (
                    f"update_{tbl}",
                    {
                        "turn_id": tid3,
                        "row": {"ItemId": "i1", "RetconCommitTs": {"$commit_timestamp": True}},
                    },
                ),
                (
                    f"update_{tbl}",
                    {
                        "turn_id": tid3,
                        "row": {"ItemId": "i1", "UpdatedAt": spanner.COMMIT_TIMESTAMP},
                    },
                ),
                (
                    f"query_{tbl}",
                    {"turn_id": tid3, "where": {"UpdatedAt": {"$commit_timestamp": True}}},
                ),
            ):
                bad = reg.call_tool(tool, args)
                assert bad.is_error is True, (tool, args)
                assert bad.structured_content["error"] == "INVALID_ARGUMENT", bad.structured_content
            reg.call_tool("abort_turn", {"turn_id": tid3})
    finally:
        database.update_ddl([f"DROP TABLE {tbl}"]).result(timeout=120)
