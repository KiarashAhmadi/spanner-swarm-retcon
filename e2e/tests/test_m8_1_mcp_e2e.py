"""M8.1 End-to-End tests for the Retcon Spanner MCP server (I1, I2, I3, I6, I10, I11, I12).

Drives a live `retcon-mcp` HTTP server process (`ManagedMCPServer`) and a local Go
coordinator (`ControlPlaneStack`) against a real Cloud Spanner database:
- Multi-turn MCP reads, writes, filtered aggregates (I11), and lineage (I1, I10)
- Mid-turn pause between MCP tool calls with no open Spanner transaction (I3)
- Live containment rejecting the mid-turn `commit_turn` with a structured QUARANTINED
  tool error and zero leaked rows (I2)
- Dry-run preview (I12) and surgical undo restoring poisoned rows while leaving healthy
  MCP traffic untouched (I6)

Also includes offline M13.2 tests for the reusable ``ManagedMCPServer`` launcher and
manifest-backed ``retcon.NamedQueries`` loading/seeding/parity helpers.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest
from conftest import SpannerEnv

from retcon_e2e import (
    ControlPlaneStack,
    ManagedMCPServer,
    load_manifest_named_queries,
    seed_named_queries_from_manifest,
    verify_mcp_named_query_tools,
    verify_named_queries_parity,
)
from retcon_e2e.mcp_client import (
    AUTH_MODE_NONE,
    MCPClientError,
    MCPQuarantinedError,
    SyncStreamableHTTPMCPClient,
)

_FIXTURE_MANIFEST_PATH = (
    Path(__file__).resolve().parents[1] / "schemas" / "named_queries_fixture.yaml"
)
_FIXTURE_DATABASE_ID = "generic-fixture"
_FIXTURE_QUERY_NAMES: tuple[str, ...] = ("fixture_entity_attr", "fixture_entity_links")


def _query_one(
    database: Any,
    sql: str,
    params: dict[str, Any],
    param_types: dict[str, Any],
) -> Any:
    with database.snapshot() as snap:
        rows = list(snap.execute_sql(sql, params=params, param_types=param_types))
    return rows[0] if rows else None


class _FakeNamedQueriesDB:
    """In-memory Spanner database double supporting ``retcon.NamedQueries`` upsert/read."""

    def __init__(self) -> None:
        self.rows: dict[str, list[Any]] = {}

    def run_in_transaction(self, fn: Any) -> None:
        class _Txn:
            def __init__(self, store: dict[str, list[Any]]) -> None:
                self._store = store

            def insert_or_update(
                self,
                table: str,
                *,
                columns: list[str],
                values: list[list[Any]],
            ) -> None:
                assert table == "retcon.NamedQueries"
                assert columns == [
                    "QueryName",
                    "Description",
                    "Statement",
                    "Params",
                    "Sources",
                    "MaxRows",
                    "Enabled",
                ]
                for row in values:
                    self._store[str(row[0])] = list(row)

        fn(_Txn(self.rows))

    @contextmanager
    def snapshot(self) -> Iterator[Any]:
        rows = self.rows

        class _Snap:
            def execute_sql(
                self,
                _sql: str,
                *,
                params: dict[str, Any],
                param_types: dict[str, Any],
            ) -> list[list[Any]]:
                assert "names" in param_types
                return [list(rows[name]) for name in params["names"] if name in rows]

        yield _Snap()


def test_m13_2_i1_i11_manifest_named_queries_load_seed_and_parity(tmp_path: Path) -> None:
    """I1, I11: Manifest parser loads bounded named queries with explicit inputs and checks parity."""
    assert _FIXTURE_MANIFEST_PATH.is_file()

    all_queries = {
        q.name: q
        for q in load_manifest_named_queries(
            manifest_path=_FIXTURE_MANIFEST_PATH,
            database_id=_FIXTURE_DATABASE_ID,
        )
    }
    assert "entity_links" in all_queries
    assert "fixture_sidecar_items" in all_queries
    assert set(_FIXTURE_QUERY_NAMES).issubset(all_queries)

    selected = load_manifest_named_queries(
        manifest_path=_FIXTURE_MANIFEST_PATH,
        database_id=_FIXTURE_DATABASE_ID,
        query_names=_FIXTURE_QUERY_NAMES,
    )
    assert [q.name for q in selected] == list(_FIXTURE_QUERY_NAMES)
    attr, links = selected

    assert attr.max_rows == 1
    assert attr.enabled is True
    assert attr.params == [{"name": "eid", "type": "STRING", "required": True}]
    assert attr.sources == [{"table": "Entities", "key": ["EntityId"], "step": "RetconStepId"}]

    assert links.max_rows == 200
    assert links.enabled is True
    assert "GRAPH EntityGraph" in links.statement
    assert "LinkedTo" in links.statement
    assert links.params == [
        {"name": "eid", "type": "STRING", "required": True},
        {"name": "rel", "type": "STRING", "required": True},
    ]
    assert links.sources == [
        {"table": "Entities", "key": ["SrcEntityId"], "step": "SrcStepId"},
        {"table": "EntityLinks", "key": ["SrcEntityId", "DstEntityId"], "step": "LinkStepId"},
        {"table": "Entities", "key": ["DstEntityId"], "step": "DstStepId"},
    ]

    sidecar = all_queries["fixture_sidecar_items"]
    assert sidecar.max_rows == 50
    assert sidecar.enabled is True
    assert sidecar.params == [{"name": "tag", "type": "STRING", "required": False}]
    assert sidecar.sources == [{"table": "SidecarItems", "key": ["ItemId"]}]

    # Explicit manifest_path and database_id are required (no implicit defaults).
    with pytest.raises(TypeError):
        load_manifest_named_queries(database_id=_FIXTURE_DATABASE_ID)  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        load_manifest_named_queries(manifest_path=_FIXTURE_MANIFEST_PATH)  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        load_manifest_named_queries(
            manifest_path=None,  # type: ignore[arg-type]
            database_id=_FIXTURE_DATABASE_ID,
        )
    with pytest.raises(ValueError, match="manifest_path"):
        load_manifest_named_queries(manifest_path=Path("   "), database_id=_FIXTURE_DATABASE_ID)
    with pytest.raises(ValueError, match="database_id"):
        load_manifest_named_queries(manifest_path=_FIXTURE_MANIFEST_PATH, database_id=" ")

    with pytest.raises(ValueError, match="Missing named query"):
        load_manifest_named_queries(
            manifest_path=_FIXTURE_MANIFEST_PATH,
            database_id=_FIXTURE_DATABASE_ID,
            query_names=("fixture_entity_attr", "does_not_exist"),
        )
    with pytest.raises(ValueError, match="Duplicate requested"):
        load_manifest_named_queries(
            manifest_path=_FIXTURE_MANIFEST_PATH,
            database_id=_FIXTURE_DATABASE_ID,
            query_names=("fixture_entity_attr", "fixture_entity_attr"),
        )
    with pytest.raises(ValueError, match="Expected exactly 1 database"):
        load_manifest_named_queries(
            manifest_path=_FIXTURE_MANIFEST_PATH,
            database_id="no-such-db",
        )

    bad_manifest = tmp_path / "bad.yaml"
    bad_manifest.write_text(
        "apiVersion: retcon.dev/v1\n"
        "databases:\n"
        "  - id: generic-fixture\n"
        "    queries:\n"
        "      - {name: q_unbounded, sql: 'SELECT 1', max_rows: 1001, "
        "sources: [{table: Entities, key: [EntityId], step: RetconStepId}]}\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="max_rows"):
        load_manifest_named_queries(manifest_path=bad_manifest, database_id=_FIXTURE_DATABASE_ID)

    bad_manifest.write_text(
        "apiVersion: retcon.dev/v1\n"
        "databases:\n"
        "  - id: generic-fixture\n"
        "    queries:\n"
        "      - {name: q_no_sources, sql: 'SELECT 1', sources: []}\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="sources must be a non-empty list"):
        load_manifest_named_queries(manifest_path=bad_manifest, database_id=_FIXTURE_DATABASE_ID)

    fake_db = _FakeNamedQueriesDB()
    with pytest.raises(TypeError):
        seed_named_queries_from_manifest(fake_db, query_names=_FIXTURE_QUERY_NAMES)  # type: ignore[call-arg]
    seeded = seed_named_queries_from_manifest(
        fake_db,
        manifest_path=_FIXTURE_MANIFEST_PATH,
        database_id=_FIXTURE_DATABASE_ID,
        query_names=_FIXTURE_QUERY_NAMES,
    )
    assert [q.name for q in seeded] == list(_FIXTURE_QUERY_NAMES)
    assert set(fake_db.rows) == set(_FIXTURE_QUERY_NAMES)

    fake_db.rows["fixture_entity_attr"][5] = 999
    with pytest.raises(AssertionError, match="MaxRows mismatch"):
        verify_named_queries_parity(fake_db, seeded)

    matching_tools = [
        {
            "name": "run_fixture_entity_attr",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "turn_id": {"type": "string"},
                    "params": {
                        "type": "object",
                        "properties": {"eid": {"type": "string"}},
                        "required": ["eid"],
                    },
                },
                "required": ["turn_id", "params"],
            },
        },
        {
            "name": "run_fixture_entity_links",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "turn_id": {"type": "string"},
                    "params": {
                        "type": "object",
                        "properties": {"eid": {"type": "string"}, "rel": {"type": "string"}},
                        "required": ["eid", "rel"],
                    },
                },
                "required": ["turn_id", "params"],
            },
        },
    ]
    verify_mcp_named_query_tools(matching_tools, seeded)
    with pytest.raises(AssertionError, match="run_fixture_entity_links"):
        verify_mcp_named_query_tools(matching_tools[:1], seeded)

    sidecar_tool = [
        {
            "name": "run_fixture_sidecar_items",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "turn_id": {"type": "string"},
                    "params": {
                        "type": "object",
                        "properties": {"tag": {"type": "string"}},
                    },
                },
                "required": ["turn_id"],
            },
        }
    ]
    verify_mcp_named_query_tools(sidecar_tool, [sidecar])


def test_m13_2_i13_managed_mcp_server_loopback_and_env_isolation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """I13: ManagedMCPServer confines auth-disabled test mode to loopback and clears auth env."""
    monkeypatch.setenv("RETCON_MCP_AGENT_BINDINGS", "{not-json")
    monkeypatch.setenv("RETCON_MCP_AUTH_MODE", "cloud-run")
    monkeypatch.setenv("VIRTUAL_ENV", "/tmp/other-venv")

    srv = ManagedMCPServer(
        project="proj",
        instance="inst",
        database="rt_temp",
        turn_ttl_seconds=120,
    )
    cmd = srv.build_command(18080)
    assert srv.HOST == "127.0.0.1"
    assert "0.0.0.0" not in cmd
    assert cmd[cmd.index("--transport") + 1] == "http"
    assert cmd[cmd.index("--auth-mode") + 1] == "none"
    assert cmd[cmd.index("--host") + 1] == "127.0.0.1"
    assert cmd[cmd.index("--port") + 1] == "18080"
    assert cmd[cmd.index("--turn-ttl-seconds") + 1] == "120"

    env = srv.build_env()
    assert env["RETCON_SPANNER_PROJECT"] == "proj"
    assert env["RETCON_SPANNER_INSTANCE"] == "inst"
    assert env["RETCON_DATABASE"] == "rt_temp"
    assert "RETCON_MCP_AGENT_BINDINGS" not in env
    assert "RETCON_MCP_AUTH_MODE" not in env
    assert "VIRTUAL_ENV" not in env

    with pytest.raises(ValueError, match="non-empty"):
        ManagedMCPServer(project="", instance="inst", database="rt_temp")
    with pytest.raises(ValueError, match="positive int"):
        ManagedMCPServer(project="proj", instance="inst", database="rt_temp", turn_ttl_seconds=0)


@pytest.mark.integration
def test_m8_1_i1_i2_i3_i6_i10_i11_i12_mcp_containment_and_surgical_undo(
    spanner_env: SpannerEnv,
    mcp_server: ManagedMCPServer,
) -> None:
    """I1, I2, I3, I6, I10, I11, I12: Full MCP server + coordinator containment, commit-gate rejection, and surgical undo."""
    from google.cloud import spanner

    uid = uuid.uuid4().hex[:8]
    poison_eid = f"e-mcp-poison-{uid}"
    healthy_eid = f"e-mcp-healthy-{uid}"
    poison_rid = f"r-mcp-poison-{uid}"
    rejected_rid = f"r-mcp-rejected-{uid}"

    sp_client = spanner.Client(project=spanner_env.project)
    database = sp_client.instance(spanner_env.instance).database(spanner_env.database)

    try:
        with SyncStreamableHTTPMCPClient(
            mcp_server.base_url,
            auth_mode=AUTH_MODE_NONE,
        ) as mcp_client:
            init_res = mcp_client.initialize()
            assert isinstance(init_res, dict)
            assert "protocolVersion" in init_res or "serverInfo" in init_res

            tool_names = {t["name"] for t in mcp_client.list_tools()}
            assert "begin_turn" in tool_names
            assert "get_Entities" in tool_names
            assert "request_action" not in tool_names
            assert not any("sql" in name.lower() for name in tool_names)

            # 1. Seed base rows via MCP IMPORT turn
            t_imp = mcp_client.begin_turn(
                agent_id=f"mcp-imp-{uid}",
                run_id=f"run-{uid}",
                kind="IMPORT",
            )
            tid_imp = t_imp["turn_id"]
            for eid, notes in ((poison_eid, "Base poison"), (healthy_eid, "Base healthy")):
                mcp_client.insert_row(
                    tid_imp,
                    "Entities",
                    {
                        "EntityId": eid,
                        "Label": f"Label {eid}",
                        "AttrA": f"{eid}@example.com",
                        "AttrB": "NORMAL",
                        "Notes": notes,
                    },
                )
            mcp_client.commit_turn(tid_imp)

            # 2. Poison step via MCP: updates poison_eid and inserts poison_rid
            t_poison = mcp_client.begin_turn(agent_id=f"mcp-poison-{uid}", run_id=f"run-{uid}")
            tid_p = t_poison["turn_id"]
            got_p = mcp_client.get_row(tid_p, "Entities", {"EntityId": poison_eid})
            assert got_p is not None

            # Verify I11 unbounded aggregate rejection on live server
            with pytest.raises(MCPClientError) as agg_exc:
                mcp_client.aggregate_rows(tid_p, "Records", "COUNT", where={})
            assert agg_exc.value.code == "UNBOUNDED_QUERY"
            assert agg_exc.value.retryable is False
            assert agg_exc.value.stop is False

            mcp_client.update_row(
                tid_p,
                "Entities",
                {"EntityId": poison_eid, "AttrB": "ELEVATED", "Notes": "Poisoned via MCP"},
            )
            mcp_client.insert_row(
                tid_p,
                "Records",
                {
                    "RecordId": poison_rid,
                    "EntityId": poison_eid,
                    "Amount": 999,
                    "Score": 1,
                    "State": "POISON",
                    "Body": "Inserted by poisoned MCP turn",
                },
            )
            com_p = mcp_client.commit_turn(tid_p)
            poison_step_id = com_p["step_id"]

            # 3. Unrelated healthy MCP turn updates healthy_eid
            t_healthy = mcp_client.begin_turn(
                agent_id=f"mcp-healthy-{uid}",
                run_id=f"run-healthy-{uid}",
            )
            tid_h = t_healthy["turn_id"]
            assert mcp_client.get_row(tid_h, "Entities", {"EntityId": healthy_eid}) is not None
            mcp_client.update_row(
                tid_h,
                "Entities",
                {"EntityId": healthy_eid, "Notes": "Healthy update"},
            )
            com_h = mcp_client.commit_turn(tid_h)
            healthy_step_id = com_h["step_id"]

            # 4. Downstream MCP agent reads poisoned row and pauses between tool calls (I3)
            t_down = mcp_client.begin_turn(agent_id=f"mcp-down-{uid}", run_id=f"run-{uid}")
            tid_d = t_down["turn_id"]
            read_p = mcp_client.get_row(tid_d, "Entities", {"EntityId": poison_eid})
            assert read_p is not None and read_p["AttrB"] == "ELEVATED"

            with ControlPlaneStack(
                project=spanner_env.project,
                instance=spanner_env.instance,
                database=spanner_env.database,
            ) as stack:
                coord_url = stack.start_coordinator()

                # Dry-run preview before containment writes nothing (I12)
                prev_resp = httpx.post(
                    f"{coord_url}/v1/preview",
                    json={"step_id": poison_step_id},
                    timeout=30.0,
                )
                assert prev_resp.status_code == 200, prev_resp.text
                assert prev_resp.json()["steps"] == [poison_step_id]
                still_poison = _query_one(
                    database,
                    "SELECT AttrB FROM Entities WHERE EntityId = @eid",
                    {"eid": poison_eid},
                    {"eid": spanner.param_types.STRING},
                )
                assert still_poison == ["ELEVATED"]

                # Flag and contain poison_step_id while downstream MCP turn is paused mid-turn
                flag_resp = httpx.post(
                    f"{coord_url}/v1/incidents",
                    json={
                        "step_id": poison_step_id,
                        "reason": "M8.1 MCP containment test",
                        "flagged_by": "test-m8-1",
                    },
                    timeout=30.0,
                )
                assert flag_resp.status_code == 200, (
                    f"{flag_resp.text}\n{stack.dump_logs()}\n{mcp_server.dump_logs()}"
                )
                inc = flag_resp.json()
                assert inc["phase"] == "CONTAINED"
                incident_id = inc["incident_id"]

                # 5. Downstream MCP agent stages write and calls commit_turn -> MUST reject (I2)
                mcp_client.insert_row(
                    tid_d,
                    "Records",
                    {
                        "RecordId": rejected_rid,
                        "EntityId": poison_eid,
                        "Amount": 50,
                        "Score": 0,
                        "State": "REJECTED",
                        "Body": "Must never commit",
                    },
                )

                with pytest.raises(MCPQuarantinedError) as com_exc:
                    mcp_client.commit_turn(tid_d)
                assert com_exc.value.code == "QUARANTINED"
                assert com_exc.value.retryable is False
                assert com_exc.value.stop is True

                # Verify rejected row never leaked to Spanner
                leaked = _query_one(
                    database,
                    "SELECT RecordId FROM Records WHERE RecordId = @rid",
                    {"rid": rejected_rid},
                    {"rid": spanner.param_types.STRING},
                )
                assert leaked is None

                # 6. Resolve incident -> surgical undo restores poison_eid, deletes poison_rid (I6)
                res_resp = httpx.post(
                    f"{coord_url}/v1/incidents/{incident_id}/resolve",
                    timeout=30.0,
                )
                assert res_resp.status_code == 200, (
                    f"{res_resp.text}\n{stack.dump_logs()}\n{mcp_server.dump_logs()}"
                )
                assert res_resp.json()["phase"] == "RESOLVED"

        # Assert poison_eid restored to base
        restored_row = _query_one(
            database,
            "SELECT AttrB, Notes FROM Entities WHERE EntityId = @eid",
            {"eid": poison_eid},
            {"eid": spanner.param_types.STRING},
        )
        assert restored_row == ["NORMAL", "Base poison"]

        # Assert poison_rid deleted
        deleted_rec = _query_one(
            database,
            "SELECT RecordId FROM Records WHERE RecordId = @rid",
            {"rid": poison_rid},
            {"rid": spanner.param_types.STRING},
        )
        assert deleted_rec is None

        # Assert healthy entity and healthy step untouched (I6)
        healthy_row = _query_one(
            database,
            "SELECT AttrB, Notes FROM Entities WHERE EntityId = @eid",
            {"eid": healthy_eid},
            {"eid": spanner.param_types.STRING},
        )
        assert healthy_row == ["NORMAL", "Healthy update"]
        healthy_step = _query_one(
            database,
            "SELECT Status FROM retcon.AgentSteps WHERE StepId = @sid",
            {"sid": healthy_step_id},
            {"sid": spanner.param_types.STRING},
        )
        assert healthy_step == ["CLEAN"]
    finally:
        sp_client.close()
