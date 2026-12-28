"""M8.1 End-to-End tests for the Retcon Spanner MCP server (I1, I2, I3, I6, I10, I11, I12).

Drives a live `retcon-mcp` HTTP server process (`--transport http`) and a local Go
coordinator (`ControlPlaneStack`) against a real Cloud Spanner database:
- Multi-turn MCP reads, writes, filtered aggregates (I11), and escrowed actions (I1, I10)
- Mid-turn pause between MCP tool calls with no open Spanner transaction (I3)
- Live containment rejecting the mid-turn `commit_turn` with a structured QUARANTINED
  tool error and zero leaked rows (I2)
- Dry-run preview (I12) and surgical undo restoring poisoned rows while leaving healthy
  MCP traffic untouched (I6)
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest
from conftest import SpannerEnv

from retcon_e2e import ControlPlaneStack


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _query_one(
    database: Any,
    sql: str,
    params: dict[str, Any],
    param_types: dict[str, Any],
) -> Any:
    with database.snapshot() as snap:
        rows = list(snap.execute_sql(sql, params=params, param_types=param_types))
    return rows[0] if rows else None


class _StreamableHTTPMCPClient:
    """Minimal MCP Streamable HTTP JSON-RPC client using httpx."""

    def __init__(self, endpoint_url: str) -> None:
        self._url = endpoint_url
        self._http = httpx.Client(timeout=30.0)
        self._session_id: str | None = None
        self._next_id = 0

    def close(self) -> None:
        self._http.close()

    def _headers(self) -> dict[str, str]:
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if self._session_id:
            headers["Mcp-Session-Id"] = self._session_id
        return headers

    def _decode_response(self, resp: httpx.Response) -> dict[str, Any]:
        assert resp.status_code == 200, f"MCP HTTP {resp.status_code}: {resp.text}"
        sid = resp.headers.get("mcp-session-id")
        if sid:
            self._session_id = sid

        ctype = resp.headers.get("content-type", "")
        if "text/event-stream" in ctype:
            last_msg: dict[str, Any] | None = None
            for line in resp.text.splitlines():
                if line.startswith("data:"):
                    raw = line[5:].strip()
                    if raw:
                        last_msg = json.loads(raw)
            assert last_msg is not None, f"Empty SSE response from MCP server: {resp.text!r}"
            return last_msg
        return resp.json()

    def initialize(self) -> dict[str, Any]:
        self._next_id += 1
        resp = self._http.post(
            self._url,
            headers=self._headers(),
            json={
                "jsonrpc": "2.0",
                "id": self._next_id,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {"name": "retcon-e2e", "version": "0.1.0"},
                },
            },
        )
        msg = self._decode_response(resp)
        assert "result" in msg, f"initialize error: {msg}"

        notif = self._http.post(
            self._url,
            headers=self._headers(),
            json={"jsonrpc": "2.0", "method": "notifications/initialized"},
        )
        assert notif.status_code in (200, 202, 204), f"initialized notif failed: {notif.text}"
        return msg["result"]

    def list_tools(self) -> list[dict[str, Any]]:
        self._next_id += 1
        resp = self._http.post(
            self._url,
            headers=self._headers(),
            json={"jsonrpc": "2.0", "id": self._next_id, "method": "tools/list", "params": {}},
        )
        msg = self._decode_response(resp)
        assert "result" in msg, f"tools/list error: {msg}"
        return msg["result"]["tools"]

    def call_tool(self, name: str, arguments: dict[str, Any]) -> tuple[bool, dict[str, Any]]:
        self._next_id += 1
        resp = self._http.post(
            self._url,
            headers=self._headers(),
            json={
                "jsonrpc": "2.0",
                "id": self._next_id,
                "method": "tools/call",
                "params": {"name": name, "arguments": arguments},
            },
        )
        msg = self._decode_response(resp)
        assert "result" in msg, f"tools/call({name}) JSON-RPC error: {msg}"
        result = msg["result"]
        is_error = bool(result.get("isError", False))
        text = result["content"][0]["text"]
        return is_error, json.loads(text)


def _start_mcp_process(spanner_env: SpannerEnv) -> tuple[subprocess.Popen[str], str]:
    port = _free_port()
    mcp_dir = _repo_root() / "mcp"
    env = dict(os.environ)
    env["RETCON_SPANNER_PROJECT"] = spanner_env.project
    env["RETCON_SPANNER_INSTANCE"] = spanner_env.instance
    env["RETCON_DATABASE"] = spanner_env.database

    proc = subprocess.Popen(
        [
            "uv",
            "run",
            "--project",
            str(mcp_dir),
            "retcon-mcp",
            "--transport",
            "http",
            "--auth-mode",
            "none",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
        ],
        cwd=mcp_dir,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )

    base_url = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + 30.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out = proc.stdout.read() if proc.stdout else ""
            raise RuntimeError(f"retcon-mcp exited early (rc={proc.returncode}):\n{out}")
        try:
            resp = httpx.get(f"{base_url}/health", timeout=1.0)
            if resp.status_code == 200 and resp.json() == {"status": "ok"}:
                return proc, base_url
        except httpx.HTTPError:
            pass
        time.sleep(0.15)

    proc.terminate()
    out = proc.stdout.read() if proc.stdout else ""
    raise TimeoutError(f"retcon-mcp did not become healthy within 30s:\n{out}")


def _stop_process(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=8.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=3.0)


@pytest.mark.integration
def test_m8_1_i1_i2_i3_i6_i10_i11_i12_mcp_containment_and_surgical_undo(
    spanner_env: SpannerEnv,
) -> None:
    """I1, I2, I3, I6, I10, I11, I12: Full MCP server + coordinator containment, commit-gate rejection, and surgical undo."""
    from google.cloud import spanner

    uid = uuid.uuid4().hex[:8]
    poison_eid = f"e-mcp-poison-{uid}"
    healthy_eid = f"e-mcp-healthy-{uid}"
    poison_rid = f"r-mcp-poison-{uid}"
    rejected_rid = f"r-mcp-rejected-{uid}"
    action_type = f"mcp.refund.{uid}"

    sp_client = spanner.Client(project=spanner_env.project)
    database = sp_client.instance(spanner_env.instance).database(spanner_env.database)

    # Seed an escrow policy before starting retcon-mcp so it appears in request_action enum.
    def _seed_policy(txn: Any) -> None:
        txn.insert_or_update(
            "retcon.EscrowPolicies",
            columns=["ActionType", "RiskTier", "HoldSeconds"],
            values=[[action_type, "HIGH", 900]],
        )

    database.run_in_transaction(_seed_policy)

    mcp_proc, mcp_base_url = _start_mcp_process(spanner_env)
    mcp_client = _StreamableHTTPMCPClient(f"{mcp_base_url}/mcp")
    try:
        mcp_client.initialize()
        tools = {t["name"]: t for t in mcp_client.list_tools()}
        assert "begin_turn" in tools
        assert "get_Entities" in tools
        assert (
            action_type
            in tools["request_action"]["inputSchema"]["properties"]["action_type"]["enum"]
        )
        assert not any("sql" in name.lower() for name in tools)

        # 1. Seed base rows via MCP IMPORT turn
        err, t_imp = mcp_client.call_tool(
            "begin_turn",
            {"agent_id": f"mcp-imp-{uid}", "run_id": f"run-{uid}", "kind": "IMPORT"},
        )
        assert not err
        tid_imp = t_imp["turn_id"]
        for eid, notes in ((poison_eid, "Base poison"), (healthy_eid, "Base healthy")):
            err, _ = mcp_client.call_tool(
                "insert_Entities",
                {
                    "turn_id": tid_imp,
                    "row": {
                        "EntityId": eid,
                        "Label": f"Label {eid}",
                        "AttrA": f"{eid}@example.com",
                        "AttrB": "NORMAL",
                        "Notes": notes,
                    },
                },
            )
            assert not err
        err, _ = mcp_client.call_tool("commit_turn", {"turn_id": tid_imp})
        assert not err

        # 2. Poison step via MCP: updates poison_eid, inserts poison_rid, requests escrowed action
        err, t_poison = mcp_client.call_tool(
            "begin_turn",
            {"agent_id": f"mcp-poison-{uid}", "run_id": f"run-{uid}"},
        )
        assert not err
        tid_p = t_poison["turn_id"]
        err, got_p = mcp_client.call_tool(
            "get_Entities", {"turn_id": tid_p, "key": {"EntityId": poison_eid}}
        )
        assert not err and got_p["found"] is True

        # Verify I11 unbounded aggregate rejection on live server
        err, bad_agg = mcp_client.call_tool(
            "aggregate_Records", {"turn_id": tid_p, "op": "COUNT", "where": {}}
        )
        assert err and bad_agg["error"] == "UNBOUNDED_QUERY"

        err, _ = mcp_client.call_tool(
            "update_Entities",
            {
                "turn_id": tid_p,
                "row": {"EntityId": poison_eid, "AttrB": "VIP", "Notes": "Poisoned via MCP"},
            },
        )
        assert not err
        err, _ = mcp_client.call_tool(
            "insert_Records",
            {
                "turn_id": tid_p,
                "row": {
                    "RecordId": poison_rid,
                    "EntityId": poison_eid,
                    "Amount": 999,
                    "Score": 1,
                    "State": "POISON",
                    "Body": "Inserted by poisoned MCP turn",
                },
            },
        )
        assert not err
        err, act_res = mcp_client.call_tool(
            "request_action",
            {
                "turn_id": tid_p,
                "action_type": action_type,
                "payload": {"entity_id": poison_eid, "amount": 999},
            },
        )
        assert not err and act_res["hold_seconds"] == 900
        poison_action_id = act_res["action_id"]

        err, com_p = mcp_client.call_tool("commit_turn", {"turn_id": tid_p})
        assert not err
        poison_step_id = com_p["step_id"]

        # 3. Unrelated healthy MCP turn updates healthy_eid
        err, t_healthy = mcp_client.call_tool(
            "begin_turn",
            {"agent_id": f"mcp-healthy-{uid}", "run_id": f"run-healthy-{uid}"},
        )
        assert not err
        tid_h = t_healthy["turn_id"]
        err, _ = mcp_client.call_tool(
            "get_Entities", {"turn_id": tid_h, "key": {"EntityId": healthy_eid}}
        )
        assert not err
        err, _ = mcp_client.call_tool(
            "update_Entities",
            {"turn_id": tid_h, "row": {"EntityId": healthy_eid, "Notes": "Healthy update"}},
        )
        assert not err
        err, com_h = mcp_client.call_tool("commit_turn", {"turn_id": tid_h})
        assert not err
        healthy_step_id = com_h["step_id"]

        # 4. Downstream MCP agent starts a turn, reads poisoned row, and pauses between tool calls (I3)
        err, t_down = mcp_client.call_tool(
            "begin_turn",
            {"agent_id": f"mcp-down-{uid}", "run_id": f"run-{uid}"},
        )
        assert not err
        tid_d = t_down["turn_id"]
        err, read_p = mcp_client.call_tool(
            "get_Entities", {"turn_id": tid_d, "key": {"EntityId": poison_eid}}
        )
        assert not err and read_p["row"]["AttrB"] == "VIP"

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
            # Confirm preview wrote nothing (row is still poisoned, no incident created)
            still_poison = _query_one(
                database,
                "SELECT AttrB FROM Entities WHERE EntityId = @eid",
                {"eid": poison_eid},
                {"eid": spanner.param_types.STRING},
            )
            assert still_poison == ["VIP"]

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
            assert flag_resp.status_code == 200, f"{flag_resp.text}\n{stack.dump_logs()}"
            inc = flag_resp.json()
            assert inc["phase"] == "CONTAINED"
            incident_id = inc["incident_id"]

            # 5. Downstream MCP agent stages write and calls commit_turn -> MUST be rejected (I2)
            err, _ = mcp_client.call_tool(
                "insert_Records",
                {
                    "turn_id": tid_d,
                    "row": {
                        "RecordId": rejected_rid,
                        "EntityId": poison_eid,
                        "Amount": 50,
                        "Score": 0,
                        "State": "REJECTED",
                        "Body": "Must never commit",
                    },
                },
            )
            assert not err

            is_err, com_d = mcp_client.call_tool("commit_turn", {"turn_id": tid_d})
            assert is_err is True, f"Expected QUARANTINED error, got: {com_d}"
            assert com_d["error"] == "QUARANTINED"
            assert com_d["retryable"] is False
            assert com_d["stop"] is True

            # Verify rejected row never leaked to Spanner
            leaked = _query_one(
                database,
                "SELECT RecordId FROM Records WHERE RecordId = @rid",
                {"rid": rejected_rid},
                {"rid": spanner.param_types.STRING},
            )
            assert leaked is None

            # Verify escrowed action from poisoned step was cancelled by containment
            act_row = _query_one(
                database,
                "SELECT Status FROM retcon.Actions WHERE ActionId = @aid",
                {"aid": poison_action_id},
                {"aid": spanner.param_types.STRING},
            )
            assert act_row == ["CANCELLED"]

            # 6. Resolve incident -> surgical undo restores poison_eid and deletes poison_rid (I6)
            res_resp = httpx.post(
                f"{coord_url}/v1/incidents/{incident_id}/resolve",
                timeout=30.0,
            )
            assert res_resp.status_code == 200, f"{res_resp.text}\n{stack.dump_logs()}"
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
        mcp_client.close()
        _stop_process(mcp_proc)
