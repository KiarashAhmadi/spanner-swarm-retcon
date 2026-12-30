"""M11.6 End-to-End recovery verification without external actions or the Dispatcher.

Exercises the full post-M11 (D34/D35) and post-M13 (D38) recovery lifecycle against a
fresh, self-contained temporary Cloud Spanner database running `coordinator` and
`retcon-mcp` (no dispatcher, no detector, no external sink configuration,
no `retcon-sdk` imports):
- Fresh `0001_retcon_core.sql` + `controlplane/internal/testdb/testdata/generic_fixture.sql`
  schema with no legacy action tables/queue (`retcon.Actions`, `retcon.EscrowPolicies`,
  `retcon_ActionQueue`) while preserving `retcon.Handoffs` and `retcon_HandoffQueue`.
- MCP tool-surface sanity confirming no external-action or escrow tools are exposed.
- Atomic handoff and row lineage capture (I1).
- Dry-run blast-radius preview with zero mutations and no action fields (I12).
- Causal containment quarantining only the poisoned cone, cancelling pending internal
  handoffs and draining `retcon_HandoffQueue` while preserving healthy steps and queued
  healthy handoffs (I4, I5, I6).
- Mid-thought commit-gate rejection of a paused turn via `MCPQuarantinedError` (I2).
- Removal of legacy `/v1/actions` HTTP routes (404).
- Surgical MVCC resolution: deleting poisoned inserts, 3-way merging disjoint edits,
  opening an `OVERLAP` review item without overwriting concurrent human edits, and
  resolving the review with `keep_current` (I6, I7).
- Idempotent healing replay re-queueing only eligible outside-originated handoffs
  consumed inside the cone (excluding the root and cone-internal handoffs).

Invariants covered: I1, I2, I4, I5, I6, I7, I12.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest

from retcon_e2e import ControlPlaneStack, ManagedMCPServer
from retcon_e2e.mcp_client import (
    AUTH_MODE_NONE,
    MCPQuarantinedError,
    SyncStreamableHTTPMCPClient,
)


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _require_env(name: str) -> str:
    val = os.environ.get(name, "").strip()
    if not val:
        pytest.fail(f"Missing required environment variable {name} for M11.6 E2E test.")
    return val


def _encode_row_key(parts: list[str]) -> str:
    return json.dumps(parts, separators=(",", ":"), ensure_ascii=False)


def _run_cmd(
    args: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    timeout: float = 300.0,
) -> subprocess.CompletedProcess[str]:
    res = subprocess.run(
        args,
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    if res.returncode != 0:
        raise AssertionError(
            f"Command failed (rc={res.returncode}): {' '.join(args)}\n"
            f"--- stdout ---\n{res.stdout}\n--- stderr ---\n{res.stderr}"
        )
    return res


def _query_all(
    database: Any,
    sql: str,
    params: dict[str, Any] | None = None,
    param_types: dict[str, Any] | None = None,
) -> list[list[Any]]:
    with database.snapshot() as snap:
        return list(snap.execute_sql(sql, params=params, param_types=param_types))


def _query_one(
    database: Any,
    sql: str,
    params: dict[str, Any] | None = None,
    param_types: dict[str, Any] | None = None,
) -> list[Any] | None:
    rows = _query_all(database, sql, params=params, param_types=param_types)
    return rows[0] if rows else None


def _queued_handoff_ids(database: Any) -> set[str]:
    rows = _query_all(database, "SELECT HandoffId FROM retcon_HandoffQueue")
    return {str(r[0]) for r in rows}


@pytest.mark.integration
def test_m11_6_i1_i2_i4_i5_i6_i7_i12_recovery_without_external_actions() -> None:
    """M11.6: Full live recovery lifecycle without external actions (I1, I2, I4, I5, I6, I7, I12)."""
    from google.cloud import spanner
    from google.cloud.spanner_v1 import param_types

    project = _require_env("RETCON_SPANNER_PROJECT")
    instance = _require_env("RETCON_SPANNER_INSTANCE")
    database_id = f"rt_m11_6_{uuid.uuid4().hex[:12]}"
    assert len(database_id) <= 30

    repo_root = _repo_root()
    controlplane_dir = repo_root / "controlplane"
    base_env = dict(os.environ)
    base_env["RETCON_SPANNER_PROJECT"] = project
    base_env["RETCON_SPANNER_INSTANCE"] = instance

    # Create fresh temporary DB with 0001_retcon_core.sql + generic_fixture.sql
    # (no escrow policies). cmd/migrate loads *.sql files in lexical order in one RPC.
    db_created = False
    try:
        with tempfile.TemporaryDirectory(prefix="retcon-m11-6-ddl-") as ddl_dir:
            ddl_path = Path(ddl_dir)
            shutil.copyfile(
                repo_root / "schema" / "migrations" / "0001_retcon_core.sql",
                ddl_path / "0001_retcon_core.sql",
            )
            shutil.copyfile(
                controlplane_dir / "internal" / "testdb" / "testdata" / "generic_fixture.sql",
                ddl_path / "0002_generic_fixture.sql",
            )
            _run_cmd(
                [
                    "go",
                    "run",
                    "./cmd/migrate",
                    "create",
                    f"--database={database_id}",
                    f"--dir={ddl_path}",
                ],
                cwd=controlplane_dir,
                env=base_env,
            )
            db_created = True

        sp_client = spanner.Client(project=project)
        try:
            database = sp_client.instance(instance).database(database_id)

            # ------------------------------------------------------------------
            # 1. Verify schema via INFORMATION_SCHEMA.TABLES
            # ------------------------------------------------------------------
            schema_objects = {
                (str(schema or ""), str(name)): str(table_type)
                for schema, name, table_type in _query_all(
                    database,
                    "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE "
                    "FROM INFORMATION_SCHEMA.TABLES "
                    "WHERE TABLE_SCHEMA IN ('', 'retcon')",
                )
            }
            assert ("retcon", "Actions") not in schema_objects
            assert ("retcon", "EscrowPolicies") not in schema_objects
            assert ("", "retcon_ActionQueue") not in schema_objects
            assert schema_objects.get(("retcon", "Handoffs")) == "BASE TABLE"
            assert schema_objects.get(("", "retcon_HandoffQueue")) == "QUEUE"

            # ------------------------------------------------------------------
            # 2. Start coordinator and retcon-mcp (no dispatcher, detector, or sinks)
            # ------------------------------------------------------------------
            uid = uuid.uuid4().hex[:12]
            e1 = f"e1-{uid}"
            e_healthy = f"e-healthy-{uid}"
            r1 = f"r1-{uid}"
            r2 = f"r2-{uid}"
            r3 = f"r3-{uid}"
            r_rejected = f"r-rejected-{uid}"

            with (
                ControlPlaneStack(
                    project=project,
                    instance=instance,
                    database=database_id,
                ) as stack,
                ManagedMCPServer(
                    project=project,
                    instance=instance,
                    database=database_id,
                ) as mcp_server,
                SyncStreamableHTTPMCPClient(
                    mcp_server.base_url,
                    auth_mode=AUTH_MODE_NONE,
                    timeout=60.0,
                ) as client,
            ):
                coord_url = stack.start_coordinator()
                assert not (controlplane_dir / "cmd" / "detector").exists()

                # External MCP tool-surface sanity (D34/D35): no action or escrow tools exposed.
                # generic_fixture.sql defines untracked default-schema `Actions` (must remain
                # hidden) and tracked `ZChildrenNoAction` (its 6 standard table tools carry
                # "Action" in the table name).
                tool_names = {str(t["name"]) for t in client.list_tools()}
                assert "request_action" not in tool_names
                assert not any(n.endswith("_Actions") for n in tool_names), sorted(
                    n for n in tool_names if n.endswith("_Actions")
                )
                expected_no_action_table_tools = {
                    f"{op}_ZChildrenNoAction"
                    for op in ("get", "query", "aggregate", "insert", "update", "delete")
                }
                non_fixture_tools = tool_names - expected_no_action_table_tools
                assert not any(
                    "action" in n.lower() or "escrow" in n.lower() for n in non_fixture_tools
                ), sorted(
                    n for n in non_fixture_tools if "action" in n.lower() or "escrow" in n.lower()
                )

                # Seed via IMPORT turn.
                t_seed = str(
                    client.begin_turn(
                        agent_id=f"importer-{uid}",
                        run_id=f"run-seed-{uid}",
                        kind="IMPORT",
                    )["turn_id"]
                )
                client.insert_row(
                    t_seed, "Entities", {"EntityId": e1, "AttrB": "NORMAL", "Notes": "base"}
                )
                client.insert_row(
                    t_seed,
                    "Entities",
                    {"EntityId": e_healthy, "AttrB": "NORMAL", "Notes": "ok"},
                )
                client.insert_row(
                    t_seed,
                    "Records",
                    {
                        "RecordId": r1,
                        "EntityId": e1,
                        "Amount": 0,
                        "Score": 1,
                        "State": "PENDING",
                        "Body": None,
                    },
                )
                s_seed = str(client.commit_turn(t_seed)["step_id"])

                # Clean outside step h_outside (HUMAN): sends ho_in_bad & ho_in_downstream
                # atomically in the same turn (I1).
                payload_in_bad = {"entity_id": e1, "task": "process-bad"}
                payload_in_downstream = {"entity_id": e1, "task": "process-downstream"}
                t_outside = str(
                    client.begin_turn(
                        agent_id=f"human-outside-{uid}",
                        run_id=f"run-outside-{uid}",
                        kind="HUMAN",
                    )["turn_id"]
                )
                ho_in_bad_res = client.send_handoff(
                    t_outside, to_agent="agent-bad", payload=payload_in_bad
                )
                ho_in_down_res = client.send_handoff(
                    t_outside, to_agent="agent-downstream", payload=payload_in_downstream
                )
                ho_in_bad_id = str(ho_in_bad_res["handoff_id"])
                ho_in_downstream_id = str(ho_in_down_res["handoff_id"])
                h_outside = str(client.commit_turn(t_outside)["step_id"])

                assert {ho_in_bad_id, ho_in_downstream_id}.issubset(_queued_handoff_ids(database))
                outside_handoffs = _query_all(
                    database,
                    "SELECT HandoffId, StepId, Status FROM retcon.Handoffs "
                    "WHERE HandoffId IN UNNEST(@ids)",
                    params={"ids": [ho_in_bad_id, ho_in_downstream_id]},
                    param_types={"ids": param_types.Array(param_types.STRING)},
                )
                assert {r[0]: (r[1], r[2]) for r in outside_handoffs} == {
                    ho_in_bad_id: (h_outside, "QUEUED"),
                    ho_in_downstream_id: (h_outside, "QUEUED"),
                }

                # Bad root step s_bad (AGENT, consumes ho_in_bad).
                payload_mid = {"entity_id": e1, "record_id": r1}
                t_bad = str(
                    client.begin_turn(
                        agent_id="agent-bad",
                        run_id=f"run-bad-{uid}",
                        handoff_id=ho_in_bad_id,
                        kind="AGENT",
                    )["turn_id"]
                )
                client.update_row(t_bad, "Entities", {"EntityId": e1, "AttrB": "ELEVATED"})
                ho_mid_id = str(
                    client.send_handoff(t_bad, to_agent="agent-mid", payload=payload_mid)[
                        "handoff_id"
                    ]
                )
                s_bad = str(client.commit_turn(t_bad)["step_id"])

                # Dependent step s_mid (AGENT, consumes ho_mid).
                t_mid = str(
                    client.begin_turn(
                        agent_id="agent-mid",
                        run_id=f"run-mid-{uid}",
                        handoff_id=ho_mid_id,
                        kind="AGENT",
                    )["turn_id"]
                )
                mid_entity = client.get_row(t_mid, "Entities", {"EntityId": e1})
                assert mid_entity is not None and mid_entity["AttrB"] == "ELEVATED"
                client.update_row(
                    t_mid, "Records", {"RecordId": r1, "Amount": 5000, "State": "APPROVED"}
                )
                client.insert_row(
                    t_mid,
                    "Records",
                    {
                        "RecordId": r2,
                        "EntityId": e1,
                        "Amount": 2500,
                        "Score": 2,
                        "State": "APPROVED",
                    },
                )
                ho_pending_id = str(
                    client.send_handoff(t_mid, to_agent="agent-idle", payload={"record_id": r2})[
                        "handoff_id"
                    ]
                )
                s_mid = str(client.commit_turn(t_mid)["step_id"])

                # Dependent step s_downstream (AGENT, consumes ho_in_downstream from OUTSIDE
                # the cone, contaminated via reading Entities[e1]).
                t_downstream = str(
                    client.begin_turn(
                        agent_id="agent-downstream",
                        run_id=f"run-downstream-{uid}",
                        handoff_id=ho_in_downstream_id,
                        kind="AGENT",
                    )["turn_id"]
                )
                down_entity = client.get_row(t_downstream, "Entities", {"EntityId": e1})
                assert down_entity is not None and down_entity["AttrB"] == "ELEVATED"
                client.insert_row(
                    t_downstream,
                    "Records",
                    {
                        "RecordId": r3,
                        "EntityId": e1,
                        "Amount": 1000,
                        "Score": 3,
                        "State": "PENDING",
                    },
                )
                s_downstream = str(client.commit_turn(t_downstream)["step_id"])

                # Healthy independent step h_note (HUMAN, blind update on Records[r1]).
                t_note = str(
                    client.begin_turn(
                        agent_id="human-note",
                        run_id=f"run-note-{uid}",
                        kind="HUMAN",
                    )["turn_id"]
                )
                client.update_row(t_note, "Records", {"RecordId": r1, "Body": "verified entry"})
                h_note = str(client.commit_turn(t_note)["step_id"])

                # Healthy overlapping step h_overlap (HUMAN, blind update on Entities[e1]).
                t_overlap = str(
                    client.begin_turn(
                        agent_id="human-overlap",
                        run_id=f"run-overlap-{uid}",
                        kind="HUMAN",
                    )["turn_id"]
                )
                client.update_row(t_overlap, "Entities", {"EntityId": e1, "AttrB": "PRIORITY"})
                h_overlap = str(client.commit_turn(t_overlap)["step_id"])

                # Healthy unrelated step h_healthy (AGENT).
                t_healthy = str(
                    client.begin_turn(
                        agent_id="agent-healthy",
                        run_id=f"run-healthy-{uid}",
                        kind="AGENT",
                    )["turn_id"]
                )
                client.update_row(
                    t_healthy, "Entities", {"EntityId": e_healthy, "Notes": "healthy-edit"}
                )
                ho_healthy_res = client.send_handoff(
                    t_healthy, to_agent="agent-healthy-2", payload={"entity_id": e_healthy}
                )
                ho_healthy_id = str(ho_healthy_res["handoff_id"])
                h_healthy = str(client.commit_turn(t_healthy)["step_id"])

                # Paused mid-thought turn (I2): read Entities[e1] while still CLEAN; do NOT commit.
                t_paused = str(
                    client.begin_turn(
                        agent_id="agent-paused",
                        run_id=f"run-paused-{uid}",
                        kind="AGENT",
                    )["turn_id"]
                )
                paused_entity = client.get_row(t_paused, "Entities", {"EntityId": e1})
                assert paused_entity is not None and paused_entity["AttrB"] == "PRIORITY"

                # --------------------------------------------------------------
                # 3. Dry-run preview (I12): no action fields, zero mutations
                # --------------------------------------------------------------
                preview_resp = httpx.post(
                    f"{coord_url}/v1/preview",
                    json={"step_id": s_bad},
                    timeout=30.0,
                )
                assert preview_resp.status_code == 200, (
                    f"Preview failed: {preview_resp.text}\n{stack.dump_logs()}"
                )
                preview = preview_resp.json()
                assert "actions" not in preview
                assert "summary" in preview
                assert "actions_to_cancel" not in preview["summary"]
                assert "actions_to_compensate" not in preview["summary"]
                assert set(preview["steps"]) == {s_bad, s_mid, s_downstream}

                with database.snapshot(multi_use=True) as snap:
                    bad_status = list(
                        snap.execute_sql(
                            "SELECT Status FROM retcon.AgentSteps WHERE StepId = @sid",
                            params={"sid": s_bad},
                            param_types={"sid": param_types.STRING},
                        )
                    )
                    pending_status = list(
                        snap.execute_sql(
                            "SELECT Status FROM retcon.Handoffs WHERE HandoffId = @hid",
                            params={"hid": ho_pending_id},
                            param_types={"hid": param_types.STRING},
                        )
                    )
                    inc_count = list(snap.execute_sql("SELECT COUNT(*) FROM retcon.Incidents"))
                    qrow_count = list(
                        snap.execute_sql("SELECT COUNT(*) FROM retcon.QuarantinedRows")
                    )
                assert bad_status == [["CLEAN"]]
                assert pending_status == [["QUEUED"]]
                assert inc_count == [[0]]
                assert qrow_count == [[0]]
                assert ho_pending_id in _queued_handoff_ids(database)

                # --------------------------------------------------------------
                # 4. Containment (I4, I5)
                # --------------------------------------------------------------
                flag_resp = httpx.post(
                    f"{coord_url}/v1/incidents",
                    json={
                        "step_id": s_bad,
                        "reason": "M11.6 recovery without external actions",
                        "flagged_by": "test-m11-6",
                    },
                    timeout=30.0,
                )
                assert flag_resp.status_code == 200, (
                    f"Containment failed: {flag_resp.text}\n{stack.dump_logs()}"
                )
                inc = flag_resp.json()
                incident_id = inc["incident_id"]
                assert inc["phase"] == "CONTAINED"

                all_step_ids = [
                    s_seed,
                    s_bad,
                    s_mid,
                    s_downstream,
                    h_outside,
                    h_note,
                    h_overlap,
                    h_healthy,
                ]
                step_statuses = {
                    str(sid): str(st)
                    for sid, st in _query_all(
                        database,
                        "SELECT StepId, Status FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids)",
                        params={"ids": all_step_ids},
                        param_types={"ids": param_types.Array(param_types.STRING)},
                    )
                }
                assert step_statuses == {
                    s_seed: "CLEAN",
                    s_bad: "QUARANTINED",
                    s_mid: "QUARANTINED",
                    s_downstream: "QUARANTINED",
                    h_outside: "CLEAN",
                    h_note: "CLEAN",
                    h_overlap: "CLEAN",
                    h_healthy: "CLEAN",
                }

                handoff_statuses = {
                    str(hid): str(st)
                    for hid, st in _query_all(
                        database,
                        "SELECT HandoffId, Status FROM retcon.Handoffs "
                        "WHERE HandoffId IN UNNEST(@ids)",
                        params={"ids": [ho_pending_id, ho_healthy_id]},
                        param_types={"ids": param_types.Array(param_types.STRING)},
                    )
                }
                assert handoff_statuses == {
                    ho_pending_id: "CANCELLED",
                    ho_healthy_id: "QUEUED",
                }
                queued_after_contain = _queued_handoff_ids(database)
                assert ho_pending_id not in queued_after_contain
                assert ho_healthy_id in queued_after_contain

                # --------------------------------------------------------------
                # 5. Paused mid-thought turn rejected at commit gate (I2)
                # --------------------------------------------------------------
                client.insert_row(
                    t_paused,
                    "Records",
                    {
                        "RecordId": r_rejected,
                        "EntityId": e1,
                        "Amount": 999,
                        "Score": 0,
                        "State": "REJECTED",
                    },
                )
                with pytest.raises(MCPQuarantinedError) as q_exc:
                    client.commit_turn(t_paused)
                assert q_exc.value.code == "QUARANTINED"
                assert q_exc.value.retryable is False
                assert q_exc.value.stop is True

                assert (
                    _query_one(
                        database,
                        "SELECT RecordId FROM Records WHERE RecordId = @rid",
                        params={"rid": r_rejected},
                        param_types={"rid": param_types.STRING},
                    )
                    is None
                )

                # --------------------------------------------------------------
                # 6. Removed action routes return HTTP 404
                # --------------------------------------------------------------
                list_actions_resp = httpx.get(f"{coord_url}/v1/actions", timeout=15.0)
                assert list_actions_resp.status_code == 404, list_actions_resp.text
                approve_action_resp = httpx.post(
                    f"{coord_url}/v1/actions/fake-id/approval",
                    json={"decision": "approve"},
                    timeout=15.0,
                )
                assert approve_action_resp.status_code == 404, approve_action_resp.text

                # --------------------------------------------------------------
                # 7. Resolution (I6, I7) & human review
                # --------------------------------------------------------------
                resolve_resp = httpx.post(
                    f"{coord_url}/v1/incidents/{incident_id}/resolve",
                    timeout=60.0,
                )
                assert resolve_resp.status_code == 200, (
                    f"Resolve failed: {resolve_resp.text}\n{stack.dump_logs()}"
                )
                resolve_body = resolve_resp.json()
                assert resolve_body["open_reviews"] == 1
                assert resolve_body["phase"] == "REVIEW"

                with database.snapshot(multi_use=True) as snap:
                    r2_row = list(
                        snap.execute_sql(
                            "SELECT RecordId FROM Records WHERE RecordId = @rid",
                            params={"rid": r2},
                            param_types={"rid": param_types.STRING},
                        )
                    )
                    r3_row = list(
                        snap.execute_sql(
                            "SELECT RecordId FROM Records WHERE RecordId = @rid",
                            params={"rid": r3},
                            param_types={"rid": param_types.STRING},
                        )
                    )
                    r1_row = list(
                        snap.execute_sql(
                            "SELECT Amount, State, Body FROM Records WHERE RecordId = @rid",
                            params={"rid": r1},
                            param_types={"rid": param_types.STRING},
                        )
                    )
                    e_healthy_row = list(
                        snap.execute_sql(
                            "SELECT AttrB, Notes FROM Entities WHERE EntityId = @eid",
                            params={"eid": e_healthy},
                            param_types={"eid": param_types.STRING},
                        )
                    )
                    e1_row = list(
                        snap.execute_sql(
                            "SELECT AttrB FROM Entities WHERE EntityId = @eid",
                            params={"eid": e1},
                            param_types={"eid": param_types.STRING},
                        )
                    )
                assert r2_row == []
                assert r3_row == []
                assert r1_row == [[0, "PENDING", "verified entry"]]
                assert e_healthy_row == [["NORMAL", "healthy-edit"]]
                assert e1_row == [["PRIORITY"]]

                reviews_resp = httpx.get(
                    f"{coord_url}/v1/incidents/{incident_id}/reviews",
                    timeout=20.0,
                )
                assert reviews_resp.status_code == 200, (
                    f"List reviews failed: {reviews_resp.text}\n{stack.dump_logs()}"
                )
                reviews = reviews_resp.json()["reviews"]
                assert len(reviews) == 1
                review = reviews[0]
                assert review["table"] == "Entities"
                assert review["row_key"] == _encode_row_key([e1])
                assert review["reason"] == "OVERLAP"
                assert review["status"] == "OPEN"

                resolve_review_resp = httpx.post(
                    f"{coord_url}/v1/incidents/{incident_id}/reviews",
                    json={
                        "table": review["table"],
                        "row_key": review["row_key"],
                        "choice": "keep_current",
                        "resolved_by": "test-m11-6",
                    },
                    timeout=30.0,
                )
                assert resolve_review_resp.status_code == 200, (
                    f"Resolve review failed: {resolve_review_resp.text}\n{stack.dump_logs()}"
                )
                assert resolve_review_resp.json()["incident_phase"] == "RESOLVED"

                inc_after_resp = httpx.get(
                    f"{coord_url}/v1/incidents/{incident_id}",
                    timeout=15.0,
                )
                assert inc_after_resp.status_code == 200, inc_after_resp.text
                assert inc_after_resp.json()["phase"] == "RESOLVED"
                assert _query_one(
                    database,
                    "SELECT AttrB FROM Entities WHERE EntityId = @eid",
                    params={"eid": e1},
                    param_types={"eid": param_types.STRING},
                ) == ["PRIORITY"]

                # --------------------------------------------------------------
                # 8. Healing replay (include_root=false) and idempotency
                # --------------------------------------------------------------
                replay1_resp = httpx.post(
                    f"{coord_url}/v1/incidents/{incident_id}/replay",
                    json={"include_root": False},
                    timeout=30.0,
                )
                assert replay1_resp.status_code == 200, (
                    f"Replay failed: {replay1_resp.text}\n{stack.dump_logs()}"
                )
                replay1 = replay1_resp.json()
                assert len(replay1["replayed"]) == 1
                assert replay1["replayed"][0]["original_handoff_id"] == ho_in_downstream_id
                assert replay1["replayed"][0]["already_existed"] is False
                replay_handoff_id = replay1["replayed"][0]["new_handoff_id"]

                replayed_rows = _query_all(
                    database,
                    "SELECT HandoffId, ReplayOf, Status, ToAgent FROM retcon.Handoffs "
                    "WHERE ReplayOf IS NOT NULL",
                )
                assert replayed_rows == [
                    [
                        replay_handoff_id,
                        ho_in_downstream_id,
                        "QUEUED",
                        "agent-downstream",
                    ]
                ]
                replayed_origins = {str(r[1]) for r in replayed_rows}
                assert ho_in_bad_id not in replayed_origins
                assert ho_mid_id not in replayed_origins
                assert ho_pending_id not in replayed_origins
                assert replay_handoff_id in _queued_handoff_ids(database)

                replay2_resp = httpx.post(
                    f"{coord_url}/v1/incidents/{incident_id}/replay",
                    json={"include_root": False},
                    timeout=30.0,
                )
                assert replay2_resp.status_code == 200, (
                    f"Second replay failed: {replay2_resp.text}\n{stack.dump_logs()}"
                )
                replay2 = replay2_resp.json()
                assert len(replay2["replayed"]) == 1
                assert replay2["replayed"][0]["new_handoff_id"] == replay_handoff_id
                assert replay2["replayed"][0]["already_existed"] is True

                assert _query_all(
                    database,
                    "SELECT COUNT(*) FROM retcon.Handoffs WHERE ReplayOf = @orig",
                    params={"orig": ho_in_downstream_id},
                    param_types={"orig": param_types.STRING},
                ) == [[1]]
        finally:
            sp_client.close()
    finally:
        if db_created:
            drop_res = subprocess.run(
                ["go", "run", "./cmd/migrate", "drop", f"--database={database_id}"],
                cwd=controlplane_dir,
                env=base_env,
                capture_output=True,
                text=True,
                timeout=180.0,
                check=False,
            )
            if drop_res.returncode != 0:
                print(
                    f"WARNING: failed to drop temporary database {database_id}: "
                    f"{drop_res.stdout}\n{drop_res.stderr}"
                )
