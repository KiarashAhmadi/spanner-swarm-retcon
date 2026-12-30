"""M12.5 End-to-End recovery verification without the drift detector or a Change Stream.

Exercises the full post-M12 (D36/D37) recovery lifecycle against a fresh, self-contained
temporary Cloud Spanner database running ONLY ``coordinator`` and a loopback
``retcon-mcp`` gateway (no drift detector, no Change Stream, no drift tables; all
tracked reads/writes/handoffs flow through ``retcon-mcp`` per D38):
- Fresh `0001_retcon_core.sql` + `controlplane/internal/testdb/testdata/generic_fixture.sql`
  (including zero-touch `SidecarItems` table attached via
  `retcon attach --mode=sidecar --apply`).
- Schema & repository sanity: no `controlplane/cmd/detector`, empty
  `INFORMATION_SCHEMA.CHANGE_STREAMS`, no `retcon.DriftEvents` / `retcon.DriftRules` /
  `retcon.StreamPartitions`, preserved `retcon.Alerts`, `retcon_HandoffQueue`,
  `retcon.RetconGraph`, and `version_retention_period = '7d'`, zero tracking columns on
  `SidecarItems`, and `retcon-mcp` exposing `SidecarItems` with no drift tools
  (private engine constant removals are asserted inside `mcp/tests/`).
- Atomic handoff and row lineage capture across inline and sidecar tables (I1).
- Dry-run blast-radius preview with zero mutations (I12).
- Causal containment quarantining only the poisoned cone while concurrent healthy
  traffic continues committing without `MCPQuarantinedError`, cancelling pending
  internal handoffs and draining `retcon_HandoffQueue` while preserving healthy steps
  and queued healthy handoffs (I4, I5, I6).
- Mid-thought commit-gate rejection of a paused turn via `MCPQuarantinedError` (I2).
- Direct raw Spanner (untracked, non-MCP) edits on quarantined rows under
  `MVCC_RESTORE` (leaving `RetconStepId` and `retcon.RowWrites` untouched): disjoint
  column edit survives 3-way merge; overlapping column edit remains untouched and opens
  an `OVERLAP` review item (I7).
- Coordinator restart and automatic startup resume of an incomplete `FLAGGED` incident
  to `CONTAINED`, followed by clean resolution (I8).
- Inline + sidecar resolution (including deleting poisoned `retcon.RowHeads` while
  keeping healthy ones), zero `retcon.Alerts` rows, and `GET /v1/overview` omitting
  removed drift/partition fields (I6, I7).
- Review resolution with `keep_current` and idempotent healing replay re-queueing only
  eligible outside-originated handoffs consumed inside the cone (D6).

Invariants covered: I1, I2, I4, I5, I6, I7, I8, I12.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import threading
import time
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
        pytest.fail(f"Missing required environment variable {name} for M12.5 E2E test.")
    return val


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


def _row_key_str(part: str) -> str:
    """Encode a single STRING primary key per ``docs/contracts.md`` §1."""
    return json.dumps([part], separators=(",", ":"), ensure_ascii=False)


def _queued_handoff_ids(database: Any) -> set[str]:
    rows = _query_all(database, "SELECT HandoffId FROM retcon_HandoffQueue")
    return {str(r[0]) for r in rows}


@pytest.mark.integration
def test_m12_5_i1_i2_i4_i5_i6_i7_i8_i12_recovery_without_detector() -> None:
    """M12.5: Full live recovery lifecycle without drift detector or Change Stream (I1, I2, I4, I5, I6, I7, I8, I12)."""
    from google.cloud import spanner
    from google.cloud.spanner_v1 import param_types

    project = _require_env("RETCON_SPANNER_PROJECT")
    instance = _require_env("RETCON_SPANNER_INSTANCE")
    database_id = f"rt_m12_5_{uuid.uuid4().hex[:12]}"
    assert len(database_id) <= 30

    repo_root = _repo_root()
    controlplane_dir = repo_root / "controlplane"
    base_env = dict(os.environ)
    base_env["RETCON_SPANNER_PROJECT"] = project
    base_env["RETCON_SPANNER_INSTANCE"] = instance

    # ------------------------------------------------------------------
    # 1. Create fresh DB (core + generic_fixture.sql)
    #    and attach SidecarItems in SIDECAR mode.
    # ------------------------------------------------------------------
    db_created = False
    try:
        with tempfile.TemporaryDirectory(prefix="retcon-m12-5-ddl-") as ddl_dir:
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

        _run_cmd(
            [
                "go",
                "run",
                "./cmd/retcon",
                "attach",
                f"--database={database_id}",
                "--tables=SidecarItems",
                "--mode=sidecar",
                "--apply",
            ],
            cwd=controlplane_dir,
            env=base_env,
        )

        sp_client = spanner.Client(project=project)
        try:
            database = sp_client.instance(instance).database(database_id)

            # ------------------------------------------------------------------
            # 2. Schema and repository sanity (D36/D37)
            # ------------------------------------------------------------------
            assert not (controlplane_dir / "cmd" / "detector").exists()

            with database.snapshot(multi_use=True) as snap:
                change_streams = list(
                    snap.execute_sql(
                        "SELECT CHANGE_STREAM_NAME FROM INFORMATION_SCHEMA.CHANGE_STREAMS"
                    )
                )
                schema_objects = {
                    (str(schema or ""), str(name)): str(table_type)
                    for schema, name, table_type in snap.execute_sql(
                        "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE "
                        "FROM INFORMATION_SCHEMA.TABLES "
                        "WHERE TABLE_SCHEMA IN ('', 'retcon')"
                    )
                }
                graphs = list(
                    snap.execute_sql(
                        "SELECT PROPERTY_GRAPH_SCHEMA, PROPERTY_GRAPH_NAME "
                        "FROM INFORMATION_SCHEMA.PROPERTY_GRAPHS "
                        "WHERE PROPERTY_GRAPH_SCHEMA = 'retcon' "
                        "  AND PROPERTY_GRAPH_NAME = 'RetconGraph'"
                    )
                )
                retention_rows = list(
                    snap.execute_sql(
                        "SELECT OPTION_VALUE "
                        "FROM INFORMATION_SCHEMA.DATABASE_OPTIONS "
                        "WHERE OPTION_NAME = 'version_retention_period'"
                    )
                )
                sidecar_tracking_cols = list(
                    snap.execute_sql(
                        "SELECT COLUMN_NAME "
                        "FROM INFORMATION_SCHEMA.COLUMNS "
                        "WHERE TABLE_SCHEMA = '' "
                        "  AND TABLE_NAME = 'SidecarItems' "
                        "  AND COLUMN_NAME IN ('RetconStepId', 'RetconCommitTs')"
                    )
                )

            assert change_streams == [], f"Expected no Change Streams, got {change_streams}"
            assert ("retcon", "DriftEvents") not in schema_objects
            assert ("retcon", "DriftRules") not in schema_objects
            assert ("retcon", "StreamPartitions") not in schema_objects
            assert schema_objects.get(("retcon", "Alerts")) == "BASE TABLE"
            assert schema_objects.get(("", "retcon_HandoffQueue")) == "QUEUE"
            assert graphs == [["retcon", "RetconGraph"]], graphs
            assert len(retention_rows) == 1
            assert str(retention_rows[0][0]).strip().strip("'\"") == "7d", retention_rows
            assert sidecar_tracking_cols == [], (
                f"SidecarItems should have no inline tracking columns, got {sidecar_tracking_cols}"
            )

            # ------------------------------------------------------------------
            # 3. Start coordinator + loopback retcon-mcp (no detector/stream)
            # ------------------------------------------------------------------
            uid = uuid.uuid4().hex[:12]
            e_disjoint = f"e-disjoint-{uid}"
            e_overlap = f"e-overlap-{uid}"
            e_healthy = f"e-healthy-{uid}"
            e_restart = f"e-restart-{uid}"
            r_mid = f"r-mid-{uid}"
            r_down = f"r-down-{uid}"
            r_restart = f"r-restart-{uid}"
            r_rejected = f"r-rejected-{uid}"
            si_healthy = f"si-healthy-{uid}"
            si_poison = f"si-poison-{uid}"

            e_overlap_rk = _row_key_str(e_overlap)
            si_healthy_rk = _row_key_str(si_healthy)
            si_poison_rk = _row_key_str(si_poison)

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
                ) as mcp,
            ):
                tool_names = {str(t.get("name") or "") for t in mcp.list_tools()}
                assert "insert_SidecarItems" in tool_names, tool_names
                assert not any("drift" in name.lower() for name in tool_names), tool_names

                coord_url = stack.start_coordinator()

                # --------------------------------------------------------------
                # 4. Seed & workload (I1, I6)
                # --------------------------------------------------------------
                t_seed = mcp.begin_turn(
                    agent_id=f"importer-{uid}", run_id=f"run-seed-{uid}", kind="IMPORT"
                )["turn_id"]
                for eid in (e_disjoint, e_overlap, e_healthy, e_restart):
                    mcp.insert_row(
                        t_seed,
                        "Entities",
                        {
                            "EntityId": eid,
                            "AttrB": "NORMAL",
                            "AttrA": "base-attr",
                            "Notes": "base",
                        },
                    )
                mcp.insert_row(
                    t_seed,
                    "SidecarItems",
                    {"ItemId": si_healthy, "Title": "healthy item", "Tag": "ok", "Value": 1},
                )
                s_seed = mcp.commit_turn(t_seed)["step_id"]

                # Clean outside step h_outside (HUMAN): sends ho_in_bad & ho_in_downstream
                # atomically in one turn (I1).
                payload_in_bad = {"entity_id": e_disjoint, "task": "process-bad"}
                payload_in_downstream = {"entity_id": e_disjoint, "task": "process-downstream"}
                t_outside = mcp.begin_turn(
                    agent_id=f"human-outside-{uid}", run_id=f"run-outside-{uid}", kind="HUMAN"
                )["turn_id"]
                ho_in_bad_id = mcp.send_handoff(
                    t_outside, to_agent="agent-bad", payload=payload_in_bad
                )["handoff_id"]
                ho_in_downstream_id = mcp.send_handoff(
                    t_outside, to_agent="agent-downstream", payload=payload_in_downstream
                )["handoff_id"]
                h_outside = mcp.commit_turn(t_outside)["step_id"]

                assert {ho_in_bad_id, ho_in_downstream_id}.issubset(_queued_handoff_ids(database))

                # Bad root step s_bad (AGENT, consumes ho_in_bad).
                payload_mid = {"entity_id": e_disjoint, "task": "create-record"}
                t_bad = mcp.begin_turn(
                    agent_id="agent-bad",
                    run_id=f"run-bad-{uid}",
                    handoff_id=ho_in_bad_id,
                    kind="AGENT",
                )["turn_id"]
                mcp.update_row(
                    t_bad,
                    "Entities",
                    {"EntityId": e_disjoint, "AttrB": "ELEVATED", "Notes": "poison"},
                )
                mcp.update_row(
                    t_bad,
                    "Entities",
                    {"EntityId": e_overlap, "AttrB": "ELEVATED", "Notes": "poison"},
                )
                mcp.insert_row(
                    t_bad,
                    "SidecarItems",
                    {"ItemId": si_poison, "Title": "bad item", "Tag": "poison", "Value": 2},
                )
                ho_mid_id = mcp.send_handoff(t_bad, to_agent="agent-mid", payload=payload_mid)[
                    "handoff_id"
                ]
                s_bad = mcp.commit_turn(t_bad)["step_id"]

                # Downstream s_mid (AGENT, consumes ho_mid).
                t_mid = mcp.begin_turn(
                    agent_id="agent-mid",
                    run_id=f"run-mid-{uid}",
                    handoff_id=ho_mid_id,
                    kind="AGENT",
                )["turn_id"]
                mid_entity = mcp.get_row(t_mid, "Entities", {"EntityId": e_disjoint})
                assert mid_entity is not None and mid_entity["AttrB"] == "ELEVATED"
                mcp.insert_row(
                    t_mid,
                    "Records",
                    {
                        "RecordId": r_mid,
                        "EntityId": e_disjoint,
                        "Amount": 2500,
                        "Score": 1,
                        "State": "APPROVED",
                    },
                )
                ho_pending_id = mcp.send_handoff(
                    t_mid, to_agent="agent-idle", payload={"record_id": r_mid}
                )["handoff_id"]
                s_mid = mcp.commit_turn(t_mid)["step_id"]

                # Downstream s_downstream (AGENT, consumes ho_in_downstream from outside
                # the cone, contaminated via reading Entities[e_disjoint]).
                t_downstream = mcp.begin_turn(
                    agent_id="agent-downstream",
                    run_id=f"run-downstream-{uid}",
                    handoff_id=ho_in_downstream_id,
                    kind="AGENT",
                )["turn_id"]
                down_entity = mcp.get_row(t_downstream, "Entities", {"EntityId": e_disjoint})
                assert down_entity is not None and down_entity["AttrB"] == "ELEVATED"
                mcp.insert_row(
                    t_downstream,
                    "Records",
                    {
                        "RecordId": r_down,
                        "EntityId": e_disjoint,
                        "Amount": 1000,
                        "Score": 2,
                        "State": "PENDING",
                    },
                )
                s_downstream = mcp.commit_turn(t_downstream)["step_id"]

                # Second independent poisoned chain for the I8 coordinator restart test.
                t_restart_bad = mcp.begin_turn(
                    agent_id="agent-restart-bad", run_id=f"run-rbad-{uid}", kind="AGENT"
                )["turn_id"]
                mcp.update_row(
                    t_restart_bad, "Entities", {"EntityId": e_restart, "AttrB": "ELEVATED"}
                )
                s_restart_bad = mcp.commit_turn(t_restart_bad)["step_id"]

                t_restart_child = mcp.begin_turn(
                    agent_id="agent-restart-child", run_id=f"run-rchild-{uid}", kind="AGENT"
                )["turn_id"]
                restart_entity = mcp.get_row(t_restart_child, "Entities", {"EntityId": e_restart})
                assert restart_entity is not None and restart_entity["AttrB"] == "ELEVATED"
                mcp.insert_row(
                    t_restart_child,
                    "Records",
                    {
                        "RecordId": r_restart,
                        "EntityId": e_restart,
                        "Amount": 1500,
                        "Score": 3,
                        "State": "PENDING",
                    },
                )
                s_restart_child = mcp.commit_turn(t_restart_child)["step_id"]

                # One healthy step enqueueing an unrelated handoff ho_healthy.
                t_healthy_ho = mcp.begin_turn(
                    agent_id="agent-healthy-ho", run_id=f"run-hho-{uid}", kind="AGENT"
                )["turn_id"]
                ho_healthy_id = mcp.send_handoff(
                    t_healthy_ho, to_agent="agent-healthy-2", payload={"entity_id": e_healthy}
                )["handoff_id"]
                h_healthy_ho = mcp.commit_turn(t_healthy_ho)["step_id"]

                # Verify both SidecarItems rows exist in SidecarItems AND retcon.RowHeads.
                with database.snapshot(multi_use=True) as snap:
                    si_rows = {
                        str(r[0])
                        for r in snap.execute_sql(
                            "SELECT ItemId FROM SidecarItems WHERE ItemId IN UNNEST(@ids)",
                            params={"ids": [si_healthy, si_poison]},
                            param_types={"ids": param_types.Array(param_types.STRING)},
                        )
                    }
                    rh_rows = {
                        str(r[0])
                        for r in snap.execute_sql(
                            "SELECT RowKey FROM retcon.RowHeads "
                            "WHERE TableName = 'SidecarItems' AND RowKey IN UNNEST(@rks)",
                            params={"rks": [si_healthy_rk, si_poison_rk]},
                            param_types={"rks": param_types.Array(param_types.STRING)},
                        )
                    }
                assert si_rows == {si_healthy, si_poison}
                assert rh_rows == {si_healthy_rk, si_poison_rk}

                # Pause a mid-thought turn after reading e_disjoint (do not commit yet; I2).
                t_paused = mcp.begin_turn(
                    agent_id="agent-paused", run_id=f"run-paused-{uid}", kind="AGENT"
                )["turn_id"]
                paused_entity = mcp.get_row(t_paused, "Entities", {"EntityId": e_disjoint})
                assert paused_entity is not None and paused_entity["AttrB"] == "ELEVATED"

                # Start a background healthy worker thread committing unrelated updates
                # to e_healthy.Notes while preview and containment run.
                healthy_stop = threading.Event()
                healthy_first_commit = threading.Event()
                healthy_lock = threading.Lock()
                healthy_commits: list[tuple[str, str]] = []
                healthy_quarantined: list[Exception] = []
                healthy_other: list[Exception] = []

                def _healthy_worker() -> None:
                    seq = 0
                    while not healthy_stop.is_set():
                        seq += 1
                        note = f"healthy-{uid}-{seq}"
                        try:
                            turn_id = mcp.begin_turn(
                                agent_id="agent-healthy",
                                run_id=f"run-healthy-{uid}",
                                kind="AGENT",
                            )["turn_id"]
                            mcp.update_row(
                                turn_id, "Entities", {"EntityId": e_healthy, "Notes": note}
                            )
                            res = mcp.commit_turn(turn_id)
                            with healthy_lock:
                                healthy_commits.append((res["step_id"], note))
                            healthy_first_commit.set()
                        except MCPQuarantinedError as exc:
                            with healthy_lock:
                                healthy_quarantined.append(exc)
                        except Exception as exc:  # noqa: BLE001
                            with healthy_lock:
                                healthy_other.append(exc)
                        healthy_stop.wait(0.1)

                healthy_thread = threading.Thread(
                    target=_healthy_worker, name="m12-5-healthy-worker", daemon=True
                )
                healthy_thread.start()
                try:
                    assert healthy_first_commit.wait(timeout=15.0), (
                        "Healthy background worker did not commit before containment"
                    )

                    # ----------------------------------------------------------
                    # 5. Dry-run preview (I12): zero mutations
                    # ----------------------------------------------------------
                    preview_resp = httpx.post(
                        f"{coord_url}/v1/preview",
                        json={"step_id": s_bad},
                        timeout=30.0,
                    )
                    assert preview_resp.status_code == 200, (
                        f"Preview failed: {preview_resp.text}\n{stack.dump_logs()}"
                    )
                    preview = preview_resp.json()
                    assert set(preview["steps"]) == {s_bad, s_mid, s_downstream}

                    with database.snapshot(multi_use=True) as snap:
                        inc_count = list(snap.execute_sql("SELECT COUNT(*) FROM retcon.Incidents"))
                        qrow_count = list(
                            snap.execute_sql("SELECT COUNT(*) FROM retcon.QuarantinedRows")
                        )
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
                    assert inc_count == [[0]]
                    assert qrow_count == [[0]]
                    assert bad_status == [["CLEAN"]]
                    assert pending_status == [["QUEUED"]]
                    assert ho_pending_id in _queued_handoff_ids(database)

                    # ----------------------------------------------------------
                    # 6. Containment while healthy traffic continues (I4, I5, I6)
                    # ----------------------------------------------------------
                    flag_resp = httpx.post(
                        f"{coord_url}/v1/incidents",
                        json={
                            "step_id": s_bad,
                            "reason": "M12.5 recovery without detector",
                            "flagged_by": "test-m12-5",
                        },
                        timeout=30.0,
                    )
                    assert flag_resp.status_code == 200, (
                        f"Containment failed: {flag_resp.text}\n{stack.dump_logs()}"
                    )
                    inc = flag_resp.json()
                    incident_id = inc["incident_id"]
                    assert inc["phase"] == "CONTAINED"

                    with healthy_lock:
                        commits_at_contain = len(healthy_commits)

                    # Let the healthy worker commit during/after containment.
                    time.sleep(1.0)
                    deadline = time.monotonic() + 10.0
                    while time.monotonic() < deadline:
                        with healthy_lock:
                            if len(healthy_commits) >= max(2, commits_at_contain + 1):
                                break
                        time.sleep(0.1)
                finally:
                    healthy_stop.set()
                    healthy_thread.join(timeout=20.0)
                assert not healthy_thread.is_alive()

                assert len(healthy_commits) >= 2, (
                    f"Expected >= 2 healthy commits, got {len(healthy_commits)}"
                )
                assert healthy_quarantined == [], (
                    f"Healthy worker got MCPQuarantinedError: {healthy_quarantined}"
                )
                assert healthy_other == [], (
                    f"Healthy worker errors: {healthy_other}\n{mcp_server.dump_logs()}"
                )
                healthy_step_ids = [sid for sid, _note in healthy_commits]
                last_healthy_note = healthy_commits[-1][1]

                all_step_ids = [
                    s_seed,
                    h_outside,
                    s_bad,
                    s_mid,
                    s_downstream,
                    s_restart_bad,
                    s_restart_child,
                    h_healthy_ho,
                    *healthy_step_ids,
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
                expected_statuses = {
                    s_seed: "CLEAN",
                    h_outside: "CLEAN",
                    s_bad: "QUARANTINED",
                    s_mid: "QUARANTINED",
                    s_downstream: "QUARANTINED",
                    s_restart_bad: "CLEAN",
                    s_restart_child: "CLEAN",
                    h_healthy_ho: "CLEAN",
                    **{sid: "CLEAN" for sid in healthy_step_ids},
                }
                assert step_statuses == expected_statuses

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
                # 7. Mid-thought commit gate (I2)
                # --------------------------------------------------------------
                mcp.insert_row(
                    t_paused,
                    "Records",
                    {
                        "RecordId": r_rejected,
                        "EntityId": e_disjoint,
                        "Amount": 999,
                        "Score": 0,
                        "State": "REJECTED",
                    },
                )
                with pytest.raises(MCPQuarantinedError):
                    mcp.commit_turn(t_paused)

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
                # 8. Direct raw Spanner (untracked, non-MCP) human corrections
                #    during quarantine under MVCC_RESTORE (I7)
                # --------------------------------------------------------------
                def _direct_edits(txn: Any) -> None:
                    txn.update(
                        table="Entities",
                        columns=("EntityId", "AttrB"),
                        values=[(e_overlap, "PRIORITY")],
                    )
                    txn.update(
                        table="Entities",
                        columns=("EntityId", "AttrA"),
                        values=[(e_disjoint, "direct-fix-attr")],
                    )

                database.run_in_transaction(_direct_edits)

                # --------------------------------------------------------------
                # 9. Coordinator restart & startup resume of FLAGGED incident (I8)
                # --------------------------------------------------------------
                inc_restart_id = str(uuid.uuid4())

                def _insert_flagged_incident(txn: Any) -> None:
                    txn.insert(
                        table="retcon.Incidents",
                        columns=(
                            "IncidentId",
                            "FlaggedStepId",
                            "Reason",
                            "FlaggedBy",
                            "Phase",
                            "Sweeps",
                            "CreatedAt",
                        ),
                        values=[
                            (
                                inc_restart_id,
                                s_restart_bad,
                                "M12.5 restart test",
                                "test-m12-5",
                                "FLAGGED",
                                0,
                                spanner.COMMIT_TIMESTAMP,
                            )
                        ],
                    )

                database.run_in_transaction(_insert_flagged_incident)

                assert stack.coordinator is not None
                stack.coordinator.stop()
                stack.coordinator = None
                coord_url = stack.start_coordinator()

                resume_deadline = time.monotonic() + 15.0
                resumed_phase = ""
                while time.monotonic() < resume_deadline:
                    r_inc_resp = httpx.get(
                        f"{coord_url}/v1/incidents/{inc_restart_id}",
                        timeout=15.0,
                    )
                    if r_inc_resp.status_code == 200:
                        resumed_phase = str(r_inc_resp.json().get("phase", ""))
                        if resumed_phase == "CONTAINED":
                            break
                    time.sleep(0.25)
                assert resumed_phase == "CONTAINED", (
                    f"Restarted incident {inc_restart_id} did not reach CONTAINED "
                    f"(last phase={resumed_phase!r})\n{stack.dump_logs()}"
                )

                restart_statuses = {
                    str(sid): str(st)
                    for sid, st in _query_all(
                        database,
                        "SELECT StepId, Status FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids)",
                        params={"ids": [s_restart_bad, s_restart_child]},
                        param_types={"ids": param_types.Array(param_types.STRING)},
                    )
                }
                assert restart_statuses == {
                    s_restart_bad: "QUARANTINED",
                    s_restart_child: "QUARANTINED",
                }

                resolve_restart_resp = httpx.post(
                    f"{coord_url}/v1/incidents/{inc_restart_id}/resolve",
                    timeout=60.0,
                )
                assert resolve_restart_resp.status_code == 200, (
                    f"Resolve restart incident failed: {resolve_restart_resp.text}\n"
                    f"{stack.dump_logs()}"
                )
                assert resolve_restart_resp.json()["phase"] == "RESOLVED"
                assert _query_one(
                    database,
                    "SELECT AttrB FROM Entities WHERE EntityId = @eid",
                    params={"eid": e_restart},
                    param_types={"eid": param_types.STRING},
                ) == ["NORMAL"]
                assert (
                    _query_one(
                        database,
                        "SELECT RecordId FROM Records WHERE RecordId = @rid",
                        params={"rid": r_restart},
                        param_types={"rid": param_types.STRING},
                    )
                    is None
                )

                # --------------------------------------------------------------
                # 10. Resolution, inline + sidecar repair, and zero alerts (I6, I7)
                # --------------------------------------------------------------
                resolve_resp = httpx.post(
                    f"{coord_url}/v1/incidents/{incident_id}/resolve",
                    timeout=60.0,
                )
                assert resolve_resp.status_code == 200, (
                    f"Resolve failed: {resolve_resp.text}\n{stack.dump_logs()}"
                )
                resolve_body = resolve_resp.json()
                assert resolve_body["phase"] == "REVIEW"
                assert resolve_body["open_reviews"] == 1

                with database.snapshot(multi_use=True) as snap:
                    remaining_records = list(
                        snap.execute_sql(
                            "SELECT RecordId FROM Records WHERE RecordId IN UNNEST(@ids)",
                            params={"ids": [r_mid, r_down]},
                            param_types={"ids": param_types.Array(param_types.STRING)},
                        )
                    )
                    si_after = {
                        str(r[0])
                        for r in snap.execute_sql(
                            "SELECT ItemId FROM SidecarItems WHERE ItemId IN UNNEST(@ids)",
                            params={"ids": [si_healthy, si_poison]},
                            param_types={"ids": param_types.Array(param_types.STRING)},
                        )
                    }
                    rh_after = {
                        str(r[0])
                        for r in snap.execute_sql(
                            "SELECT RowKey FROM retcon.RowHeads "
                            "WHERE TableName = 'SidecarItems' AND RowKey IN UNNEST(@rks)",
                            params={"rks": [si_healthy_rk, si_poison_rk]},
                            param_types={"rks": param_types.Array(param_types.STRING)},
                        )
                    }
                    disjoint_row = list(
                        snap.execute_sql(
                            "SELECT AttrB, AttrA, Notes FROM Entities WHERE EntityId = @eid",
                            params={"eid": e_disjoint},
                            param_types={"eid": param_types.STRING},
                        )
                    )
                    overlap_row = list(
                        snap.execute_sql(
                            "SELECT AttrB FROM Entities WHERE EntityId = @eid",
                            params={"eid": e_overlap},
                            param_types={"eid": param_types.STRING},
                        )
                    )
                    healthy_row = list(
                        snap.execute_sql(
                            "SELECT AttrB, Notes FROM Entities WHERE EntityId = @eid",
                            params={"eid": e_healthy},
                            param_types={"eid": param_types.STRING},
                        )
                    )
                    review_rows = list(
                        snap.execute_sql(
                            "SELECT TableName, RowKey, Reason, ConflictColumns, Status "
                            "FROM retcon.ReviewItems WHERE IncidentId = @id",
                            params={"id": incident_id},
                            param_types={"id": param_types.STRING},
                        )
                    )
                    alert_count = list(snap.execute_sql("SELECT COUNT(*) FROM retcon.Alerts"))

                assert remaining_records == []
                assert si_after == {si_healthy}
                assert rh_after == {si_healthy_rk}
                assert disjoint_row == [["NORMAL", "direct-fix-attr", "base"]]
                assert overlap_row == [["PRIORITY"]]
                assert healthy_row == [["NORMAL", last_healthy_note]]
                assert len(review_rows) == 1, review_rows
                rev_table, rev_key, rev_reason, rev_cols, rev_status = review_rows[0]
                assert rev_table == "Entities"
                assert rev_key == e_overlap_rk
                assert rev_reason == "OVERLAP"
                assert rev_status == "OPEN"
                assert "AttrB" in list(rev_cols)
                assert alert_count == [[0]]

                overview_resp = httpx.get(f"{coord_url}/v1/overview", timeout=20.0)
                assert overview_resp.status_code == 200, overview_resp.text
                overview = overview_resp.json()
                for removed_field in ("total_drift_events", "recent_drift", "partitions"):
                    assert removed_field not in overview, overview

                # --------------------------------------------------------------
                # 11. Review resolution & idempotent healing replay (D6)
                # --------------------------------------------------------------
                resolve_review_resp = httpx.post(
                    f"{coord_url}/v1/incidents/{incident_id}/reviews",
                    json={
                        "table": "Entities",
                        "row_key": e_overlap_rk,
                        "choice": "keep_current",
                        "resolved_by": "test-m12-5",
                    },
                    timeout=30.0,
                )
                assert resolve_review_resp.status_code == 200, (
                    f"Resolve review failed: {resolve_review_resp.text}\n{stack.dump_logs()}"
                )
                assert resolve_review_resp.json()["incident_phase"] == "RESOLVED"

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
