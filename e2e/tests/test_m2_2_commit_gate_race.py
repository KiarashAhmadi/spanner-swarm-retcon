"""M2.2 Mid-thought commit-gate race tests over ``retcon-mcp`` (Invariants I2 and I5).

Synchronizes on real MCP ``get_row`` reads between ``begin_turn`` and ``commit_turn``
using threading primitives (zero sleeps) to exercise both serialization orders:

Ordering A (I2): Agent pauses between read and commit; containment quarantines first;
                 agent tries to commit and is rejected with ``MCPQuarantinedError``.
Ordering B (I5): Agent commits before quarantine lands on its source row while
                 containment runs concurrently; containment's strong-read sweep catches
                 and quarantines it before marking the incident ``CONTAINED``.
"""

from __future__ import annotations

import concurrent.futures
import threading
import uuid
from contextlib import ExitStack
from typing import Any

import httpx
import pytest
from conftest import SpannerEnv
from retcon_demo.portal.mcp_client import MCPQuarantinedError, SyncStreamableHTTPMCPClient

from retcon_e2e import ControlPlaneStack, ManagedMCPServer


def _query_one(database: Any, sql: str, params: dict[str, Any], param_types: dict[str, Any]) -> Any:
    with database.snapshot() as snap:
        rows = list(snap.execute_sql(sql, params=params, param_types=param_types))
    return rows[0] if rows else None


@pytest.mark.integration
def test_i2_mid_thought_commit_rejected_when_quarantine_lands_first(
    spanner_env: SpannerEnv,
    mcp_server: ManagedMCPServer,
    mcp_client: SyncStreamableHTTPMCPClient,
) -> None:
    """I2: Mid-thought MCP turn paused after get_row gets MCPQuarantinedError when quarantined first."""
    from google.cloud import spanner

    uid = uuid.uuid4().hex[:8]
    eid = f"e-race-a-{uid}"
    record_id = f"r-race-a-{uid}"

    client = mcp_client
    sp_client = spanner.Client(project=spanner_env.project)
    database = sp_client.instance(spanner_env.instance).database(spanner_env.database)

    read_done = threading.Event()
    release_commit = threading.Event()
    outcome: dict[str, Any] = {}

    def _mid_thought_worker() -> None:
        try:
            turn = client.begin_turn(agent_id=f"mid-a-{uid}", run_id=f"run-a-{uid}")
            tid = turn["turn_id"]
            row = client.get_row(tid, "Entities", {"EntityId": eid})
            assert row is not None and row["AttrB"] == "ELEVATED"

            read_done.set()
            assert release_commit.wait(timeout=30.0), "Timed out waiting for release_commit"

            client.insert_row(
                tid,
                "Records",
                {
                    "RecordId": record_id,
                    "EntityId": eid,
                    "Amount": 100,
                    "Score": 1,
                    "State": "ACTIVE",
                    "Body": "Should be rejected by commit gate",
                },
            )
            outcome["committed"] = client.commit_turn(tid)["step_id"]
        except Exception as exc:  # noqa: BLE001
            outcome["error"] = exc

    worker: threading.Thread | None = None
    with ExitStack() as cleanup:
        cleanup.callback(sp_client.close)

        def _stop_worker() -> None:
            release_commit.set()
            if worker is not None and worker.is_alive():
                worker.join(timeout=10.0)

        cleanup.callback(_stop_worker)

        # 1. Seed entity via MCP IMPORT turn.
        t_imp = client.begin_turn(agent_id=f"imp-a-{uid}", run_id=f"run-a-{uid}", kind="IMPORT")
        client.insert_row(
            t_imp["turn_id"],
            "Entities",
            {
                "EntityId": eid,
                "Label": "Race Entity A",
                "AttrA": f"{eid}@example.com",
                "AttrB": "NORMAL",
                "Notes": "Initial",
            },
        )
        client.commit_turn(t_imp["turn_id"])

        # 2. Poison root updates entity to ELEVATED.
        t_root = client.begin_turn(agent_id=f"agent-07-a-{uid}", run_id=f"run-a-{uid}")
        assert client.get_row(t_root["turn_id"], "Entities", {"EntityId": eid}) is not None
        client.update_row(
            t_root["turn_id"],
            "Entities",
            {"EntityId": eid, "AttrB": "ELEVATED", "Notes": "Poisoned state"},
        )
        root_step_id = client.commit_turn(t_root["turn_id"])["step_id"]

        # 3. Start coordinator and pause mid-thought agent between real MCP get_row and commit_turn.
        with ControlPlaneStack(
            project=spanner_env.project,
            instance=spanner_env.instance,
            database=spanner_env.database,
        ) as stack:
            coord_url = stack.start_coordinator()

            worker = threading.Thread(target=_mid_thought_worker, daemon=True)
            worker.start()
            assert read_done.wait(timeout=15.0), "Mid-thought agent did not complete read"

            # 4. Quarantine the poison step synchronously while worker is paused mid-thought.
            resp = httpx.post(
                f"{coord_url}/v1/incidents",
                json={
                    "step_id": root_step_id,
                    "reason": "M2.2 Ordering A test (I2)",
                    "flagged_by": "test-m2-2",
                },
                timeout=30.0,
            )
            assert resp.status_code == 200, (
                f"Flag failed: {resp.text}\n{stack.dump_logs()}\n{mcp_server.dump_logs()}"
            )
            inc = resp.json()
            assert inc["phase"] == "CONTAINED"

            # 5. Release mid-thought agent; commit MUST fail with MCPQuarantinedError (I2).
            release_commit.set()
            worker.join(timeout=20.0)
            assert not worker.is_alive()

        assert "committed" not in outcome, f"Mid-thought agent unexpectedly committed: {outcome}"
        err = outcome.get("error")
        assert isinstance(err, MCPQuarantinedError), (
            f"Expected MCPQuarantinedError (I2), got {err!r}"
        )
        assert err.code == "QUARANTINED"
        assert err.retryable is False
        assert err.stop is True

        # Confirm the rejected record was never written to Spanner.
        row = _query_one(
            database,
            "SELECT RecordId FROM Records WHERE RecordId = @rid",
            {"rid": record_id},
            {"rid": spanner.param_types.STRING},
        )
        assert row is None, "Rejected mid-thought write leaked into Records"


@pytest.mark.integration
def test_i5_mid_thought_commit_before_quarantine_caught_by_next_sweep(
    spanner_env: SpannerEnv,
    mcp_server: ManagedMCPServer,
    mcp_client: SyncStreamableHTTPMCPClient,
) -> None:
    """I5 (and I2): Mid-thought MCP turns committing before quarantine are caught before CONTAINED."""
    from google.cloud import spanner

    uid = uuid.uuid4().hex[:8]
    eid = f"e-race-b-{uid}"

    client = mcp_client
    sp_client = spanner.Client(project=spanner_env.project)
    database = sp_client.instance(spanner_env.instance).database(spanner_env.database)

    concurrent_count = 4
    total_racers = 1 + concurrent_count  # idx 0 = deterministic early commit; 1..4 = barrier race
    early_ready = threading.Event()
    early_go = threading.Event()
    early_committed = threading.Event()
    race_ready = [threading.Event() for _ in range(concurrent_count)]
    race_barrier = threading.Barrier(1 + concurrent_count)
    results_lock = threading.Lock()
    committed_steps: list[tuple[int, str, str]] = []
    rejected_agents: list[tuple[int, str]] = []
    unexpected_errors: list[tuple[int, Exception]] = []
    threads: list[threading.Thread] = []

    with ExitStack() as cleanup:
        cleanup.callback(sp_client.close)

        def _cleanup_threads() -> None:
            early_go.set()
            race_barrier.abort()
            for t in threads:
                if t.is_alive():
                    t.join(timeout=10.0)

        cleanup.callback(_cleanup_threads)

        # 1. Seed entity via MCP IMPORT turn.
        t_imp = client.begin_turn(agent_id=f"imp-b-{uid}", run_id=f"run-b-{uid}", kind="IMPORT")
        client.insert_row(
            t_imp["turn_id"],
            "Entities",
            {
                "EntityId": eid,
                "Label": "Race Entity B",
                "AttrA": f"{eid}@example.com",
                "AttrB": "NORMAL",
                "Notes": "Initial",
            },
        )
        client.commit_turn(t_imp["turn_id"])

        # 2. Poison root updates entity.
        t_root = client.begin_turn(agent_id=f"agent-07-b-{uid}", run_id=f"run-b-{uid}")
        client.get_row(t_root["turn_id"], "Entities", {"EntityId": eid})
        client.update_row(
            t_root["turn_id"],
            "Entities",
            {"EntityId": eid, "AttrB": "ELEVATED", "Notes": "Poisoned state"},
        )
        root_step_id = client.commit_turn(t_root["turn_id"])["step_id"]

        # 3. Create 28 downstream steps (> 1 batch of 25) so containment executes multiple batches.
        def _create_downstream(i: int) -> None:
            turn = client.begin_turn(agent_id=f"down-b-{uid}-{i:02d}", run_id=f"run-b-{uid}")
            tid = turn["turn_id"]
            assert client.get_row(tid, "Entities", {"EntityId": eid}) is not None
            client.insert_row(
                tid,
                "Records",
                {
                    "RecordId": f"r-down-b-{uid}-{i:02d}",
                    "EntityId": eid,
                    "Amount": i * 10,
                    "Score": i,
                    "State": "ACTIVE",
                    "Body": "Derived from poisoned state",
                },
            )
            client.commit_turn(tid)

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(_create_downstream, range(1, 29)))
        leaf_record_id = f"r-down-b-{uid}-28"

        # 4. Prepare mid-thought MCP racers synchronized strictly on events/barriers (no sleeps).
        #    - Racer 0 completes get_row and commits right before containment triggers,
        #      deterministically exercising Ordering B without sleep-based head starts.
        #    - Racers 1..4 complete get_row and stage insert_row, then release simultaneously with
        #      containment on race_barrier: any commit beating quarantine on leaf_record_id MUST be
        #      caught before CONTAINED (I5); any commit losing MUST raise MCPQuarantinedError (I2).
        def _racer(idx: int) -> None:
            rid = f"r-racer-b-{uid}-{idx}"
            try:
                turn = client.begin_turn(agent_id=f"racer-b-{uid}-{idx}", run_id=f"run-b-{uid}")
                tid = turn["turn_id"]
                row = client.get_row(tid, "Records", {"RecordId": leaf_record_id})
                assert row is not None
                client.insert_row(
                    tid,
                    "Records",
                    {
                        "RecordId": rid,
                        "EntityId": eid,
                        "Amount": idx,
                        "Score": 0,
                        "State": "ACTIVE",
                        "Body": "Committed during containment race",
                    },
                )
                if idx == 0:
                    early_ready.set()
                    assert early_go.wait(timeout=30.0)
                    res = client.commit_turn(tid)
                    with results_lock:
                        committed_steps.append((idx, res["step_id"], rid))
                    early_committed.set()
                    return

                race_ready[idx - 1].set()
                race_barrier.wait(timeout=30.0)
                res = client.commit_turn(tid)
                with results_lock:
                    committed_steps.append((idx, res["step_id"], rid))
            except MCPQuarantinedError:
                with results_lock:
                    rejected_agents.append((idx, rid))
            except Exception as exc:  # noqa: BLE001
                with results_lock:
                    unexpected_errors.append((idx, exc))
            finally:
                if idx == 0:
                    early_committed.set()

        with ControlPlaneStack(
            project=spanner_env.project,
            instance=spanner_env.instance,
            database=spanner_env.database,
        ) as stack:
            coord_url = stack.start_coordinator()

            threads.extend(
                threading.Thread(target=_racer, args=(i,), daemon=True) for i in range(total_racers)
            )
            for t in threads:
                t.start()
            assert early_ready.wait(timeout=20.0), "Early racer failed to complete read"
            for ev in race_ready:
                assert ev.wait(timeout=20.0), "Concurrent racer failed to complete read"

            # Guarantee Ordering B with racer 0 before firing barrier-synchronized race.
            early_go.set()
            assert early_committed.wait(timeout=20.0), "Early racer failed to commit"

            coord_resp_holder: dict[str, Any] = {}

            def _run_containment() -> None:
                race_barrier.wait(timeout=30.0)
                coord_resp_holder["resp"] = httpx.post(
                    f"{coord_url}/v1/incidents",
                    json={
                        "step_id": root_step_id,
                        "reason": "M2.2 Ordering B race test (I5)",
                        "flagged_by": "test-m2-2",
                    },
                    timeout=45.0,
                )

            c_thread = threading.Thread(target=_run_containment, daemon=True)
            c_thread.start()

            c_thread.join(timeout=50.0)
            for t in threads:
                t.join(timeout=30.0)

            resp = coord_resp_holder.get("resp")
            assert resp is not None and resp.status_code == 200, (
                f"Containment failed: {resp.text if resp else 'no response'}\n"
                f"{stack.dump_logs()}\n{mcp_server.dump_logs()}"
            )
            inc = resp.json()
            assert inc["phase"] == "CONTAINED"

        assert unexpected_errors == [], f"Unexpected errors in race workers: {unexpected_errors}"
        assert len(committed_steps) >= 1, (
            "Expected at least one mid-thought agent to commit before quarantine (Ordering B)"
        )
        assert len(committed_steps) + len(rejected_agents) == total_racers

        # Every mid-thought agent that committed MUST be QUARANTINED after CONTAINED (I5).
        for idx, step_id, rid in committed_steps:
            step_row = _query_one(
                database,
                "SELECT Status, IncidentId FROM retcon.AgentSteps WHERE StepId = @sid",
                {"sid": step_id},
                {"sid": spanner.param_types.STRING},
            )
            assert step_row is not None
            assert step_row[0] == "QUARANTINED", (
                f"Racer {idx} (step={step_id}, record={rid}) escaped containment "
                f"with Status={step_row[0]!r} (violates I5)"
            )
            assert step_row[1] == inc["incident_id"]

        # Every rejected mid-thought agent's record MUST never appear in Spanner (I2).
        for idx, rid in rejected_agents:
            leaked = _query_one(
                database,
                "SELECT RecordId FROM Records WHERE RecordId = @rid",
                {"rid": rid},
                {"rid": spanner.param_types.STRING},
            )
            assert leaked is None, f"Rejected racer {idx} record {rid} leaked into Records (I2)"
