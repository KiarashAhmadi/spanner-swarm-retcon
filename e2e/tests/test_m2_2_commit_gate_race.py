"""M2.2 Mid-thought commit-gate race tests on real Cloud Spanner (Invariants I2 and I5).

Ordering A (I2): Agent pauses between read and commit; containment quarantines first;
                 agent tries to commit and is rejected with QuarantinedError.
Ordering B (I5): Agent commits just before quarantine lands on its source row;
                 containment's strong-read sweep catches and quarantines it before
                 marking the incident CONTAINED.
"""

from __future__ import annotations

import threading
import time
import uuid
from typing import Any

import httpx
import pytest
from conftest import SpannerEnv

from retcon_e2e import ControlPlaneStack


def _query_one(database: Any, sql: str, params: dict[str, Any], param_types: dict[str, Any]) -> Any:
    with database.snapshot() as snap:
        rows = list(snap.execute_sql(sql, params=params, param_types=param_types))
    return rows[0] if rows else None


@pytest.mark.integration
def test_i2_mid_thought_commit_rejected_when_quarantine_lands_first(
    spanner_env: SpannerEnv,
) -> None:
    """I2: Mid-thought agent paused between read and commit gets QuarantinedError when quarantine lands first."""
    import retcon
    from google.cloud import spanner

    uid = uuid.uuid4().hex[:8]
    cid = f"c-race-a-{uid}"
    ticket_id = f"t-race-a-{uid}"

    client = retcon.Client(spanner_env.project, spanner_env.instance, spanner_env.database)
    sp_client = spanner.Client(project=spanner_env.project)
    database = sp_client.instance(spanner_env.instance).database(spanner_env.database)

    # 1. Seed customer via IMPORT step.
    importer = client.agent(f"imp-a-{uid}", run_id=f"run-a-{uid}", kind="IMPORT")
    t_imp = importer.turn()
    t_imp.insert(
        "Customers",
        {
            "CustomerId": cid,
            "Name": "Race Customer A",
            "Email": f"{cid}@example.com",
            "Tier": "STANDARD",
            "Notes": "Initial",
        },
    )
    t_imp.commit()

    # 2. Poison root updates customer to VIP.
    root_agent = client.agent(f"agent-07-a-{uid}", run_id=f"run-a-{uid}")
    t_root = root_agent.turn()
    assert t_root.get("Customers", [cid]) is not None
    t_root.update("Customers", {"CustomerId": cid, "Tier": "VIP", "Notes": "Poisoned VIP"})
    root_step_id = t_root.commit().step_id

    # 3. Start coordinator and pause mid-thought agent between read and commit.
    read_done = threading.Event()
    release_commit = threading.Event()
    outcome: dict[str, Any] = {}

    def _mid_thought_worker() -> None:
        try:
            ag = client.agent(f"mid-a-{uid}", run_id=f"run-a-{uid}")
            turn = ag.turn()
            row = turn.get("Customers", [cid])
            assert row is not None and row["Tier"] == "VIP"

            def _pause() -> None:
                read_done.set()
                assert release_commit.wait(timeout=30.0), "Timed out waiting for release_commit"

            turn.think(_pause)
            turn.insert(
                "Tickets",
                {
                    "TicketId": ticket_id,
                    "CustomerId": cid,
                    "Subject": "Mid-thought VIP perk",
                    "Body": "Should be rejected by commit gate",
                    "Status": "OPEN",
                    "Resolution": "",
                },
            )
            res = turn.commit()
            outcome["committed"] = res.step_id
        except Exception as exc:  # noqa: BLE001
            outcome["error"] = exc

    with ControlPlaneStack(
        project=spanner_env.project,
        instance=spanner_env.instance,
        database=spanner_env.database,
    ) as stack:
        coord_url = stack.start_coordinator()

        worker = threading.Thread(target=_mid_thought_worker, daemon=True)
        worker.start()
        assert read_done.wait(timeout=15.0), "Mid-thought agent did not complete read"

        # 4. Quarantine the poison step synchronously while worker is paused in think().
        resp = httpx.post(
            f"{coord_url}/v1/incidents",
            json={
                "step_id": root_step_id,
                "reason": "M2.2 Ordering A test (I2)",
                "flagged_by": "test-m2-2",
            },
            timeout=30.0,
        )
        assert resp.status_code == 200, f"Flag failed: {resp.text}\n{stack.dump_logs()}"
        inc = resp.json()
        assert inc["phase"] == "CONTAINED"

        # 5. Release mid-thought agent; commit MUST fail with QuarantinedError (I2).
        release_commit.set()
        worker.join(timeout=20.0)
        assert not worker.is_alive()

    assert "committed" not in outcome, f"Mid-thought agent unexpectedly committed: {outcome}"
    assert isinstance(outcome.get("error"), retcon.QuarantinedError), (
        f"Expected QuarantinedError (I2), got {outcome.get('error')!r}"
    )

    # Confirm the rejected ticket was never written to Spanner.
    row = _query_one(
        database,
        "SELECT TicketId FROM Tickets WHERE TicketId = @tid",
        {"tid": ticket_id},
        {"tid": spanner.param_types.STRING},
    )
    assert row is None, "Rejected mid-thought write leaked into Tickets"


@pytest.mark.integration
def test_i5_mid_thought_commit_before_quarantine_caught_by_next_sweep(
    spanner_env: SpannerEnv,
) -> None:
    """I5 (and I2): Mid-thought agents committing just before quarantine lands are caught by the next strong-read sweep."""
    import retcon
    from google.cloud import spanner

    uid = uuid.uuid4().hex[:8]
    cid = f"c-race-b-{uid}"

    client = retcon.Client(spanner_env.project, spanner_env.instance, spanner_env.database)
    sp_client = spanner.Client(project=spanner_env.project)
    database = sp_client.instance(spanner_env.instance).database(spanner_env.database)

    # 1. Seed customer via IMPORT step.
    importer = client.agent(f"imp-b-{uid}", run_id=f"run-b-{uid}", kind="IMPORT")
    t_imp = importer.turn()
    t_imp.insert(
        "Customers",
        {
            "CustomerId": cid,
            "Name": "Race Customer B",
            "Email": f"{cid}@example.com",
            "Tier": "STANDARD",
            "Notes": "Initial",
        },
    )
    t_imp.commit()

    # 2. Poison root updates customer.
    root_agent = client.agent(f"agent-07-b-{uid}", run_id=f"run-b-{uid}")
    t_root = root_agent.turn()
    t_root.get("Customers", [cid])
    t_root.update("Customers", {"CustomerId": cid, "Tier": "VIP", "Notes": "Poisoned VIP"})
    root_step_id = t_root.commit().step_id

    # 3. Create 28 downstream steps (> 1 batch of 25) so containment performs multiple batch txns.
    leaf_ticket_id = ""
    for i in range(1, 29):
        ag = client.agent(f"down-b-{uid}-{i:02d}", run_id=f"run-b-{uid}")
        turn = ag.turn()
        turn.get("Customers", [cid])
        tid = f"t-down-b-{uid}-{i:02d}"
        turn.insert(
            "Tickets",
            {
                "TicketId": tid,
                "CustomerId": cid,
                "Subject": f"Downstream {i}",
                "Body": "Derived from poisoned VIP",
                "Status": "OPEN",
                "Resolution": "",
            },
        )
        turn.commit()
        leaf_ticket_id = tid

    # 4. Prepare 6 mid-thought agents that all read the leaf ticket BEFORE containment starts.
    #    Stagger their commits across [0ms, 10ms, 25ms, 60ms, 120ms, 250ms] while containment runs:
    #    - The earliest commits land BEFORE quarantine reaches the leaf ticket (Ordering B) and MUST
    #      be caught by containment's strong-read sweep before CONTAINED (I5).
    #    - Any commit landing AFTER quarantine reaches the leaf ticket MUST raise QuarantinedError (I2).
    delays_ms = (0, 10, 25, 60, 120, 250)
    ready_events = [threading.Event() for _ in delays_ms]
    go_event = threading.Event()
    results_lock = threading.Lock()
    committed_steps: list[tuple[int, str, str]] = []
    rejected_agents: list[int] = []
    unexpected_errors: list[tuple[int, Exception]] = []

    def _racer(idx: int, delay_ms: int) -> None:
        tid = f"t-racer-b-{uid}-{idx}"
        try:
            ag = client.agent(f"racer-b-{uid}-{idx}", run_id=f"run-b-{uid}")
            turn = ag.turn()
            row = turn.get("Tickets", [leaf_ticket_id])
            assert row is not None

            def _wait_and_stagger() -> None:
                ready_events[idx].set()
                assert go_event.wait(timeout=30.0)
                if delay_ms > 0:
                    time.sleep(delay_ms / 1000.0)

            turn.think(_wait_and_stagger)
            turn.insert(
                "Tickets",
                {
                    "TicketId": tid,
                    "CustomerId": cid,
                    "Subject": f"Racer {idx}",
                    "Body": "Committed during containment race",
                    "Status": "OPEN",
                    "Resolution": "",
                },
            )
            res = turn.commit()
            with results_lock:
                committed_steps.append((idx, res.step_id, tid))
        except retcon.QuarantinedError:
            with results_lock:
                rejected_agents.append(idx)
        except Exception as exc:  # noqa: BLE001
            with results_lock:
                unexpected_errors.append((idx, exc))

    with ControlPlaneStack(
        project=spanner_env.project,
        instance=spanner_env.instance,
        database=spanner_env.database,
    ) as stack:
        coord_url = stack.start_coordinator()

        threads = [
            threading.Thread(target=_racer, args=(i, d), daemon=True)
            for i, d in enumerate(delays_ms)
        ]
        for t in threads:
            t.start()
        for ev in ready_events:
            assert ev.wait(timeout=15.0), "Racer failed to complete pre-containment read"

        # Fire containment and racers together; agent 0 commits immediately while containment starts.
        coord_resp_holder: dict[str, Any] = {}

        def _run_containment() -> None:
            # Give agent 0 a 15ms head-start right as containment kicks off so Ordering B is
            # guaranteed to occur alongside concurrent containment sweeps.
            time.sleep(0.015)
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
        go_event.set()

        c_thread.join(timeout=50.0)
        for t in threads:
            t.join(timeout=30.0)

        resp = coord_resp_holder.get("resp")
        assert resp is not None and resp.status_code == 200, (
            f"Containment failed: {resp.text if resp else 'no response'}\n{stack.dump_logs()}"
        )
        inc = resp.json()
        assert inc["phase"] == "CONTAINED"

    assert unexpected_errors == [], f"Unexpected errors in race workers: {unexpected_errors}"
    assert len(committed_steps) >= 1, (
        "Expected at least one early mid-thought agent to commit before quarantine landed (Ordering B)"
    )
    assert len(committed_steps) + len(rejected_agents) == len(delays_ms)

    # Every mid-thought agent that beat quarantine and committed MUST be QUARANTINED after CONTAINED (I5).
    for idx, step_id, tid in committed_steps:
        step_row = _query_one(
            database,
            "SELECT Status, IncidentId FROM AgentSteps WHERE StepId = @sid",
            {"sid": step_id},
            {"sid": spanner.param_types.STRING},
        )
        assert step_row is not None
        assert step_row[0] == "QUARANTINED", (
            f"Racer {idx} (step={step_id}, ticket={tid}) escaped containment with Status={step_row[0]!r} (violates I5)"
        )
        assert step_row[1] == inc["incident_id"]
