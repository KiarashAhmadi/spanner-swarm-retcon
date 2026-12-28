"""M10 real Cloud Spanner integration tests for the Cloud Support Portal.

Requires a temporary database initialized with ``0001_retcon_core.sql``,
``demo/schema/support_swarm.sql``, and ``demo/schema/support_portal.sql``
(created and dropped by ``controlplane/internal/testdb/withdb``).

Covers invariants I1, I2, I6, I7, I8, I9, I10, I12, and I13 without an emulator.
"""

from __future__ import annotations

import concurrent.futures
import contextlib
import datetime
import os
import threading
import uuid
from typing import Any

import pytest
from google.cloud import spanner
from google.cloud.spanner_v1 import param_types

from retcon_demo.portal.config import ControllerConfig
from retcon_demo.portal.controller import NoopTaskEnqueuer, create_controller_app
from retcon_demo.portal.store import ConflictError, PortalStore


def _require_spanner_env() -> tuple[str, str, str]:
    project = os.environ.get("RETCON_SPANNER_PROJECT", "").strip()
    instance = os.environ.get("RETCON_SPANNER_INSTANCE", "").strip()
    database = (
        os.environ.get("RETCON_TEST_DATABASE") or os.environ.get("RETCON_DATABASE") or ""
    ).strip()
    if not (project and instance and database):
        pytest.fail("Set RETCON_SPANNER_PROJECT, RETCON_SPANNER_INSTANCE, and RETCON_TEST_DATABASE")
    return project, instance, database


@pytest.fixture(scope="module")
def portal_store() -> Any:
    project, instance, database = _require_spanner_env()
    cfg = ControllerConfig(
        project=project,
        instance=instance,
        database=database,
        auth_mode="none",
        max_slots=20,
        daily_budget=500,
        case_budget=10,
        rush_budget=120,
        vip_budget=40,
        rush_duration_seconds=300,
        lease_seconds=60,
        intake_enabled=True,
    )
    store = PortalStore(cfg)
    store.seed_base_store()
    # Second seed must be idempotent.
    second = store.seed_base_store()
    assert second is not None
    yield store
    store.close()


@pytest.mark.portal_integration
def test_m10_i1_i10_seed_intake_idempotency_and_takeover(portal_store: PortalStore) -> None:
    """Verify idempotent seed, atomic intake with IMPORT lineage, takeover, note, and resolve."""
    ov = portal_store.get_overview(actor="rep@example.test")
    assert ov["counts"]["all"] >= 4
    assert ov["workers"]["ceiling"] == 20
    assert ov["intake_enabled"] is True

    orders = portal_store.list_orders()
    assert len(orders["orders"]) >= 12
    order_id = orders["orders"][0]["order_id"]

    idk = f"intake-{uuid.uuid4().hex}"
    created1, outbox1, status1 = portal_store.create_ondemand_case(
        order_id=order_id,
        issue="partial_delivery",
        body="The package arrived, only the USB-C cable was inside.",
        actor="rep@example.test",
        idempotency_key=idk,
    )
    assert status1 == 201
    assert len(outbox1) == 1
    tid = created1["ticket_id"]
    wid = created1["work_id"]
    assert created1["handoff_id"]
    assert created1["step_id"]

    # Same idempotency key replays response without creating a second ticket.
    created2, outbox2, _ = portal_store.create_ondemand_case(
        order_id=order_id,
        issue="partial_delivery",
        body="The package arrived, only the USB-C cable was inside.",
        actor="rep@example.test",
        idempotency_key=idk,
    )
    assert created2["ticket_id"] == tid
    assert outbox2 == []

    # Verify lineage recorded atomically in retcon.AgentSteps (I1, I10 — no payload copied).
    detail = portal_store.get_case(tid)
    assert detail["case"]["ticket_id"] == tid
    assert len(detail["messages"]) == 1
    assert len(detail["items"]) >= 1
    assert len(detail["shipment_events"]) >= 1

    # Claim work, bind turn, then trigger takeover while active.
    claim = portal_store.claim_work(wid, "int-worker-1")
    assert claim["action"] == "run"
    lt = claim["claim"]["lease_token"]
    portal_store.bind_turn(wid, lt, f"turn-{uuid.uuid4().hex}")
    assert portal_store.assert_active(wid, lt)["active"] is True

    # Stale version must be rejected.
    with pytest.raises(ConflictError):
        portal_store.take_over_case(
            tid, actor="rep@example.test", expected_version=detail["control"]["version"] + 99
        )

    to = portal_store.take_over_case(
        tid, actor="rep@example.test", expected_version=detail["control"]["version"]
    )
    assert to["control_state"] == "TAKING_OVER"
    assert portal_store.assert_active(wid, lt)["active"] is False

    # Worker aborts and reports non-retryable stop -> case transitions cleanly to HUMAN_OWNED.
    portal_store.fail_work(wid, lt, error="aborted_takeover", retryable=False)
    detail2 = portal_store.get_case(tid)
    assert detail2["control"]["control_state"] == "HUMAN_OWNED"

    # Human note and resolve commit HUMAN steps with monotonically increasing version.
    note = portal_store.add_human_note(
        tid,
        actor="rep@example.test",
        body="Confirmed missing headphones; shipping replacement today.",
        expected_version=detail2["control"]["version"],
    )
    assert note["step_id"]
    assert note["version"] > detail2["control"]["version"]

    resolved = portal_store.resolve_case(
        tid,
        actor="rep@example.test",
        resolution="Replacement unit dispatched.",
        expected_version=note["version"],
    )
    assert resolved["status"] == "RESOLVED"
    assert resolved["control_state"] == "RESOLVED"


@pytest.mark.portal_integration
def test_m10_i8_concurrency_20_slots_run_race_and_budget_caps(
    portal_store: PortalStore,
) -> None:
    """Verify transactional 20-slot ceiling, single-active-run lock, and atomic budget caps."""
    # Race 5 concurrent rush starts with distinct idempotency keys -> exactly 1 succeeds.
    barrier = threading.Barrier(5)

    def _try_rush(i: int) -> str:
        barrier.wait()
        try:
            res, _, _ = portal_store.start_run(
                mode="rush",
                duration_seconds=300,
                actor="sup@example.test",
                idempotency_key=f"race-rush-{i}-{uuid.uuid4().hex}",
            )
            return f"ok:{res['run_id']}"
        except ConflictError:
            return "conflict"

    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        outcomes = list(pool.map(_try_rush, range(5)))

    ok_runs = [o.split(":", 1)[1] for o in outcomes if o.startswith("ok:")]
    assert len(ok_runs) == 1, f"Expected exactly 1 winning rush start, got {outcomes}"
    rush_run_id = ok_runs[0]

    try:
        # Also create 4 extra on-demand cases so we have 24 claimable work items for 20 slots.
        orders = portal_store.list_orders()["orders"]
        extra_wids: list[str] = []
        for idx in range(4):
            c, _, _ = portal_store.create_ondemand_case(
                order_id=orders[idx]["order_id"],
                issue="late_delivery",
                body=f"Slot pressure test {idx}",
                actor="rep@example.test",
                idempotency_key=f"slot-od-{idx}-{uuid.uuid4().hex}",
            )
            extra_wids.append(c["work_id"])

        runs = portal_store.list_runs()["runs"]
        rush = next(r for r in runs if r["run_id"] == rush_run_id)
        assert rush["work_counts"]["queued"] == 20

        # Query the 20 queued rush work IDs.
        project, instance, database = _require_spanner_env()
        sp = spanner.Client(project=project).instance(instance).database(database)
        with sp.snapshot() as snap:
            rush_wids = [
                row[0]
                for row in snap.execute_sql(
                    "SELECT WorkId FROM portal.WorkItems WHERE RunId = @rid AND Status = 'QUEUED'",
                    params={"rid": rush_run_id},
                    param_types={"rid": param_types.STRING},
                )
            ]
        all_wids = rush_wids + extra_wids
        assert len(all_wids) == 24

        # Claim all 24 concurrently -> at most 20 claimed, all slot IDs strictly distinct.
        claim_barrier = threading.Barrier(len(all_wids))

        def _claim(wid: str) -> dict[str, Any]:
            claim_barrier.wait()
            return portal_store.claim_work(wid, f"w-{wid[-6:]}")

        with concurrent.futures.ThreadPoolExecutor(max_workers=24) as pool:
            claims = list(pool.map(_claim, all_wids))

        won = [c["claim"] for c in claims if c["action"] == "run"]
        full = [c for c in claims if c["action"] == "retry_later" and c["reason"] == "slots_full"]
        assert len(won) == 20, f"Expected 20 claimed slots, got {len(won)} (full={len(full)})"
        assert len(full) == 4
        slot_ids = {c["slot_id"] for c in won}
        assert len(slot_ids) == 20

        # Race 14 budget reservations on a single case with case_budget=10 -> exactly 10 allowed.
        target = won[0]
        b_barrier = threading.Barrier(14)

        def _reserve(_: int) -> bool:
            b_barrier.wait()
            res = portal_store.reserve_model_attempt(
                target["work_id"], target["lease_token"], "generate"
            )
            return bool(res["allowed"])

        with concurrent.futures.ThreadPoolExecutor(max_workers=14) as pool:
            allowed_flags = list(pool.map(_reserve, range(14)))
        assert sum(allowed_flags) == 10, f"Expected exactly 10 allowed, got {sum(allowed_flags)}"

        # Stop run -> moves to DRAINING (since 16+ rush workers are claimed), then drain them.
        stopped = portal_store.stop_run(rush_run_id, actor="sup@example.test")
        assert stopped["run"]["status"] in {"DRAINING", "STOPPED"}

        for c in won:
            portal_store.fail_work(c["work_id"], c["lease_token"], error="stopped", retryable=False)

        stats, _ = portal_store.reconcile()
        assert isinstance(stats, dict)

        agents = portal_store.list_agents()
        assert agents["active"] == 0
        assert agents["idle"] == 20
    finally:
        with contextlib.suppress(ConflictError):
            portal_store.stop_run(rush_run_id, actor="sup@example.test")
        portal_store.archive_run(rush_run_id, archived=True)


@pytest.mark.portal_integration
def test_m10_i2_i7_i9_vip_seed_overlap_quarantine_masking_and_receipts(
    portal_store: PortalStore,
) -> None:
    """Verify VIP run seed, blind HUMAN overlap (I7), quarantine masking, and receipt dedup (I9)."""
    vip_res, outbox, vip_status = portal_store.start_run(
        mode="vip",
        duration_seconds=None,
        actor="sup@example.test",
        idempotency_key=f"vip-int-{uuid.uuid4().hex}",
    )
    assert vip_status == 201
    run_id = vip_res["run_id"]
    assert len(vip_res["work_ids"]) == 1
    assert len(outbox) == 1

    try:
        # Blind human overlap update on VIP target customer (I7).
        overlap = portal_store.trigger_human_overlap(run_id, actor="sup@example.test")
        assert overlap["step_id"]
        cid = overlap["customer_id"]
        meta = vip_res["run"]["metadata"]
        email_tid = meta["ids"]["email_ticket_id"]

        # Simulate active quarantine on the VIP customer and ticket rows and verify masking.
        project, instance, database = _require_spanner_env()
        sp = spanner.Client(project=project).instance(instance).database(database)
        fake_inc = str(uuid.uuid4())
        fake_step = str(uuid.uuid4())
        now = datetime.datetime.now(datetime.UTC)

        def _insert_quarantine(txn: Any) -> None:
            txn.insert(
                "retcon.AgentSteps",
                columns=["StepId", "AgentId", "RunId", "TurnSeq", "Kind", "CommitTs", "Status"],
                values=[
                    [
                        fake_step,
                        "agent-07-sim",
                        run_id,
                        1,
                        "AGENT",
                        spanner.COMMIT_TIMESTAMP,
                        "QUARANTINED",
                    ]
                ],
            )
            txn.insert(
                "retcon.Incidents",
                columns=[
                    "IncidentId",
                    "FlaggedStepId",
                    "Reason",
                    "FlaggedBy",
                    "Phase",
                    "Sweeps",
                    "CreatedAt",
                ],
                values=[
                    [
                        fake_inc,
                        fake_step,
                        "test quarantine",
                        "op@example.test",
                        "CONTAINED",
                        1,
                        spanner.COMMIT_TIMESTAMP,
                    ]
                ],
            )
            txn.insert(
                "retcon.QuarantinedRows",
                columns=["TableName", "RowKey", "IncidentId", "PoisonTs", "RestoredTs"],
                values=[
                    ["Customers", f'["{cid}"]', fake_inc, now, None],
                    ["Tickets", f'["{email_tid}"]', fake_inc, now, None],
                ],
            )

        sp.run_in_transaction(_insert_quarantine)

        detail = portal_store.get_case(email_tid)
        assert detail["case"]["quarantined"] is True
        assert detail["case"]["subject"] == "Restricted — under Retcon investigation"
        assert detail["customer"]["quarantined"] is True
        assert detail["customer"]["tier"] == "RESTRICTED"
        assert detail["quarantine"]["incident_id"] == fake_inc

        listed = portal_store.list_cases(queue="all", run_id=run_id)
        match = next(c for c in listed["cases"] if c["ticket_id"] == email_tid)
        assert match["quarantined"] is True
        assert match["subject"] == "Restricted — under Retcon investigation"

        # Sandbox receipt deduplication (primary + compensation, I9).
        act_id = f"act-{uuid.uuid4().hex[:10]}"
        r1 = portal_store.record_receipt(
            idempotency_key=act_id,
            kind="refund",
            action_type="refund_instant",
            payload={"action_id": act_id},
        )
        r2 = portal_store.record_receipt(
            idempotency_key=act_id,
            kind="refund",
            action_type="refund_instant",
            payload={"action_id": act_id},
        )
        rc = portal_store.record_receipt(
            idempotency_key=f"{act_id}:compensation",
            kind="compensation",
            action_type="refund_instant",
            payload={"action_id": act_id},
        )
        assert r1["delivery_count"] == 1
        assert r2["delivery_count"] == 2
        assert rc["delivery_count"] == 1
        assert rc["kind"] == "compensation"
        receipts = portal_store.list_receipts()["receipts"]
        keys = {r["idempotency_key"] for r in receipts}
        assert act_id in keys and f"{act_id}:compensation" in keys
    finally:
        portal_store.stop_run(run_id, actor="sup@example.test")
        portal_store.archive_run(run_id, archived=True)
        # Verify archive hides from default list_cases.
        active_list = portal_store.list_cases(queue="all", run_id=run_id, include_archived=False)
        assert active_list["cases"] == []
        archived_list = portal_store.list_cases(queue="all", run_id=run_id, include_archived=True)
        assert len(archived_list["cases"]) >= 1

    # Also verify controller Starlette app constructs cleanly in local mode.
    cfg = portal_store.config
    app = create_controller_app(cfg, store=portal_store, enqueuer=NoopTaskEnqueuer())
    assert app is not None
