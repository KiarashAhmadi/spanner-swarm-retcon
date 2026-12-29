"""M10/M13.3 real Cloud Spanner integration tests for the Cloud Support Portal.

Requires a temporary database initialized with ``0001_retcon_core.sql``,
``demo/schema/support_swarm.sql``, and ``demo/schema/support_portal.sql``
(created and dropped by ``controlplane/internal/testdb/withdb``). All tracked
controller writes execute through a managed loopback ``retcon-mcp`` server
(``portal_mcp_server`` / ``portal_mcp_client`` in ``demo/tests/conftest.py``).

Covers invariants I1, I2, I6, I7, I8, I10, I12, and I13 without an emulator.
"""

from __future__ import annotations

import concurrent.futures
import contextlib
import datetime
import json
import os
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from google.cloud import spanner
from google.cloud.spanner_v1 import KeySet, param_types

from retcon_demo.portal.config import ControllerConfig
from retcon_demo.portal.controller import NoopTaskEnqueuer, create_controller_app, flush_outbox
from retcon_demo.portal.mcp_client import MCPClientError
from retcon_demo.portal.store import ConflictError, PortalStore, ServiceUnavailableError


def _require_spanner_env() -> tuple[str, str, str]:
    project = os.environ.get("RETCON_SPANNER_PROJECT", "").strip()
    instance = os.environ.get("RETCON_SPANNER_INSTANCE", "").strip()
    database = (
        os.environ.get("RETCON_TEST_DATABASE") or os.environ.get("RETCON_DATABASE") or ""
    ).strip()
    if not (project and instance and database):
        pytest.fail("Set RETCON_SPANNER_PROJECT, RETCON_SPANNER_INSTANCE, and RETCON_TEST_DATABASE")
    return project, instance, database


def _make_config(
    *,
    mcp_url: str,
    lease_seconds: int = 60,
    intake_enabled: bool = True,
) -> ControllerConfig:
    project, instance, database = _require_spanner_env()
    return ControllerConfig(
        project=project,
        instance=instance,
        database=database,
        auth_mode="none",
        mcp_url=mcp_url,
        max_slots=20,
        daily_budget=500,
        case_budget=10,
        rush_budget=120,
        vip_budget=40,
        rush_duration_seconds=300,
        lease_seconds=lease_seconds,
        intake_enabled=intake_enabled,
    )


class _FaultInjectingMCPClient:
    """Thread-safe ``SyncMCPClient`` proxy with one-shot before/after fault and gate hooks."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self._lock = threading.Lock()
        self.calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []
        self.commit_results: list[dict[str, Any]] = []
        self.commit_turn_ids: list[str] = []
        self.begin_results: list[dict[str, Any]] = []
        self.turn_agents: dict[str, str] = {}
        self._before: list[tuple[str, Callable[..., bool], Callable[[], None]]] = []
        self._after: list[tuple[str, Callable[..., bool], Callable[[Any], None]]] = []

    def reset(self) -> None:
        with self._lock:
            self.calls.clear()
            self.commit_results.clear()
            self.commit_turn_ids.clear()
            self.begin_results.clear()
            self.turn_agents.clear()
            self._before.clear()
            self._after.clear()

    def count(self, method: str) -> int:
        with self._lock:
            return sum(1 for name, _, _ in self.calls if name == method)

    def fail_before(
        self,
        method: str,
        exc: Exception,
        *,
        predicate: Callable[..., bool] | None = None,
    ) -> None:
        pred = predicate or (lambda *_a, **_kw: True)

        def _raise() -> None:
            raise exc

        with self._lock:
            self._before.append((method, pred, _raise))

    def fail_after(
        self,
        method: str,
        exc: Exception,
        *,
        predicate: Callable[..., bool] | None = None,
    ) -> None:
        pred = predicate or (lambda *_a, **_kw: True)

        def _raise(_res: Any) -> None:
            raise exc

        with self._lock:
            self._after.append((method, pred, _raise))

    def on_after(
        self,
        method: str,
        callback: Callable[[Any], None],
        *,
        predicate: Callable[..., bool] | None = None,
    ) -> None:
        pred = predicate or (lambda *_a, **_kw: True)
        with self._lock:
            self._after.append((method, pred, callback))

    def pause_before(
        self,
        method: str,
        entered: threading.Event,
        release: threading.Event,
        *,
        predicate: Callable[..., bool] | None = None,
        timeout: float = 20.0,
    ) -> None:
        pred = predicate or (lambda *_a, **_kw: True)

        def _gate() -> None:
            entered.set()
            if not release.wait(timeout=timeout):
                raise TimeoutError(f"Timed out waiting for release on {method}")

        with self._lock:
            self._before.append((method, pred, _gate))

    def _pop_before(self, method: str, args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
        with self._lock:
            for idx, (m, pred, action) in enumerate(self._before):
                if m == method and pred(*args, **kwargs):
                    self._before.pop(idx)
                    return action
        return None

    def _pop_after(
        self, method: str, args: tuple[Any, ...], kwargs: dict[str, Any], result: Any
    ) -> Any:
        with self._lock:
            for idx, (m, pred, action) in enumerate(self._after):
                if m == method and pred(*args, result=result, **kwargs):
                    self._after.pop(idx)
                    return action
        return None

    def _dispatch(self, method: str, *args: Any, **kwargs: Any) -> Any:
        with self._lock:
            self.calls.append((method, args, kwargs))
            if method == "commit_turn" and args:
                self.commit_turn_ids.append(str(args[0]))
        before_action = self._pop_before(method, args, kwargs)
        if before_action is not None:
            before_action()
        result = getattr(self._inner, method)(*args, **kwargs)
        with self._lock:
            if method == "begin_turn" and isinstance(result, dict):
                self.begin_results.append(dict(result))
                if "turn_id" in result and "agent_id" in result:
                    self.turn_agents[str(result["turn_id"])] = str(result["agent_id"])
            elif method == "commit_turn" and isinstance(result, dict):
                self.commit_results.append(dict(result))
        after_action = self._pop_after(method, args, kwargs, result)
        if after_action is not None:
            after_action(result)
        return result

    def begin_turn(self, **kwargs: Any) -> dict[str, Any]:
        return self._dispatch("begin_turn", **kwargs)

    def commit_turn(self, turn_id: str) -> dict[str, Any]:
        return self._dispatch("commit_turn", turn_id)

    def abort_turn(self, turn_id: str) -> dict[str, Any]:
        return self._dispatch("abort_turn", turn_id)

    def call_tool(self, name: str, arguments: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        return self._dispatch("call_tool", name, arguments, **kwargs)

    def get_row(self, turn_id: str, table: str, key: dict[str, Any]) -> dict[str, Any] | None:
        return self._dispatch("get_row", turn_id, table, key)

    def query_rows(self, turn_id: str, table: str, **kwargs: Any) -> list[dict[str, Any]]:
        return self._dispatch("query_rows", turn_id, table, **kwargs)

    def aggregate_rows(self, turn_id: str, table: str, op: str, **kwargs: Any) -> dict[str, Any]:
        return self._dispatch("aggregate_rows", turn_id, table, op, **kwargs)

    def vector_search(self, turn_id: str, table: str, **kwargs: Any) -> list[dict[str, Any]]:
        return self._dispatch("vector_search", turn_id, table, **kwargs)

    def run_named_query(self, turn_id: str, name: str, **kwargs: Any) -> list[dict[str, Any]]:
        return self._dispatch("run_named_query", turn_id, name, **kwargs)

    def insert_row(self, turn_id: str, table: str, row: dict[str, Any]) -> dict[str, Any]:
        return self._dispatch("insert_row", turn_id, table, row)

    def update_row(self, turn_id: str, table: str, row: dict[str, Any]) -> dict[str, Any]:
        return self._dispatch("update_row", turn_id, table, row)

    def delete_row(self, turn_id: str, table: str, key: dict[str, Any]) -> dict[str, Any]:
        return self._dispatch("delete_row", turn_id, table, key)

    def send_handoff(self, turn_id: str, *, to_agent: str, payload: Any) -> dict[str, Any]:
        return self._dispatch("send_handoff", turn_id, to_agent=to_agent, payload=payload)

    def receive_handoffs(self, **kwargs: Any) -> list[dict[str, Any]]:
        return self._dispatch("receive_handoffs", **kwargs)

    def initialize(self) -> dict[str, Any]:
        return self._dispatch("initialize")

    def list_tools(self) -> list[dict[str, Any]]:
        return self._dispatch("list_tools")

    def close(self) -> None:
        # Shared fixture owns the underlying client.
        return


class _FailNextTxnDB:
    """Thin Spanner database proxy that can fail the next ``run_in_transaction`` once."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self._lock = threading.Lock()
        self._next_exc: Exception | None = None

    def arm_fail_next_txn(self, exc: Exception) -> None:
        with self._lock:
            self._next_exc = exc

    def clear(self) -> None:
        with self._lock:
            self._next_exc = None

    def run_in_transaction(self, func: Any, *args: Any, **kwargs: Any) -> Any:
        with self._lock:
            exc = self._next_exc
            self._next_exc = None
        if exc is not None:
            raise exc
        return self._inner.run_in_transaction(func, *args, **kwargs)

    def snapshot(self, *args: Any, **kwargs: Any) -> Any:
        return self._inner.snapshot(*args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _FailingOnceEnqueuer(NoopTaskEnqueuer):
    """Raises once on ``enqueue``, then delegates to ``NoopTaskEnqueuer``."""

    def __init__(self, *, fail_times: int = 1) -> None:
        super().__init__()
        self._remaining = fail_times
        self.attempts = 0

    def enqueue(self, item: Any) -> None:
        self.attempts += 1
        if self._remaining > 0:
            self._remaining -= 1
            raise RuntimeError(f"simulated enqueue failure for {item.outbox_id}")
        super().enqueue(item)


def _get_meta(db: Any, key: str) -> str | None:
    with db.snapshot() as snap:
        rows = list(
            snap.execute_sql(
                "SELECT Value FROM portal.Meta WHERE Key = @k",
                params={"k": key},
                param_types={"k": param_types.STRING},
            )
        )
    if not rows or rows[0][0] is None:
        return None
    return str(rows[0][0])


def _set_meta(db: Any, key: str, value: str) -> None:
    def _txn(txn: Any) -> None:
        txn.insert_or_update(
            "portal.Meta",
            columns=["Key", "Value", "UpdatedAt"],
            values=[[key, value, spanner.COMMIT_TIMESTAMP]],
        )

    db.run_in_transaction(_txn)


def _list_meta_by_prefix(db: Any, prefix: str) -> dict[str, str]:
    with db.snapshot() as snap:
        rows = list(
            snap.execute_sql(
                "SELECT Key, Value FROM portal.Meta WHERE STARTS_WITH(Key, @p)",
                params={"p": prefix},
                param_types={"p": param_types.STRING},
            )
        )
    return {str(k): ("" if v is None else str(v)) for k, v in rows}


def _backdate_all_op_leases(db: Any, *, seconds_ago: int = 180) -> list[str]:
    past = (datetime.datetime.now(datetime.UTC) - datetime.timedelta(seconds=seconds_ago)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    updated: list[str] = []

    def _txn(txn: Any) -> None:
        updated.clear()
        rows = list(
            txn.execute_sql("SELECT Key, Value FROM portal.Meta WHERE STARTS_WITH(Key, 'op:')")
        )
        for key, raw in rows:
            data = json.loads(str(raw))
            data["lease_expires_at"] = past
            txn.update(
                "portal.Meta",
                columns=["Key", "Value", "UpdatedAt"],
                values=[[str(key), json.dumps(data), spanner.COMMIT_TIMESTAMP]],
            )
            updated.append(str(key))

    db.run_in_transaction(_txn)
    return updated


def _count_ticket_artifacts(db: Any, ticket_id: str, step_id: str) -> dict[str, int]:
    with db.snapshot(multi_use=True) as snap:
        p = {"tid": ticket_id}
        pt = {"tid": param_types.STRING}
        tickets = list(
            snap.execute_sql("SELECT COUNT(*) FROM Tickets WHERE TicketId = @tid", p, pt)
        )
        controls = list(
            snap.execute_sql("SELECT COUNT(*) FROM portal.CaseControl WHERE TicketId = @tid", p, pt)
        )
        works = list(
            snap.execute_sql("SELECT COUNT(*) FROM portal.WorkItems WHERE TicketId = @tid", p, pt)
        )
        events = list(
            snap.execute_sql(
                "SELECT COUNT(*) FROM portal.ActivityEvents WHERE TicketId = @tid", p, pt
            )
        )
        outbox = list(
            snap.execute_sql(
                "SELECT COUNT(*) FROM portal.TaskOutbox o "
                "JOIN portal.WorkItems w ON w.WorkId = o.WorkId "
                "WHERE w.TicketId = @tid",
                p,
                pt,
            )
        )
        handoffs = list(
            snap.execute_sql(
                "SELECT COUNT(*) FROM retcon.Handoffs WHERE StepId = @sid",
                params={"sid": step_id},
                param_types={"sid": param_types.STRING},
            )
        )
    return {
        "tickets": int(tickets[0][0]),
        "controls": int(controls[0][0]),
        "works": int(works[0][0]),
        "events": int(events[0][0]),
        "outbox": int(outbox[0][0]),
        "handoffs": int(handoffs[0][0]),
    }


def _assert_single_ticket_artifacts(db: Any, ticket_id: str, step_id: str) -> None:
    counts = _count_ticket_artifacts(db, ticket_id, step_id)
    assert counts == {
        "tickets": 1,
        "controls": 1,
        "works": 1,
        "events": 1,
        "outbox": 1,
        "handoffs": 1,
    }, f"Unexpected artifact counts for {ticket_id}: {counts}"


def _total_portal_counts(db: Any) -> dict[str, int]:
    with db.snapshot(multi_use=True) as snap:
        out: dict[str, int] = {}
        for label, table in (
            ("controls", "portal.CaseControl"),
            ("works", "portal.WorkItems"),
            ("outbox", "portal.TaskOutbox"),
        ):
            out[label] = int(next(iter(snap.execute_sql(f"SELECT COUNT(*) FROM {table}")))[0])
    return out


def _insert_synthetic_quarantine(db: Any, *, run_id: str, rows: list[tuple[str, str]]) -> str:
    inc_id = str(uuid.uuid4())
    step_id = str(uuid.uuid4())
    poison_ts = datetime.datetime.now(datetime.UTC) - datetime.timedelta(seconds=5)

    def _txn(txn: Any) -> None:
        txn.insert(
            "retcon.AgentSteps",
            columns=["StepId", "AgentId", "RunId", "TurnSeq", "Kind", "CommitTs", "Status"],
            values=[
                [
                    step_id,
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
                    inc_id,
                    step_id,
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
            values=[[tbl, rk, inc_id, poison_ts, None] for tbl, rk in rows],
        )

    db.run_in_transaction(_txn)
    return inc_id


def _close_synthetic_quarantine(db: Any, *, inc_id: str, rows: list[tuple[str, str]]) -> None:
    def _txn(txn: Any) -> None:
        txn.update(
            "retcon.QuarantinedRows",
            columns=["TableName", "RowKey", "IncidentId", "RestoredTs"],
            values=[[tbl, rk, inc_id, spanner.COMMIT_TIMESTAMP] for tbl, rk in rows],
        )

    db.run_in_transaction(_txn)


@pytest.fixture(scope="module")
def portal_db() -> Iterator[Any]:
    project, instance, database = _require_spanner_env()
    client = spanner.Client(project=project)
    try:
        yield client.instance(instance).database(database)
    finally:
        client.close()


@pytest.fixture(scope="module")
def portal_store(
    portal_mcp_server: Any,
    portal_mcp_client: Any,
    portal_db: Any,
) -> Iterator[PortalStore]:
    cfg = _make_config(mcp_url=portal_mcp_server.base_url)
    store = PortalStore(cfg, mcp_client=portal_mcp_client, database=portal_db)
    store.seed_base_store(enable_intake=True)
    second = store.seed_base_store()
    assert second is not None
    assert second["seeded"] is True
    assert second["already_seeded"] is True
    yield store
    store.close()


@pytest.mark.portal_integration
def test_m13_3_i1_i8_partial_seed_recovery_and_enable_intake(
    portal_mcp_server: Any,
    portal_mcp_client: Any,
    portal_db: Any,
) -> None:
    """I1, I8: Partial seed crash leaves intake disabled and resumes cleanly without duplicates."""
    if _get_meta(portal_db, "seed_version") is not None:
        pytest.skip("Requires a fresh unseeded database (runs first in test_portal_integration.py)")

    _set_meta(portal_db, "intake_enabled", "false")
    fault_mcp = _FaultInjectingMCPClient(portal_mcp_client)
    # Fail on the 2nd commit_turn (after catalog batch 0 commits, before final batch completes).
    fault_mcp.fail_before(
        "commit_turn",
        RuntimeError("simulated seed crash after first batch"),
        predicate=lambda *_a, **_kw: len(fault_mcp.commit_turn_ids) == 2,
    )
    cfg = _make_config(mcp_url=portal_mcp_server.base_url, lease_seconds=60)
    store = PortalStore(cfg, mcp_client=fault_mcp, database=portal_db, seed_max_state_bytes=20_000)

    try:
        with pytest.raises(RuntimeError, match="simulated seed crash"):
            store.seed_base_store(enable_intake=True)

        assert len(fault_mcp.commit_results) == 1
        assert _get_meta(portal_db, "intake_enabled") == "false"
        assert _get_meta(portal_db, "seed_version") is None

        # Expire lease on any in-flight seed op, resume, and confirm intake flips only on success.
        fault_mcp.reset()
        _backdate_all_op_leases(portal_db)
        resumed = store.seed_base_store(enable_intake=True)
        assert resumed["seeded"] is True
        assert resumed["intake_enabled"] is True
        assert _get_meta(portal_db, "intake_enabled") == "true"
        assert _get_meta(portal_db, "seed_version") is not None
        assert _list_meta_by_prefix(portal_db, "op:") == {}

        # Verify no duplicate work items per seeded ticket.
        with portal_db.snapshot() as snap:
            dup_rows = list(
                snap.execute_sql(
                    "SELECT TicketId, COUNT(*) FROM portal.WorkItems "
                    "GROUP BY TicketId HAVING COUNT(*) > 1"
                )
            )
        assert dup_rows == [], f"Duplicate work items after seed recovery: {dup_rows}"

        # Repeat seed is a pure no-op (zero MCP turns).
        fault_mcp.reset()
        again = store.seed_base_store(enable_intake=True)
        assert again["seeded"] is True
        assert again["already_seeded"] is True
        assert fault_mcp.count("begin_turn") == 0
    finally:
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
    portal_db: Any,
) -> None:
    """Verify transactional 20-slot ceiling, single-active-run lock, and atomic budget caps."""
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

        with portal_db.snapshot() as snap:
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
def test_m10_i2_i7_vip_seed_overlap_and_quarantine_masking(
    portal_store: PortalStore,
    portal_db: Any,
) -> None:
    """Verify VIP run seed, blind HUMAN overlap (I7), and quarantine masking."""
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
        overlap = portal_store.trigger_human_overlap(run_id, actor="sup@example.test")
        assert overlap["step_id"]
        cid = overlap["customer_id"]
        meta = vip_res["run"]["metadata"]
        email_tid = meta["ids"]["email_ticket_id"]

        fake_inc = _insert_synthetic_quarantine(
            portal_db,
            run_id=run_id,
            rows=[("Customers", f'["{cid}"]'), ("Tickets", f'["{email_tid}"]')],
        )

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
    finally:
        portal_store.stop_run(run_id, actor="sup@example.test")
        portal_store.archive_run(run_id, archived=True)
        active_list = portal_store.list_cases(queue="all", run_id=run_id, include_archived=False)
        assert active_list["cases"] == []
        archived_list = portal_store.list_cases(queue="all", run_id=run_id, include_archived=True)
        assert len(archived_list["cases"]) >= 1

    app = create_controller_app(
        portal_store.config, store=portal_store, enqueuer=NoopTaskEnqueuer()
    )
    assert app is not None
    route_paths = {getattr(r, "path", "") for r in app.routes}
    assert "/api/desk/receipts" not in route_paths
    assert "/internal/receipts" not in route_paths
    assert "/internal/seed" in route_paths


@pytest.mark.portal_integration
def test_m13_3_i1_i8_failure_injection_all_five_points(
    portal_store: PortalStore,
    portal_mcp_server: Any,
    portal_mcp_client: Any,
    portal_db: Any,
) -> None:
    """I1, I8: All 5 two-phase failure points recover to exactly one logical effect."""
    assert _list_meta_by_prefix(portal_db, "op:") == {}
    order_id = portal_store.list_orders()["orders"][1]["order_id"]
    fault_mcp = _FaultInjectingMCPClient(portal_mcp_client)
    db_proxy = _FailNextTxnDB(portal_db)
    store = PortalStore(
        _make_config(mcp_url=portal_mcp_server.base_url),
        mcp_client=fault_mcp,
        database=db_proxy,
    )

    try:
        # (a) Failure before staging completes (send_handoff transport error -> reconcile).
        idk_a = f"fi-stage-{uuid.uuid4().hex}"
        body_a = f"Before staging complete {idk_a}"
        before_a = _total_portal_counts(portal_db)
        fault_mcp.fail_before(
            "send_handoff",
            MCPClientError("stage-fail", code="TRANSPORT_ERROR", retryable=True),
        )
        with pytest.raises(ServiceUnavailableError):
            store.create_ondemand_case(
                order_id=order_id,
                issue="damaged_item",
                body=body_a,
                actor="rep@example.test",
                idempotency_key=idk_a,
            )
        assert _total_portal_counts(portal_db) == before_a
        assert len(_list_meta_by_prefix(portal_db, "op:")) == 1
        fault_mcp.reset()
        _backdate_all_op_leases(portal_db)
        store.reconcile()
        res_a, ob_a, _ = store.create_ondemand_case(
            order_id=order_id,
            issue="damaged_item",
            body=body_a,
            actor="rep@example.test",
            idempotency_key=idk_a,
        )
        assert ob_a == []
        assert _list_meta_by_prefix(portal_db, "op:") == {}
        _assert_single_ticket_artifacts(portal_db, res_a["ticket_id"], res_a["step_id"])

        # (b) Failure after READY before commit_turn -> reconcile commits the exact same turn_id.
        idk_b = f"fi-ready-{uuid.uuid4().hex}"
        body_b = f"After ready {idk_b}"
        before_b = _total_portal_counts(portal_db)
        fault_mcp.reset()
        fault_mcp.fail_before("commit_turn", RuntimeError("crash-before-commit"))
        with pytest.raises(RuntimeError, match="crash-before-commit"):
            store.create_ondemand_case(
                order_id=order_id,
                issue="exchange",
                body=body_b,
                actor="rep@example.test",
                idempotency_key=idk_b,
            )
        assert len(fault_mcp.commit_turn_ids) == 1
        ready_turn_id = fault_mcp.commit_turn_ids[0]
        assert _total_portal_counts(portal_db) == before_b
        ops_b = _list_meta_by_prefix(portal_db, "op:")
        assert len(ops_b) == 1
        op_b_data = json.loads(next(iter(ops_b.values())))
        assert op_b_data["state"] == "READY"
        assert op_b_data["turn_id"] == ready_turn_id

        fault_mcp.reset()
        _backdate_all_op_leases(portal_db)
        store.reconcile()
        assert fault_mcp.count("begin_turn") == 0
        assert fault_mcp.commit_turn_ids == [ready_turn_id]
        res_b, ob_b, _ = store.create_ondemand_case(
            order_id=order_id,
            issue="exchange",
            body=body_b,
            actor="rep@example.test",
            idempotency_key=idk_b,
        )
        assert ob_b == []
        assert _list_meta_by_prefix(portal_db, "op:") == {}
        _assert_single_ticket_artifacts(portal_db, res_b["ticket_id"], res_b["step_id"])

        # (c1) Lost commit_turn response recovered inline via idempotent retry on same turn_id.
        idk_c1 = f"fi-lost1-{uuid.uuid4().hex}"
        fault_mcp.reset()
        fault_mcp.fail_after(
            "commit_turn",
            MCPClientError("lost-response", code="TRANSPORT_ERROR", retryable=True),
        )
        res_c1, ob_c1, st_c1 = store.create_ondemand_case(
            order_id=order_id,
            issue="partial_delivery",
            body=f"Lost commit 1 {idk_c1}",
            actor="rep@example.test",
            idempotency_key=idk_c1,
        )
        assert st_c1 == 201
        assert len(ob_c1) == 1
        assert fault_mcp.count("begin_turn") == 1
        assert len(fault_mcp.commit_results) == 2
        assert res_c1["step_id"] == fault_mcp.commit_results[0]["step_id"]
        _assert_single_ticket_artifacts(portal_db, res_c1["ticket_id"], res_c1["step_id"])

        # (c2) Lost commit_turn response exhausting retries -> 503 COMMIT_PENDING -> reconcile.
        idk_c2 = f"fi-lost2-{uuid.uuid4().hex}"
        body_c2 = f"Lost commit 2 {idk_c2}"
        before_c2 = _total_portal_counts(portal_db)
        fault_mcp.reset()
        fault_mcp.fail_after(
            "commit_turn",
            MCPClientError("lost-0", code="TRANSPORT_ERROR", retryable=True),
        )
        for i in range(4):
            fault_mcp.fail_before(
                "commit_turn",
                MCPClientError(f"lost-{i + 1}", code="TRANSPORT_ERROR", retryable=True),
                predicate=lambda *_a, **_kw: bool(fault_mcp.commit_results),
            )
        with pytest.raises(ServiceUnavailableError):
            store.create_ondemand_case(
                order_id=order_id,
                issue="partial_delivery",
                body=body_c2,
                actor="rep@example.test",
                idempotency_key=idk_c2,
            )
        committed_step_c2 = fault_mcp.commit_results[0]["step_id"]
        assert _total_portal_counts(portal_db) == before_c2
        fault_mcp.reset()
        _backdate_all_op_leases(portal_db)
        store.reconcile()
        assert fault_mcp.count("begin_turn") == 0
        res_c2, ob_c2, _ = store.create_ondemand_case(
            order_id=order_id,
            issue="partial_delivery",
            body=body_c2,
            actor="rep@example.test",
            idempotency_key=idk_c2,
        )
        assert ob_c2 == []
        assert res_c2["step_id"] == committed_step_c2
        _assert_single_ticket_artifacts(portal_db, res_c2["ticket_id"], committed_step_c2)

        # (d) Failure after commit_turn before finalization -> reconcile finalizes with same step_id.
        idk_d = f"fi-fin-{uuid.uuid4().hex}"
        body_d = f"After commit before finalize {idk_d}"
        before_d = _total_portal_counts(portal_db)
        fault_mcp.reset()
        fault_mcp.on_after(
            "commit_turn",
            lambda _res: db_proxy.arm_fail_next_txn(RuntimeError("crash-before-finalize")),
        )
        with pytest.raises(RuntimeError, match="crash-before-finalize"):
            store.create_ondemand_case(
                order_id=order_id,
                issue="duplicate_charge",
                body=body_d,
                actor="rep@example.test",
                idempotency_key=idk_d,
            )
        committed_step_d = fault_mcp.commit_results[0]["step_id"]
        assert _total_portal_counts(portal_db) == before_d
        fault_mcp.reset()
        db_proxy.clear()
        _backdate_all_op_leases(portal_db)
        store.reconcile()
        assert fault_mcp.count("begin_turn") == 0
        res_d, ob_d, _ = store.create_ondemand_case(
            order_id=order_id,
            issue="duplicate_charge",
            body=body_d,
            actor="rep@example.test",
            idempotency_key=idk_d,
        )
        assert ob_d == []
        assert res_d["step_id"] == committed_step_d
        _assert_single_ticket_artifacts(portal_db, res_d["ticket_id"], committed_step_d)

        # (e) Failure after finalization before dispatch -> outbox stays PENDING until reconcile.
        idk_e = f"fi-disp-{uuid.uuid4().hex}"
        body_e = f"After finalize before dispatch {idk_e}"
        fault_mcp.reset()
        res_e, ob_e, st_e = store.create_ondemand_case(
            order_id=order_id,
            issue="late_delivery",
            body=body_e,
            actor="rep@example.test",
            idempotency_key=idk_e,
        )
        assert st_e == 201
        assert len(ob_e) == 1
        outbox_id = ob_e[0].outbox_id
        enq = _FailingOnceEnqueuer(fail_times=1)
        assert flush_outbox(store, enq, ob_e) == 0
        with portal_db.snapshot() as snap:
            ob_row = list(
                snap.execute_sql(
                    "SELECT Status, Attempts FROM portal.TaskOutbox WHERE OutboxId = @oid",
                    params={"oid": outbox_id},
                    param_types={"oid": param_types.STRING},
                )
            )
        assert ob_row == [["PENDING", 1]]

        _, rec_outbox = store.reconcile()
        matching = [item for item in rec_outbox if item.outbox_id == outbox_id]
        assert len(matching) == 1
        assert flush_outbox(store, enq, matching) == 1
        assert [item.outbox_id for item in enq.enqueued] == [outbox_id]
        res_e2, ob_e2, _ = store.create_ondemand_case(
            order_id=order_id,
            issue="late_delivery",
            body=body_e,
            actor="rep@example.test",
            idempotency_key=idk_e,
        )
        assert res_e2["ticket_id"] == res_e["ticket_id"]
        assert ob_e2 == []
    finally:
        db_proxy.clear()
        store.close()


@pytest.mark.portal_integration
def test_m13_3_i1_i8_concurrent_replay_reconcile_and_case_locks(
    portal_store: PortalStore,
    portal_mcp_server: Any,
    portal_mcp_client: Any,
    portal_db: Any,
) -> None:
    """I1, I8: Concurrent intake join, expired-lease reconcile race, cl: locks, and 4 idem APIs."""
    order_id = portal_store.list_orders()["orders"][2]["order_id"]
    fault_mcp = _FaultInjectingMCPClient(portal_mcp_client)
    store = PortalStore(
        _make_config(mcp_url=portal_mcp_server.base_url),
        mcp_client=fault_mcp,
        database=portal_db,
    )

    try:
        # 1. Concurrent same-key intake joins active lease -> 1 ticket/work/handoff/outbox.
        idk_join = f"race-join-{uuid.uuid4().hex}"
        body_join = f"Join test {idk_join}"
        entered = threading.Event()
        release = threading.Event()
        fault_mcp.pause_before("commit_turn", entered, release)

        t1_out: list[Any] = []
        t2_out: list[Any] = []

        def _run(target: PortalStore, bucket: list[Any], idk: str, body: str) -> None:
            try:
                bucket.append(
                    (
                        "ok",
                        target.create_ondemand_case(
                            order_id=order_id,
                            issue="partial_delivery",
                            body=body,
                            actor="rep@example.test",
                            idempotency_key=idk,
                        ),
                    )
                )
            except Exception as exc:  # noqa: BLE001
                bucket.append(("err", exc))

        t1 = threading.Thread(target=_run, args=(store, t1_out, idk_join, body_join), daemon=True)
        t2 = threading.Thread(
            target=_run, args=(portal_store, t2_out, idk_join, body_join), daemon=True
        )
        t1.start()
        assert entered.wait(timeout=15.0)
        t2.start()
        time.sleep(0.3)
        release.set()
        t1.join(timeout=20.0)
        t2.join(timeout=20.0)
        assert t1_out and t1_out[0][0] == "ok", t1_out
        assert t2_out and t2_out[0][0] == "ok", t2_out
        r1 = t1_out[0][1][0]
        r2 = t2_out[0][1][0]
        assert r1["ticket_id"] == r2["ticket_id"]
        assert r1["step_id"] == r2["step_id"]
        _assert_single_ticket_artifacts(portal_db, r1["ticket_id"], r1["step_id"])

        # 2. Expired-lease race between paused request and reconcile -> fenced by lease_generation.
        idk_race = f"race-rec-{uuid.uuid4().hex}"
        body_race = f"Reconcile race {idk_race}"
        fault_mcp.reset()
        entered2 = threading.Event()
        release2 = threading.Event()
        fault_mcp.pause_before("commit_turn", entered2, release2)
        t3_out: list[Any] = []
        t3 = threading.Thread(target=_run, args=(store, t3_out, idk_race, body_race), daemon=True)
        t3.start()
        assert entered2.wait(timeout=15.0)
        _backdate_all_op_leases(portal_db)
        portal_store.reconcile()
        release2.set()
        t3.join(timeout=20.0)
        assert t3_out
        if t3_out[0][0] == "err":
            assert isinstance(t3_out[0][1], (ConflictError, ServiceUnavailableError)), t3_out
        replayed, ob_rep, _ = portal_store.create_ondemand_case(
            order_id=order_id,
            issue="partial_delivery",
            body=body_race,
            actor="rep@example.test",
            idempotency_key=idk_race,
        )
        if t3_out[0][0] == "ok":
            assert t3_out[0][1][0]["ticket_id"] == replayed["ticket_id"]
            assert t3_out[0][1][0]["step_id"] == replayed["step_id"]
        assert ob_rep == []
        _assert_single_ticket_artifacts(portal_db, replayed["ticket_id"], replayed["step_id"])

        # 3. Active case lock (cl:) blocks conflicting mutations and pauses claim_work.
        tid = replayed["ticket_id"]
        wid = replayed["work_id"]
        cur_ver = portal_store.get_case(tid)["control"]["version"]
        note_idk = f"note-idem-{uuid.uuid4().hex}"
        fault_mcp.reset()
        entered3 = threading.Event()
        release3 = threading.Event()
        fault_mcp.pause_before("commit_turn", entered3, release3)
        note_out: list[Any] = []

        def _add_note() -> None:
            try:
                note_out.append(
                    (
                        "ok",
                        store.add_human_note(
                            tid,
                            actor="rep@example.test",
                            body="Locked human note",
                            expected_version=cur_ver,
                            idempotency_key=note_idk,
                        ),
                    )
                )
            except Exception as exc:  # noqa: BLE001
                note_out.append(("err", exc))

        t_note = threading.Thread(target=_add_note, daemon=True)
        t_note.start()
        assert entered3.wait(timeout=15.0)
        try:
            with pytest.raises(ConflictError):
                portal_store.take_over_case(tid, actor="rep@example.test", expected_version=cur_ver)
            with pytest.raises(ConflictError):
                portal_store.release_case(
                    tid, actor="rep@example.test", expected_version=cur_ver, requeue=False
                )
            with pytest.raises(ConflictError):
                portal_store.release_case(
                    tid, actor="rep@example.test", expected_version=cur_ver, requeue=True
                )
            with pytest.raises(ConflictError):
                portal_store.add_human_note(
                    tid,
                    actor="rep@example.test",
                    body="Competing note",
                    expected_version=cur_ver,
                    idempotency_key=f"other-{uuid.uuid4().hex}",
                )
            with pytest.raises(ConflictError):
                portal_store.resolve_case(
                    tid,
                    actor="rep@example.test",
                    resolution="Competing resolve",
                    expected_version=cur_ver,
                )
            claim_while_locked = portal_store.claim_work(wid, "worker-lock-check")
            assert claim_while_locked["action"] == "retry_later", claim_while_locked
        finally:
            release3.set()
            t_note.join(timeout=20.0)

        assert note_out and note_out[0][0] == "ok", note_out
        note1 = note_out[0][1]

        # 4. Idempotency-Key replay & mismatch (409) on note, release, resolve + omitted-key check.
        note_replay = portal_store.add_human_note(
            tid,
            actor="rep@example.test",
            body="Locked human note",
            expected_version=cur_ver,
            idempotency_key=note_idk,
        )
        assert note_replay["step_id"] == note1["step_id"]
        with pytest.raises(ConflictError):
            portal_store.add_human_note(
                tid,
                actor="rep@example.test",
                body="Different note body",
                expected_version=cur_ver,
                idempotency_key=note_idk,
            )

        # release_case(requeue=False) makes zero MCP calls.
        fault_mcp.reset()
        rel_false_idk = f"rel-f-{uuid.uuid4().hex}"
        rel_f, rel_f_ob = store.release_case(
            tid,
            actor="rep@example.test",
            expected_version=note1["version"],
            requeue=False,
            idempotency_key=rel_false_idk,
        )
        assert rel_f_ob == []
        assert fault_mcp.count("begin_turn") == 0
        rel_f2, _ = store.release_case(
            tid,
            actor="rep@example.test",
            expected_version=note1["version"],
            requeue=False,
            idempotency_key=rel_false_idk,
        )
        assert rel_f2["version"] == rel_f["version"]
        with pytest.raises(ConflictError):
            store.release_case(
                tid,
                actor="rep@example.test",
                expected_version=note1["version"],
                requeue=True,
                idempotency_key=rel_false_idk,
            )

        # add_human_note above cancelled prior QUEUED work; verify precondition before requeue.
        with portal_db.snapshot() as snap:
            active_w = int(
                next(
                    iter(
                        snap.execute_sql(
                            "SELECT COUNT(*) FROM portal.WorkItems "
                            "WHERE TicketId = @tid "
                            "AND Status IN ('QUEUED', 'CLAIMED', 'COMMITTING')",
                            params={"tid": tid},
                            param_types={"tid": param_types.STRING},
                        )
                    )
                )[0]
            )
        assert active_w == 0

        # release_case(requeue=True) replay + mismatch.
        rel_true_idk = f"rel-t-{uuid.uuid4().hex}"
        rel_t, rel_t_ob = portal_store.release_case(
            tid,
            actor="rep@example.test",
            expected_version=rel_f["version"],
            requeue=True,
            idempotency_key=rel_true_idk,
        )
        assert len(rel_t_ob) == 1
        rel_t2, rel_t2_ob = portal_store.release_case(
            tid,
            actor="rep@example.test",
            expected_version=rel_f["version"],
            requeue=True,
            idempotency_key=rel_true_idk,
        )
        assert rel_t2["work_id"] == rel_t["work_id"]
        assert rel_t2_ob == []
        with pytest.raises(ConflictError):
            portal_store.release_case(
                tid,
                actor="rep@example.test",
                expected_version=rel_f["version"],
                requeue=False,
                idempotency_key=rel_true_idk,
            )

        # resolve_case replay + mismatch + omitted-key one-shot stale-version rejection.
        res_idk = f"res-idem-{uuid.uuid4().hex}"
        res1 = portal_store.resolve_case(
            tid,
            actor="rep@example.test",
            resolution="Resolved with key",
            expected_version=rel_t["version"],
            idempotency_key=res_idk,
        )
        res2 = portal_store.resolve_case(
            tid,
            actor="rep@example.test",
            resolution="Resolved with key",
            expected_version=rel_t["version"],
            idempotency_key=res_idk,
        )
        assert res2["step_id"] == res1["step_id"]
        with pytest.raises(ConflictError):
            portal_store.resolve_case(
                tid,
                actor="rep@example.test",
                resolution="Conflicting resolution",
                expected_version=rel_t["version"],
                idempotency_key=res_idk,
            )
        with pytest.raises(ConflictError):
            portal_store.add_human_note(
                tid,
                actor="rep@example.test",
                body="Omitted key stale version",
                expected_version=cur_ver,
            )
    finally:
        store.close()


@pytest.mark.portal_integration
def test_m13_3_i1_i8_pending_turn_ttl_and_unknown_turn_recovery(
    portal_store: PortalStore,
    portal_mcp_server: Any,
    portal_mcp_client: Any,
    portal_db: Any,
) -> None:
    """I1, I8: Expired OPEN turns re-stage; expired/deleted COMMITTED turns finalize cleanly."""
    order_id = portal_store.list_orders()["orders"][3]["order_id"]
    fault_mcp = _FaultInjectingMCPClient(portal_mcp_client)
    db_proxy = _FailNextTxnDB(portal_db)
    store = PortalStore(
        _make_config(mcp_url=portal_mcp_server.base_url),
        mcp_client=fault_mcp,
        database=db_proxy,
    )
    past_ts = datetime.datetime.now(datetime.UTC) - datetime.timedelta(minutes=5)

    try:
        # Subcase A: expired OPEN PendingTurns -> UNKNOWN_TURN -> safe re-stage at turn_seq=0.
        idk_a = f"ttl-open-{uuid.uuid4().hex}"
        body_a = f"TTL open {idk_a}"
        fault_mcp.fail_before("commit_turn", RuntimeError("stop-before-commit"))
        with pytest.raises(RuntimeError, match="stop-before-commit"):
            store.create_ondemand_case(
                order_id=order_id,
                issue="damaged_item",
                body=body_a,
                actor="rep@example.test",
                idempotency_key=idk_a,
            )
        turn_id_1 = fault_mcp.commit_turn_ids[0]

        def _expire_turn(txn: Any, tid_val: str = turn_id_1) -> None:
            txn.update(
                "retcon.PendingTurns",
                columns=["TurnId", "ExpiresAt"],
                values=[[tid_val, past_ts]],
            )

        portal_db.run_in_transaction(_expire_turn)
        fault_mcp.reset()
        _backdate_all_op_leases(portal_db)
        store.reconcile()
        assert fault_mcp.count("begin_turn") == 1
        assert fault_mcp.begin_results[0]["turn_seq"] == 0
        assert fault_mcp.begin_results[0]["turn_id"] != turn_id_1
        res_a, ob_a, _ = store.create_ondemand_case(
            order_id=order_id,
            issue="damaged_item",
            body=body_a,
            actor="rep@example.test",
            idempotency_key=idk_a,
        )
        assert ob_a == []
        _assert_single_ticket_artifacts(portal_db, res_a["ticket_id"], res_a["step_id"])

        # Subcase B: COMMITTED PendingTurns past ExpiresAt -> commit_turn returns prior CommitResult.
        idk_b = f"ttl-expcom-{uuid.uuid4().hex}"
        body_b = f"TTL expired committed {idk_b}"
        fault_mcp.reset()
        fault_mcp.on_after(
            "commit_turn",
            lambda _res: db_proxy.arm_fail_next_txn(RuntimeError("stop-before-finalize")),
        )
        with pytest.raises(RuntimeError, match="stop-before-finalize"):
            store.create_ondemand_case(
                order_id=order_id,
                issue="damaged_item",
                body=body_b,
                actor="rep@example.test",
                idempotency_key=idk_b,
            )
        turn_id_b = fault_mcp.commit_turn_ids[0]
        step_id_b = fault_mcp.commit_results[0]["step_id"]
        db_proxy.clear()
        portal_db.run_in_transaction(lambda txn: _expire_turn(txn, turn_id_b))
        fault_mcp.reset()
        _backdate_all_op_leases(portal_db)
        store.reconcile()
        assert fault_mcp.count("begin_turn") == 0
        res_b, _, _ = store.create_ondemand_case(
            order_id=order_id,
            issue="damaged_item",
            body=body_b,
            actor="rep@example.test",
            idempotency_key=idk_b,
        )
        assert res_b["step_id"] == step_id_b

        # Subcase C: deleted COMMITTED PendingTurns (1-day TTL) -> AgentStepsByConversation verify.
        idk_c = f"ttl-delcom-{uuid.uuid4().hex}"
        body_c = f"TTL deleted committed {idk_c}"
        fault_mcp.reset()
        fault_mcp.on_after(
            "commit_turn",
            lambda _res: db_proxy.arm_fail_next_txn(RuntimeError("stop-before-finalize-c")),
        )
        with pytest.raises(RuntimeError, match="stop-before-finalize-c"):
            store.create_ondemand_case(
                order_id=order_id,
                issue="damaged_item",
                body=body_c,
                actor="rep@example.test",
                idempotency_key=idk_c,
            )
        turn_id_c = fault_mcp.commit_turn_ids[0]
        step_id_c = fault_mcp.commit_results[0]["step_id"]
        db_proxy.clear()
        portal_db.run_in_transaction(
            lambda txn: txn.delete("retcon.PendingTurns", KeySet(keys=[[turn_id_c]]))
        )
        fault_mcp.reset()
        _backdate_all_op_leases(portal_db)
        store.reconcile()
        assert fault_mcp.count("begin_turn") == 0
        res_c, _, _ = store.create_ondemand_case(
            order_id=order_id,
            issue="damaged_item",
            body=body_c,
            actor="rep@example.test",
            idempotency_key=idk_c,
        )
        assert res_c["step_id"] == step_id_c
    finally:
        db_proxy.clear()
        store.close()


@pytest.mark.portal_integration
def test_m13_3_i1_i2_i7_i8_timestamps_blind_human_quarantine_and_rush_stop(
    portal_store: PortalStore,
    portal_mcp_server: Any,
    portal_mcp_client: Any,
    portal_db: Any,
) -> None:
    """I1, I2, I7, I8: Commit timestamps, blind HUMAN edits, quarantine release, and rush stop."""
    orders = portal_store.list_orders()["orders"]
    order_id = orders[4]["order_id"]

    created, _, _ = portal_store.create_ondemand_case(
        order_id=order_id,
        issue="late_delivery",
        body="Timestamp equality check",
        actor="rep@example.test",
        idempotency_key=f"ts-intake-{uuid.uuid4().hex}",
    )
    tid = created["ticket_id"]
    ver = portal_store.get_case(tid)["control"]["version"]
    note = portal_store.add_human_note(
        tid,
        actor="rep@example.test",
        body="Blind human note",
        expected_version=ver,
    )
    resolved = portal_store.resolve_case(
        tid,
        actor="rep@example.test",
        resolution="Blind human resolve",
        expected_version=note["version"],
    )

    # 1. Exact nanosecond commit-timestamp equality and zero READ StepInputs on blind HUMAN steps.
    with portal_db.snapshot(multi_use=True) as snap:
        step_ts = {
            str(sid): cts
            for sid, cts in snap.execute_sql(
                "SELECT StepId, CommitTs FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids)",
                params={"ids": [created["step_id"], note["step_id"], resolved["step_id"]]},
                param_types={"ids": param_types.Array(param_types.STRING)},
            )
        }
        t_row = next(
            iter(
                snap.execute_sql(
                    "SELECT UpdatedAt, RetconCommitTs FROM Tickets WHERE TicketId = @tid",
                    params={"tid": tid},
                    param_types={"tid": param_types.STRING},
                )
            )
        )
        assert t_row[0] == step_ts[resolved["step_id"]]
        assert t_row[1] == step_ts[resolved["step_id"]]

        msg_rows = list(
            snap.execute_sql(
                "SELECT RetconStepId, CreatedAt, RetconCommitTs "
                "FROM CaseMessages WHERE TicketId = @tid",
                params={"tid": tid},
                param_types={"tid": param_types.STRING},
            )
        )
        assert len(msg_rows) == 3
        for m_sid, m_created, m_rts in msg_rows:
            assert m_created == step_ts[str(m_sid)]
            assert m_rts == step_ts[str(m_sid)]

        blind_reads = int(
            next(
                iter(
                    snap.execute_sql(
                        "SELECT COUNT(*) FROM retcon.StepInputs "
                        "WHERE StepId IN UNNEST(@ids) AND Kind = 'READ' "
                        "AND TableName IN ('Customers', 'Tickets')",
                        params={"ids": [note["step_id"], resolved["step_id"]]},
                        param_types={"ids": param_types.Array(param_types.STRING)},
                    )
                )
            )[0]
        )
        assert blind_reads == 0

    # 2. VIP trigger_human_overlap: Idempotency-Key replay, repeatability, and blind (0 READs).
    vip_res, _, _ = portal_store.start_run(
        mode="vip",
        duration_seconds=None,
        actor="sup@example.test",
        idempotency_key=f"vip-ov-{uuid.uuid4().hex}",
    )
    vip_run_id = vip_res["run_id"]
    try:
        ov_idk = f"ov-idem-{uuid.uuid4().hex}"
        ov1 = portal_store.trigger_human_overlap(
            vip_run_id, actor="sup@example.test", idempotency_key=ov_idk
        )
        ov2 = portal_store.trigger_human_overlap(
            vip_run_id, actor="sup@example.test", idempotency_key=ov_idk
        )
        assert ov2["step_id"] == ov1["step_id"]
        ov3 = portal_store.trigger_human_overlap(
            vip_run_id, actor="sup@example.test", idempotency_key=f"ov-idem2-{uuid.uuid4().hex}"
        )
        assert ov3["step_id"] != ov1["step_id"]
        with portal_db.snapshot() as snap:
            ov_reads = int(
                next(
                    iter(
                        snap.execute_sql(
                            "SELECT COUNT(*) FROM retcon.StepInputs "
                            "WHERE StepId = @sid AND Kind = 'READ' "
                            "AND TableName IN ('Customers', 'Tickets')",
                            params={"sid": ov1["step_id"]},
                            param_types={"sid": param_types.STRING},
                        )
                    )
                )[0]
            )
        assert ov_reads == 0
    finally:
        portal_store.stop_run(vip_run_id, actor="sup@example.test")
        portal_store.archive_run(vip_run_id, archived=True)

    # 3. Quarantined intake & requeue fail closed (409 QUARANTINED) and release all reservations.
    q_created, _, _ = portal_store.create_ondemand_case(
        order_id=order_id,
        issue="late_delivery",
        body="Quarantined requeue target",
        actor="rep@example.test",
        idempotency_key=f"q-tgt-{uuid.uuid4().hex}",
    )
    q_tid = q_created["ticket_id"]
    q_ver = portal_store.get_case(q_tid)["control"]["version"]
    q_note = portal_store.add_human_note(
        q_tid, actor="rep@example.test", body="Hold for quarantine test", expected_version=q_ver
    )
    with portal_db.snapshot() as snap:
        q_active_w = int(
            next(
                iter(
                    snap.execute_sql(
                        "SELECT COUNT(*) FROM portal.WorkItems "
                        "WHERE TicketId = @tid AND Status IN ('QUEUED', 'CLAIMED', 'COMMITTING')",
                        params={"tid": q_tid},
                        param_types={"tid": param_types.STRING},
                    )
                )
            )[0]
        )
    assert q_active_w == 0
    q_order_id = orders[-1]["order_id"]
    q_rows = [("Orders", f'["{q_order_id}"]'), ("Tickets", f'["{q_tid}"]')]
    q_inc = _insert_synthetic_quarantine(
        portal_db, run_id=f"q-test-{uuid.uuid4().hex[:8]}", rows=q_rows
    )
    try:
        with pytest.raises(ConflictError) as q_intake_exc:
            portal_store.create_ondemand_case(
                order_id=q_order_id,
                issue="damaged_item",
                body="Should fail quarantined",
                actor="rep@example.test",
                idempotency_key=f"q-int-{uuid.uuid4().hex}",
            )
        assert q_intake_exc.value.code == "QUARANTINED"
        assert _list_meta_by_prefix(portal_db, "op:") == {}
        assert _list_meta_by_prefix(portal_db, "idem:") == {}

        with pytest.raises(ConflictError) as q_rel_exc:
            portal_store.release_case(
                q_tid,
                actor="rep@example.test",
                expected_version=q_note["version"],
                requeue=True,
                idempotency_key=f"q-rel-{uuid.uuid4().hex}",
            )
        assert q_rel_exc.value.code == "QUARANTINED"
        assert _list_meta_by_prefix(portal_db, "op:") == {}
        assert _list_meta_by_prefix(portal_db, "cl:") == {}
    finally:
        _close_synthetic_quarantine(portal_db, inc_id=q_inc, rows=q_rows)

    # 4. Rush stop_run is never blocked by a pending wave and emits zero QUEUED work/outbox after.
    fault_mcp = _FaultInjectingMCPClient(portal_mcp_client)
    rush_store = PortalStore(
        _make_config(mcp_url=portal_mcp_server.base_url),
        mcp_client=fault_mcp,
        database=portal_db,
    )
    entered = threading.Event()
    release = threading.Event()

    def _is_rush_commit(turn_id: str, **_kw: Any) -> bool:
        return fault_mcp.turn_agents.get(str(turn_id)) == "portal-rush-seed"

    fault_mcp.pause_before("commit_turn", entered, release, predicate=_is_rush_commit)
    rush_out: list[Any] = []

    def _start_rush() -> None:
        try:
            rush_out.append(
                (
                    "ok",
                    rush_store.start_run(
                        mode="rush",
                        duration_seconds=300,
                        actor="sup@example.test",
                        idempotency_key=f"rush-stop-{uuid.uuid4().hex}",
                    ),
                )
            )
        except Exception as exc:  # noqa: BLE001
            rush_out.append(("err", exc))

    t_rush = threading.Thread(target=_start_rush, daemon=True)
    rush_run_id: str | None = None
    try:
        t_rush.start()
        assert entered.wait(timeout=20.0)
        with portal_db.snapshot() as snap:
            r_rows = list(
                snap.execute_sql(
                    "SELECT RunId FROM portal.Runs WHERE Mode = 'rush' AND Status = 'RUNNING'"
                )
            )
        assert len(r_rows) == 1
        rush_run_id = str(r_rows[0][0])

        stopped = portal_store.stop_run(rush_run_id, actor="sup@example.test")
        assert stopped["run"]["status"] in {"DRAINING", "STOPPED"}

        if stopped["run"]["status"] == "DRAINING":
            portal_store.reconcile()
            with portal_db.snapshot() as snap:
                st_now = str(
                    next(
                        iter(
                            snap.execute_sql(
                                "SELECT Status FROM portal.Runs WHERE RunId = @rid",
                                params={"rid": rush_run_id},
                                param_types={"rid": param_types.STRING},
                            )
                        )
                    )[0]
                )
            assert st_now == "DRAINING"
    finally:
        release.set()
        t_rush.join(timeout=25.0)
        if rush_run_id is not None:
            _backdate_all_op_leases(portal_db)
            portal_store.reconcile()
            with contextlib.suppress(ConflictError):
                portal_store.stop_run(rush_run_id, actor="sup@example.test")
            portal_store.archive_run(rush_run_id, archived=True)
        rush_store.close()

    assert rush_run_id is not None
    assert rush_out
    if rush_out[0][0] == "err":
        assert isinstance(rush_out[0][1], (ConflictError, ServiceUnavailableError)), rush_out
    with portal_db.snapshot(multi_use=True) as snap:
        cc_rows = list(
            snap.execute_sql(
                "SELECT Archived FROM portal.CaseControl WHERE RunId = @rid",
                params={"rid": rush_run_id},
                param_types={"rid": param_types.STRING},
            )
        )
        queued_cnt = int(
            next(
                iter(
                    snap.execute_sql(
                        "SELECT COUNT(*) FROM portal.WorkItems "
                        "WHERE RunId = @rid AND Status = 'QUEUED'",
                        params={"rid": rush_run_id},
                        param_types={"rid": param_types.STRING},
                    )
                )
            )[0]
        )
        total_ob = int(
            next(
                iter(
                    snap.execute_sql(
                        "SELECT COUNT(*) FROM portal.TaskOutbox o "
                        "JOIN portal.WorkItems w ON w.WorkId = o.WorkId "
                        "WHERE w.RunId = @rid",
                        params={"rid": rush_run_id},
                        param_types={"rid": param_types.STRING},
                    )
                )
            )[0]
        )
    assert len(cc_rows) >= 1, "Expected CaseControl rows for committed rush wave"
    assert all(bool(row[0]) for row in cc_rows), cc_rows
    assert queued_cnt == 0
    assert total_ob == 0
