"""Offline unit tests for M1.2/M1.3 TurnCommitter, Agent chaining, and Client (I1, I2, I3, I10)."""

from __future__ import annotations

import datetime
import decimal
import json
import uuid
from dataclasses import dataclass
from typing import Any, Self

import pytest
from google.api_core import datetime_helpers
from google.api_core.exceptions import Aborted
from google.cloud import spanner

from retcon.catalog import Catalog
from retcon.client import Client, format_receive_duration
from retcon.errors import (
    DuplicateWriteError,
    HandoffConsumedError,
    QuarantinedError,
    ReadOnlyTableError,
)
from retcon.types import (
    DEFAULT_HOLD_SECONDS,
    HANDOFF_CANCELLED,
    HANDOFF_CONSUMED,
    HANDOFF_QUEUED,
    POLICY_READ_ONLY_TRACKED,
    TRACKING_MODE_SIDECAR,
    Handoff,
    normalize_timestamp,
)


@dataclass
class _FakeField:
    name: str


@dataclass
class _FakeTxnMeta:
    read_timestamp: datetime.datetime


@dataclass
class _FakeMetadata:
    transaction: _FakeTxnMeta


class _FakeResultSet:
    def __init__(
        self,
        rows: list[list[Any]],
        field_names: list[str],
        read_ts: datetime.datetime,
    ) -> None:
        self._rows = rows
        self.fields = [_FakeField(name=n) for n in field_names]
        self.metadata = _FakeMetadata(transaction=_FakeTxnMeta(read_timestamp=read_ts))

    def __iter__(self):
        return iter(self._rows)


class _FakeTransaction:
    def __init__(self, db: _FakeSpannerDB, commit_ts: datetime.datetime) -> None:
        self._db = db
        self.committed: datetime.datetime | None = None
        self._target_commit_ts = commit_ts
        self.ops: list[tuple[Any, ...]] = []
        self.queries: list[tuple[str, dict[str, Any]]] = []

    def execute_sql(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        param_types: dict[str, Any] | None = None,
    ) -> _FakeResultSet:
        self.queries.append((sql, params or {}))
        rows = self._db.eval_sql(sql, params or {})
        return _FakeResultSet(rows, [], self._target_commit_ts)

    def insert(self, table: str, columns: list[str], values: list[list[Any]]) -> None:
        self.ops.append(("insert", table, columns, values))

    def insert_or_update(self, table: str, columns: list[str], values: list[list[Any]]) -> None:
        self.ops.append(("insert_or_update", table, columns, values))

    def update(self, table: str, columns: list[str], values: list[list[Any]]) -> None:
        self.ops.append(("update", table, columns, values))

    def delete(self, table: str, keyset: Any) -> None:
        self.ops.append(("delete", table, keyset.keys))

    def send(
        self,
        queue: str,
        key: list[Any],
        payload: Any = None,
        deliver_time: datetime.datetime | None = None,
    ) -> None:
        self.ops.append(("send", queue, key, payload, deliver_time))

    def ack(self, queue: str, key: list[Any], ignore_not_found: bool | None = None) -> None:
        self.ops.append(("ack", queue, key, ignore_not_found))


class _FakeSnapshot:
    def __init__(self, db: _FakeSpannerDB, read_ts: datetime.datetime | None) -> None:
        self._db = db
        self._read_ts = read_ts

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        pass

    def read(self, table: str, columns: list[str], keyset: Any) -> _FakeResultSet:
        rows = self._db.read_rows.get((table, tuple(keyset.keys[0])), [])
        return _FakeResultSet(rows, columns, self._db.snap_ts)

    def execute_sql(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        param_types: dict[str, Any] | None = None,
    ) -> _FakeResultSet:
        rows = self._db.eval_sql(sql, params or {}, is_early_check=self._read_ts is None)
        return _FakeResultSet(rows, [], self._db.snap_ts)


class _FakeSpannerDB:
    def __init__(
        self,
        snap_ts: datetime.datetime,
        now_ts: datetime.datetime,
        commit_ts: datetime.datetime,
    ) -> None:
        self.snap_ts = snap_ts
        self.now_ts = now_ts
        self.commit_ts = commit_ts
        self.read_rows: dict[tuple[str, tuple[Any, ...]], list[list[Any]]] = {}
        self.quarantined_steps: set[str] = set()
        self.quarantined_rows: list[
            tuple[str, str, datetime.datetime, datetime.datetime | None]
        ] = []
        self.handoffs: dict[str, tuple[str, str]] = {}  # id -> (status, sender_step_id)
        self.escrow_policies: dict[str, int] = {}
        self.table_policies: dict[str, str] = {}
        self.conversation_last: dict[tuple[str, str], tuple[str, int]] = {}
        self.receive_queue_rows: list[tuple[str, str]] = []
        self.handoff_details: dict[str, list[Any]] = {}
        self.row_heads: dict[tuple[str, str], str] = {}
        self.abort_first_n_commits = 0
        self.on_before_retry: Any = None
        self.txn_attempts: list[_FakeTransaction] = []
        self.skip_early_check_quarantine = False

    def snapshot(self, read_timestamp: datetime.datetime | None = None) -> _FakeSnapshot:
        return _FakeSnapshot(self, read_timestamp)

    def eval_sql(
        self,
        sql: str,
        params: dict[str, Any],
        *,
        is_early_check: bool = False,
    ) -> list[list[Any]]:
        if "CURRENT_TIMESTAMP()" in sql:
            return [[self.now_ts]]
        if "FROM retcon.RowHeads " in sql:
            tbl = params["rh_table"]
            return [
                [k, self.row_heads[(tbl, k)]]
                for k in params["rh_keys"]
                if (tbl, k) in self.row_heads
            ]
        if "FROM retcon.EscrowPolicies " in sql:
            return [
                [at, self.escrow_policies[at]]
                for at in params["action_types"]
                if at in self.escrow_policies
            ]
        if "FROM retcon.AgentSteps@{FORCE_INDEX=`retcon.AgentStepsByConversation`}" in sql:
            key = (params["agent_id"], params["run_id"])
            if key in self.conversation_last:
                sid, seq = self.conversation_last[key]
                return [[sid, seq]]
            return []
        if "FROM RECEIVE_retcon_HandoffQueue(" in sql:
            return [[hid, payload] for hid, payload in self.receive_queue_rows]
        if (
            "SELECT HandoffId, StepId, ToAgent, Payload, Status" in sql
            and "FROM retcon.Handoffs " in sql
        ):
            hid = params["handoff_id"]
            return [self.handoff_details[hid]] if hid in self.handoff_details else []

        # Early check combined query
        if "UNION ALL" in sql or ("SELECT 'STEP'" in sql or "SELECT 'ROW'" in sql):
            if self.skip_early_check_quarantine:
                return []
            if "SELECT 'STEP'" in sql:
                assert "FROM retcon.AgentSteps " in sql
            if "SELECT 'ROW'" in sql:
                assert "retcon.QuarantinedRows" in sql
            if "SELECT 'HANDOFF'" in sql:
                assert "FROM retcon.Handoffs " in sql
            for sid in params.get("q_step_ids", []):
                if sid in self.quarantined_steps:
                    return [["STEP", sid]]
            snap = params.get("q_snapshot_ts")
            if snap is not None:
                for t, k in zip(params.get("q_tables", []), params.get("q_keys", []), strict=True):
                    for qt, qk, pts, rts in self.quarantined_rows:
                        if qt == t and qk == k and pts <= snap and (rts is None or snap < rts):
                            return [["ROW", f"{t}:{k}"]]
            hid = params.get("q_handoff_id")
            if hid and hid in self.handoffs and self.handoffs[hid][0] == HANDOFF_CANCELLED:
                return [["HANDOFF", hid]]
            return []

        # Commit gate queries
        if "FROM retcon.AgentSteps " in sql and "Status = @status" in sql:
            sids = params.get("step_ids") or ([params["step_id"]] if "step_id" in params else [])
            for sid in sids:
                if sid in self.quarantined_steps:
                    return [[sid]]
            return []

        if "SELECT Status, StepId FROM retcon.Handoffs " in sql:
            hid = params["handoff_id"]
            if hid in self.handoffs:
                status, sender = self.handoffs[hid]
                return [[status, sender]]
            return []

        if "FROM retcon.TablePolicies " in sql:
            want_policy = params.get("policy")
            return [
                [t] for t in params.get("tables", []) if self.table_policies.get(t) == want_policy
            ]

        if "retcon.QuarantinedRows" in sql:
            snap = params["snapshot_ts"]
            for t, k in zip(params["tables"], params["keys"], strict=True):
                for qt, qk, pts, rts in self.quarantined_rows:
                    if qt == t and qk == k and pts <= snap and (rts is None or snap < rts):
                        return [[t, k]]
            return []

        raise AssertionError(f"Unhandled SQL in fake DB: {sql}")

    def run_in_transaction(self, func: Any, *args: Any, **kwargs: Any) -> Any:
        attempts = 0
        while True:
            attempts += 1
            txn = _FakeTransaction(self, self.commit_ts)
            self.txn_attempts.append(txn)
            result = func(txn, *args, **kwargs)
            if attempts <= self.abort_first_n_commits:
                if self.on_before_retry is not None:
                    self.on_before_retry(attempts)
                try:
                    raise Aborted("simulated commit conflict")
                except Aborted:
                    continue
            txn.committed = self.commit_ts
            return result


def _sample_catalog() -> Catalog:
    col_rows = [
        ("", "Entities", "EntityId", "STRING(64)", "NO", "NEVER"),
        ("", "Entities", "Label", "STRING(256)", "YES", "NEVER"),
        ("", "Entities", "AttrB", "STRING(64)", "YES", "NEVER"),
        ("", "Entities", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("", "Entities", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        ("app", "Assets", "AssetId", "STRING(64)", "NO", "NEVER"),
        ("app", "Assets", "OwnerEntityId", "STRING(64)", "YES", "NEVER"),
        ("app", "Assets", "Status", "STRING(32)", "YES", "NEVER"),
        ("app", "Assets", "Value", "INT64", "YES", "NEVER"),
        ("app", "Assets", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("app", "Assets", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
    ]
    pk_rows = [
        ("", "Entities", "EntityId", 1),
        ("app", "Assets", "AssetId", 1),
    ]
    return Catalog.from_rows(col_rows, pk_rows)


def test_I1_I10_atomic_commit_mutations_ordering_and_escrow() -> None:
    """I1 & I10: Commit uses mutations only, writes lineage + business rows + handoffs/actions +
    consumed handoff ack in parent-before-child order, with custom and default (900s) escrow."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    now_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 5, tzinfo=datetime.UTC))
    commit_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 6, tzinfo=datetime.UTC))
    db = _FakeSpannerDB(snap_ts, now_ts, commit_ts)
    db.read_rows[("Entities", ("e1",))] = [["e1", "Ada", "NORMAL", "step-src", snap_ts]]
    db.handoffs["h-in"] = (HANDOFF_QUEUED, "step-sender")
    db.escrow_policies["notify_webhook"] = 60
    db.conversation_last[("agent-1", "run-1")] = ("step-prev", 2)

    client = Client("p", "i", "d", spanner_database=db, catalog=_sample_catalog())
    agent = client.agent("agent-1", run_id="run-1")
    assert agent.last_step_id == "step-prev"
    assert agent.next_turn_seq == 3

    incoming = Handoff(
        handoff_id="h-in", step_id="step-sender", to_agent="agent-1", payload={"x": 1}
    )
    turn = agent.turn(handoff=incoming)
    row = turn.get("Entities", "e1")
    assert row is not None
    turn.update("Entities", {"EntityId": "e1", "AttrB": "ELEVATED"})
    turn.insert("Entities", {"EntityId": "e2", "Label": "Grace", "AttrB": "NORMAL"})
    turn.delete("Entities", "e3")
    out_handoff_id = turn.handoff("worker-agent", {"entity_id": "e1"})
    webhook_action_id = turn.action("notify_webhook", {"target": "ada@example.com"})
    unknown_action_id = turn.action("dispatch_custom", {"amount": 999})

    res = turn.commit()
    assert res.commit_ts == commit_ts
    assert agent.last_step_id == res.step_id
    assert agent.next_turn_seq == 4

    assert len(db.txn_attempts) == 1
    ops = db.txn_attempts[0].ops

    # Verify ordering:
    # 1. retcon.AgentSteps before interleaved retcon.RowWrites and retcon.StepScopes
    # 2. retcon.Handoffs before retcon_HandoffQueue send
    # 3. retcon.Actions before retcon_ActionQueue send
    op_names = [(op[0], op[1]) for op in ops]
    assert op_names.index(("insert", "retcon.AgentSteps")) < op_names.index(
        ("insert", "retcon.RowWrites")
    )
    assert op_names.index(("insert", "retcon.AgentSteps")) < op_names.index(
        ("insert", "retcon.StepScopes")
    )
    assert op_names.index(("insert", "retcon.Handoffs")) < op_names.index(
        ("send", "retcon_HandoffQueue")
    )
    first_action_idx = op_names.index(("insert", "retcon.Actions"))
    first_action_send_idx = op_names.index(("send", "retcon_ActionQueue"))
    assert first_action_idx < first_action_send_idx

    # Verify retcon.AgentSteps values
    agent_step_op = next(op for op in ops if op[0] == "insert" and op[1] == "retcon.AgentSteps")
    step_row = dict(zip(agent_step_op[2], agent_step_op[3][0], strict=True))
    assert step_row["StepId"] == res.step_id
    assert step_row["TurnSeq"] == 3
    assert step_row["PrevStepId"] == "step-prev"
    assert step_row["SnapshotTs"] == snap_ts
    assert step_row["CommitTs"] == spanner.COMMIT_TIMESTAMP
    assert step_row["Status"] == "CLEAN"

    # Verify retcon.StepInputs includes READ, TURN (M1.3), and HANDOFF — and no payloads (I10)
    inputs_op = next(op for op in ops if op[0] == "insert" and op[1] == "retcon.StepInputs")
    input_tuples = [(r[0], r[2], r[3], r[4]) for r in inputs_op[3]]
    assert ("step-src", "READ", "Entities", '["e1"]') in input_tuples
    assert ("step-prev", "TURN", "", res.step_id) in input_tuples
    assert ("step-sender", "HANDOFF", "", "h-in") in input_tuples

    # Verify retcon.RowWrites matches all 3 business writes
    rw_op = next(op for op in ops if op[0] == "insert" and op[1] == "retcon.RowWrites")
    assert [(r[1], r[2], r[3]) for r in rw_op[3]] == [
        ("Entities", '["e1"]', "UPDATE"),
        ("Entities", '["e2"]', "INSERT"),
        ("Entities", '["e3"]', "DELETE"),
    ]

    # Verify business mutations set RetconStepId and COMMIT_TIMESTAMP
    entity_update = next(op for op in ops if op[0] == "update" and op[1] == "Entities")
    upd_dict = dict(zip(entity_update[2], entity_update[3][0], strict=True))
    assert upd_dict["RetconStepId"] == res.step_id
    assert upd_dict["RetconCommitTs"] == spanner.COMMIT_TIMESTAMP

    # Verify retcon_HandoffQueue send payload contains only {"to_agent": ...}
    hq_send = next(op for op in ops if op[0] == "send" and op[1] == "retcon_HandoffQueue")
    assert hq_send[2] == [out_handoff_id]
    assert json.loads(hq_send[3].serialize()) == {"to_agent": "worker-agent"}

    # Verify retcon_ActionQueue send deliver_time matches EscrowPolicies (60s) and default (900s)
    aq_sends = [op for op in ops if op[0] == "send" and op[1] == "retcon_ActionQueue"]
    assert len(aq_sends) == 2
    assert aq_sends[0][2] == [webhook_action_id]
    assert aq_sends[0][4] == now_ts + datetime.timedelta(seconds=60)
    assert json.loads(aq_sends[0][3].serialize()) == {"action_type": "notify_webhook"}

    assert aq_sends[1][2] == [unknown_action_id]
    assert aq_sends[1][4] == now_ts + datetime.timedelta(seconds=DEFAULT_HOLD_SECONDS)
    assert json.loads(aq_sends[1][3].serialize()) == {"action_type": "dispatch_custom"}

    # Verify consumed handoff updated to CONSUMED and acked on retcon_HandoffQueue
    h_upd = next(op for op in ops if op[0] == "update" and op[1] == "retcon.Handoffs")
    assert h_upd[3] == [["h-in", HANDOFF_CONSUMED, res.step_id]]
    h_ack = next(op for op in ops if op[0] == "ack" and op[1] == "retcon_HandoffQueue")
    assert h_ack[2] == ["h-in"]


def test_I1_named_schema_table_commit() -> None:
    """I1: Named-schema table mutations and lineage use canonical 'app.Assets'."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    commit_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 1, tzinfo=datetime.UTC))
    db = _FakeSpannerDB(snap_ts, commit_ts, commit_ts)
    db.read_rows[("app.Assets", ("a1",))] = [["a1", "e1", "ACTIVE", 10, "step-src", snap_ts]]

    client = Client("p", "i", "d", spanner_database=db, catalog=_sample_catalog())
    turn = client.agent("a1").turn()
    assert turn.get("app.Assets", "a1") is not None
    turn.update("app.Assets", {"AssetId": "a1", "Value": 20})
    turn.insert("app.Assets", {"AssetId": "a2", "OwnerEntityId": "e1", "Status": "NEW", "Value": 5})
    turn.delete("app.Assets", "a3")
    res = turn.commit()

    ops = db.txn_attempts[0].ops
    rw_op = next(op for op in ops if op[0] == "insert" and op[1] == "retcon.RowWrites")
    assert [(r[1], r[2], r[3]) for r in rw_op[3]] == [
        ("app.Assets", '["a1"]', "UPDATE"),
        ("app.Assets", '["a2"]', "INSERT"),
        ("app.Assets", '["a3"]', "DELETE"),
    ]
    inputs_op = next(op for op in ops if op[0] == "insert" and op[1] == "retcon.StepInputs")
    assert inputs_op[3] == [["step-src", res.step_id, "READ", "app.Assets", '["a1"]', snap_ts]]
    assert any(op[0] == "update" and op[1] == "app.Assets" for op in ops)
    assert any(op[0] == "insert" and op[1] == "app.Assets" for op in ops)
    assert any(op[0] == "delete" and op[1] == "app.Assets" for op in ops)


def test_I2_commit_gate_reruns_on_aborted_retry_and_rejects_quarantine() -> None:
    """I2: Commit gate re-runs on Spanner abort retry and catches quarantine that landed mid-retry."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    now_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 5, tzinfo=datetime.UTC))
    commit_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 6, tzinfo=datetime.UTC))
    db = _FakeSpannerDB(snap_ts, now_ts, commit_ts)
    db.read_rows[("Entities", ("e1",))] = [["e1", "Ada", "NORMAL", "step-src", snap_ts]]
    db.abort_first_n_commits = 1
    # Simulate containment quarantining step-src between attempt 1 abort and attempt 2 retry!
    db.on_before_retry = lambda _attempt: db.quarantined_steps.add("step-src")

    client = Client("p", "i", "d", spanner_database=db, catalog=_sample_catalog())
    turn = client.agent("a1").turn()
    turn.get("Entities", "e1")
    turn.update("Entities", {"EntityId": "e1", "AttrB": "ELEVATED"})

    with pytest.raises(QuarantinedError):
        turn.commit()
    assert len(db.txn_attempts) == 2
    assert not turn.committed


@pytest.mark.parametrize(
    ("offset_sec", "restored_offset_sec", "should_reject"),
    [
        (-1, None, False),  # SnapshotTs < PoisonTs (pre-poison clean version) -> ALLOWED
        (0, None, True),  # SnapshotTs == PoisonTs, active poison -> REJECTED
        (5, None, True),  # SnapshotTs > PoisonTs, active poison -> REJECTED
        (5, 10, True),  # PoisonTs <= SnapshotTs < RestoredTs (late commit after undo) -> REJECTED
        (10, 10, False),  # SnapshotTs == RestoredTs (post-restore clean version) -> ALLOWED
        (15, 10, False),  # SnapshotTs > RestoredTs (post-restore clean version) -> ALLOWED
    ],
)
def test_I2_quarantined_rows_half_open_interval_boundaries(
    offset_sec: int,
    restored_offset_sec: int | None,
    should_reject: bool,
) -> None:
    """I2: Verify [PoisonTs, RestoredTs) half-open interval on retcon.QuarantinedRows."""
    poison_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 10, tzinfo=datetime.UTC))
    snap_ts = normalize_timestamp(poison_ts + datetime.timedelta(seconds=offset_sec))
    restored_ts = (
        normalize_timestamp(poison_ts + datetime.timedelta(seconds=restored_offset_sec))
        if restored_offset_sec is not None
        else None
    )
    commit_ts = normalize_timestamp(poison_ts + datetime.timedelta(seconds=30))

    db = _FakeSpannerDB(snap_ts, commit_ts, commit_ts)
    db.skip_early_check_quarantine = True  # Test the commit gate specifically
    db.read_rows[("Entities", ("e1",))] = [["e1", "Ada", "ELEVATED", "clean-partial-step", snap_ts]]
    db.quarantined_rows.append(("Entities", '["e1"]', poison_ts, restored_ts))

    client = Client("p", "i", "d", spanner_database=db, catalog=_sample_catalog())
    turn = client.agent("a1").turn()
    turn.get("Entities", "e1")
    turn.update("Entities", {"EntityId": "e1", "Label": "Ada Lovelace"})

    if should_reject:
        with pytest.raises(QuarantinedError):
            turn.commit()
    else:
        res = turn.commit()
        assert res.commit_ts == commit_ts


def test_I2_handoff_consumed_and_cancelled_errors() -> None:
    """I2: Consuming an already-CONSUMED handoff raises HandoffConsumedError; CANCELLED raises QuarantinedError."""
    ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    db = _FakeSpannerDB(ts, ts, ts)
    db.handoffs["h-done"] = (HANDOFF_CONSUMED, "step-1")
    db.handoffs["h-cancel"] = (HANDOFF_CANCELLED, "step-1")

    client = Client("p", "i", "d", spanner_database=db, catalog=_sample_catalog())

    turn1 = client.agent("a1").turn(handoff=Handoff("h-done", "step-1", "a1", payload={"k": "v"}))
    with pytest.raises(HandoffConsumedError):
        turn1.commit()

    turn2 = client.agent("a2").turn(handoff=Handoff("h-cancel", "step-1", "a2", payload={"k": "v"}))
    with pytest.raises(QuarantinedError):
        turn2.commit()


def test_duplicate_write_in_same_turn_rejected() -> None:
    """Writing the same (table, key) twice in one turn raises DuplicateWriteError."""
    ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    db = _FakeSpannerDB(ts, ts, ts)
    client = Client("p", "i", "d", spanner_database=db, catalog=_sample_catalog())
    turn = client.agent("a1").turn()

    turn.insert("Entities", {"EntityId": "e1", "Label": "Ada"})
    with pytest.raises(DuplicateWriteError):
        turn.update("Entities", {"EntityId": "e1", "Label": "Ada 2"})
    with pytest.raises(DuplicateWriteError):
        turn.delete("Entities", "e1")


def test_receive_handoffs_and_duration_formatting() -> None:
    assert format_receive_duration(5) == "5s"
    assert format_receive_duration(0.5) == "500ms"
    assert format_receive_duration(datetime.timedelta(seconds=12)) == "12s"
    assert format_receive_duration("2m") == "2m"
    with pytest.raises(ValueError):
        format_receive_duration("5s; DROP TABLE retcon.Handoffs")

    ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    db = _FakeSpannerDB(ts, ts, ts)
    db.receive_queue_rows = [
        ("h-1", '{"to_agent":"worker-b"}'),
        ("h-2", '{"to_agent":"worker-a"}'),
        ("h-3", '{"to_agent":"worker-b"}'),
    ]
    db.handoff_details = {
        "h-1": ["h-1", "step-1", "worker-b", '{"record":"r1"}', HANDOFF_QUEUED, ts, None],
        "h-2": ["h-2", "step-2", "worker-a", '{"record":"r2"}', HANDOFF_QUEUED, ts, None],
        "h-3": ["h-3", "step-3", "worker-b", '{"record":"r3"}', HANDOFF_CANCELLED, ts, None],
    }

    client = Client("p", "i", "d", spanner_database=db, catalog=_sample_catalog())
    got = list(client.receive_handoffs(5, to_agent="worker-b"))
    assert len(got) == 1
    assert got[0].handoff_id == "h-1"
    assert got[0].step_id == "step-1"
    assert got[0].payload == {"record": "r1"}


def test_I1_untracked_row_read_records_untracked_source_step() -> None:
    """I1: Reading a row without RetconStepId records SourceStepId='untracked' in retcon.StepInputs."""
    ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    db = _FakeSpannerDB(ts, ts, ts)
    db.read_rows[("Entities", ("e-rogue",))] = [["e-rogue", "Rogue", "NORMAL", None, None]]

    client = Client("p", "i", "d", spanner_database=db, catalog=_sample_catalog())
    turn = client.agent("a1").turn()
    row = turn.get("Entities", "e-rogue")
    assert row is not None and row["RetconStepId"] is None
    res = turn.commit()

    ops = db.txn_attempts[0].ops
    inputs_op = next(op for op in ops if op[0] == "insert" and op[1] == "retcon.StepInputs")
    assert inputs_op[3] == [["untracked", res.step_id, "READ", "Entities", '["e-rogue"]', ts]]


def test_I1_universal_pk_types_and_numeric_mutation_encoding() -> None:
    """I1 (M6.2): Committer normalizes UUID, BYTES (no double-encode), TIMESTAMP, DATE, NUMERIC."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 12, 26, 12, 0, 0, tzinfo=datetime.UTC))
    plus2 = datetime.timezone(datetime.timedelta(hours=2))
    ts_offset = datetime_helpers.DatetimeWithNanoseconds(
        2026, 12, 26, 14, 0, 0, nanosecond=123456789, tzinfo=plus2
    )
    uid_str = "550e8400-e29b-41d4-a716-446655440000"
    catalog = Catalog.from_rows(
        [
            ("", "TypedItems", "KeyUuid", "UUID", "NO", "NEVER"),
            ("", "TypedItems", "KeyTs", "TIMESTAMP", "NO", "NEVER"),
            ("", "TypedItems", "KeyDate", "DATE", "NO", "NEVER"),
            ("", "TypedItems", "KeyBytes", "BYTES(16)", "NO", "NEVER"),
            ("", "TypedItems", "KeyBool", "BOOL", "NO", "NEVER"),
            ("", "TypedItems", "KeyInt", "INT64", "NO", "NEVER"),
            ("", "TypedItems", "KeyStr", "STRING(32)", "NO", "NEVER"),
            ("", "TypedItems", "Amount", "NUMERIC", "YES", "NEVER"),
            ("", "TypedItems", "UpdatedAt", "TIMESTAMP", "YES", "NEVER"),
            ("", "TypedItems", "RetconStepId", "STRING(36)", "YES", "NEVER"),
            ("", "TypedItems", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        ],
        [
            ("", "TypedItems", "KeyUuid", 1),
            ("", "TypedItems", "KeyTs", 2),
            ("", "TypedItems", "KeyDate", 3),
            ("", "TypedItems", "KeyBytes", 4),
            ("", "TypedItems", "KeyBool", 5),
            ("", "TypedItems", "KeyInt", 6),
            ("", "TypedItems", "KeyStr", 7),
        ],
    )
    db = _FakeSpannerDB(snap_ts, snap_ts, snap_ts)
    client = Client("p", "i", "d", spanner_database=db, catalog=catalog)
    turn = client.agent("a1").turn()
    turn.insert(
        "TypedItems",
        {
            "KeyUuid": uid_str.upper(),
            "KeyTs": ts_offset,
            "KeyDate": datetime.date(2026, 12, 26),
            "KeyBytes": "3q2+7w==",
            "KeyBool": True,
            "KeyInt": 9007199254740993,
            "KeyStr": "row:1",
            "Amount": decimal.Decimal("99.95"),
            "UpdatedAt": spanner.COMMIT_TIMESTAMP,
        },
    )
    # Canonicalized duplicate write with lowercase UUID + UTC timestamp + base64 bytes is rejected.
    with pytest.raises(DuplicateWriteError):
        turn.update(
            "TypedItems",
            {
                "KeyUuid": uuid.UUID(uid_str),
                "KeyTs": normalize_timestamp(ts_offset),
                "KeyDate": datetime.date(2026, 12, 26),
                "KeyBytes": b"3q2+7w==",
                "KeyBool": True,
                "KeyInt": 9007199254740993,
                "KeyStr": "row:1",
            },
        )

    turn.commit()
    ops = db.txn_attempts[0].ops
    ins = next(op for op in ops if op[0] == "insert" and op[1] == "TypedItems")
    row = dict(zip(ins[2], ins[3][0], strict=True))
    assert row["KeyUuid"] == uid_str
    assert isinstance(row["KeyTs"], datetime_helpers.DatetimeWithNanoseconds)
    assert row["KeyTs"].tzinfo == datetime.UTC and row["KeyTs"].nanosecond == 123456789
    assert row["KeyDate"] == datetime.date(2026, 12, 26)
    assert row["KeyBytes"] == b"3q2+7w=="
    assert row["KeyBool"] is True
    assert row["KeyInt"] == 9007199254740993
    assert row["Amount"] == decimal.Decimal("99.95")
    assert row["UpdatedAt"] == spanner.COMMIT_TIMESTAMP

    rw_op = next(op for op in ops if op[0] == "insert" and op[1] == "retcon.RowWrites")
    assert rw_op[3][0][2] == (
        f'["{uid_str}","2026-12-26T12:00:00.123456789Z",'
        '"2026-12-26","3q2+7w==","true","9007199254740993","row:1"]'
    )


def test_I1_I2_sidecar_commit_updates_rowheads_without_tracking_columns() -> None:
    """I1 & I2 (M6.5): SIDECAR commits emit zero tracking columns on business mutations and
    atomically upsert/delete retcon.RowHeads; quarantined RowHeads step rejects commit."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 12, 26, 12, 0, 0, tzinfo=datetime.UTC))
    commit_ts = normalize_timestamp(datetime.datetime(2026, 12, 26, 12, 0, 1, tzinfo=datetime.UTC))
    catalog = Catalog.from_rows(
        [
            ("", "SidecarItems", "ItemId", "STRING(64)", "NO", "NEVER"),
            ("", "SidecarItems", "Title", "STRING(256)", "YES", "NEVER"),
            ("", "SidecarItems", "Value", "INT64", "YES", "NEVER"),
        ],
        [("", "SidecarItems", "ItemId", 1)],
        [("SidecarItems", TRACKING_MODE_SIDECAR)],
    )
    db = _FakeSpannerDB(snap_ts, commit_ts, commit_ts)
    db.read_rows[("SidecarItems", ("s1",))] = [["s1", "Alpha", 10]]
    db.row_heads[("SidecarItems", '["s1"]')] = "step-src"

    client = Client("p", "i", "d", spanner_database=db, catalog=catalog)
    turn = client.agent("a1").turn()
    assert turn.get("SidecarItems", "s1") == {"ItemId": "s1", "Title": "Alpha", "Value": 10}
    turn.update("SidecarItems", {"ItemId": "s1", "Value": 20})
    turn.insert("SidecarItems", {"ItemId": "s2", "Title": "Beta", "Value": 30})
    turn.delete("SidecarItems", "s3")
    res = turn.commit()

    ops = db.txn_attempts[0].ops
    upd = next(op for op in ops if op[0] == "update" and op[1] == "SidecarItems")
    assert "RetconStepId" not in upd[2] and "RetconCommitTs" not in upd[2]
    assert upd[2] == ["ItemId", "Value"] and upd[3] == [["s1", 20]]

    ins = next(op for op in ops if op[0] == "insert" and op[1] == "SidecarItems")
    assert "RetconStepId" not in ins[2] and "RetconCommitTs" not in ins[2]
    assert ins[2] == ["ItemId", "Title", "Value"] and ins[3] == [["s2", "Beta", 30]]

    rh_upserts = [op for op in ops if op[0] == "insert_or_update" and op[1] == "retcon.RowHeads"]
    assert rh_upserts == [
        (
            "insert_or_update",
            "retcon.RowHeads",
            ["TableName", "RowKey", "LastStepId", "LastCommitTs"],
            [["SidecarItems", '["s1"]', res.step_id, spanner.COMMIT_TIMESTAMP]],
        ),
        (
            "insert_or_update",
            "retcon.RowHeads",
            ["TableName", "RowKey", "LastStepId", "LastCommitTs"],
            [["SidecarItems", '["s2"]', res.step_id, spanner.COMMIT_TIMESTAMP]],
        ),
    ]
    rh_deletes = [op for op in ops if op[0] == "delete" and op[1] == "retcon.RowHeads"]
    assert rh_deletes == [("delete", "retcon.RowHeads", [["SidecarItems", '["s3"]']])]

    inputs_op = next(op for op in ops if op[0] == "insert" and op[1] == "retcon.StepInputs")
    assert inputs_op[3] == [["step-src", res.step_id, "READ", "SidecarItems", '["s1"]', snap_ts]]

    # Mid-thought quarantine of RowHeads LastStepId rejects commit (I2).
    mid_turn = client.agent("a2").turn()
    assert mid_turn.get("SidecarItems", "s1") is not None
    db.quarantined_steps.add("step-src")
    mid_turn.update("SidecarItems", {"ItemId": "s1", "Value": 99})
    with pytest.raises(QuarantinedError):
        mid_turn.commit()


def test_M7_1_I6_read_only_tracked_rejects_writes_and_rechecks_in_commit() -> None:
    """M7.1 / I6: READ_ONLY_TRACKED tables reject insert/update/delete immediately via
    cached catalog AND re-read retcon.TablePolicies inside the commit transaction."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    now_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 5, tzinfo=datetime.UTC))
    commit_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 6, tzinfo=datetime.UTC))
    db = _FakeSpannerDB(snap_ts, now_ts, commit_ts)

    col_rows = [
        ("", "Entities", "EntityId", "STRING(64)", "NO", "NEVER"),
        ("", "Entities", "Label", "STRING(256)", "YES", "NEVER"),
        ("", "Entities", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("", "Entities", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
    ]
    pk_rows = [("", "Entities", "EntityId", 1)]

    # 1. Cached catalog with READ_ONLY_TRACKED rejects insert/update/delete immediately.
    ro_catalog = Catalog.from_rows(
        col_rows, pk_rows, policy_rows=[("Entities", POLICY_READ_ONLY_TRACKED)]
    )
    ro_client = Client("p", "i", "d", spanner_database=db, catalog=ro_catalog)
    turn = ro_client.agent("ro-agent").turn()
    with pytest.raises(ReadOnlyTableError):
        turn.insert("Entities", {"EntityId": "e1", "Label": "nope"})
    with pytest.raises(ReadOnlyTableError):
        turn.update("Entities", {"EntityId": "e1", "Label": "nope"})
    with pytest.raises(ReadOnlyTableError):
        turn.delete("Entities", "e1")
    assert len(db.txn_attempts) == 0

    # 2. Stale catalog (MVCC_RESTORE) still fails inside commit transaction when DB policy
    #    is READ_ONLY_TRACKED, buffering zero mutations.
    stale_catalog = Catalog.from_rows(col_rows, pk_rows)
    db.table_policies["Entities"] = POLICY_READ_ONLY_TRACKED
    stale_client = Client("p", "i", "d", spanner_database=db, catalog=stale_catalog)
    turn2 = stale_client.agent("stale-agent").turn()
    turn2.insert("Entities", {"EntityId": "e2", "Label": "blocked-at-commit"})
    with pytest.raises(ReadOnlyTableError):
        turn2.commit()
    assert len(db.txn_attempts) == 1
    assert db.txn_attempts[0].ops == []
