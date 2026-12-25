"""Offline unit tests for M1.2/M1.3 TurnCommitter, Agent chaining, and Client (I1, I2, I3, I10)."""

from __future__ import annotations

import datetime
import json
from dataclasses import dataclass
from typing import Any, Self

import pytest
from google.api_core.exceptions import Aborted
from google.cloud import spanner

from retcon.catalog import Catalog
from retcon.client import Client, format_receive_duration
from retcon.errors import DuplicateWriteError, HandoffConsumedError, QuarantinedError
from retcon.types import (
    DEFAULT_HOLD_SECONDS,
    HANDOFF_CANCELLED,
    HANDOFF_CONSUMED,
    HANDOFF_QUEUED,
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
        self.conversation_last: dict[tuple[str, str], tuple[str, int]] = {}
        self.receive_queue_rows: list[tuple[str, str]] = []
        self.handoff_details: dict[str, list[Any]] = {}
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
        if "FROM EscrowPolicies" in sql:
            return [
                [at, self.escrow_policies[at]]
                for at in params["action_types"]
                if at in self.escrow_policies
            ]
        if "AgentStepsByConversation" in sql:
            key = (params["agent_id"], params["run_id"])
            if key in self.conversation_last:
                sid, seq = self.conversation_last[key]
                return [[sid, seq]]
            return []
        if "RECEIVE_HandoffQueue" in sql:
            return [[hid, payload] for hid, payload in self.receive_queue_rows]
        if "SELECT HandoffId, StepId, ToAgent, Payload, Status" in sql:
            hid = params["handoff_id"]
            return [self.handoff_details[hid]] if hid in self.handoff_details else []

        # Early check combined query
        if "UNION ALL" in sql or ("SELECT 'STEP'" in sql or "SELECT 'ROW'" in sql):
            if self.skip_early_check_quarantine:
                return []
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
        if "FROM AgentSteps" in sql and "Status = @status" in sql:
            sids = params.get("step_ids") or ([params["step_id"]] if "step_id" in params else [])
            for sid in sids:
                if sid in self.quarantined_steps:
                    return [[sid]]
            return []

        if "SELECT Status, StepId FROM Handoffs" in sql:
            hid = params["handoff_id"]
            if hid in self.handoffs:
                status, sender = self.handoffs[hid]
                return [[status, sender]]
            return []

        if "FROM QuarantinedRows" in sql:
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
        ("Customers", "CustomerId", "STRING(64)", "NO", "NEVER"),
        ("Customers", "Name", "STRING(256)", "YES", "NEVER"),
        ("Customers", "Tier", "STRING(32)", "YES", "NEVER"),
        ("Customers", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("Customers", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
    ]
    pk_rows = [("Customers", "CustomerId", 1)]
    return Catalog.from_rows(col_rows, pk_rows)


def test_I1_I10_atomic_commit_mutations_ordering_and_escrow() -> None:
    """I1 & I10: Commit uses mutations only, writes lineage + business rows + handoffs/actions +
    consumed handoff ack in parent-before-child order, with custom and default (900s) escrow."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    now_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 5, tzinfo=datetime.UTC))
    commit_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 6, tzinfo=datetime.UTC))
    db = _FakeSpannerDB(snap_ts, now_ts, commit_ts)
    db.read_rows[("Customers", ("c1",))] = [["c1", "Ada", "STANDARD", "step-src", snap_ts]]
    db.handoffs["h-in"] = (HANDOFF_QUEUED, "step-sender")
    db.escrow_policies["send_email"] = 60
    db.conversation_last[("agent-1", "run-1")] = ("step-prev", 2)

    client = Client("p", "i", "d", spanner_database=db, catalog=_sample_catalog())
    agent = client.agent("agent-1", run_id="run-1")
    assert agent.last_step_id == "step-prev"
    assert agent.next_turn_seq == 3

    incoming = Handoff(
        handoff_id="h-in", step_id="step-sender", to_agent="agent-1", payload={"x": 1}
    )
    turn = agent.turn(handoff=incoming)
    row = turn.get("Customers", "c1")
    assert row is not None
    turn.update("Customers", {"CustomerId": "c1", "Tier": "VIP"})
    turn.insert("Customers", {"CustomerId": "c2", "Name": "Grace", "Tier": "STANDARD"})
    turn.delete("Customers", "c3")
    out_handoff_id = turn.handoff("billing-agent", {"customer_id": "c1"})
    email_action_id = turn.action("send_email", {"to": "ada@example.com"})
    unknown_action_id = turn.action("wire_transfer", {"amount": 999})

    res = turn.commit()
    assert res.commit_ts == commit_ts
    assert agent.last_step_id == res.step_id
    assert agent.next_turn_seq == 4

    assert len(db.txn_attempts) == 1
    ops = db.txn_attempts[0].ops

    # Verify parent-before-child ordering:
    # 1. AgentSteps before RowWrites and StepScopes
    # 2. Handoffs before HandoffQueue send
    # 3. Actions before ActionQueue send
    op_names = [(op[0], op[1]) for op in ops]
    assert op_names.index(("insert", "AgentSteps")) < op_names.index(("insert", "RowWrites"))
    assert op_names.index(("insert", "AgentSteps")) < op_names.index(("insert", "StepScopes"))
    assert op_names.index(("insert", "Handoffs")) < op_names.index(("send", "HandoffQueue"))
    first_action_idx = op_names.index(("insert", "Actions"))
    first_action_send_idx = op_names.index(("send", "ActionQueue"))
    assert first_action_idx < first_action_send_idx

    # Verify AgentSteps values
    agent_step_op = next(op for op in ops if op[0] == "insert" and op[1] == "AgentSteps")
    step_row = dict(zip(agent_step_op[2], agent_step_op[3][0], strict=True))
    assert step_row["StepId"] == res.step_id
    assert step_row["TurnSeq"] == 3
    assert step_row["PrevStepId"] == "step-prev"
    assert step_row["SnapshotTs"] == snap_ts
    assert step_row["CommitTs"] == spanner.COMMIT_TIMESTAMP
    assert step_row["Status"] == "CLEAN"

    # Verify StepInputs includes READ, TURN (M1.3), and HANDOFF — and no payloads (I10)
    inputs_op = next(op for op in ops if op[0] == "insert" and op[1] == "StepInputs")
    input_tuples = [(r[0], r[2], r[3], r[4]) for r in inputs_op[3]]
    assert ("step-src", "READ", "Customers", '["c1"]') in input_tuples
    assert ("step-prev", "TURN", "", res.step_id) in input_tuples
    assert ("step-sender", "HANDOFF", "", "h-in") in input_tuples

    # Verify RowWrites matches all 3 business writes
    rw_op = next(op for op in ops if op[0] == "insert" and op[1] == "RowWrites")
    assert [(r[1], r[2], r[3]) for r in rw_op[3]] == [
        ("Customers", '["c1"]', "UPDATE"),
        ("Customers", '["c2"]', "INSERT"),
        ("Customers", '["c3"]', "DELETE"),
    ]

    # Verify business mutations set RetconStepId and COMMIT_TIMESTAMP
    cust_update = next(op for op in ops if op[0] == "update" and op[1] == "Customers")
    upd_dict = dict(zip(cust_update[2], cust_update[3][0], strict=True))
    assert upd_dict["RetconStepId"] == res.step_id
    assert upd_dict["RetconCommitTs"] == spanner.COMMIT_TIMESTAMP

    # Verify HandoffQueue send payload contains only {"to_agent": ...}
    hq_send = next(op for op in ops if op[0] == "send" and op[1] == "HandoffQueue")
    assert hq_send[2] == [out_handoff_id]
    assert json.loads(hq_send[3].serialize()) == {"to_agent": "billing-agent"}

    # Verify ActionQueue send deliver_time matches EscrowPolicies (60s) and default (900s)
    aq_sends = [op for op in ops if op[0] == "send" and op[1] == "ActionQueue"]
    assert len(aq_sends) == 2
    assert aq_sends[0][2] == [email_action_id]
    assert aq_sends[0][4] == now_ts + datetime.timedelta(seconds=60)
    assert json.loads(aq_sends[0][3].serialize()) == {"action_type": "send_email"}

    assert aq_sends[1][2] == [unknown_action_id]
    assert aq_sends[1][4] == now_ts + datetime.timedelta(seconds=DEFAULT_HOLD_SECONDS)
    assert json.loads(aq_sends[1][3].serialize()) == {"action_type": "wire_transfer"}

    # Verify consumed handoff updated to CONSUMED and acked on HandoffQueue
    h_upd = next(op for op in ops if op[0] == "update" and op[1] == "Handoffs")
    assert h_upd[3] == [["h-in", HANDOFF_CONSUMED, res.step_id]]
    h_ack = next(op for op in ops if op[0] == "ack" and op[1] == "HandoffQueue")
    assert h_ack[2] == ["h-in"]


def test_I2_commit_gate_reruns_on_aborted_retry_and_rejects_quarantine() -> None:
    """I2: Commit gate re-runs on Spanner abort retry and catches quarantine that landed mid-retry."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    now_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 5, tzinfo=datetime.UTC))
    commit_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 6, tzinfo=datetime.UTC))
    db = _FakeSpannerDB(snap_ts, now_ts, commit_ts)
    db.read_rows[("Customers", ("c1",))] = [["c1", "Ada", "STANDARD", "step-src", snap_ts]]
    db.abort_first_n_commits = 1
    # Simulate containment quarantining step-src between attempt 1 abort and attempt 2 retry!
    db.on_before_retry = lambda _attempt: db.quarantined_steps.add("step-src")

    client = Client("p", "i", "d", spanner_database=db, catalog=_sample_catalog())
    turn = client.agent("a1").turn()
    turn.get("Customers", "c1")
    turn.update("Customers", {"CustomerId": "c1", "Tier": "VIP"})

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
    """I2: Verify [PoisonTs, RestoredTs) half-open interval on QuarantinedRows."""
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
    db.read_rows[("Customers", ("c1",))] = [["c1", "Ada", "VIP", "clean-partial-step", snap_ts]]
    db.quarantined_rows.append(("Customers", '["c1"]', poison_ts, restored_ts))

    client = Client("p", "i", "d", spanner_database=db, catalog=_sample_catalog())
    turn = client.agent("a1").turn()
    turn.get("Customers", "c1")
    turn.update("Customers", {"CustomerId": "c1", "Name": "Ada Lovelace"})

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

    turn.insert("Customers", {"CustomerId": "c1", "Name": "Ada"})
    with pytest.raises(DuplicateWriteError):
        turn.update("Customers", {"CustomerId": "c1", "Name": "Ada 2"})
    with pytest.raises(DuplicateWriteError):
        turn.delete("Customers", "c1")


def test_receive_handoffs_and_duration_formatting() -> None:
    assert format_receive_duration(5) == "5s"
    assert format_receive_duration(0.5) == "500ms"
    assert format_receive_duration(datetime.timedelta(seconds=12)) == "12s"
    assert format_receive_duration("2m") == "2m"
    with pytest.raises(ValueError):
        format_receive_duration("5s; DROP TABLE Handoffs")

    ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    db = _FakeSpannerDB(ts, ts, ts)
    db.receive_queue_rows = [
        ("h-1", '{"to_agent":"billing"}'),
        ("h-2", '{"to_agent":"support"}'),
        ("h-3", '{"to_agent":"billing"}'),
    ]
    db.handoff_details = {
        "h-1": ["h-1", "step-1", "billing", '{"ticket":"t1"}', HANDOFF_QUEUED, ts, None],
        "h-2": ["h-2", "step-2", "support", '{"ticket":"t2"}', HANDOFF_QUEUED, ts, None],
        "h-3": ["h-3", "step-3", "billing", '{"ticket":"t3"}', HANDOFF_CANCELLED, ts, None],
    }

    client = Client("p", "i", "d", spanner_database=db, catalog=_sample_catalog())
    got = list(client.receive_handoffs(5, to_agent="billing"))
    assert len(got) == 1
    assert got[0].handoff_id == "h-1"
    assert got[0].step_id == "step-1"
    assert got[0].payload == {"ticket": "t1"}


def test_I1_untracked_row_read_records_untracked_source_step() -> None:
    """I1: Reading a row without RetconStepId records SourceStepId='untracked' in StepInputs."""
    ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    db = _FakeSpannerDB(ts, ts, ts)
    db.read_rows[("Customers", ("c-rogue",))] = [["c-rogue", "Rogue", "STANDARD", None, None]]

    client = Client("p", "i", "d", spanner_database=db, catalog=_sample_catalog())
    turn = client.agent("a1").turn()
    row = turn.get("Customers", "c-rogue")
    assert row is not None and row["RetconStepId"] is None
    res = turn.commit()

    ops = db.txn_attempts[0].ops
    inputs_op = next(op for op in ops if op[0] == "insert" and op[1] == "StepInputs")
    assert inputs_op[3] == [["untracked", res.step_id, "READ", "Customers", '["c-rogue"]', ts]]
