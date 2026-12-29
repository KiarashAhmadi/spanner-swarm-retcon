"""Offline unit tests for M9.1 durable turn SDK helpers (invariants I1, I2, I3, I10)."""

from __future__ import annotations

import datetime
import json
import uuid
from dataclasses import dataclass
from typing import Any, Self

import pytest
from google.api_core import datetime_helpers
from google.cloud import spanner

from retcon_mcp._internal.catalog import Catalog
from retcon_mcp._internal.client import Client
from retcon_mcp._internal.committer import (
    PendingTurnCompletion,
    PendingTurnConflictError,
    PendingTurnNotFoundError,
)
from retcon_mcp._internal.errors import (
    HandoffConsumedError,
    QuarantinedError,
    TransactionStateError,
)
from retcon_mcp._internal.types import (
    HANDOFF_CONSUMED,
    HANDOFF_QUEUED,
    KIND_AGENT,
    KIND_HUMAN,
    TABLE_AGENT_STEPS,
    TABLE_HANDOFFS,
    TABLE_PENDING_TURNS,
    TABLE_ROW_WRITES,
    TABLE_STEP_INPUTS,
    TABLE_STEP_SCOPES,
    Handoff,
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
    def __init__(self, db: _FakeDB, commit_ts: datetime.datetime) -> None:
        self._db = db
        self.committed: datetime.datetime | None = None
        self._target_commit_ts = commit_ts
        self.queries: list[tuple[str, dict[str, Any]]] = []
        self.ops: list[tuple[Any, ...]] = []

    def execute_sql(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        param_types: dict[str, Any] | None = None,
    ) -> _FakeResultSet:
        self.queries.append((sql, params or {}))
        return _FakeResultSet(self._db.eval_sql(sql, params or {}), [], self._target_commit_ts)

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
    def __init__(self, db: _FakeDB, read_ts: datetime.datetime | None) -> None:
        self._db = db
        self._read_ts = read_ts

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        pass

    def read(self, table: str, columns: list[str], keyset: Any) -> _FakeResultSet:
        self._db.recorded_read_timestamps.append(self._read_ts)
        key_tuple = tuple(keyset.keys[0])
        rows = self._db.read_rows.get((table, key_tuple), [])
        return _FakeResultSet(rows, columns, self._read_ts or self._db.snap_ts)

    def execute_sql(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        param_types: dict[str, Any] | None = None,
    ) -> _FakeResultSet:
        if "UNION ALL" in sql or "SELECT 'STEP'" in sql or "SELECT 'ROW'" in sql:
            return _FakeResultSet([], [], self._db.snap_ts)
        if "FROM `TypedItems`" in sql:
            self._db.recorded_read_timestamps.append(self._read_ts)
            cols = [
                "KeyStr",
                "KeyInt",
                "KeyBool",
                "KeyUuid",
                "KeyDate",
                "KeyTs",
                "KeyBytes",
                "Label",
                "RetconStepId",
                "RetconCommitTs",
            ]
            return _FakeResultSet(self._db.query_rows, cols, self._read_ts or self._db.snap_ts)
        raise AssertionError(f"Unexpected snapshot SQL: {sql}")


class _FakeDB:
    def __init__(
        self,
        snap_ts: datetime.datetime,
        now_ts: datetime.datetime,
        commit_ts: datetime.datetime,
    ) -> None:
        self.snap_ts = snap_ts
        self.now_ts = now_ts
        self.commit_ts = commit_ts
        self.snapshot_calls = 0
        self.recorded_read_timestamps: list[datetime.datetime | None] = []
        self.read_rows: dict[tuple[str, tuple[Any, ...]], list[list[Any]]] = {}
        self.query_rows: list[list[Any]] = []
        self.quarantined_steps: set[str] = set()
        self.handoffs: dict[str, tuple[str, str]] = {}
        self.pending_turns: dict[
            str, tuple[str, str, int, datetime.datetime, datetime.datetime, str]
        ] = {}
        self.committed_txns: list[_FakeTransaction] = []
        self.all_txns: list[_FakeTransaction] = []

    def snapshot(self, read_timestamp: datetime.datetime | None = None) -> _FakeSnapshot:
        self.snapshot_calls += 1
        return _FakeSnapshot(self, read_timestamp)

    def eval_sql(self, sql: str, params: dict[str, Any]) -> list[list[Any]]:
        if "FROM retcon.PendingTurns WHERE TurnId = @turn_id" in sql:
            row = self.pending_turns.get(params["turn_id"])
            return [[*row, self.now_ts]] if row is not None else []
        if "CURRENT_TIMESTAMP()" in sql:
            return [[self.now_ts]]
        if "FROM retcon.TablePolicies " in sql:
            return []
        if "FROM retcon.AgentSteps " in sql and "Status = @status" in sql:
            sids = params.get("step_ids") or ([params["step_id"]] if "step_id" in params else [])
            return [[s] for s in sids if s in self.quarantined_steps]
        if "SELECT Status, StepId FROM retcon.Handoffs " in sql:
            hid = params["handoff_id"]
            if hid in self.handoffs:
                return [list(self.handoffs[hid])]
            return []
        if "retcon.QuarantinedRows" in sql:
            return []
        raise AssertionError(f"Unhandled SQL: {sql}")

    def run_in_transaction(self, func: Any, *args: Any, **kwargs: Any) -> Any:
        txn = _FakeTransaction(self, self.commit_ts)
        self.all_txns.append(txn)
        result = func(txn, *args, **kwargs)
        txn.committed = self.commit_ts
        self.committed_txns.append(txn)
        return result


def _all_pk_catalog() -> Catalog:
    columns = [
        ("", "TypedItems", "KeyStr", "STRING(32)", "NO", "NEVER"),
        ("", "TypedItems", "KeyInt", "INT64", "NO", "NEVER"),
        ("", "TypedItems", "KeyBool", "BOOL", "NO", "NEVER"),
        ("", "TypedItems", "KeyUuid", "UUID", "NO", "NEVER"),
        ("", "TypedItems", "KeyDate", "DATE", "NO", "NEVER"),
        ("", "TypedItems", "KeyTs", "TIMESTAMP", "NO", "NEVER"),
        ("", "TypedItems", "KeyBytes", "BYTES(16)", "NO", "NEVER"),
        ("", "TypedItems", "Label", "STRING(64)", "YES", "NEVER"),
        ("", "TypedItems", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("", "TypedItems", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        ("", "Entities", "EntityId", "STRING(64)", "NO", "NEVER"),
        ("", "Entities", "Label", "STRING(64)", "YES", "NEVER"),
        ("", "Entities", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("", "Entities", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
    ]
    pks = [
        ("", "TypedItems", "KeyStr", 1),
        ("", "TypedItems", "KeyInt", 2),
        ("", "TypedItems", "KeyBool", 3),
        ("", "TypedItems", "KeyUuid", 4),
        ("", "TypedItems", "KeyDate", 5),
        ("", "TypedItems", "KeyTs", 6),
        ("", "TypedItems", "KeyBytes", 7),
        ("", "Entities", "EntityId", 1),
    ]
    return Catalog.from_rows(columns, pks)


def test_table_pending_turns_constant() -> None:
    assert TABLE_PENDING_TURNS == "retcon.PendingTurns"


def test_m9_1_i1_i3_i10_export_restore_read_state_all_pk_types_and_nanoseconds() -> None:
    """I1, I3, I10: export/restore preserves nanosecond snapshot_ts, reads, checked_rows, and scopes across all 7 PK types."""
    snap_ts = datetime_helpers.DatetimeWithNanoseconds(
        2026, 12, 28, 13, 30, 45, nanosecond=123456789, tzinfo=datetime.UTC
    )
    now_ts = datetime.datetime(2026, 12, 28, 13, 30, 46, tzinfo=datetime.UTC)
    commit_ts = datetime_helpers.DatetimeWithNanoseconds(
        2026, 12, 28, 13, 30, 47, nanosecond=987654321, tzinfo=datetime.UTC
    )
    db = _FakeDB(snap_ts, now_ts, commit_ts)
    catalog = _all_pk_catalog()
    client = Client("p", "i", "d", spanner_database=db, catalog=catalog)

    uid = uuid.UUID("550e8400-e29b-41d4-a716-446655440000")
    k_date = datetime.date(2026, 12, 28)
    k_ts = datetime_helpers.DatetimeWithNanoseconds(
        2026, 12, 28, 10, 0, 0, nanosecond=500000001, tzinfo=datetime.UTC
    )
    k_bytes = b"3q2+7w=="
    key_tuple = ("alpha", 9007199254740993, True, uid, k_date, k_ts, k_bytes)
    db.read_rows[("TypedItems", key_tuple)] = [
        [
            "alpha",
            9007199254740993,
            True,
            uid,
            k_date,
            k_ts,
            k_bytes,
            "row-1",
            "step-src-1",
            snap_ts,
        ]
    ]
    db.query_rows = [
        [
            "alpha",
            9007199254740993,
            True,
            uid,
            k_date,
            k_ts,
            k_bytes,
            "row-1",
            "step-src-1",
            snap_ts,
        ]
    ]

    turn1 = client.agent("a1").turn()
    assert turn1.export_read_state() == {
        "snapshot_ts": None,
        "reads": [],
        "checked_rows": [],
        "scopes": [],
    }

    got = turn1.get("TypedItems", list(key_tuple))
    assert got is not None and got["Label"] == "row-1"

    # Miss on a second key still records checked_rows and a GET scope, not a read.
    miss = turn1.get("Entities", "missing-1")
    assert miss is None

    queried = turn1.query("TypedItems", where={"KeyBytes": k_bytes, "KeyBool": True}, limit=10)
    assert len(queried) == 1

    exported = turn1.export_read_state()
    wire = json.dumps(exported)
    reloaded = json.loads(wire)

    assert reloaded["snapshot_ts"] == "2026-12-28T13:30:45.123456789Z"
    assert len(reloaded["reads"]) == 2
    assert reloaded["checked_rows"] == sorted(reloaded["checked_rows"])
    assert len(reloaded["checked_rows"]) == 2
    assert len(reloaded["scopes"]) == 3
    # Ensure BYTES filter is canonical base64 without double-encoding.
    assert reloaded["scopes"][0]["filters"]["KeyBytes"] == "3q2+7w=="
    assert reloaded["scopes"][0]["filters"]["KeyTs"] == "2026-12-28T10:00:00.500000001Z"

    db.recorded_read_timestamps.clear()
    turn2 = client.resume_turn(agent_id="a1", run_id="run-1", kind=KIND_AGENT, turn_seq=0)
    turn2.restore_read_state(reloaded)

    assert turn2.snapshot_ts is not None
    assert turn2.snapshot_ts == snap_ts
    assert getattr(turn2.snapshot_ts, "nanosecond", None) == 123456789
    assert turn2._reader.reads == turn1._reader.reads
    assert turn2._reader.checked_rows == turn1._reader.checked_rows
    assert turn2._reader.scopes == turn1._reader.scopes

    # A subsequent read on the resumed turn reuses the exact nanosecond snapshot_ts (I3).
    turn2.get("Entities", "missing-1")
    assert len(db.recorded_read_timestamps) == 1
    assert db.recorded_read_timestamps[0] == snap_ts
    assert getattr(db.recorded_read_timestamps[0], "nanosecond", None) == 123456789


def test_m9_1_i3_restore_state_rejects_after_read_or_commit() -> None:
    """I3: restore_read_state fails once a snapshot/read exists or after commit, and leaves state clean on error."""
    snap_ts = datetime.datetime(2026, 12, 28, 12, 0, 0, tzinfo=datetime.UTC)
    db = _FakeDB(snap_ts, snap_ts, snap_ts)
    catalog = _all_pk_catalog()
    client = Client("p", "i", "d", spanner_database=db, catalog=catalog)

    # Restoring empty state onto a fresh turn succeeds.
    fresh = client.resume_turn(agent_id="a1", run_id="r1")
    fresh.restore_read_state({"snapshot_ts": None, "reads": [], "checked_rows": [], "scopes": []})
    assert fresh.snapshot_ts is None

    # After recording a read, restore_read_state raises TransactionStateError.
    fresh.get("Entities", "e1")
    with pytest.raises(TransactionStateError):
        fresh.restore_read_state(
            {"snapshot_ts": None, "reads": [], "checked_rows": [], "scopes": []}
        )

    # After restoring a non-null snapshot_ts, restoring again raises TransactionStateError.
    restored = client.resume_turn(agent_id="a1", run_id="r1")
    restored.restore_read_state(
        {"snapshot_ts": "2026-12-28T12:00:00Z", "reads": [], "checked_rows": [], "scopes": []}
    )
    with pytest.raises(TransactionStateError):
        restored.restore_read_state(
            {"snapshot_ts": None, "reads": [], "checked_rows": [], "scopes": []}
        )

    # After commit, restore_read_state raises TransactionStateError.
    committed = client.resume_turn(agent_id="a1", run_id="r2")
    committed.commit()
    with pytest.raises(TransactionStateError):
        committed.restore_read_state(
            {"snapshot_ts": None, "reads": [], "checked_rows": [], "scopes": []}
        )

    # Malformed state does not partially mutate reader.
    bad = client.resume_turn(agent_id="a1", run_id="r3")
    with pytest.raises(TypeError):
        bad.restore_read_state(
            {
                "snapshot_ts": "2026-12-28T12:00:00Z",
                "reads": [{"table": "Entities"}],
                "checked_rows": [],
                "scopes": [],
            }
        )
    assert bad.snapshot_ts is None


def test_m9_1_i1_resume_turn_validation_and_no_query() -> None:
    """I1: Client.resume_turn constructs a Turn without issuing any Spanner query and validates arguments."""
    now = datetime.datetime(2026, 12, 28, 12, 0, 0, tzinfo=datetime.UTC)
    db = _FakeDB(now, now, now)
    catalog = _all_pk_catalog()
    client = Client("p", "i", "d", spanner_database=db, catalog=catalog)

    handoff = Handoff(
        handoff_id="ho-1",
        step_id="step-sender",
        to_agent="worker",
        payload=None,
        status=HANDOFF_QUEUED,
    )
    turn = client.resume_turn(
        agent_id="worker",
        run_id="run-99",
        kind=KIND_HUMAN,
        prev_step_id="step-prev",
        turn_seq=4,
        handoff=handoff,
    )
    assert db.snapshot_calls == 0
    assert turn.turn_seq == 4
    assert turn.prev_step_id == "step-prev"
    assert turn._agent.agent_id == "worker"
    assert turn._agent.run_id == "run-99"
    assert turn._agent.kind == KIND_HUMAN
    assert turn._handoff is handoff

    for bad_kwargs in (
        {"agent_id": "", "run_id": "r1"},
        {"agent_id": "a1", "run_id": ""},
        {"agent_id": "a1", "run_id": "r1", "kind": "BOGUS"},
        {"agent_id": "a1", "run_id": "r1", "turn_seq": -1},
        {"agent_id": "a1", "run_id": "r1", "turn_seq": True},
        {"agent_id": "a1", "run_id": "r1", "prev_step_id": ""},
    ):
        with pytest.raises(ValueError):
            client.resume_turn(**bad_kwargs)  # type: ignore[arg-type]


def test_m9_1_i1_handoff_explicit_id() -> None:
    """I1: Turn.handoff accepts an explicit ID and persists it atomically on commit."""
    now = datetime.datetime(2026, 12, 28, 12, 0, 0, tzinfo=datetime.UTC)
    db = _FakeDB(now, now, now)
    catalog = _all_pk_catalog()
    client = Client("p", "i", "d", spanner_database=db, catalog=catalog)

    turn = client.resume_turn(agent_id="a1", run_id="r1")
    hid = turn.handoff("b1", {"k": "v"}, handoff_id="ho-fixed-1")
    auto_hid = turn.handoff("b2", {})

    assert hid == "ho-fixed-1"
    assert uuid.UUID(auto_hid)

    with pytest.raises(ValueError):
        turn.handoff("b1", {}, handoff_id="")

    turn.commit()
    txn = db.committed_txns[-1]
    handoff_inserts = [
        op[3][0][0] for op in txn.ops if op[0] == "insert" and op[1] == TABLE_HANDOFFS
    ]
    assert "ho-fixed-1" in handoff_inserts


def test_m9_1_i1_i2_commit_step_id_and_pending_turn_participant_order() -> None:
    """I1, I2: PendingTurnCompletion runs before gate reads and aborts atomically on failure."""
    snap_ts = datetime.datetime(2026, 12, 28, 12, 0, 0, tzinfo=datetime.UTC)
    now_ts = datetime.datetime(2026, 12, 28, 12, 0, 1, tzinfo=datetime.UTC)
    commit_ts = datetime.datetime(2026, 12, 28, 12, 0, 2, tzinfo=datetime.UTC)
    future_ts = now_ts + datetime.timedelta(minutes=30)
    past_ts = now_ts - datetime.timedelta(seconds=1)
    prior_ts = now_ts - datetime.timedelta(seconds=5)
    db = _FakeDB(snap_ts, now_ts, commit_ts)
    catalog = _all_pk_catalog()
    client = Client("p", "i", "d", spanner_database=db, catalog=catalog)
    completion = PendingTurnCompletion(turn_id="t1", principal="local", expected_version=0)

    # 0. Generic in_transaction callback is removed; invalid participant/fields raise TypeError/ValueError.
    with pytest.raises(ValueError, match="turn_id"):
        PendingTurnCompletion(turn_id="", principal="local", expected_version=0)
    with pytest.raises(ValueError, match="principal"):
        PendingTurnCompletion(turn_id="t1", principal="", expected_version=0)
    with pytest.raises(TypeError, match="expected_version"):
        PendingTurnCompletion(turn_id="t1", principal="local", expected_version=True)
    with pytest.raises(ValueError, match="expected_version"):
        PendingTurnCompletion(turn_id="t1", principal="local", expected_version=-1)

    turn_bad = client.resume_turn(agent_id="a1", run_id="r0")
    with pytest.raises(TypeError):
        turn_bad.commit(in_transaction=lambda _txn: None)  # type: ignore[call-arg]
    with pytest.raises(TypeError, match="PendingTurnCompletion"):
        turn_bad.commit(pending_turn=lambda _txn: None)  # type: ignore[arg-type]

    # 1. Even with a consumed handoff and quarantined prev_step_id, an already-COMMITTED row
    #    short-circuits before any gate read and returns the prior CommitResult without committing.
    db.handoffs["ho-used"] = (HANDOFF_CONSUMED, "step-sender")
    db.quarantined_steps.add("step-prev-q")
    db.pending_turns["t1"] = ("local", "COMMITTED", 1, past_ts, prior_ts, "step-prior-9")
    ho = Handoff(handoff_id="ho-used", step_id="step-sender", to_agent="a1", payload=None)
    turn_sc = client.resume_turn(
        agent_id="a1", run_id="r1", prev_step_id="step-prev-q", turn_seq=1, handoff=ho
    )
    sc_res = turn_sc.commit(step_id="step-fixed-1", pending_turn=completion)
    assert sc_res.step_id == "step-prior-9"
    assert sc_res.commit_ts == prior_ts
    assert db.committed_txns == []
    assert len(db.all_txns[-1].queries) == 1
    assert "retcon.PendingTurns" in db.all_txns[-1].queries[0][0]

    # 2. Missing row, wrong principal, expired OPEN row, and invalid status raise NotFoundError;
    #    version mismatch raises ConflictError (zero committed txns in all cases).
    turn_gate = client.resume_turn(
        agent_id="a1", run_id="r1", prev_step_id="step-prev-q", turn_seq=1, handoff=ho
    )
    for bad_row in (
        None,
        ("other-user", "OPEN", 0, future_ts, now_ts, "step-fixed-1"),
        ("local", "OPEN", 0, past_ts, now_ts, "step-fixed-1"),
        ("local", "OPEN", 0, now_ts, now_ts, "step-fixed-1"),
        ("local", "ABORTED", 0, future_ts, now_ts, "step-fixed-1"),
    ):
        if bad_row is None:
            db.pending_turns.pop("t1", None)
        else:
            db.pending_turns["t1"] = bad_row
        with pytest.raises(PendingTurnNotFoundError):
            turn_gate.commit(step_id="step-fixed-1", pending_turn=completion)
        assert db.committed_txns == []

    db.pending_turns["t1"] = ("local", "OPEN", 2, future_ts, now_ts, "step-fixed-1")
    with pytest.raises(PendingTurnConflictError):
        turn_gate.commit(step_id="step-fixed-1", pending_turn=completion)
    assert db.committed_txns == []

    # 3. Valid OPEN row buffers the PendingTurns update, and a subsequent gate failure
    #    (QuarantinedError) aborts the transaction so no false completion is committed.
    db.pending_turns["t1"] = ("local", "OPEN", 0, future_ts, now_ts, "step-fixed-1")
    with pytest.raises(QuarantinedError):
        turn_gate.commit(step_id="step-fixed-1", pending_turn=completion)
    assert db.committed_txns == []
    assert turn_gate.committed is False

    # 4. Same for HandoffConsumedError when prev_step_id is clean.
    db.quarantined_steps.clear()
    with pytest.raises(HandoffConsumedError):
        turn_gate.commit(step_id="step-fixed-1", pending_turn=completion)
    assert db.committed_txns == []
    assert turn_gate.committed is False

    # 5. Successful commit writes explicit step_id across lineage/write tables plus PendingTurns.
    db.read_rows[("Entities", ("e1",))] = [["e1", "ok", "step-clean-src", snap_ts]]
    turn_ok = client.resume_turn(agent_id="a1", run_id="r2")
    turn_ok.get("Entities", "e1")
    turn_ok.insert("Entities", {"EntityId": "e2", "Label": "new"})
    turn_ok.handoff("b1", {"m": 1}, handoff_id="ho-out")

    res = turn_ok.commit(step_id="step-explicit-42", pending_turn=completion)
    assert res.step_id == "step-explicit-42"
    assert res.commit_ts == commit_ts
    assert len(db.committed_txns) == 1
    txn = db.committed_txns[0]
    assert txn.ops[0] == (
        "update",
        TABLE_PENDING_TURNS,
        ["TurnId", "Status", "State", "Version", "UpdatedAt"],
        [["t1", "COMMITTED", "{}", 1, spanner.COMMIT_TIMESTAMP]],
    )
    assert any(
        op[0] == "insert" and op[1] == TABLE_AGENT_STEPS and op[3][0][0] == "step-explicit-42"
        for op in txn.ops
    )
    assert any(
        op[0] == "insert" and op[1] == TABLE_ROW_WRITES and op[3][0][0] == "step-explicit-42"
        for op in txn.ops
    )
    assert any(
        op[0] == "insert" and op[1] == TABLE_STEP_INPUTS and op[3][0][1] == "step-explicit-42"
        for op in txn.ops
    )
    assert any(
        op[0] == "insert" and op[1] == TABLE_STEP_SCOPES and op[3][0][0] == "step-explicit-42"
        for op in txn.ops
    )
