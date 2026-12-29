"""Offline unit tests for ``retcon_demo.portal.pending_ops`` (M13.3, I1, I2, I8, I10)."""

from __future__ import annotations

import ast
import contextlib
import datetime
import json
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from google.api_core import datetime_helpers
from google.cloud.spanner_v1.data_types import JsonObject

from retcon_demo.portal.mcp_client import (
    MCPAuthError,
    MCPClientError,
    MCPQuarantinedError,
    MCPUnknownTurnError,
)
from retcon_demo.portal.pending_ops import (
    COMMIT_TIMESTAMP_MARKER,
    INDEX_AGENT_STEPS_BY_CONVERSATION,
    INDEX_HANDOFFS_BY_STEP,
    MAX_META_KEY_LEN,
    MAX_RUN_ID_LEN,
    STATE_NEEDS_INVESTIGATION,
    STATE_READY,
    STATE_RESERVED,
    STATE_STAGING,
    TABLE_AGENT_STEPS,
    TABLE_HANDOFFS,
    TABLE_PENDING_TURNS,
    TABLE_ROW_WRITES,
    BatchSpec,
    FinalizeResult,
    PendingOp,
    PendingOpError,
    PendingOpRunner,
    ReserveResult,
    StagedBatch,
    TerminalOpError,
    _effective_batch_expectation,
    batch_run_id,
    case_lock_key,
    check_idempotency_in_txn,
    delete_meta_in_txn,
    encode_row_key,
    estimate_turn_state_bytes,
    format_timestamp_rfc3339_utc,
    get_meta_json,
    has_case_lock,
    idem_meta_key,
    idempotency_hash,
    list_unresolved_run_ids_in_txn,
    new_op_id,
    normalize_timestamp,
    op_meta_key,
    pack_idem_response,
    parse_timestamp_rfc3339,
    payload_fingerprint,
    require_no_case_lock_in_txn,
    run_lock_key,
    unpack_idem_response,
    write_meta_json_in_txn,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PENDING_OPS_PATH = REPO_ROOT / "demo" / "src" / "retcon_demo" / "portal" / "pending_ops.py"
ROWKEY_VECTORS_PATH = REPO_ROOT / "schema" / "rowkey_vectors.json"


@dataclass
class _FakeSpannerDB:
    """Minimal in-memory Spanner DB for ``pending_ops`` unit tests (no emulator)."""

    now: datetime.datetime = field(
        default_factory=lambda: datetime.datetime(2026, 12, 29, 12, 0, 0, tzinfo=datetime.UTC)
    )
    meta: dict[str, str] = field(default_factory=dict)
    idem: dict[str, tuple[str, str, int, Any]] = field(default_factory=dict)
    agent_steps: dict[tuple[str, str, int], tuple[str, datetime.datetime]] = field(
        default_factory=dict
    )
    row_writes: dict[str, list[tuple[str, str, str]]] = field(default_factory=dict)
    handoffs: dict[str, list[str]] = field(default_factory=dict)
    pending_turns: dict[str, tuple[str, datetime.datetime, str]] = field(default_factory=dict)
    queries: list[str] = field(default_factory=list)
    in_txn: bool = False

    def advance(self, seconds: float) -> None:
        self.now = self.now + datetime.timedelta(seconds=seconds)

    def _exec(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        meta_view: dict[str, str] | None = None,
        idem_view: dict[str, tuple[str, str, int, Any]] | None = None,
    ) -> list[list[Any]]:
        self.queries.append(sql)
        assert "PendingTurns" not in sql or "State" not in sql, (
            f"Must never read PendingTurns.State: {sql}"
        )
        p = params or {}
        meta_src = self.meta if meta_view is None else meta_view
        idem_src = self.idem if idem_view is None else idem_view
        normalized = " ".join(sql.split())

        if normalized == "SELECT CURRENT_TIMESTAMP()":
            return [[self.now]]
        if normalized == "SELECT Value FROM portal.Meta WHERE Key = @k":
            val = meta_src.get(p["k"])
            return [[val]] if val is not None else []
        if normalized == "SELECT Value FROM portal.Meta WHERE STARTS_WITH(Key, 'op:')":
            return [[v] for k, v in sorted(meta_src.items()) if k.startswith("op:")]
        if normalized.startswith(
            "SELECT Key, Value FROM portal.Meta WHERE STARTS_WITH(Key, 'op:') AND Key > @after"
        ):
            after = str(p["after"])
            lim = int(p["lim"])
            return [
                [k, v] for k, v in sorted(meta_src.items()) if k.startswith("op:") and k > after
            ][:lim]
        if normalized.startswith(
            "SELECT Key, Value FROM portal.Meta WHERE STARTS_WITH(Key, 'op:') ORDER BY Key LIMIT"
        ):
            lim = int(p["lim"])
            return [[k, v] for k, v in sorted(meta_src.items()) if k.startswith("op:")][:lim]
        if (
            normalized
            == "SELECT StatusCode, ResponseJson FROM portal.IdempotencyKeys WHERE KeyHash = @kh"
        ):
            row = idem_src.get(p["kh"])
            return [[row[2], row[3]]] if row is not None else []
        if (
            normalized == f"SELECT StepId, CommitTs FROM {TABLE_AGENT_STEPS}"
            f"@{{FORCE_INDEX=`{INDEX_AGENT_STEPS_BY_CONVERSATION}`}} "
            "WHERE AgentId = @agent_id AND RunId = @run_id AND TurnSeq = 0"
        ):
            hit = self.agent_steps.get((p["agent_id"], p["run_id"], 0))
            return [[hit[0], hit[1]]] if hit is not None else []
        if normalized == (
            f"SELECT TableName, RowKey, Op FROM {TABLE_ROW_WRITES} WHERE StepId = @sid"
        ):
            return [list(w) for w in self.row_writes.get(p["sid"], [])]
        if (
            normalized == f"SELECT HandoffId FROM {TABLE_HANDOFFS}"
            f"@{{FORCE_INDEX=`{INDEX_HANDOFFS_BY_STEP}`}} WHERE StepId = @sid"
        ):
            return [[h] for h in self.handoffs.get(p["sid"], [])]
        if (
            normalized == f"SELECT Status, ExpiresAt, CURRENT_TIMESTAMP() "
            f"FROM {TABLE_PENDING_TURNS} WHERE TurnId = @tid"
        ):
            pt = self.pending_turns.get(p["tid"])
            return [[pt[0], pt[1], self.now]] if pt is not None else []
        raise AssertionError(f"Unexpected SQL in fake DB: {sql}")

    @contextlib.contextmanager
    def snapshot(self, *, multi_use: bool = False) -> Iterator[_FakeSnapshot]:
        snap = _FakeSnapshot(self, multi_use=multi_use)
        yield snap

    def run_in_transaction(self, fn: Callable[[_FakeTxn], Any]) -> Any:
        assert not self.in_txn, "Nested Spanner transaction"
        meta_copy = dict(self.meta)
        idem_copy = dict(self.idem)
        txn = _FakeTxn(self, meta_copy, idem_copy)
        self.in_txn = True
        try:
            res = fn(txn)
        finally:
            self.in_txn = False
        self.meta = meta_copy
        self.idem = idem_copy
        return res


class _FakeSnapshot:
    def __init__(self, db: _FakeSpannerDB, *, multi_use: bool) -> None:
        self._db = db
        self._multi_use = multi_use
        self._used = False

    def execute_sql(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> list[Any]:
        if not self._multi_use and self._used:
            raise ValueError("Cannot re-use single-use snapshot")
        self._used = True
        return self._db._exec(sql, params)


class _FakeTxn:
    def __init__(
        self,
        db: _FakeSpannerDB,
        meta_copy: dict[str, str],
        idem_copy: dict[str, tuple[str, str, int, Any]],
    ) -> None:
        self._db = db
        self._meta = meta_copy
        self._idem = idem_copy

    def execute_sql(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> list[Any]:
        return self._db._exec(sql, params, meta_view=self._meta, idem_view=self._idem)

    def insert(self, table: str, *, columns: list[str], values: list[list[Any]]) -> None:
        del columns
        for row in values:
            if table == "portal.Meta":
                if row[0] in self._meta:
                    raise RuntimeError(f"AlreadyExists: portal.Meta[{row[0]}]")
                self._meta[str(row[0])] = str(row[1])
            elif table == "portal.IdempotencyKeys":
                if row[0] in self._idem:
                    raise RuntimeError(f"AlreadyExists: portal.IdempotencyKeys[{row[0]}]")
                self._idem[str(row[0])] = (str(row[1]), str(row[2]), int(row[3]), row[4])
            else:
                raise AssertionError(f"Unexpected insert table: {table}")

    def insert_or_update(self, table: str, *, columns: list[str], values: list[list[Any]]) -> None:
        del columns
        for row in values:
            if table == "portal.Meta":
                self._meta[str(row[0])] = str(row[1])
            else:
                raise AssertionError(f"Unexpected insert_or_update table: {table}")

    def delete(self, table: str, keyset: Any) -> None:
        for key in keyset.keys:
            if table == "portal.Meta":
                self._meta.pop(str(key[0]), None)
            else:
                raise AssertionError(f"Unexpected delete table: {table}")


class _FakeMCP:
    """Fake SyncMCPClient that also asserts no MCP call runs inside a Spanner txn."""

    def __init__(self, db: _FakeSpannerDB) -> None:
        self.db = db
        self.begins: list[dict[str, Any]] = []
        self.commits: list[str] = []
        self.aborts: list[str] = []
        self.turns: dict[str, dict[str, Any]] = {}
        self.seq_by_conv: dict[tuple[str, str], int] = {}
        self._counter = 0
        self.commit_errors: list[Exception] = []
        self.on_commit: Callable[[str], None] | None = None
        self.on_begin: Callable[[str], None] | None = None
        self.abort_should_delete = True

    def _next(self, prefix: str) -> str:
        self._counter += 1
        return f"{prefix}-{self._counter}"

    def begin_turn(
        self,
        *,
        agent_id: str,
        run_id: str | None = None,
        handoff_id: str | None = None,
        kind: str = "AGENT",
    ) -> dict[str, Any]:
        assert not self.db.in_txn, "MCP begin_turn called inside Spanner txn"
        del handoff_id
        rid = run_id or self._next("run")
        tid = self._next("turn")
        seq = self.seq_by_conv.get((agent_id, rid), 0)
        self.turns[tid] = {
            "agent_id": agent_id,
            "run_id": rid,
            "kind": kind,
            "turn_seq": seq,
            "status": "OPEN",
            "step_id": None,
            "commit_ts": None,
            "writes": [],
            "handoffs": [],
        }
        self.db.pending_turns[tid] = (
            "OPEN",
            self.db.now + datetime.timedelta(seconds=1800),
            "SECRET_STATE_DO_NOT_READ",
        )
        self.begins.append({"turn_id": tid, "agent_id": agent_id, "run_id": rid, "turn_seq": seq})
        if self.on_begin is not None:
            self.on_begin(tid)
        return {
            "turn_id": tid,
            "agent_id": agent_id,
            "run_id": rid,
            "turn_seq": seq,
            "prev_step_id": None,
        }

    def commit_turn(self, turn_id: str) -> dict[str, Any]:
        assert not self.db.in_txn, "MCP commit_turn called inside Spanner txn"
        self.commits.append(turn_id)
        if self.on_commit is not None:
            self.on_commit(turn_id)
        if self.commit_errors:
            err = self.commit_errors.pop(0)
            if isinstance(err, MCPQuarantinedError):
                self.db.pending_turns.pop(turn_id, None)
            raise err
        t = self.turns.get(turn_id)
        if t is None:
            raise MCPUnknownTurnError(f"Unknown turn {turn_id}")
        if t["status"] == "COMMITTED":
            return {
                "turn_id": turn_id,
                "step_id": t["step_id"],
                "commit_ts": t["commit_ts"],
                "run_id": t["run_id"],
                "turn_seq": t["turn_seq"],
            }
        step_id = self._next("step")
        commit_ts = format_timestamp_rfc3339_utc(self.db.now)
        t["status"] = "COMMITTED"
        t["step_id"] = step_id
        t["commit_ts"] = commit_ts
        self.seq_by_conv[(t["agent_id"], t["run_id"])] = t["turn_seq"] + 1
        self.db.agent_steps[(t["agent_id"], t["run_id"], t["turn_seq"])] = (step_id, self.db.now)
        self.db.row_writes[step_id] = list(t["writes"])
        self.db.handoffs[step_id] = list(t["handoffs"])
        self.db.pending_turns[turn_id] = (
            "COMMITTED",
            self.db.now + datetime.timedelta(seconds=1800),
            "{}",
        )
        return {
            "turn_id": turn_id,
            "step_id": step_id,
            "commit_ts": commit_ts,
            "run_id": t["run_id"],
            "turn_seq": t["turn_seq"],
        }

    def abort_turn(self, turn_id: str) -> dict[str, Any]:
        assert not self.db.in_txn, "MCP abort_turn called inside Spanner txn"
        self.aborts.append(turn_id)
        if self.abort_should_delete:
            self.db.pending_turns.pop(turn_id, None)
            if turn_id in self.turns and self.turns[turn_id]["status"] == "OPEN":
                self.turns[turn_id]["status"] = "ABORTED"
        return {"turn_id": turn_id, "aborted": True}

    def insert_row(self, turn_id: str, table: str, row: dict[str, Any]) -> dict[str, Any]:
        assert not self.db.in_txn, "MCP insert_row called inside Spanner txn"
        pk = encode_row_key([next(iter(row.values()))])
        self.turns[turn_id]["writes"].append((table, pk, "INSERT"))
        return {"staged": True, "op": "INSERT", "table": table}

    def send_handoff(self, turn_id: str, *, to_agent: str, payload: Any) -> dict[str, Any]:
        assert not self.db.in_txn, "MCP send_handoff called inside Spanner txn"
        del payload
        hid = self._next("ho")
        self.turns[turn_id]["handoffs"].append(hid)
        return {"handoff_id": hid, "to_agent": to_agent}


class _DemoHandler:
    op_type = "demo_op"

    def __init__(self, db: _FakeSpannerDB) -> None:
        self.db = db
        self.stage_calls: list[tuple[int, str]] = []
        self.finalize_calls: list[PendingOp] = []
        self.terminal_calls: list[BaseException] = []
        self.stage_errors: list[Exception] = []
        self.finalize_errors: list[Exception] = []
        self.cancelled = False

    def batch_spec(self, op: PendingOp) -> BatchSpec:
        return BatchSpec(
            agent_id="portal-intake",
            kind="IMPORT",
            run_id=batch_run_id(op.op_id, op.batch_index),
        )

    def stage_batch(self, mcp: Any, op: PendingOp, turn_id: str) -> StagedBatch:
        self.stage_calls.append((op.batch_index, turn_id))
        if self.stage_errors:
            raise self.stage_errors.pop(0)
        tid = f"t-{op.op_id[:6]}-{op.batch_index}"
        mcp.insert_row(turn_id, "Tickets", {"TicketId": tid, "UpdatedAt": COMMIT_TIMESTAMP_MARKER})
        ho = mcp.send_handoff(turn_id, to_agent="triage-1", payload={"ticket_id": tid})
        return StagedBatch(
            handoff_ids=[ho["handoff_id"]],
            expected_writes=[("Tickets", encode_row_key([tid]), "INSERT")],
            stage_data={"ticket_id": tid},
        )

    def finalize_in_txn(self, txn: Any, op: PendingOp) -> FinalizeResult:
        del txn
        if self.finalize_errors:
            raise self.finalize_errors.pop(0)
        self.finalize_calls.append(op)
        return FinalizeResult(
            status_code=201,
            response={
                "op_id": op.op_id,
                "steps": [b["step_id"] for b in op.committed_batches],
                "handoffs": [h for b in op.committed_batches for h in b["handoff_ids"]],
            },
            outbox=("ob-1",),
        )

    def on_terminal_in_txn(self, txn: Any, op: PendingOp, error: BaseException) -> None:
        del txn, op
        self.terminal_calls.append(error)

    def is_cancelled_in_txn(self, txn: Any, op: PendingOp) -> bool:
        del txn, op
        return self.cancelled


def test_m13_3_i1_i10_pending_ops_keys_rowkey_vectors_and_timestamps() -> None:
    """I1, I10: RowKey golden vectors, nanosecond timestamps, <=64 keys, and zero SDK imports."""
    vectors = json.loads(ROWKEY_VECTORS_PATH.read_text(encoding="utf-8"))
    for vec in vectors:
        if "types" not in vec:
            assert encode_row_key(vec["parts"]) == vec["encoded"]

    uid = uuid.UUID("550e8400-e29b-41d4-a716-446655440000")
    ts_ns = datetime_helpers.DatetimeWithNanoseconds(
        2026, 12, 26, 12, 0, 0, nanosecond=123456780, tzinfo=datetime.UTC
    )
    assert format_timestamp_rfc3339_utc(ts_ns) == "2026-12-26T12:00:00.12345678Z"
    assert parse_timestamp_rfc3339("2026-12-26T12:00:00.12345678Z").nanosecond == 123456780
    ts_whole = datetime_helpers.DatetimeWithNanoseconds(2026, 12, 26, 12, 0, 0, tzinfo=datetime.UTC)
    assert format_timestamp_rfc3339_utc(ts_whole) == "2026-12-26T12:00:00Z"
    assert normalize_timestamp(ts_ns).nanosecond == 123456780
    assert (
        encode_row_key(["a", -42, True, uid, datetime.date(2026, 12, 26), ts_ns, b"3q2+7w=="])
        == '["a","-42","true","550e8400-e29b-41d4-a716-446655440000",'
        '"2026-12-26","2026-12-26T12:00:00.12345678Z","3q2+7w=="]'
    )
    with pytest.raises(ValueError, match="base64"):
        encode_row_key([b"\xff\x00"])
    with pytest.raises(TypeError, match="sequence"):
        encode_row_key("not-a-list")

    oid = new_op_id()
    kh = idempotency_hash("POST /cases", "User@Example.TEST", "k" * 120)
    for k in (
        op_meta_key(oid),
        idem_meta_key(kh),
        case_lock_key("x" * 64),
        run_lock_key("r" * 64),
    ):
        assert len(k) <= MAX_META_KEY_LEN
    assert len(batch_run_id(oid, 12)) <= MAX_RUN_ID_LEN

    packed = pack_idem_response({"ok": True}, fingerprint="abc")
    assert packed == {"_retcon_idem_v": 1, "fp": "abc", "data": {"ok": True}}
    assert unpack_idem_response(JsonObject(packed)) == ({"ok": True}, "abc")
    assert unpack_idem_response({"legacy": 1}) == ({"legacy": 1}, None)
    assert payload_fingerprint({"b": 1, "a": 2}) == payload_fingerprint({"a": 2, "b": 1})
    with pytest.raises(ValueError):
        payload_fingerprint({"bad": float("nan")})

    size = estimate_turn_state_bytes(
        [{"op": "insert", "table": "Tickets", "row": {"UpdatedAt": COMMIT_TIMESTAMP_MARKER}}]
    )
    assert size > 50

    tree = ast.parse(PENDING_OPS_PATH.read_text(encoding="utf-8"), str(PENDING_OPS_PATH))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name != "retcon" and not alias.name.startswith("retcon.")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            assert mod != "retcon" and not mod.startswith("retcon.")
            assert mod != "retcon_demo.portal.store"


def test_m13_3_i1_i8_pending_ops_happy_path_and_idempotency() -> None:
    """I1, I8: READY persisted before commit_turn, no MCP in txns, idempotency + locks enforced."""
    db = _FakeSpannerDB()
    mcp = _FakeMCP(db)
    handler = _DemoHandler(db)
    runner = PendingOpRunner(db, mcp, sleep_fn=lambda _: None)  # type: ignore[arg-type]

    seen_ready: list[bool] = []
    oid = new_op_id()

    def _on_commit(_tid: str) -> None:
        raw = json.loads(db.meta[op_meta_key(oid)])
        seen_ready.append(raw["state"] == STATE_READY and len(raw["staged_handoffs"]) == 1)

    mcp.on_commit = _on_commit
    fp = payload_fingerprint({"order": "o-1"})
    lock = case_lock_key("t-1")

    def _reserve(txn: Any, _now: datetime.datetime) -> ReserveResult:
        chk = check_idempotency_in_txn(
            txn, route="POST /cases", actor="staff@test", idempotency_key="k1", fingerprint=fp
        )
        if chk.hit is not None:
            return ReserveResult(already_done=chk.hit)
        require_no_case_lock_in_txn(txn, "t-1")
        return ReserveResult(
            op=PendingOp(
                op_id=oid,
                op_type="demo_op",
                route="POST /cases",
                actor="staff@test",
                idem_key_hash=chk.key_hash,
                idem_meta_key=chk.meta_key,
                fingerprint=fp,
                lock_keys=[lock],
                run_id="run-1",
            )
        )

    out = runner.execute(handler, _reserve)
    assert seen_ready == [True]
    assert out.status_code == 201 and not out.replayed and out.outbox == ("ob-1",)
    assert db.meta == {}
    assert len(db.idem) == 1

    # Replay same key + fingerprint -> cached response, zero extra MCP calls.
    begins_before = len(mcp.begins)
    replay = runner.execute(handler, _reserve)
    assert replay.replayed is True and replay.response == out.response and replay.outbox == ()
    assert len(mcp.begins) == begins_before

    # Same key + different payload -> 409 IDEMPOTENCY_CONFLICT.
    fp_other = payload_fingerprint({"order": "o-2"})
    with pytest.raises(PendingOpError) as exc_info:
        db.run_in_transaction(
            lambda txn: check_idempotency_in_txn(
                txn,
                route="POST /cases",
                actor="staff@test",
                idempotency_key="k1",
                fingerprint=fp_other,
            )
        )
    assert exc_info.value.status_code == 409 and exc_info.value.code == "IDEMPOTENCY_CONFLICT"

    # Active case lock and meta helpers.
    db.run_in_transaction(lambda txn: write_meta_json_in_txn(txn, lock, {"op_id": "other"}))
    with db.snapshot() as snap:
        assert has_case_lock(snap, "t-1") is True
    with pytest.raises(PendingOpError) as lock_err:
        db.run_in_transaction(lambda txn: require_no_case_lock_in_txn(txn, "t-1"))
    assert lock_err.value.code == "CASE_RESERVED"
    db.run_in_transaction(lambda txn: delete_meta_in_txn(txn, lock))
    with db.snapshot() as snap:
        assert get_meta_json(snap, lock) is None


def test_m13_3_i1_i8_pending_ops_multi_batch_checkpoint_and_cancel() -> None:
    """I1, I8: Multi-batch op checkpoints batch 0, resumes at batch 1, and honors cancellation."""
    db = _FakeSpannerDB()
    mcp = _FakeMCP(db)
    handler = _DemoHandler(db)
    runner = PendingOpRunner(
        db,
        mcp,  # type: ignore[arg-type]
        lease_seconds=30,
        sleep_fn=lambda _: None,
    )

    oid = new_op_id()

    # Fail once on batch 1 staging after batch 0 commits and checkpoints.
    def _stage_with_fault(m: Any, op: PendingOp, tid: str) -> StagedBatch:
        if op.batch_index == 1 and len(handler.stage_calls) == 1:
            handler.stage_calls.append((1, tid))
            raise MCPClientError("net drop", code="TRANSPORT_ERROR", retryable=True)
        return _DemoHandler.stage_batch(handler, m, op, tid)

    handler.stage_batch = _stage_with_fault  # type: ignore[method-assign]
    with pytest.raises(PendingOpError) as exc_info:
        runner.execute(
            handler,
            lambda _txn, _now: ReserveResult(
                op=PendingOp(op_id=oid, op_type="demo_op", run_id="run-seed", batch_count=2)
            ),
        )
    assert exc_info.value.code == "STAGE_PENDING"
    assert db.run_in_transaction(list_unresolved_run_ids_in_txn) == {"run-seed"}
    stored = PendingOp.from_dict(json.loads(db.meta[op_meta_key(oid)]))
    assert stored.batch_index == 1 and len(stored.committed_batches) == 1

    # Reconcile skips active lease, then completes batch 1 after expiry without re-running batch 0.
    active_res = runner.reconcile_batch({"demo_op": handler})
    assert active_res.skipped_active_lease == 1 and active_res.finalized == 0

    db.advance(31)
    rec = runner.reconcile_batch({"demo_op": handler})
    assert rec.finalized == 1 and rec.outbox == ("ob-1",)
    assert len(handler.finalize_calls) == 1
    assert [b["batch_index"] for b in handler.finalize_calls[0].committed_batches] == [0, 1]
    assert sum(1 for bi, _ in handler.stage_calls if bi == 0) == 1

    # Cancelled before first batch staging releases locks with zero MCP calls.
    cancel_handler = _DemoHandler(db)
    cancel_handler.cancelled = True
    begins_before = len(mcp.begins)
    c_oid = new_op_id()
    c_out = runner.execute(
        cancel_handler,
        lambda _txn, _now: ReserveResult(
            op=PendingOp(op_id=c_oid, op_type="demo_op", lock_keys=[case_lock_key("tc")])
        ),
    )
    assert c_out.response == {"cancelled": True}
    assert len(mcp.begins) == begins_before
    assert db.meta == {}


def test_m13_3_i8_pending_ops_failure_injection_and_recovery() -> None:
    """I8: Recover lost commit, expired/unexpired UNKNOWN_TURN, INTERNAL_ERROR, turn_seq>0, stale lease."""
    db = _FakeSpannerDB()
    mcp = _FakeMCP(db)
    handler = _DemoHandler(db)
    runner = PendingOpRunner(
        db,
        mcp,  # type: ignore[arg-type]
        lease_seconds=20,
        commit_retries=1,
        sleep_fn=lambda _: None,
    )

    # 1. Transient commit_turn error retries same turn_id and succeeds without re-staging.
    mcp.commit_errors = [MCPClientError("aborted", code="TRANSIENT_ERROR", retryable=True)]
    out1 = runner.execute(
        handler, lambda _t, _n: ReserveResult(op=PendingOp(op_id=new_op_id(), op_type="demo_op"))
    )
    assert out1.status_code == 201 and len(mcp.commits) == 2 and len(set(mcp.commits)) == 1
    assert len(handler.stage_calls) == 1

    # 2. Lost commit_turn response: AgentSteps committed, then UNKNOWN_TURN -> verified & finalized.
    oid2 = new_op_id()

    def _commit_then_unknown(tid: str) -> None:
        # Simulate committed row + deleted PendingTurns (1-day TTL), returning UNKNOWN_TURN.
        t = mcp.turns[tid]
        sid = "step-lost-2"
        db.agent_steps[(t["agent_id"], t["run_id"], 0)] = (sid, db.now)
        db.row_writes[sid] = list(t["writes"])
        db.handoffs[sid] = list(t["handoffs"])
        db.pending_turns.pop(tid, None)
        mcp.commit_errors.append(MCPUnknownTurnError("gone"))

    mcp.on_commit = _commit_then_unknown
    out2 = runner.execute(
        handler, lambda _t, _n: ReserveResult(op=PendingOp(op_id=oid2, op_type="demo_op"))
    )
    mcp.on_commit = None
    assert out2.response["steps"] == ["step-lost-2"]
    assert db.meta == {}

    # 3. INTERNAL_ERROR on OPEN unexpired turn -> abort_turn + re-check PK -> re-stage & commit.
    oid3 = new_op_id()
    mcp.commit_errors = [MCPClientError("boom", code="INTERNAL_ERROR", retryable=False)]
    aborts_before = len(mcp.aborts)
    out3 = runner.execute(
        handler, lambda _t, _n: ReserveResult(op=PendingOp(op_id=oid3, op_type="demo_op"))
    )
    assert out3.status_code == 201 and len(mcp.aborts) == aborts_before + 1

    # 4. UNKNOWN_TURN with OPEN unexpired turn -> NEEDS_INVESTIGATION (503 AMBIGUOUS_COMMIT).
    oid4 = new_op_id()
    mcp.commit_errors = [MCPUnknownTurnError("still open elsewhere")]
    with pytest.raises(PendingOpError) as err4:
        runner.execute(
            handler, lambda _t, _n: ReserveResult(op=PendingOp(op_id=oid4, op_type="demo_op"))
        )
    assert err4.value.code == "AMBIGUOUS_COMMIT"
    assert PendingOp.from_dict(json.loads(db.meta[op_meta_key(oid4)])).state == (
        STATE_NEEDS_INVESTIGATION
    )
    rec4 = runner.reconcile_batch({"demo_op": handler})
    assert rec4.needs_investigation == 1
    db.meta.clear()

    # 5. begin_turn returning turn_seq > 0 -> aborts and verifies TurnSeq=0 step.
    oid5 = new_op_id()
    brun5 = batch_run_id(oid5, 0)
    tid_row5 = f"t-{oid5[:6]}-0"
    db.agent_steps[("portal-intake", brun5, 0)] = ("step-seq0", db.now)
    db.row_writes["step-seq0"] = [("Tickets", encode_row_key([tid_row5]), "INSERT")]
    db.handoffs["step-seq0"] = ["ho-seq0"]
    mcp.seq_by_conv[("portal-intake", brun5)] = 1
    out5 = runner.execute(
        handler,
        lambda _t, _n: ReserveResult(
            op=PendingOp(
                op_id=oid5,
                op_type="demo_op",
                last_expected_writes=[("Tickets", encode_row_key([tid_row5]), "INSERT")],
                last_staged_handoffs=["ho-seq0"],
                last_stage_data={"role_map": {"triage": "ho-seq0"}},
            )
        ),
    )
    assert out5.response["steps"] == ["step-seq0"]
    assert handler.finalize_calls[-1].committed_batches[0]["stage_data"] == {
        "role_map": {"triage": "ho-seq0"}
    }
    # Empty STATE_READY fields must not fall back to a previous attempt's last_* snapshot.
    ready_empty = PendingOp(
        op_id=oid5,
        op_type="demo_op",
        state=STATE_READY,
        last_staged_handoffs=["stale-ho"],
        last_expected_writes=[("Tickets", '["stale"]', "INSERT")],
        last_stage_data={"stale": True},
    )
    assert _effective_batch_expectation(ready_empty) == (True, [], [], {})

    # 6. Stale lease generation cannot promote to READY.
    oid6 = new_op_id()
    orig_stage = handler.stage_batch

    def _bump_gen_during_stage(m: Any, op: PendingOp, tid: str) -> StagedBatch:
        staged = orig_stage(m, op, tid)
        cur = PendingOp.from_dict(json.loads(db.meta[op_meta_key(oid6)]))
        cur.lease_generation += 1
        db.meta[op_meta_key(oid6)] = json.dumps(cur.to_dict())
        return staged

    handler.stage_batch = _bump_gen_during_stage  # type: ignore[method-assign]
    with pytest.raises(PendingOpError) as err6:
        runner.execute(
            handler, lambda _t, _n: ReserveResult(op=PendingOp(op_id=oid6, op_type="demo_op"))
        )
    assert err6.value.code == "OPERATION_IN_PROGRESS"
    assert PendingOp.from_dict(json.loads(db.meta[op_meta_key(oid6)])).state == STATE_STAGING
    handler.stage_batch = orig_stage  # type: ignore[method-assign]
    db.meta.clear()

    # 7. UNKNOWN_TURN with expired OPEN turn -> re-stages up to max_restages, then flags.
    oid7 = new_op_id()

    def _expire_then_unknown(tid: str) -> None:
        db.pending_turns[tid] = ("OPEN", db.now - datetime.timedelta(seconds=5), "{}")
        mcp.commit_errors.append(MCPUnknownTurnError("expired"))

    mcp.on_commit = _expire_then_unknown
    with pytest.raises(PendingOpError) as err7:
        runner.execute(
            handler, lambda _t, _n: ReserveResult(op=PendingOp(op_id=oid7, op_type="demo_op"))
        )
    mcp.on_commit = None
    assert err7.value.code == "AMBIGUOUS_COMMIT"
    st7 = PendingOp.from_dict(json.loads(db.meta[op_meta_key(oid7)]))
    assert st7.state == STATE_NEEDS_INVESTIGATION and st7.restage_count == 2
    db.meta.clear()

    # 8. Failure after commit_turn before finalize -> reconcile replays commit_turn and finalizes.
    oid8 = new_op_id()
    handler.finalize_errors = [RuntimeError("txn crash")]
    with pytest.raises(RuntimeError, match="txn crash"):
        runner.execute(
            handler, lambda _t, _n: ReserveResult(op=PendingOp(op_id=oid8, op_type="demo_op"))
        )
    st8 = PendingOp.from_dict(json.loads(db.meta[op_meta_key(oid8)]))
    assert st8.state == STATE_READY
    db.advance(25)
    rec8 = runner.reconcile_batch({"demo_op": handler})
    assert rec8.finalized == 1 and db.meta == {}

    # 9. reconcile_batch does not starve expired ops behind NEEDS_INVESTIGATION / active leases.
    assert runner.reconcile_batch({"demo_op": handler}, limit=0).scanned == 0
    for i in range(3):
        stuck_id = f"0000000000000000000000000000000{i}"
        stuck_op = PendingOp(op_id=stuck_id, op_type="demo_op", state=STATE_NEEDS_INVESTIGATION)
        db.meta[op_meta_key(stuck_id)] = json.dumps(stuck_op.to_dict())
        act_id = f"0000000000000000000000000000001{i}"
        act_op = PendingOp(
            op_id=act_id,
            op_type="demo_op",
            state=STATE_RESERVED,
            lease_expires_at=format_timestamp_rfc3339_utc(db.now + datetime.timedelta(seconds=60)),
        )
        db.meta[op_meta_key(act_id)] = json.dumps(act_op.to_dict())
    ready_id = "ffffffffffffffffffffffffffffffff"
    ready_op = PendingOp(
        op_id=ready_id,
        op_type="demo_op",
        state=STATE_RESERVED,
        lease_expires_at=format_timestamp_rfc3339_utc(db.now - datetime.timedelta(seconds=10)),
    )
    db.meta[op_meta_key(ready_id)] = json.dumps(ready_op.to_dict())
    rec9 = runner.reconcile_batch({"demo_op": handler}, limit=1)
    assert rec9.finalized == 1 and rec9.needs_investigation == 3 and rec9.skipped_active_lease == 3
    assert op_meta_key(ready_id) not in db.meta
    db.meta.clear()


def test_m13_3_i2_i8_pending_ops_terminal_errors_and_join() -> None:
    """I2, I8: Terminal MCP errors release cleanly; join waits/replays or times out."""
    db = _FakeSpannerDB()
    mcp = _FakeMCP(db)
    handler = _DemoHandler(db)
    runner = PendingOpRunner(
        db,
        mcp,  # type: ignore[arg-type]
        lease_seconds=10,
        join_timeout_s=0.05,
        sleep_fn=lambda _: None,
    )

    # Terminal MCP error matrix (no committed batches -> released + no IdempotencyKeys).
    cases = [
        (MCPQuarantinedError("q"), 409, "QUARANTINED"),
        (MCPAuthError("denied", code="FORBIDDEN_AGENT"), 503, "FORBIDDEN_AGENT"),
        (MCPClientError("ro", code="READ_ONLY_TABLE"), 409, "READ_ONLY_TABLE"),
        (MCPClientError("dup", code="DUPLICATE_WRITE"), 409, "DUPLICATE_WRITE"),
        (MCPClientError("bad", code="INVALID_ARGUMENT"), 400, "INVALID_ARGUMENT"),
        (MCPClientError("big", code="TURN_TOO_LARGE"), 503, "TURN_TOO_LARGE"),
    ]
    for err, want_status, want_code in cases:
        db.meta.clear()
        db.idem.clear()
        handler.stage_errors = [err]
        kh = idempotency_hash("POST /x", "a", want_code)
        with pytest.raises(PendingOpError) as exc_info:
            runner.execute(
                handler,
                lambda _t, _n, _kh=kh: ReserveResult(
                    op=PendingOp(
                        op_id=new_op_id(),
                        op_type="demo_op",
                        idem_key_hash=_kh,
                        idem_meta_key=idem_meta_key(_kh),
                        lock_keys=[case_lock_key("tk")],
                    )
                ),
            )
        assert exc_info.value.status_code == want_status
        assert exc_info.value.code == want_code
        assert db.meta == {} and db.idem == {}

    # TerminalOpError re-raises original domain exception and releases reservation.
    class _DomainNotFound(RuntimeError):
        pass

    handler.stage_errors = [TerminalOpError(_DomainNotFound("missing"))]
    with pytest.raises(_DomainNotFound, match="missing"):
        runner.execute(
            handler,
            lambda _t, _n: ReserveResult(op=PendingOp(op_id=new_op_id(), op_type="demo_op")),
        )
    assert db.meta == {}

    # Active join times out with 503 OPERATION_IN_PROGRESS; once deleted, re-runs reserve_fn.
    active_oid = new_op_id()
    active_op = PendingOp(
        op_id=active_oid,
        op_type="demo_op",
        state=STATE_RESERVED,
        lease_expires_at=format_timestamp_rfc3339_utc(db.now + datetime.timedelta(seconds=60)),
    )
    db.meta[op_meta_key(active_oid)] = json.dumps(active_op.to_dict())
    with pytest.raises(PendingOpError) as join_err:
        runner.execute(handler, lambda _t, _n: ReserveResult(join_op_id=active_oid))
    assert join_err.value.code == "OPERATION_IN_PROGRESS"

    calls = {"n": 0}

    def _sleep_and_finish(_: float) -> None:
        calls["n"] += 1
        db.meta.pop(op_meta_key(active_oid), None)

    runner2 = PendingOpRunner(
        db,
        mcp,  # type: ignore[arg-type]
        lease_seconds=10,
        join_timeout_s=1.0,
        sleep_fn=_sleep_and_finish,
    )

    def _join_then_hit(_txn: Any, _now: datetime.datetime) -> ReserveResult:
        if op_meta_key(active_oid) in db.meta:
            return ReserveResult(join_op_id=active_oid)
        return ReserveResult(already_done=(201, {"replayed": "yes"}))

    joined = runner2.execute(handler, _join_then_hit)
    assert joined.replayed is True and joined.response == {"replayed": "yes"}

    # Orphan idem: pointing to a missing op: fails immediately without spinning.
    orphan_calls = {"n": 0}

    def _orphan_reserve(_txn: Any, _now: datetime.datetime) -> ReserveResult:
        orphan_calls["n"] += 1
        return ReserveResult(join_op_id="deadbeefdeadbeefdeadbeefdeadbeef")

    with pytest.raises(PendingOpError) as orphan_err:
        runner2.execute(handler, _orphan_reserve)
    assert orphan_err.value.code == "AMBIGUOUS_COMMIT"
    assert orphan_calls["n"] == 2

    # Terminal non-quarantine error on commit_turn calls abort_turn before releasing.
    aborts_before = len(mcp.aborts)
    mcp.commit_errors = [MCPClientError("ro", code="READ_ONLY_TABLE")]
    with pytest.raises(PendingOpError) as ro_err:
        runner.execute(
            handler,
            lambda _t, _n: ReserveResult(op=PendingOp(op_id=new_op_id(), op_type="demo_op")),
        )
    assert ro_err.value.status_code == 409 and ro_err.value.code == "READ_ONLY_TABLE"
    assert len(mcp.aborts) == aborts_before + 1 and db.meta == {}

    # execute() when another worker finalized & deleted op: during commit_turn (#85):
    # - with idem_key_hash -> returns stored IdempotencyKeys replay (never empty 200 {}).
    # - without idem_key_hash -> raises 503 OPERATION_IN_PROGRESS.
    kh_race = idempotency_hash("POST /r", "a", "race-1")
    race_oid = new_op_id()
    race_idem_mk = idem_meta_key(kh_race)

    def _delete_and_record_idem(_tid: str) -> None:
        db.meta.pop(op_meta_key(race_oid), None)
        db.meta.pop(race_idem_mk, None)
        db.idem[kh_race] = (
            "POST /r",
            "a",
            201,
            JsonObject(pack_idem_response({"ticket_id": "t-race"}, fingerprint="fp")),
        )

    mcp.on_commit = _delete_and_record_idem
    race_out = runner.execute(
        handler,
        lambda _t, _n: ReserveResult(
            op=PendingOp(
                op_id=race_oid,
                op_type="demo_op",
                idem_key_hash=kh_race,
                idem_meta_key=race_idem_mk,
            )
        ),
    )
    mcp.on_commit = None
    assert race_out.replayed is True
    assert race_out.status_code == 201 and race_out.response == {"ticket_id": "t-race"}

    race_oid2 = new_op_id()
    mcp.on_commit = lambda _tid: db.meta.pop(op_meta_key(race_oid2), None)
    with pytest.raises(PendingOpError) as race_err2:
        runner.execute(
            handler,
            lambda _t, _n: ReserveResult(op=PendingOp(op_id=race_oid2, op_type="demo_op")),
        )
    mcp.on_commit = None
    assert race_err2.value.status_code == 503 and race_err2.value.code == "OPERATION_IN_PROGRESS"
