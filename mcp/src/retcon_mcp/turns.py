"""Spanner-backed durable turn state store for the Retcon MCP server (D31)."""

from __future__ import annotations

import datetime
import json
import logging
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol, TypeVar

from google.cloud import spanner
from google.cloud.spanner_v1 import param_types
from google.cloud.spanner_v1.data_types import JsonObject
from retcon.catalog import Catalog
from retcon.client import Client, Turn
from retcon.errors import HandoffConsumedError, QuarantinedError
from retcon.types import (
    KIND_AGENT,
    TABLE_HANDOFFS,
    TABLE_PENDING_TURNS,
    CommitResult,
    Handoff,
    normalize_timestamp,
)

from retcon_mcp.schema import (
    coerce_key_for_table,
    coerce_row_for_table,
    resolve_commit_timestamps,
)

DEFAULT_PRINCIPAL = "local"
DEFAULT_TURN_TTL_SECONDS = 1800
MAX_TURN_STATE_BYTES = 4 * 1024 * 1024
MAX_CONFLICT_RETRIES = 3

TURN_STATUS_OPEN = "OPEN"
TURN_STATUS_COMMITTED = "COMMITTED"

T = TypeVar("T")

_logger = logging.getLogger(__name__)


class UnknownTurnError(KeyError):
    """Raised when a tool references a turn_id that is missing, expired, closed, or unowned."""


class TurnConflictError(RuntimeError):
    """Raised when optimistic concurrency retries are exhausted updating a pending turn."""


class TurnTooLargeError(ValueError):
    """Raised when serialized pending turn state exceeds MAX_TURN_STATE_BYTES."""


class LegacyActionTurnError(RuntimeError):
    """The persisted turn staged an external action; external actions were removed (D34)."""


_LEGACY_ACTION_TURN_MESSAGE = (
    "This turn staged an external action with an older retcon-mcp. "
    "Nothing was committed. Call abort_turn and begin a new turn."
)


class _VersionConflictError(Exception):
    """Internal sentinel signalling an optimistic-concurrency version mismatch."""


class _AlreadyCommittedError(Exception):
    """Internal sentinel signalling that a pending turn was already committed."""

    def __init__(self, step_id: str, commit_ts: datetime.datetime) -> None:
        super().__init__(step_id)
        self.step_id = step_id
        self.commit_ts = commit_ts


@dataclass(frozen=True)
class TurnMeta:
    """Immutable metadata for a pending or committed MCP turn."""

    turn_id: str
    principal: str
    agent_id: str
    run_id: str
    turn_seq: int
    kind: str
    prev_step_id: str | None
    step_id: str


class TurnStore(Protocol):
    """Persistence contract for in-flight MCP turn state."""

    def resolve_handoff(self, handoff_id: str) -> Handoff: ...

    def begin_turn(
        self,
        *,
        principal: str = DEFAULT_PRINCIPAL,
        agent_id: str,
        run_id: str | None = None,
        handoff_id: str | None = None,
        handoff: Handoff | None = None,
        kind: str = KIND_AGENT,
    ) -> TurnMeta: ...

    def run_read(
        self,
        turn_id: str,
        *,
        principal: str = DEFAULT_PRINCIPAL,
        fn: Callable[[Turn], T],
    ) -> T: ...

    def stage_op(
        self,
        turn_id: str,
        *,
        principal: str = DEFAULT_PRINCIPAL,
        apply_fn: Callable[[Turn], tuple[dict[str, Any], T]],
    ) -> T: ...

    def commit_turn(
        self,
        turn_id: str,
        *,
        principal: str = DEFAULT_PRINCIPAL,
    ) -> tuple[TurnMeta, CommitResult]: ...

    def abort_turn(
        self,
        turn_id: str,
        *,
        principal: str = DEFAULT_PRINCIPAL,
    ) -> None: ...


def _decode_json_payload(raw: Any) -> Any:
    if isinstance(raw, JsonObject):
        serialized = raw.serialize()
        return json.loads(serialized) if serialized is not None else None
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return raw
    return raw


def serialize_turn_state(
    state: Mapping[str, Any],
    *,
    max_bytes: int = MAX_TURN_STATE_BYTES,
) -> str:
    """Serialize turn state JSON compactly and enforce the UTF-8 byte-size limit."""
    encoded = json.dumps(state, separators=(",", ":"))
    size = len(encoded.encode("utf-8"))
    if size > max_bytes:
        raise TurnTooLargeError(
            f"Pending turn state size ({size} bytes) exceeds limit ({max_bytes} bytes)"
        )
    return encoded


def reject_legacy_actions(state: Mapping[str, Any]) -> None:
    """Reject persisted turns containing legacy staged action operations."""
    for op in state.get("staged_ops") or ():
        if isinstance(op, Mapping) and op.get("op") == "action":
            raise LegacyActionTurnError(_LEGACY_ACTION_TURN_MESSAGE)


def replay_staged_op(
    turn: Turn,
    catalog: Catalog,
    op: Mapping[str, Any],
    *,
    decode_commit_timestamps: bool = False,
) -> None:
    """Replay a single persisted staged operation onto a resumed SDK Turn."""
    kind = op.get("op")
    if kind == "insert":
        table_meta = catalog.get_table(str(op["table"]))
        row = coerce_row_for_table(table_meta, op["row"], require_all_non_nullable=True)
        if decode_commit_timestamps:
            row = resolve_commit_timestamps(row)
        turn.insert(table_meta.name, row)
    elif kind == "update":
        table_meta = catalog.get_table(str(op["table"]))
        row = coerce_row_for_table(table_meta, op["row"], require_all_non_nullable=False)
        if decode_commit_timestamps:
            row = resolve_commit_timestamps(row)
        turn.update(table_meta.name, row)
    elif kind == "delete":
        table_meta = catalog.get_table(str(op["table"]))
        key = coerce_key_for_table(table_meta, op["key"])
        turn.delete(table_meta.name, key)
    elif kind == "handoff":
        turn.handoff(
            str(op["to_agent"]),
            op.get("payload"),
            handoff_id=str(op["handoff_id"]),
        )
    elif kind == "action":
        raise LegacyActionTurnError(_LEGACY_ACTION_TURN_MESSAGE)
    else:
        raise ValueError(f"Unsupported staged operation type: {kind!r}")


def _validate_turn_id(turn_id: Any) -> str:
    if not isinstance(turn_id, str) or not turn_id:
        raise UnknownTurnError("turn_id must be a non-empty string")
    return turn_id


@dataclass(frozen=True)
class _LoadedTurn:
    meta: TurnMeta
    status: str
    state_raw: str
    version: int
    updated_at: datetime.datetime
    expires_at: datetime.datetime
    now_ts: datetime.datetime

    def parse_state(self) -> dict[str, Any]:
        parsed = json.loads(self.state_raw)
        if not isinstance(parsed, dict):
            raise TypeError("Pending turn state must be a JSON object")
        return parsed


class SpannerTurnStore:
    """Stateless Cloud Spanner-backed TurnStore persisted in retcon.PendingTurns (D31).

    Holds no in-process turn state or handoff cache, allowing any server instance to
    handle any tool call for a turn. Uses optimistic concurrency (`Version`) with up to
    MAX_CONFLICT_RETRIES retries and marks turns COMMITTED with State='{}' inside the
    SDK commit transaction.
    """

    def __init__(self, client: Client, *, ttl_seconds: int = DEFAULT_TURN_TTL_SECONDS) -> None:
        if isinstance(ttl_seconds, bool) or not isinstance(ttl_seconds, int) or ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be a positive integer")
        self._client = client
        self._ttl_seconds = ttl_seconds

    @property
    def ttl_seconds(self) -> int:
        return self._ttl_seconds

    def resolve_handoff(self, handoff_id: str) -> Handoff:
        """Load a handoff directly from retcon.Handoffs (no in-process cache)."""
        if not isinstance(handoff_id, str) or not handoff_id:
            raise ValueError("handoff_id must be a non-empty string")
        with self._client.database.snapshot() as snap:
            rows = list(
                snap.execute_sql(
                    "SELECT HandoffId, StepId, ToAgent, Payload, Status, CreatedAt, ReplayOf "
                    f"FROM {TABLE_HANDOFFS} WHERE HandoffId = @handoff_id",
                    params={"handoff_id": handoff_id},
                    param_types={"handoff_id": param_types.STRING},
                )
            )
        if not rows:
            raise ValueError(f"Handoff {handoff_id!r} not found")
        h_id, step_id, to_agent, payload, status, created_at, replay_of = rows[0]
        return Handoff(
            handoff_id=h_id,
            step_id=step_id,
            to_agent=to_agent,
            payload=_decode_json_payload(payload),
            status=status,
            created_at=normalize_timestamp(created_at) if created_at is not None else None,
            replay_of=replay_of,
        )

    def _load_turn(self, turn_id: str) -> _LoadedTurn:
        with self._client.database.snapshot() as snap:
            rows = list(
                snap.execute_sql(
                    "SELECT TurnId, Principal, AgentId, RunId, TurnSeq, Kind, PrevStepId, "
                    "StepId, Status, State, Version, UpdatedAt, ExpiresAt, CURRENT_TIMESTAMP() "
                    f"FROM {TABLE_PENDING_TURNS} WHERE TurnId = @turn_id",
                    params={"turn_id": turn_id},
                    param_types={"turn_id": param_types.STRING},
                )
            )
        if not rows:
            raise UnknownTurnError(f"Unknown or closed turn_id: {turn_id!r}")
        (
            row_turn_id,
            row_principal,
            agent_id,
            run_id,
            turn_seq,
            kind,
            prev_step_id,
            step_id,
            status,
            state_raw,
            version,
            updated_at,
            expires_at,
            now_ts,
        ) = rows[0]
        meta = TurnMeta(
            turn_id=str(row_turn_id),
            principal=str(row_principal),
            agent_id=str(agent_id),
            run_id=str(run_id),
            turn_seq=int(turn_seq),
            kind=str(kind),
            prev_step_id=str(prev_step_id) if prev_step_id is not None else None,
            step_id=str(step_id),
        )
        return _LoadedTurn(
            meta=meta,
            status=str(status),
            state_raw=str(state_raw),
            version=int(version),
            updated_at=normalize_timestamp(updated_at),
            expires_at=normalize_timestamp(expires_at),
            now_ts=normalize_timestamp(now_ts),
        )

    def _rebuild_turn(
        self,
        meta: TurnMeta,
        state: Mapping[str, Any],
        *,
        replay_ops: bool,
        decode_commit_timestamps: bool = False,
    ) -> Turn:
        raw_handoff = state.get("handoff")
        handoff: Handoff | None = None
        if raw_handoff is not None:
            handoff = Handoff(
                handoff_id=str(raw_handoff["handoff_id"]),
                step_id=str(raw_handoff["step_id"]),
                to_agent=str(raw_handoff["to_agent"]),
                payload=None,
            )
        turn = self._client.resume_turn(
            agent_id=meta.agent_id,
            run_id=meta.run_id,
            kind=meta.kind,
            prev_step_id=meta.prev_step_id,
            turn_seq=meta.turn_seq,
            handoff=handoff,
        )
        turn.restore_read_state(state.get("read_state") or {})
        if replay_ops:
            catalog = self._client.catalog
            for op in state.get("staged_ops") or ():
                replay_staged_op(
                    turn,
                    catalog,
                    op,
                    decode_commit_timestamps=decode_commit_timestamps,
                )
        return turn

    def _delete_if_open(self, turn_id: str) -> None:
        """Best-effort deletion of a still-OPEN pending turn row after permanent rejection."""

        def _txn(txn: Any) -> None:
            rows = list(
                txn.execute_sql(
                    f"SELECT Status FROM {TABLE_PENDING_TURNS} WHERE TurnId = @turn_id",
                    params={"turn_id": turn_id},
                    param_types={"turn_id": param_types.STRING},
                )
            )
            if rows and rows[0][0] == TURN_STATUS_OPEN:
                txn.delete(TABLE_PENDING_TURNS, spanner.KeySet(keys=[[turn_id]]))

        try:
            self._client.database.run_in_transaction(_txn)
        except Exception as exc:  # noqa: BLE001
            _logger.warning("Failed to delete rejected pending turn %s: %s", turn_id, exc)

    def _save_state(
        self,
        turn_id: str,
        *,
        principal: str,
        loaded_version: int,
        state_json: str,
    ) -> None:
        def _txn(txn: Any) -> None:
            rows = list(
                txn.execute_sql(
                    "SELECT Principal, Status, Version, ExpiresAt, CURRENT_TIMESTAMP() "
                    f"FROM {TABLE_PENDING_TURNS} WHERE TurnId = @turn_id",
                    params={"turn_id": turn_id},
                    param_types={"turn_id": param_types.STRING},
                )
            )
            if not rows:
                raise UnknownTurnError(f"Unknown or closed turn_id: {turn_id!r}")
            row_principal, status, version, expires_at, now_ts = rows[0]
            if (
                row_principal != principal
                or status != TURN_STATUS_OPEN
                or normalize_timestamp(expires_at) <= normalize_timestamp(now_ts)
            ):
                raise UnknownTurnError(f"Unknown or closed turn_id: {turn_id!r}")
            if int(version) != loaded_version:
                raise _VersionConflictError()
            txn.update(
                TABLE_PENDING_TURNS,
                columns=["TurnId", "State", "Version", "UpdatedAt"],
                values=[[turn_id, state_json, loaded_version + 1, spanner.COMMIT_TIMESTAMP]],
            )

        self._client.database.run_in_transaction(_txn)

    def begin_turn(
        self,
        *,
        principal: str = DEFAULT_PRINCIPAL,
        agent_id: str,
        run_id: str | None = None,
        handoff_id: str | None = None,
        handoff: Handoff | None = None,
        kind: str = KIND_AGENT,
    ) -> TurnMeta:
        """Start a new Retcon turn and persist its initial OPEN row in retcon.PendingTurns."""
        if not isinstance(principal, str) or not principal:
            raise ValueError("principal must be a non-empty string")
        resolved_handoff = (
            handoff
            if handoff is not None
            else (self.resolve_handoff(handoff_id) if handoff_id else None)
        )
        agent = self._client.agent(agent_id, run_id=run_id, kind=kind)
        turn = agent.turn(handoff=resolved_handoff)
        turn_id = str(uuid.uuid4())
        step_id = str(uuid.uuid4())

        handoff_ref = (
            {
                "handoff_id": resolved_handoff.handoff_id,
                "step_id": resolved_handoff.step_id,
                "to_agent": resolved_handoff.to_agent,
            }
            if resolved_handoff is not None
            else None
        )
        state_json = serialize_turn_state(
            {
                "handoff": handoff_ref,
                "read_state": turn.export_read_state(),
                "staged_ops": [],
            }
        )

        def _insert(txn: Any) -> None:
            now_rows = list(txn.execute_sql("SELECT CURRENT_TIMESTAMP()"))
            now_ts = normalize_timestamp(now_rows[0][0])
            expires_at = now_ts + datetime.timedelta(seconds=self._ttl_seconds)
            txn.insert(
                TABLE_PENDING_TURNS,
                columns=[
                    "TurnId",
                    "Principal",
                    "AgentId",
                    "RunId",
                    "TurnSeq",
                    "Kind",
                    "PrevStepId",
                    "StepId",
                    "Status",
                    "State",
                    "Version",
                    "CreatedAt",
                    "UpdatedAt",
                    "ExpiresAt",
                ],
                values=[
                    [
                        turn_id,
                        principal,
                        agent.agent_id,
                        agent.run_id,
                        turn.turn_seq,
                        kind,
                        turn.prev_step_id,
                        step_id,
                        TURN_STATUS_OPEN,
                        state_json,
                        0,
                        spanner.COMMIT_TIMESTAMP,
                        spanner.COMMIT_TIMESTAMP,
                        expires_at,
                    ]
                ],
            )

        self._client.database.run_in_transaction(_insert)
        return TurnMeta(
            turn_id=turn_id,
            principal=principal,
            agent_id=agent.agent_id,
            run_id=agent.run_id,
            turn_seq=turn.turn_seq,
            kind=kind,
            prev_step_id=turn.prev_step_id,
            step_id=step_id,
        )

    def run_read(
        self,
        turn_id: str,
        *,
        principal: str = DEFAULT_PRINCIPAL,
        fn: Callable[[Turn], T],
    ) -> T:
        """Execute a read operation against a resumed turn and persist updated read state."""
        tid = _validate_turn_id(turn_id)
        for _ in range(MAX_CONFLICT_RETRIES + 1):
            loaded = self._load_turn(tid)
            if (
                loaded.meta.principal != principal
                or loaded.status != TURN_STATUS_OPEN
                or loaded.expires_at <= loaded.now_ts
            ):
                raise UnknownTurnError(f"Unknown or closed turn_id: {tid!r}")

            state = loaded.parse_state()
            reject_legacy_actions(state)
            turn = self._rebuild_turn(loaded.meta, state, replay_ops=False)
            try:
                result = fn(turn)
            except QuarantinedError:
                self._delete_if_open(tid)
                raise

            state_json = serialize_turn_state(
                {
                    "handoff": state.get("handoff"),
                    "read_state": turn.export_read_state(),
                    "staged_ops": state.get("staged_ops") or [],
                }
            )
            try:
                self._save_state(
                    tid,
                    principal=principal,
                    loaded_version=loaded.version,
                    state_json=state_json,
                )
            except _VersionConflictError:
                continue
            return result

        raise TurnConflictError(
            f"Turn {tid!r} experienced concurrent modification after {MAX_CONFLICT_RETRIES} retries"
        )

    def stage_op(
        self,
        turn_id: str,
        *,
        principal: str = DEFAULT_PRINCIPAL,
        apply_fn: Callable[[Turn], tuple[dict[str, Any], T]],
    ) -> T:
        """Validate and append a staged write or handoff onto a pending turn."""
        tid = _validate_turn_id(turn_id)
        for _ in range(MAX_CONFLICT_RETRIES + 1):
            loaded = self._load_turn(tid)
            if (
                loaded.meta.principal != principal
                or loaded.status != TURN_STATUS_OPEN
                or loaded.expires_at <= loaded.now_ts
            ):
                raise UnknownTurnError(f"Unknown or closed turn_id: {tid!r}")

            state = loaded.parse_state()
            reject_legacy_actions(state)
            turn = self._rebuild_turn(loaded.meta, state, replay_ops=True)
            try:
                op_dict, result = apply_fn(turn)
            except QuarantinedError:
                self._delete_if_open(tid)
                raise

            staged_ops = list(state.get("staged_ops") or [])
            staged_ops.append(op_dict)
            state_json = serialize_turn_state(
                {
                    "handoff": state.get("handoff"),
                    "read_state": state.get("read_state"),
                    "staged_ops": staged_ops,
                }
            )
            try:
                self._save_state(
                    tid,
                    principal=principal,
                    loaded_version=loaded.version,
                    state_json=state_json,
                )
            except _VersionConflictError:
                continue
            return result

        raise TurnConflictError(
            f"Turn {tid!r} experienced concurrent modification after {MAX_CONFLICT_RETRIES} retries"
        )

    def commit_turn(
        self,
        turn_id: str,
        *,
        principal: str = DEFAULT_PRINCIPAL,
    ) -> tuple[TurnMeta, CommitResult]:
        """Atomically and idempotently commit a pending turn, clearing State to '{}'."""
        tid = _validate_turn_id(turn_id)
        for _ in range(MAX_CONFLICT_RETRIES + 1):
            loaded = self._load_turn(tid)
            if loaded.meta.principal != principal:
                raise UnknownTurnError(f"Unknown or closed turn_id: {tid!r}")
            if loaded.status == TURN_STATUS_COMMITTED:
                return loaded.meta, CommitResult(
                    step_id=loaded.meta.step_id,
                    commit_ts=loaded.updated_at,
                )
            if loaded.expires_at <= loaded.now_ts:
                raise UnknownTurnError(f"Unknown or closed turn_id: {tid!r}")

            state = loaded.parse_state()
            reject_legacy_actions(state)
            try:
                turn = self._rebuild_turn(
                    loaded.meta,
                    state,
                    replay_ops=True,
                    decode_commit_timestamps=True,
                )
            except (QuarantinedError, HandoffConsumedError):
                self._delete_if_open(tid)
                raise

            loaded_version = loaded.version

            def _mark_committed(txn: Any, _expected_version: int = loaded_version) -> None:
                rows = list(
                    txn.execute_sql(
                        "SELECT Principal, Status, Version, ExpiresAt, UpdatedAt, StepId, "
                        "CURRENT_TIMESTAMP() "
                        f"FROM {TABLE_PENDING_TURNS} WHERE TurnId = @turn_id",
                        params={"turn_id": tid},
                        param_types={"turn_id": param_types.STRING},
                    )
                )
                if not rows:
                    raise UnknownTurnError(f"Unknown or closed turn_id: {tid!r}")
                row_principal, status, version, expires_at, updated_at, step_id, now_ts = rows[0]
                if row_principal != principal:
                    raise UnknownTurnError(f"Unknown or closed turn_id: {tid!r}")
                if status == TURN_STATUS_COMMITTED:
                    raise _AlreadyCommittedError(
                        str(step_id),
                        normalize_timestamp(updated_at),
                    )
                if normalize_timestamp(expires_at) <= normalize_timestamp(now_ts):
                    raise UnknownTurnError(f"Unknown or closed turn_id: {tid!r}")
                if int(version) != _expected_version:
                    raise _VersionConflictError()
                txn.update(
                    TABLE_PENDING_TURNS,
                    columns=["TurnId", "Status", "State", "Version", "UpdatedAt"],
                    values=[
                        [
                            tid,
                            TURN_STATUS_COMMITTED,
                            "{}",
                            _expected_version + 1,
                            spanner.COMMIT_TIMESTAMP,
                        ]
                    ],
                )

            try:
                result = turn.commit(step_id=loaded.meta.step_id, in_transaction=_mark_committed)
            except _AlreadyCommittedError as exc:
                return loaded.meta, CommitResult(step_id=exc.step_id, commit_ts=exc.commit_ts)
            except _VersionConflictError:
                continue
            except (QuarantinedError, HandoffConsumedError):
                self._delete_if_open(tid)
                raise
            return loaded.meta, result

        raise TurnConflictError(
            f"Turn {tid!r} experienced concurrent modification after {MAX_CONFLICT_RETRIES} retries"
        )

    def abort_turn(
        self,
        turn_id: str,
        *,
        principal: str = DEFAULT_PRINCIPAL,
    ) -> None:
        """Delete an OPEN, non-expired pending turn owned by principal."""
        tid = _validate_turn_id(turn_id)

        def _txn(txn: Any) -> None:
            rows = list(
                txn.execute_sql(
                    "SELECT Principal, Status, ExpiresAt, CURRENT_TIMESTAMP() "
                    f"FROM {TABLE_PENDING_TURNS} WHERE TurnId = @turn_id",
                    params={"turn_id": tid},
                    param_types={"turn_id": param_types.STRING},
                )
            )
            if not rows:
                raise UnknownTurnError(f"Unknown or closed turn_id: {tid!r}")
            row_principal, status, expires_at, now_ts = rows[0]
            if (
                row_principal != principal
                or status != TURN_STATUS_OPEN
                or normalize_timestamp(expires_at) <= normalize_timestamp(now_ts)
            ):
                raise UnknownTurnError(f"Unknown or closed turn_id: {tid!r}")
            txn.delete(TABLE_PENDING_TURNS, spanner.KeySet(keys=[[tid]]))

        self._client.database.run_in_transaction(_txn)
