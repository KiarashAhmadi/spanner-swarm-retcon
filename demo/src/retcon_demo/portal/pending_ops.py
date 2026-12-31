"""Controller-only two-phase pending operation runner and local helpers.

Implements the reserve -> stage -> READY -> commit -> finalize protocol over
`portal.Meta` and `portal.IdempotencyKeys` without new DDL
(docs/demo-portal.md, "Two-phase writes").

Never imported by worker modules (`mcp_client.py`, `agents.py`, `vip_agents.py`,
`worker.py`) and never imports `store.py`.
"""

from __future__ import annotations

import base64
import binascii
import contextlib
import datetime
import hashlib
import json
import re
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, NoReturn, Protocol

from google.api_core import datetime_helpers
from google.cloud import spanner
from google.cloud.spanner_v1 import param_types
from google.cloud.spanner_v1.data_types import JsonObject

from retcon_demo.portal.mcp_client import (
    MCPAuthError,
    MCPClientError,
    MCPHandoffConsumedError,
    MCPQuarantinedError,
    SyncMCPClient,
    encode_wire_value,
)

# Core Retcon table/index names (docs/contracts.md, "Schema").
TABLE_AGENT_STEPS = "retcon.AgentSteps"
TABLE_ROW_WRITES = "retcon.RowWrites"
TABLE_HANDOFFS = "retcon.Handoffs"
TABLE_INCIDENTS = "retcon.Incidents"
TABLE_QUARANTINED_ROWS = "retcon.QuarantinedRows"
TABLE_PENDING_TURNS = "retcon.PendingTurns"

INDEX_AGENT_STEPS_BY_CONVERSATION = "retcon.AgentStepsByConversation"
INDEX_HANDOFFS_BY_STEP = "retcon.HandoffsByStep"

PORTAL_META_TABLE = "portal.Meta"
PORTAL_IDEMPOTENCY_TABLE = "portal.IdempotencyKeys"
SEED_BASE_KEY = "seed:base"

# Write-only MCP commit-timestamp marker (docs/contracts.md, "MCP server"); treat read-only.
COMMIT_TIMESTAMP_MARKER: dict[str, bool] = {"$commit_timestamp": True}

MAX_META_KEY_LEN = 64
MAX_RUN_ID_LEN = 64
MAX_PENDING_TURN_STATE_BYTES = 4 * 1024 * 1024
DEFAULT_SEED_MAX_STATE_BYTES = 3 * 1024 * 1024
DEFAULT_LEASE_SECONDS = 60.0

STATE_RESERVED = "RESERVED"
STATE_STAGING = "STAGING"
STATE_READY = "READY"
STATE_NEEDS_INVESTIGATION = "NEEDS_INVESTIGATION"

_IDEM_ENVELOPE_KEY = "_retcon_idem_v"
_IDEM_ENVELOPE_VERSION = 1

_INT64_MIN = -(1 << 63)
_INT64_MAX = (1 << 63) - 1
_RFC3339_RE = re.compile(
    r"^(?P<year>\d{4})-(?P<month>\d{2})-(?P<day>\d{2})"
    r"[Tt]"
    r"(?P<hour>\d{2}):(?P<minute>\d{2}):(?P<second>\d{2})"
    r"(?:\.(?P<frac>\d{1,9}))?"
    r"(?P<tz>[Zz]|[+-]\d{2}:\d{2})$"
)

_TERMINAL_409_CODES = frozenset({"READ_ONLY_TABLE", "HANDOFF_CONSUMED", "DUPLICATE_WRITE"})
_TERMINAL_503_CODES = frozenset({"TURN_TOO_LARGE"})


class PendingOpError(RuntimeError):
    """Structured error raised by pending-operation reservation, commit, or recovery."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int = 500,
        code: str = "PENDING_OP_ERROR",
        retryable: bool = False,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = int(status_code)
        self.code = code
        self.retryable = bool(retryable)


class TerminalOpError(Exception):
    """Wrapper raised inside ``stage_batch`` to abort, release, and re-raise ``cause``."""

    def __init__(self, cause: Exception) -> None:
        super().__init__(str(cause))
        self.cause = cause


class _OpMissingError(Exception):
    """Internal signal that ``op:<id>`` was already deleted (finalized or released)."""


class _LeaseLostError(Exception):
    """Internal signal that another worker incremented ``lease_generation``."""


class _LeaseActiveError(Exception):
    """Internal signal that another worker currently holds an unexpired lease."""


@dataclass(frozen=True)
class IdemCheck:
    key_hash: str | None
    meta_key: str | None
    hit: tuple[int, dict[str, Any]] | None = None
    pending_op_id: str | None = None


@dataclass(frozen=True)
class BatchSpec:
    agent_id: str
    kind: str
    run_id: str


@dataclass(frozen=True)
class StagedBatch:
    handoff_ids: list[str] = field(default_factory=list)
    expected_writes: list[tuple[str, str, str]] = field(default_factory=list)
    stage_data: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class FinalizeResult:
    status_code: int
    response: dict[str, Any]
    outbox: Sequence[Any] = ()


@dataclass(frozen=True)
class OpOutcome:
    status_code: int
    response: dict[str, Any]
    outbox: tuple[Any, ...] = ()
    replayed: bool = False


@dataclass(frozen=True)
class ReconcileOpsResult:
    scanned: int = 0
    finalized: int = 0
    retried: int = 0
    released: int = 0
    needs_investigation: int = 0
    skipped_active_lease: int = 0
    outbox: tuple[Any, ...] = ()


@dataclass
class PendingOp:
    """Durable pending operation state stored as JSON under ``portal.Meta`` ``op:<hex32>``."""

    op_id: str
    op_type: str
    state: str = STATE_RESERVED
    lease_generation: int = 1
    lease_expires_at: str = ""
    route: str | None = None
    actor: str | None = None
    idem_key_hash: str | None = None
    idem_meta_key: str | None = None
    fingerprint: str | None = None
    lock_keys: list[str] = field(default_factory=list)
    run_id: str | None = None
    inputs: dict[str, Any] = field(default_factory=dict)
    batch_index: int = 0
    batch_count: int = 1
    agent_id: str = ""
    kind: str = ""
    batch_run_id: str = ""
    turn_id: str | None = None
    staged_handoffs: list[str] = field(default_factory=list)
    expected_writes: list[tuple[str, str, str]] = field(default_factory=list)
    stage_data: dict[str, Any] = field(default_factory=dict)
    last_staged_handoffs: list[str] = field(default_factory=list)
    last_expected_writes: list[tuple[str, str, str]] = field(default_factory=list)
    last_stage_data: dict[str, Any] = field(default_factory=dict)
    committed_batches: list[dict[str, Any]] = field(default_factory=list)
    restage_count: int = 0
    last_error: str | None = None
    created_at: str = ""
    updated_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "op_id": self.op_id,
            "op_type": self.op_type,
            "state": self.state,
            "lease_generation": int(self.lease_generation),
            "lease_expires_at": self.lease_expires_at,
            "route": self.route,
            "actor": self.actor,
            "idem_key_hash": self.idem_key_hash,
            "idem_meta_key": self.idem_meta_key,
            "fingerprint": self.fingerprint,
            "lock_keys": list(self.lock_keys),
            "run_id": self.run_id,
            "inputs": dict(self.inputs),
            "batch_index": int(self.batch_index),
            "batch_count": int(self.batch_count),
            "agent_id": self.agent_id,
            "kind": self.kind,
            "batch_run_id": self.batch_run_id,
            "turn_id": self.turn_id,
            "staged_handoffs": list(self.staged_handoffs),
            "expected_writes": [list(w) for w in self.expected_writes],
            "stage_data": dict(self.stage_data),
            "last_staged_handoffs": list(self.last_staged_handoffs),
            "last_expected_writes": [list(w) for w in self.last_expected_writes],
            "last_stage_data": dict(self.last_stage_data),
            "committed_batches": list(self.committed_batches),
            "restage_count": int(self.restage_count),
            "last_error": self.last_error,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> PendingOp:
        def _writes(raw: Any) -> list[tuple[str, str, str]]:
            out: list[tuple[str, str, str]] = []
            for item in raw or ():
                if len(item) == 3:
                    out.append((str(item[0]), str(item[1]), str(item[2])))
            return out

        def _opt_str(val: Any) -> str | None:
            return str(val) if val is not None else None

        return cls(
            op_id=str(data["op_id"]),
            op_type=str(data["op_type"]),
            state=str(data.get("state") or STATE_RESERVED),
            lease_generation=int(data.get("lease_generation", 1)),
            lease_expires_at=str(data.get("lease_expires_at") or ""),
            route=_opt_str(data.get("route")),
            actor=_opt_str(data.get("actor")),
            idem_key_hash=_opt_str(data.get("idem_key_hash")),
            idem_meta_key=_opt_str(data.get("idem_meta_key")),
            fingerprint=_opt_str(data.get("fingerprint")),
            lock_keys=[str(k) for k in (data.get("lock_keys") or ())],
            run_id=_opt_str(data.get("run_id")),
            inputs=dict(data.get("inputs") or {}),
            batch_index=int(data.get("batch_index", 0)),
            batch_count=int(data.get("batch_count", 1)),
            agent_id=str(data.get("agent_id") or ""),
            kind=str(data.get("kind") or ""),
            batch_run_id=str(data.get("batch_run_id") or ""),
            turn_id=_opt_str(data.get("turn_id")),
            staged_handoffs=[str(h) for h in (data.get("staged_handoffs") or ())],
            expected_writes=_writes(data.get("expected_writes")),
            stage_data=dict(data.get("stage_data") or {}),
            last_staged_handoffs=[str(h) for h in (data.get("last_staged_handoffs") or ())],
            last_expected_writes=_writes(data.get("last_expected_writes")),
            last_stage_data=dict(data.get("last_stage_data") or {}),
            committed_batches=[dict(b) for b in (data.get("committed_batches") or ())],
            restage_count=int(data.get("restage_count", 0)),
            last_error=_opt_str(data.get("last_error")),
            created_at=str(data.get("created_at") or ""),
            updated_at=str(data.get("updated_at") or ""),
        )


@dataclass(frozen=True)
class ReserveResult:
    op: PendingOp | None = None
    already_done: tuple[int, dict[str, Any]] | None = None
    join_op_id: str | None = None


class OpHandler(Protocol):
    """Per-operation callbacks wired into :class:`PendingOpRunner`."""

    op_type: str

    def batch_spec(self, op: PendingOp) -> BatchSpec: ...

    def stage_batch(self, mcp: SyncMCPClient, op: PendingOp, turn_id: str) -> StagedBatch: ...

    def finalize_in_txn(self, txn: Any, op: PendingOp) -> FinalizeResult: ...

    def on_terminal_in_txn(self, txn: Any, op: PendingOp, error: BaseException) -> None: ...

    def is_cancelled_in_txn(self, txn: Any, op: PendingOp) -> bool: ...


@dataclass(frozen=True)
class _VerifyResult:
    committed: bool
    matched: bool
    step_id: str | None = None
    commit_ts: str | None = None
    turn_status: str | None = None
    turn_open_unexpired: bool = False


# ---------------------------------------------------------------------------
# Local presentation helpers (timestamps, row keys, batch size estimation)
# ---------------------------------------------------------------------------


def normalize_timestamp(ts: datetime.datetime) -> datetime_helpers.DatetimeWithNanoseconds:
    """Convert any datetime/proto timestamp to UTC ``DatetimeWithNanoseconds``."""
    raw_ns = getattr(ts, "nanosecond", None)
    if (
        type(ts) is datetime_helpers.DatetimeWithNanoseconds
        and ts.tzinfo == datetime.UTC
        and (raw_ns != 0 or ts.microsecond == 0)
    ):
        return ts

    if raw_ns is None or (raw_ns == 0 and ts.microsecond != 0):
        nanosecond = ts.microsecond * 1000
    else:
        nanosecond = int(raw_ns)

    utc_dt = ts.astimezone(datetime.UTC) if ts.tzinfo is not None else ts
    return datetime_helpers.DatetimeWithNanoseconds(
        utc_dt.year,
        utc_dt.month,
        utc_dt.day,
        utc_dt.hour,
        utc_dt.minute,
        utc_dt.second,
        nanosecond=nanosecond,
        tzinfo=datetime.UTC,
    )


def format_timestamp_rfc3339_utc(ts: datetime.datetime) -> str:
    """Format a datetime as UTC RFC3339Nano with ``Z`` and trimmed trailing zeros/dot."""
    utc_ts = normalize_timestamp(ts)
    base = (
        f"{utc_ts.year:04d}-{utc_ts.month:02d}-{utc_ts.day:02d}"
        f"T{utc_ts.hour:02d}:{utc_ts.minute:02d}:{utc_ts.second:02d}"
    )
    ns = utc_ts.nanosecond
    if ns == 0:
        return f"{base}Z"
    return f"{base}.{ns:09d}".rstrip("0") + "Z"


def parse_timestamp_rfc3339(value: str) -> datetime_helpers.DatetimeWithNanoseconds:
    """Parse an RFC 3339 timestamp string (up to 9 fractional digits) to UTC."""
    match = _RFC3339_RE.match(value)
    if not match:
        raise ValueError(f"Invalid RFC 3339 timestamp: {value!r}")
    tz_str = match.group("tz")
    if tz_str in ("Z", "z"):
        tzinfo: datetime.tzinfo = datetime.UTC
    else:
        sign = 1 if tz_str[0] == "+" else -1
        tz_hours = int(tz_str[1:3])
        tz_mins = int(tz_str[4:6])
        if tz_hours > 23 or tz_mins > 59:
            raise ValueError(f"Invalid timezone offset in RFC 3339 timestamp: {value!r}")
        tzinfo = datetime.timezone(
            datetime.timedelta(hours=sign * tz_hours, minutes=sign * tz_mins)
        )

    frac = match.group("frac") or ""
    nanosecond = int(frac.ljust(9, "0"))
    dt = datetime.datetime(
        int(match.group("year")),
        int(match.group("month")),
        int(match.group("day")),
        int(match.group("hour")),
        int(match.group("minute")),
        int(match.group("second")),
        tzinfo=tzinfo,
    ).astimezone(datetime.UTC)
    return datetime_helpers.DatetimeWithNanoseconds(
        dt.year,
        dt.month,
        dt.day,
        dt.hour,
        dt.minute,
        dt.second,
        nanosecond=nanosecond,
        tzinfo=datetime.UTC,
    )


def _normalize_base64_bytes(value: bytes) -> str:
    try:
        decoded = base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise ValueError(
            f"BYTES value must be valid padded standard base64 (RFC 4648): {value!r}"
        ) from exc
    return base64.b64encode(decoded).decode("ascii")


def encode_row_key(parts: Sequence[Any]) -> str:
    """Encode primary-key parts as a compact JSON array matching docs/contracts.md, "Row key encoding"."""
    if isinstance(parts, (str, bytes, bytearray)):
        raise TypeError("parts must be a sequence of key values, not a single str/bytes")
    if len(parts) == 0:
        raise ValueError("RowKey must contain at least one primary-key part")

    encoded: list[str] = []
    for part in parts:
        if isinstance(part, str):
            encoded.append(part)
        elif isinstance(part, bool):
            encoded.append("true" if part else "false")
        elif isinstance(part, int):
            if part < _INT64_MIN or part > _INT64_MAX:
                raise ValueError(f"INT64 value out of range: {part}")
            encoded.append(str(part))
        elif isinstance(part, uuid.UUID):
            encoded.append(str(part))
        elif isinstance(part, datetime.datetime):
            encoded.append(format_timestamp_rfc3339_utc(part))
        elif isinstance(part, datetime.date):
            encoded.append(part.isoformat())
        elif isinstance(part, bytes):
            encoded.append(_normalize_base64_bytes(part))
        else:
            raise TypeError(f"Unsupported primary-key part type {type(part).__name__}")
    return json.dumps(encoded, separators=(",", ":"), ensure_ascii=False)


def estimate_turn_state_bytes(
    staged_ops: Sequence[Mapping[str, Any]],
    *,
    extra_op: Mapping[str, Any] | None = None,
) -> int:
    """Estimate compact UTF-8 size matching ``retcon_mcp.turns.serialize_turn_state``."""
    ops = [*staged_ops, extra_op] if extra_op is not None else list(staged_ops)
    state = {
        "handoff": None,
        "read_state": {
            "snapshot_ts": None,
            "reads": [],
            "checked_rows": [],
            "scopes": [],
        },
        "staged_ops": [encode_wire_value(op) for op in ops],
    }
    return len(json.dumps(state, separators=(",", ":"), allow_nan=False).encode("utf-8"))


# ---------------------------------------------------------------------------
# Bounded keys (<= 64 chars), RunIds (<= 64 chars), and fingerprints
# ---------------------------------------------------------------------------


def _assert_max_len(value: str, limit: int, label: str) -> str:
    if not value:
        raise ValueError(f"{label} must be non-empty")
    if len(value) > limit:
        raise ValueError(f"{label} length {len(value)} exceeds limit {limit}: {value!r}")
    return value


def _b64url43(digest: bytes) -> str:
    return base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")


def new_op_id() -> str:
    return uuid.uuid4().hex


def idempotency_hash(route: str, actor: str, key: str) -> str:
    raw = f"{route}\0{actor.strip().lower()}\0{key.strip()}".encode()
    return hashlib.sha256(raw).hexdigest()


def op_meta_key(op_id: str) -> str:
    return _assert_max_len(f"op:{op_id}", MAX_META_KEY_LEN, "op_meta_key")


def idem_meta_key(key_hash: str) -> str:
    digest = bytes.fromhex(key_hash)
    return _assert_max_len(f"idem:{_b64url43(digest)}", MAX_META_KEY_LEN, "idem_meta_key")


def case_lock_key(ticket_id: str) -> str:
    digest = hashlib.sha256(ticket_id.encode("utf-8")).digest()
    return _assert_max_len(f"cl:{_b64url43(digest)}", MAX_META_KEY_LEN, "case_lock_key")


def run_lock_key(scope: str) -> str:
    digest = hashlib.sha256(scope.encode("utf-8")).digest()
    return _assert_max_len(f"rl:{_b64url43(digest)}", MAX_META_KEY_LEN, "run_lock_key")


def batch_run_id(op_id: str, idx: int = 0) -> str:
    if isinstance(idx, bool) or not isinstance(idx, int):
        raise TypeError(f"batch index must be an int, got {type(idx).__name__}")
    if idx < 0:
        raise ValueError(f"batch index must be non-negative, got {idx}")
    return _assert_max_len(f"p-{op_id}-b{idx}", MAX_RUN_ID_LEN, "batch_run_id")


def payload_fingerprint(mapping: Mapping[str, Any]) -> str:
    """Return SHA-256 hex digest of canonical JSON for ``mapping`` (rejects NaN/Inf)."""
    if not isinstance(mapping, Mapping):
        raise TypeError(f"payload_fingerprint expects a Mapping, got {type(mapping).__name__}")
    encoded = json.dumps(
        encode_wire_value(mapping),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


# ---------------------------------------------------------------------------
# portal.Meta & portal.IdempotencyKeys helpers
# ---------------------------------------------------------------------------


def _decode_json_obj(raw: Any) -> Any:
    if raw is None:
        return None
    if isinstance(raw, JsonObject):
        serialized = raw.serialize()
        if serialized is None:
            return None
        return json.loads(serialized)
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return None
        return json.loads(stripped)
    return raw


def _db_now(txn_or_snap: Any) -> datetime_helpers.DatetimeWithNanoseconds:
    rows = list(txn_or_snap.execute_sql("SELECT CURRENT_TIMESTAMP()"))
    return normalize_timestamp(rows[0][0])


def pack_idem_response(
    resp: Mapping[str, Any],
    *,
    fingerprint: str | None,
) -> dict[str, Any]:
    return {
        _IDEM_ENVELOPE_KEY: _IDEM_ENVELOPE_VERSION,
        "fp": fingerprint,
        "data": dict(resp),
    }


def unpack_idem_response(raw: Any) -> tuple[dict[str, Any], str | None]:
    decoded = _decode_json_obj(raw)
    if (
        not isinstance(decoded, Mapping)
        or decoded.get(_IDEM_ENVELOPE_KEY) != _IDEM_ENVELOPE_VERSION
        or not isinstance(decoded.get("data"), Mapping)
    ):
        raise PendingOpError(
            "Stored idempotency response is not a valid envelope",
            status_code=500,
            code="IDEMPOTENCY_RECORD_INVALID",
        )
    fp = decoded.get("fp")
    return dict(decoded["data"]), (str(fp) if isinstance(fp, str) else None)


def get_meta_json(txn_or_snap: Any, key: str) -> dict[str, Any] | None:
    rows = list(
        txn_or_snap.execute_sql(
            f"SELECT Value FROM {PORTAL_META_TABLE} WHERE Key = @k",
            params={"k": key},
            param_types={"k": param_types.STRING},
        )
    )
    if not rows:
        return None
    decoded = _decode_json_obj(rows[0][0])
    return dict(decoded) if isinstance(decoded, Mapping) else None


def write_meta_json_in_txn(
    txn: Any,
    key: str,
    value: Mapping[str, Any],
    *,
    insert_only: bool = False,
) -> None:
    _assert_max_len(key, MAX_META_KEY_LEN, "portal.Meta.Key")
    serialized = json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    method = txn.insert if insert_only else txn.insert_or_update
    method(
        PORTAL_META_TABLE,
        columns=["Key", "Value", "UpdatedAt"],
        values=[[key, serialized, spanner.COMMIT_TIMESTAMP]],
    )


def delete_meta_in_txn(txn: Any, key: str) -> None:
    txn.delete(PORTAL_META_TABLE, spanner.KeySet(keys=[[key]]))


def has_case_lock(txn_or_snap: Any, ticket_id: str) -> bool:
    return get_meta_json(txn_or_snap, case_lock_key(ticket_id)) is not None


def require_no_lock_in_txn(txn: Any, key: str, *, code: str, message: str) -> None:
    if get_meta_json(txn, key) is not None:
        raise PendingOpError(message, status_code=409, code=code)


def require_no_case_lock_in_txn(txn: Any, ticket_id: str) -> None:
    require_no_lock_in_txn(
        txn,
        case_lock_key(ticket_id),
        code="CASE_RESERVED",
        message=f"Case {ticket_id!r} has a pending operation in progress",
    )


def check_idempotency_in_txn(
    txn: Any,
    *,
    route: str,
    actor: str,
    idempotency_key: str | None,
    fingerprint: str | None,
) -> IdemCheck:
    if not idempotency_key or not idempotency_key.strip():
        return IdemCheck(key_hash=None, meta_key=None)
    kh = idempotency_hash(route, actor, idempotency_key)
    mk = idem_meta_key(kh)
    rows = list(
        txn.execute_sql(
            f"SELECT StatusCode, ResponseJson FROM {PORTAL_IDEMPOTENCY_TABLE} WHERE KeyHash = @kh",
            params={"kh": kh},
            param_types={"kh": param_types.STRING},
        )
    )
    if rows:
        body, stored_fp = unpack_idem_response(rows[0][1])
        if stored_fp is not None and fingerprint is not None and stored_fp != fingerprint:
            raise PendingOpError(
                "Idempotency-Key was already used with a different request payload",
                status_code=409,
                code="IDEMPOTENCY_CONFLICT",
            )
        return IdemCheck(key_hash=kh, meta_key=mk, hit=(int(rows[0][0]), body))

    inflight = get_meta_json(txn, mk)
    if inflight is not None:
        stored_fp = inflight.get("fp")
        if isinstance(stored_fp, str) and fingerprint is not None and stored_fp != fingerprint:
            raise PendingOpError(
                "Idempotency-Key is in progress with a different request payload",
                status_code=409,
                code="IDEMPOTENCY_CONFLICT",
            )
        pending_id = inflight.get("op_id")
        return IdemCheck(
            key_hash=kh,
            meta_key=mk,
            pending_op_id=(str(pending_id) if pending_id else None),
        )
    return IdemCheck(key_hash=kh, meta_key=mk)


def write_idempotency_in_txn(
    txn: Any,
    *,
    key_hash: str | None,
    route: str,
    actor: str,
    status_code: int,
    response: Mapping[str, Any],
    fingerprint: str | None = None,
) -> None:
    if key_hash is None:
        return
    packed = pack_idem_response(response, fingerprint=fingerprint)
    txn.insert(
        PORTAL_IDEMPOTENCY_TABLE,
        columns=["KeyHash", "Route", "Actor", "StatusCode", "ResponseJson", "CreatedAt"],
        values=[
            [
                key_hash,
                route,
                actor,
                int(status_code),
                JsonObject(packed),
                spanner.COMMIT_TIMESTAMP,
            ]
        ],
    )


def write_reserved_op_in_txn(
    txn: Any,
    op: PendingOp,
    *,
    now: datetime.datetime,
    lease_seconds: float = DEFAULT_LEASE_SECONDS,
) -> None:
    """Persist ``op:<id>``, optional ``idem:<b64url43>``, and all ``lock_keys`` in one txn."""
    now_norm = normalize_timestamp(now)
    now_iso = format_timestamp_rfc3339_utc(now_norm)
    if not op.state:
        op.state = STATE_RESERVED
    if op.lease_generation <= 0:
        op.lease_generation = 1
    if not op.created_at:
        op.created_at = now_iso
    if not op.updated_at:
        op.updated_at = now_iso
    if not op.lease_expires_at:
        op.lease_expires_at = format_timestamp_rfc3339_utc(
            now_norm + datetime.timedelta(seconds=float(lease_seconds))
        )

    ok = op_meta_key(op.op_id)
    write_meta_json_in_txn(txn, ok, op.to_dict(), insert_only=True)
    written: set[str] = {ok}
    if op.idem_meta_key:
        write_meta_json_in_txn(
            txn,
            op.idem_meta_key,
            {"op_id": op.op_id, "fp": op.fingerprint},
            insert_only=True,
        )
        written.add(op.idem_meta_key)
    for lk in op.lock_keys:
        if lk in written:
            continue
        write_meta_json_in_txn(txn, lk, {"op_id": op.op_id}, insert_only=True)
        written.add(lk)


def list_unresolved_run_ids_in_txn(txn: Any) -> set[str]:
    """Return every ``portal.Runs.RunId`` referenced by an unresolved ``op:*`` record."""
    rows = list(
        txn.execute_sql(f"SELECT Value FROM {PORTAL_META_TABLE} WHERE STARTS_WITH(Key, 'op:')")
    )
    run_ids: set[str] = set()
    for (raw_val,) in rows:
        parsed = _decode_json_obj(raw_val)
        if isinstance(parsed, Mapping) and parsed.get("run_id"):
            run_ids.add(str(parsed["run_id"]))
    return run_ids


def _delete_op_and_locks_in_txn(txn: Any, op: PendingOp) -> None:
    keys: list[str] = [op_meta_key(op.op_id)]
    if op.idem_meta_key:
        keys.append(op.idem_meta_key)
    keys.extend(op.lock_keys)
    for key in dict.fromkeys(keys):
        delete_meta_in_txn(txn, key)


def _effective_batch_expectation(
    op: PendingOp,
) -> tuple[bool, list[str], list[tuple[str, str, str]], dict[str, Any]]:
    """Return ``(has_expectations, handoff_ids, expected_writes, stage_data)`` for ``op``."""
    if op.state == STATE_READY:
        return (
            True,
            list(op.staged_handoffs),
            list(op.expected_writes),
            dict(op.stage_data),
        )
    has_last = bool(op.last_expected_writes or op.last_staged_handoffs or op.last_stage_data)
    return (
        has_last,
        list(op.last_staged_handoffs),
        list(op.last_expected_writes),
        dict(op.last_stage_data),
    )


def _classify_terminal_mcp_error(exc: MCPClientError) -> PendingOpError | None:
    if isinstance(exc, MCPQuarantinedError) or exc.code == "QUARANTINED":
        return PendingOpError(str(exc), status_code=409, code="QUARANTINED")
    if isinstance(exc, MCPAuthError) or exc.code in ("UNAUTHENTICATED", "FORBIDDEN_AGENT"):
        return PendingOpError(str(exc), status_code=503, code=exc.code)
    if isinstance(exc, MCPHandoffConsumedError) or exc.code in _TERMINAL_409_CODES:
        return PendingOpError(str(exc), status_code=409, code=exc.code)
    if exc.code == "INVALID_ARGUMENT":
        return PendingOpError(str(exc), status_code=400, code="INVALID_ARGUMENT")
    if exc.code in _TERMINAL_503_CODES:
        return PendingOpError(str(exc), status_code=503, code=exc.code)
    return None


# ---------------------------------------------------------------------------
# PendingOpRunner
# ---------------------------------------------------------------------------


class PendingOpRunner:
    """Executes and reconciles two-phase MCP-backed portal operations (docs/demo-portal.md, "Two-phase writes")."""

    def __init__(
        self,
        db: Any,
        mcp: SyncMCPClient,
        *,
        lease_seconds: float = DEFAULT_LEASE_SECONDS,
        commit_retries: int = 3,
        max_restages: int = 2,
        join_timeout_s: float = 5.0,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if float(lease_seconds) <= 0:
            raise ValueError("lease_seconds must be positive")
        if commit_retries < 0:
            raise ValueError("commit_retries must be non-negative")
        if max_restages < 0:
            raise ValueError("max_restages must be non-negative")
        if float(join_timeout_s) < 0:
            raise ValueError("join_timeout_s must be non-negative")
        self.db = db
        self.mcp = mcp
        self.lease_seconds = float(lease_seconds)
        self.commit_retries = int(commit_retries)
        self.max_restages = int(max_restages)
        self.join_timeout_s = float(join_timeout_s)
        self._sleep = sleep_fn

    def execute(
        self,
        handler: OpHandler,
        reserve_fn: Callable[[Any, datetime.datetime], ReserveResult],
    ) -> OpOutcome:
        """Reserve an operation (or return idempotent hit / join in-flight) and drive it."""
        join_deadline: float | None = None
        missing_join_op_id: str | None = None

        while True:

            def _reserve_txn(txn: Any) -> ReserveResult:
                now = _db_now(txn)
                res = reserve_fn(txn, now)
                if res.op is not None:
                    write_reserved_op_in_txn(
                        txn,
                        res.op,
                        now=now,
                        lease_seconds=self.lease_seconds,
                    )
                return res

            result = self.db.run_in_transaction(_reserve_txn)
            if result.already_done is not None:
                status_code, body = result.already_done
                return OpOutcome(
                    status_code=int(status_code),
                    response=dict(body),
                    outbox=(),
                    replayed=True,
                )
            if result.op is not None:
                outcome, tag = self._resume_with_tag(
                    handler,
                    result.op.op_id,
                    owned_generation=result.op.lease_generation,
                )
                if tag == "already_done":
                    if result.op.idem_key_hash:
                        replayed = self._lookup_idempotency_snapshot(result.op.idem_key_hash)
                        if replayed is not None:
                            return OpOutcome(
                                status_code=replayed[0],
                                response=replayed[1],
                                outbox=(),
                                replayed=True,
                            )
                    raise PendingOpError(
                        "Operation was finalized or released by another worker",
                        status_code=503,
                        code="OPERATION_IN_PROGRESS",
                        retryable=True,
                    )
                return outcome
            if result.join_op_id is None:
                raise ValueError("ReserveResult must specify op, already_done, or join_op_id")

            if result.join_op_id == missing_join_op_id:
                raise PendingOpError(
                    f"Idempotency reservation points to missing operation {result.join_op_id}",
                    status_code=503,
                    code="AMBIGUOUS_COMMIT",
                )

            if join_deadline is None:
                join_deadline = time.monotonic() + self.join_timeout_s
            outcome, op_missing = self._wait_or_takeover(handler, result.join_op_id, join_deadline)
            if outcome is not None:
                return outcome
            if op_missing:
                missing_join_op_id = result.join_op_id
            # Joined op vanished; loop back to re-run reserve_fn uniformly.

    def resume(
        self,
        handler: OpHandler,
        op_id: str,
        *,
        owned_generation: int | None = None,
    ) -> OpOutcome:
        """Resume an already-reserved operation through commit and finalization."""
        outcome, _tag = self._resume_with_tag(handler, op_id, owned_generation=owned_generation)
        return outcome

    def reconcile_batch(
        self,
        handlers: Mapping[str, OpHandler],
        *,
        limit: int = 20,
    ) -> ReconcileOpsResult:
        """Recover up to ``limit`` actionable expired operations outside the sweep txn."""
        target = int(limit)
        if target <= 0:
            return ReconcileOpsResult()

        page_size = max(50, target * 2)
        max_scan = max(200, target * 20)
        after_key: str | None = None

        scanned = 0
        attempted = 0
        finalized = 0
        retried = 0
        released = 0
        needs_investigation = 0
        skipped_active_lease = 0
        outbox: list[Any] = []

        while attempted < target and scanned < max_scan:
            fetch_limit = min(page_size, max_scan - scanned)
            with self.db.snapshot(multi_use=True) as snap:
                now = _db_now(snap)
                if after_key is None:
                    rows = list(
                        snap.execute_sql(
                            f"SELECT Key, Value FROM {PORTAL_META_TABLE} "
                            "WHERE STARTS_WITH(Key, 'op:') ORDER BY Key LIMIT @lim",
                            params={"lim": fetch_limit},
                            param_types={"lim": param_types.INT64},
                        )
                    )
                else:
                    rows = list(
                        snap.execute_sql(
                            f"SELECT Key, Value FROM {PORTAL_META_TABLE} "
                            "WHERE STARTS_WITH(Key, 'op:') AND Key > @after "
                            "ORDER BY Key LIMIT @lim",
                            params={"after": after_key, "lim": fetch_limit},
                            param_types={
                                "after": param_types.STRING,
                                "lim": param_types.INT64,
                            },
                        )
                    )
            if not rows:
                break

            for raw_key, raw_val in rows:
                after_key = str(raw_key)
                if attempted >= target or scanned >= max_scan:
                    break
                scanned += 1
                parsed = _decode_json_obj(raw_val)
                if not isinstance(parsed, Mapping):
                    needs_investigation += 1
                    continue
                op = PendingOp.from_dict(parsed)
                if op.state == STATE_NEEDS_INVESTIGATION:
                    needs_investigation += 1
                    continue
                if op.lease_expires_at and parse_timestamp_rfc3339(op.lease_expires_at) > now:
                    skipped_active_lease += 1
                    continue
                handler = handlers.get(op.op_type)
                if handler is None:
                    needs_investigation += 1
                    continue

                attempted += 1
                try:
                    outcome, tag = self._resume_with_tag(handler, op.op_id, owned_generation=None)
                except PendingOpError as exc:
                    if exc.code == "AMBIGUOUS_COMMIT":
                        needs_investigation += 1
                    elif exc.code == "OPERATION_IN_PROGRESS":
                        skipped_active_lease += 1
                        attempted -= 1
                    elif exc.retryable:
                        retried += 1
                    else:
                        current = self._load_op_snapshot(op.op_id)
                        if current is None:
                            released += 1
                        elif current.state == STATE_NEEDS_INVESTIGATION:
                            needs_investigation += 1
                        else:
                            skipped_active_lease += 1
                    continue
                except Exception:  # noqa: BLE001
                    current = self._load_op_snapshot(op.op_id)
                    if current is not None and current.state == STATE_NEEDS_INVESTIGATION:
                        needs_investigation += 1
                    elif current is None:
                        released += 1
                    else:
                        retried += 1
                    continue

                if tag == "finalized":
                    finalized += 1
                    outbox.extend(outcome.outbox)
                elif tag == "released":
                    released += 1
                elif tag == "skipped_active_lease":
                    skipped_active_lease += 1
                    attempted -= 1

            if len(rows) < fetch_limit:
                break

        return ReconcileOpsResult(
            scanned=scanned,
            finalized=finalized,
            retried=retried,
            released=released,
            needs_investigation=needs_investigation,
            skipped_active_lease=skipped_active_lease,
            outbox=tuple(outbox),
        )

    # ------------------------------------------------------------------
    # Internal coordination helpers
    # ------------------------------------------------------------------

    def _wait_or_takeover(
        self,
        handler: OpHandler,
        join_op_id: str,
        deadline: float,
    ) -> tuple[OpOutcome | None, bool]:
        while True:
            with self.db.snapshot(multi_use=True) as snap:
                now = _db_now(snap)
                raw = get_meta_json(snap, op_meta_key(join_op_id))
            if raw is None:
                return None, True
            existing = PendingOp.from_dict(raw)
            if existing.state == STATE_NEEDS_INVESTIGATION:
                raise PendingOpError(
                    existing.last_error or "Operation requires investigation",
                    status_code=503,
                    code="AMBIGUOUS_COMMIT",
                )
            expired = (
                not existing.lease_expires_at
                or parse_timestamp_rfc3339(existing.lease_expires_at) <= now
            )
            if expired:
                try:
                    outcome, tag = self._resume_with_tag(
                        handler,
                        existing.op_id,
                        owned_generation=None,
                    )
                except PendingOpError as exc:
                    if exc.code == "OPERATION_IN_PROGRESS":
                        pass
                    else:
                        raise
                else:
                    if tag == "already_done":
                        return None, True
                    if tag != "skipped_active_lease":
                        return outcome, False

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise PendingOpError(
                    "Operation with this Idempotency-Key is currently in progress",
                    status_code=503,
                    code="OPERATION_IN_PROGRESS",
                    retryable=True,
                )
            self._sleep(min(0.1, remaining))

    def _load_op_snapshot(self, op_id: str) -> PendingOp | None:
        with self.db.snapshot() as snap:
            raw = get_meta_json(snap, op_meta_key(op_id))
        return PendingOp.from_dict(raw) if raw is not None else None

    def _lookup_idempotency_snapshot(self, key_hash: str) -> tuple[int, dict[str, Any]] | None:
        with self.db.snapshot() as snap:
            rows = list(
                snap.execute_sql(
                    f"SELECT StatusCode, ResponseJson FROM {PORTAL_IDEMPOTENCY_TABLE} "
                    "WHERE KeyHash = @kh",
                    params={"kh": key_hash},
                    param_types={"kh": param_types.STRING},
                )
            )
        if not rows:
            return None
        body, _fp = unpack_idem_response(rows[0][1])
        return int(rows[0][0]), body

    def _acquire_or_load(self, op_id: str, *, owned_generation: int | None) -> PendingOp:
        if owned_generation is not None:
            op = self._load_op_snapshot(op_id)
            if op is None:
                raise _OpMissingError()
            if op.lease_generation != owned_generation:
                raise _LeaseLostError()
            return op

        def _txn(txn: Any) -> PendingOp:
            now = _db_now(txn)
            raw = get_meta_json(txn, op_meta_key(op_id))
            if raw is None:
                raise _OpMissingError()
            cur = PendingOp.from_dict(raw)
            if cur.state == STATE_NEEDS_INVESTIGATION:
                raise PendingOpError(
                    cur.last_error or "Operation requires investigation",
                    status_code=503,
                    code="AMBIGUOUS_COMMIT",
                )
            if cur.lease_expires_at and parse_timestamp_rfc3339(cur.lease_expires_at) > now:
                raise _LeaseActiveError()
            now_iso = format_timestamp_rfc3339_utc(now)
            cur.lease_generation += 1
            cur.updated_at = now_iso
            cur.lease_expires_at = format_timestamp_rfc3339_utc(
                now + datetime.timedelta(seconds=self.lease_seconds)
            )
            write_meta_json_in_txn(txn, op_meta_key(cur.op_id), cur.to_dict())
            return cur

        return self.db.run_in_transaction(_txn)

    def _resume_with_tag(
        self,
        handler: OpHandler,
        op_id: str,
        *,
        owned_generation: int | None,
    ) -> tuple[OpOutcome, str]:
        try:
            op = self._acquire_or_load(op_id, owned_generation=owned_generation)
        except _OpMissingError:
            return OpOutcome(200, {}, (), replayed=True), "already_done"
        except _LeaseActiveError:
            raise PendingOpError(
                "Operation lease is still active",
                status_code=503,
                code="OPERATION_IN_PROGRESS",
                retryable=True,
            ) from None
        except _LeaseLostError:
            raise PendingOpError(
                "Operation lease was superseded",
                status_code=503,
                code="OPERATION_IN_PROGRESS",
                retryable=True,
            ) from None

        while True:
            if op.state == STATE_NEEDS_INVESTIGATION:
                raise PendingOpError(
                    op.last_error or "Operation requires investigation",
                    status_code=503,
                    code="AMBIGUOUS_COMMIT",
                )

            if op.batch_index >= op.batch_count:
                return self._finalize_op(handler, op)

            if op.state == STATE_RESERVED:
                op, cancelled = self._transition_reserved_to_staging(handler, op)
                if cancelled:
                    return OpOutcome(200, {"cancelled": True}, (), replayed=False), "released"
                op, committed_info = self._stage_and_mark_ready(handler, op)
                if committed_info is not None:
                    step_id, commit_ts = committed_info
                    op, outcome = self._advance_after_commit(handler, op, step_id, commit_ts)
                    if outcome is not None:
                        return outcome
                continue

            if op.state == STATE_STAGING:
                op, committed_info = self._recover_interrupted_staging(op)
                if committed_info is not None:
                    step_id, commit_ts = committed_info
                    op, outcome = self._advance_after_commit(handler, op, step_id, commit_ts)
                    if outcome is not None:
                        return outcome
                continue

            if op.state == STATE_READY:
                action, payload = self._commit_ready_batch(handler, op)
                if action == "COMMITTED":
                    step_id, commit_ts = payload
                    op, outcome = self._advance_after_commit(handler, op, step_id, commit_ts)
                    if outcome is not None:
                        return outcome
                elif action == "RESTAGED":
                    op = payload
                continue

            self._mark_needs_investigation(op, f"Unknown pending op state: {op.state!r}")
            raise PendingOpError(
                f"Unknown pending op state: {op.state!r}",
                status_code=503,
                code="AMBIGUOUS_COMMIT",
            )

    def _fenced_update(
        self,
        op: PendingOp,
        mutate_fn: Callable[[PendingOp, datetime_helpers.DatetimeWithNanoseconds], None],
        *,
        expected_states: tuple[str, ...] | None = None,
    ) -> PendingOp:
        def _txn(txn: Any) -> PendingOp:
            now = _db_now(txn)
            raw = get_meta_json(txn, op_meta_key(op.op_id))
            if raw is None:
                raise _OpMissingError()
            cur = PendingOp.from_dict(raw)
            if cur.lease_generation != op.lease_generation:
                raise _LeaseLostError()
            if expected_states is not None and cur.state not in expected_states:
                raise _LeaseLostError()
            mutate_fn(cur, now)
            now_iso = format_timestamp_rfc3339_utc(now)
            cur.updated_at = now_iso
            cur.lease_expires_at = format_timestamp_rfc3339_utc(
                now + datetime.timedelta(seconds=self.lease_seconds)
            )
            write_meta_json_in_txn(txn, op_meta_key(cur.op_id), cur.to_dict())
            return cur

        try:
            return self.db.run_in_transaction(_txn)
        except (_OpMissingError, _LeaseLostError):
            raise PendingOpError(
                "Operation lease was superseded",
                status_code=503,
                code="OPERATION_IN_PROGRESS",
                retryable=True,
            ) from None

    def _mark_needs_investigation(self, op: PendingOp, reason: str) -> None:
        def _mutate(cur: PendingOp, _now: Any) -> None:
            cur.state = STATE_NEEDS_INVESTIGATION
            cur.last_error = reason[:1024]

        with contextlib.suppress(PendingOpError):
            self._fenced_update(op, _mutate)

    def _release_on_terminal(
        self,
        handler: OpHandler,
        op: PendingOp,
        error: BaseException,
    ) -> None:
        if op.committed_batches:
            self._mark_needs_investigation(
                op,
                f"Terminal failure after {len(op.committed_batches)} committed batch(es): {error}",
            )
            raise PendingOpError(
                f"Terminal failure after partial batch commit: {error}",
                status_code=503,
                code="AMBIGUOUS_COMMIT",
            )

        def _txn(txn: Any) -> None:
            raw = get_meta_json(txn, op_meta_key(op.op_id))
            if raw is None:
                return
            cur = PendingOp.from_dict(raw)
            if cur.lease_generation != op.lease_generation:
                raise _LeaseLostError()
            handler.on_terminal_in_txn(txn, cur, error)
            _delete_op_and_locks_in_txn(txn, cur)

        with contextlib.suppress(_LeaseLostError):
            self.db.run_in_transaction(_txn)

    def _transition_reserved_to_staging(
        self,
        handler: OpHandler,
        op: PendingOp,
    ) -> tuple[PendingOp, bool]:
        cancelled_flag = False
        cancel_err = PendingOpError(
            "Operation cancelled before staging",
            status_code=409,
            code="OPERATION_CANCELLED",
        )

        def _txn(txn: Any) -> PendingOp | None:
            nonlocal cancelled_flag
            cancelled_flag = False
            now = _db_now(txn)
            raw = get_meta_json(txn, op_meta_key(op.op_id))
            if raw is None:
                raise _OpMissingError()
            cur = PendingOp.from_dict(raw)
            if cur.lease_generation != op.lease_generation or cur.state != STATE_RESERVED:
                raise _LeaseLostError()
            if not cur.committed_batches and handler.is_cancelled_in_txn(txn, cur):
                handler.on_terminal_in_txn(txn, cur, cancel_err)
                _delete_op_and_locks_in_txn(txn, cur)
                cancelled_flag = True
                return None

            spec = handler.batch_spec(cur)
            _assert_max_len(spec.run_id, MAX_RUN_ID_LEN, "BatchSpec.run_id")
            now_iso = format_timestamp_rfc3339_utc(now)
            cur.state = STATE_STAGING
            cur.agent_id = spec.agent_id
            cur.kind = spec.kind
            cur.batch_run_id = spec.run_id
            cur.turn_id = None
            cur.staged_handoffs = []
            cur.expected_writes = []
            cur.stage_data = {}
            cur.updated_at = now_iso
            cur.lease_expires_at = format_timestamp_rfc3339_utc(
                now + datetime.timedelta(seconds=self.lease_seconds)
            )
            write_meta_json_in_txn(txn, op_meta_key(cur.op_id), cur.to_dict())
            return cur

        try:
            updated = self.db.run_in_transaction(_txn)
        except (_OpMissingError, _LeaseLostError):
            raise PendingOpError(
                "Operation lease was superseded",
                status_code=503,
                code="OPERATION_IN_PROGRESS",
                retryable=True,
            ) from None
        if cancelled_flag or updated is None:
            return op, True
        return updated, False

    def _stage_and_mark_ready(
        self,
        handler: OpHandler,
        op: PendingOp,
    ) -> tuple[PendingOp, tuple[str, str] | None]:
        try:
            meta = self.mcp.begin_turn(
                agent_id=op.agent_id,
                run_id=op.batch_run_id,
                kind=op.kind,
            )
        except MCPClientError as exc:
            self._handle_stage_mcp_error(handler, op, turn_id=None, exc=exc)

        turn_id = str(meta["turn_id"])
        turn_seq = int(meta["turn_seq"])
        if turn_seq > 0:
            with contextlib.suppress(Exception):
                self.mcp.abort_turn(turn_id)
            verify = self._verify_batch_commit(op, check_turn_id=None)
            if verify.committed and verify.matched:
                assert verify.step_id is not None and verify.commit_ts is not None
                return op, (verify.step_id, verify.commit_ts)
            reason = (
                f"begin_turn returned turn_seq={turn_seq} for ({op.agent_id}, {op.batch_run_id}) "
                "and TurnSeq=0 verification failed"
            )
            self._mark_needs_investigation(op, reason)
            raise PendingOpError(reason, status_code=503, code="AMBIGUOUS_COMMIT")

        # Persist turn_id immediately before staging any writes or handoffs.
        def _set_turn(cur: PendingOp, _now: Any) -> None:
            cur.turn_id = turn_id

        try:
            op = self._fenced_update(op, _set_turn, expected_states=(STATE_STAGING,))
        except PendingOpError:
            with contextlib.suppress(Exception):
                self.mcp.abort_turn(turn_id)
            raise

        try:
            staged = handler.stage_batch(self.mcp, op, turn_id)
        except TerminalOpError as exc:
            with contextlib.suppress(Exception):
                self.mcp.abort_turn(turn_id)
            if op.committed_batches:
                self._mark_needs_investigation(
                    op,
                    f"Terminal domain error after partial commit: {exc.cause}",
                )
            else:
                self._release_on_terminal(handler, op, exc.cause)
            raise exc.cause from None
        except MCPClientError as exc:
            self._handle_stage_mcp_error(handler, op, turn_id=turn_id, exc=exc)

        handoff_ids = [str(h) for h in staged.handoff_ids]
        expected_writes = [(str(t), str(rk), str(o)) for t, rk, o in staged.expected_writes]
        stage_data = dict(staged.stage_data)

        def _mark_ready(cur: PendingOp, _now: Any) -> None:
            if cur.turn_id != turn_id:
                raise _LeaseLostError()
            cur.state = STATE_READY
            cur.staged_handoffs = list(handoff_ids)
            cur.expected_writes = list(expected_writes)
            cur.stage_data = dict(stage_data)
            cur.last_staged_handoffs = list(handoff_ids)
            cur.last_expected_writes = list(expected_writes)
            cur.last_stage_data = dict(stage_data)
            cur.last_error = None

        try:
            op = self._fenced_update(op, _mark_ready, expected_states=(STATE_STAGING,))
        except PendingOpError:
            with contextlib.suppress(Exception):
                self.mcp.abort_turn(turn_id)
            raise
        return op, None

    def _handle_stage_mcp_error(
        self,
        handler: OpHandler,
        op: PendingOp,
        *,
        turn_id: str | None,
        exc: MCPClientError,
    ) -> NoReturn:
        terminal = _classify_terminal_mcp_error(exc)
        if terminal is not None:
            if turn_id is not None and not isinstance(
                exc, (MCPQuarantinedError, MCPHandoffConsumedError)
            ):
                with contextlib.suppress(Exception):
                    self.mcp.abort_turn(turn_id)
            self._release_on_terminal(handler, op, terminal)
            raise terminal from exc

        # Retryable or ambiguous staging failure: never re-send on a partial turn.
        can_reset = turn_id is None
        if turn_id is not None:
            with contextlib.suppress(Exception):
                self.mcp.abort_turn(turn_id)
            status, open_unexpired = self._check_pending_turn_pk(turn_id)
            can_reset = status is None or (status == "OPEN" and not open_unexpired)

        if can_reset:

            def _reset(cur: PendingOp, _now: Any) -> None:
                cur.state = STATE_RESERVED
                cur.turn_id = None
                cur.staged_handoffs = []
                cur.expected_writes = []
                cur.stage_data = {}
                cur.last_error = str(exc)[:1024]

            with contextlib.suppress(PendingOpError):
                self._fenced_update(op, _reset, expected_states=(STATE_STAGING,))
        else:

            def _keep(cur: PendingOp, _now: Any) -> None:
                cur.last_error = str(exc)[:1024]

            with contextlib.suppress(PendingOpError):
                self._fenced_update(op, _keep, expected_states=(STATE_STAGING,))

        raise PendingOpError(
            f"Staging did not complete: {exc}",
            status_code=503,
            code="STAGE_PENDING",
            retryable=True,
        ) from exc

    def _recover_interrupted_staging(
        self,
        op: PendingOp,
    ) -> tuple[PendingOp, tuple[str, str] | None]:
        if op.turn_id is not None:
            status, open_unexpired = self._check_pending_turn_pk(op.turn_id)
            if status == "OPEN" and open_unexpired:
                with contextlib.suppress(Exception):
                    self.mcp.abort_turn(op.turn_id)
                status, open_unexpired = self._check_pending_turn_pk(op.turn_id)
            if status == "COMMITTED":
                verify = self._verify_batch_commit(op, check_turn_id=None)
                if verify.committed and verify.matched:
                    assert verify.step_id is not None and verify.commit_ts is not None
                    return op, (verify.step_id, verify.commit_ts)
                reason = f"Interrupted staging turn {op.turn_id} committed with mismatched effects"
                self._mark_needs_investigation(op, reason)
                raise PendingOpError(reason, status_code=503, code="AMBIGUOUS_COMMIT")
            if status == "OPEN" and open_unexpired:
                raise PendingOpError(
                    f"Interrupted staging turn {op.turn_id} is still OPEN and unexpired",
                    status_code=503,
                    code="STAGE_PENDING",
                    retryable=True,
                )

        def _reset(cur: PendingOp, _now: Any) -> None:
            cur.state = STATE_RESERVED
            cur.turn_id = None
            cur.staged_handoffs = []
            cur.expected_writes = []
            cur.stage_data = {}

        return self._fenced_update(op, _reset, expected_states=(STATE_STAGING,)), None

    def _commit_ready_batch(
        self,
        handler: OpHandler,
        op: PendingOp,
    ) -> tuple[str, Any]:
        if not op.turn_id:
            self._mark_needs_investigation(op, "READY op missing turn_id")
            raise PendingOpError(
                "READY op missing turn_id",
                status_code=503,
                code="AMBIGUOUS_COMMIT",
            )
        turn_id = op.turn_id

        for attempt in range(self.commit_retries + 1):
            try:
                res = self.mcp.commit_turn(turn_id)
            except MCPClientError as exc:
                if exc.retryable:
                    if attempt < self.commit_retries:
                        self._sleep(0.05 * (attempt + 1))
                        continue

                    def _record(cur: PendingOp, _now: Any, msg: str = str(exc)[:1024]) -> None:
                        cur.last_error = msg

                    with contextlib.suppress(PendingOpError):
                        self._fenced_update(op, _record, expected_states=(STATE_READY,))
                    raise PendingOpError(
                        f"Commit failed transiently: {exc}",
                        status_code=503,
                        code="COMMIT_PENDING",
                        retryable=True,
                    ) from exc

                if exc.code in ("UNKNOWN_TURN", "INTERNAL_ERROR"):
                    return self._recover_ambiguous_commit(
                        op,
                        is_internal_error=(exc.code == "INTERNAL_ERROR"),
                    )

                terminal = _classify_terminal_mcp_error(exc)
                if terminal is not None:
                    if not isinstance(exc, (MCPQuarantinedError, MCPHandoffConsumedError)):
                        with contextlib.suppress(Exception):
                            self.mcp.abort_turn(turn_id)
                    self._release_on_terminal(handler, op, terminal)
                    raise terminal from exc

                return self._recover_ambiguous_commit(op, is_internal_error=True)

            return "COMMITTED", (str(res["step_id"]), str(res["commit_ts"]))

        raise PendingOpError(  # pragma: no cover
            "Commit retries exhausted",
            status_code=503,
            code="COMMIT_PENDING",
            retryable=True,
        )

    def _check_pending_turn_pk(self, turn_id: str) -> tuple[str | None, bool]:
        """Read ``retcon.PendingTurns`` metadata by PK only (never ``State``)."""
        with self.db.snapshot() as snap:
            rows = list(
                snap.execute_sql(
                    "SELECT Status, ExpiresAt, CURRENT_TIMESTAMP() "
                    f"FROM {TABLE_PENDING_TURNS} WHERE TurnId = @tid",
                    params={"tid": turn_id},
                    param_types={"tid": param_types.STRING},
                )
            )
        if not rows:
            return None, False
        status = str(rows[0][0])
        expires_at = normalize_timestamp(rows[0][1])
        now_ts = normalize_timestamp(rows[0][2])
        return status, (status == "OPEN" and expires_at > now_ts)

    def _verify_batch_commit(
        self,
        op: PendingOp,
        *,
        check_turn_id: str | None,
    ) -> _VerifyResult:
        """Verify batch commit state in one strong multi-use snapshot (never reads ``State``)."""
        with self.db.snapshot(multi_use=True) as snap:
            step_rows = list(
                snap.execute_sql(
                    "SELECT StepId, CommitTs "
                    f"FROM {TABLE_AGENT_STEPS}"
                    f"@{{FORCE_INDEX=`{INDEX_AGENT_STEPS_BY_CONVERSATION}`}} "
                    "WHERE AgentId = @agent_id AND RunId = @run_id AND TurnSeq = 0",
                    params={"agent_id": op.agent_id, "run_id": op.batch_run_id},
                    param_types={
                        "agent_id": param_types.STRING,
                        "run_id": param_types.STRING,
                    },
                )
            )
            if step_rows:
                step_id = str(step_rows[0][0])
                commit_ts = format_timestamp_rfc3339_utc(step_rows[0][1])
                rw_rows = list(
                    snap.execute_sql(
                        f"SELECT TableName, RowKey, Op FROM {TABLE_ROW_WRITES} WHERE StepId = @sid",
                        params={"sid": step_id},
                        param_types={"sid": param_types.STRING},
                    )
                )
                ho_rows = list(
                    snap.execute_sql(
                        f"SELECT HandoffId FROM {TABLE_HANDOFFS}"
                        f"@{{FORCE_INDEX=`{INDEX_HANDOFFS_BY_STEP}`}} "
                        "WHERE StepId = @sid",
                        params={"sid": step_id},
                        param_types={"sid": param_types.STRING},
                    )
                )
                observed_writes = {(str(t), str(rk), str(o)) for t, rk, o in rw_rows}
                observed_handoffs = {str(h[0]) for h in ho_rows}

                has_expectations, exp_handoffs, exp_writes, _stage_data = (
                    _effective_batch_expectation(op)
                )
                matched = (
                    has_expectations
                    and observed_writes == set(exp_writes)
                    and observed_handoffs == set(exp_handoffs)
                )
                return _VerifyResult(
                    committed=True,
                    matched=matched,
                    step_id=step_id,
                    commit_ts=commit_ts,
                )

            if check_turn_id is None:
                return _VerifyResult(committed=False, matched=False)

            pt_rows = list(
                snap.execute_sql(
                    "SELECT Status, ExpiresAt, CURRENT_TIMESTAMP() "
                    f"FROM {TABLE_PENDING_TURNS} WHERE TurnId = @tid",
                    params={"tid": check_turn_id},
                    param_types={"tid": param_types.STRING},
                )
            )
            if not pt_rows:
                return _VerifyResult(committed=False, matched=False)
            status = str(pt_rows[0][0])
            expires_at = normalize_timestamp(pt_rows[0][1])
            now_ts = normalize_timestamp(pt_rows[0][2])
            return _VerifyResult(
                committed=False,
                matched=False,
                turn_status=status,
                turn_open_unexpired=(status == "OPEN" and expires_at > now_ts),
            )

    def _recover_ambiguous_commit(
        self,
        op: PendingOp,
        *,
        is_internal_error: bool,
    ) -> tuple[str, Any]:
        verify = self._verify_batch_commit(op, check_turn_id=op.turn_id)
        if verify.committed:
            if verify.matched:
                assert verify.step_id is not None and verify.commit_ts is not None
                return "COMMITTED", (verify.step_id, verify.commit_ts)
            reason = (
                f"TurnSeq=0 step {verify.step_id} for ({op.agent_id}, {op.batch_run_id}) "
                "does not match expected writes/handoffs"
            )
            self._mark_needs_investigation(op, reason)
            raise PendingOpError(reason, status_code=503, code="AMBIGUOUS_COMMIT")

        if verify.turn_open_unexpired and is_internal_error and op.turn_id:
            with contextlib.suppress(Exception):
                self.mcp.abort_turn(op.turn_id)
            verify = self._verify_batch_commit(op, check_turn_id=op.turn_id)
            if verify.committed:
                if verify.matched:
                    assert verify.step_id is not None and verify.commit_ts is not None
                    return "COMMITTED", (verify.step_id, verify.commit_ts)
                reason = f"TurnSeq=0 step {verify.step_id} mismatched after abort check"
                self._mark_needs_investigation(op, reason)
                raise PendingOpError(reason, status_code=503, code="AMBIGUOUS_COMMIT")

        if verify.turn_open_unexpired or verify.turn_status == "COMMITTED":
            reason = (
                f"Ambiguous commit for turn {op.turn_id}: "
                f"status={verify.turn_status}, open_unexpired={verify.turn_open_unexpired}"
            )
            self._mark_needs_investigation(op, reason)
            raise PendingOpError(reason, status_code=503, code="AMBIGUOUS_COMMIT")

        if op.restage_count >= self.max_restages:
            reason = f"Exceeded max_restages ({self.max_restages}) after ambiguous commit"
            self._mark_needs_investigation(op, reason)
            raise PendingOpError(reason, status_code=503, code="AMBIGUOUS_COMMIT")

        def _restage(cur: PendingOp, _now: Any) -> None:
            cur.state = STATE_RESERVED
            cur.restage_count += 1
            cur.turn_id = None
            cur.staged_handoffs = []
            cur.expected_writes = []
            cur.stage_data = {}

        updated = self._fenced_update(op, _restage, expected_states=(STATE_READY,))
        return "RESTAGED", updated

    def _advance_after_commit(
        self,
        handler: OpHandler,
        op: PendingOp,
        step_id: str,
        commit_ts: str,
    ) -> tuple[PendingOp, tuple[OpOutcome, str] | None]:
        _has_exp, handoff_ids, _exp_writes, stage_data = _effective_batch_expectation(op)
        entry = {
            "batch_index": op.batch_index,
            "agent_id": op.agent_id,
            "kind": op.kind,
            "run_id": op.batch_run_id,
            "turn_id": op.turn_id,
            "step_id": step_id,
            "commit_ts": commit_ts,
            "handoff_ids": handoff_ids,
            "stage_data": stage_data,
        }
        next_index = op.batch_index + 1
        next_committed = [*op.committed_batches, entry]

        if next_index >= op.batch_count:
            op_for_finalize = PendingOp.from_dict(op.to_dict())
            op_for_finalize.committed_batches = next_committed
            op_for_finalize.batch_index = next_index
            op_for_finalize.turn_id = None
            op_for_finalize.staged_handoffs = []
            op_for_finalize.expected_writes = []
            op_for_finalize.stage_data = {}
            op_for_finalize.last_staged_handoffs = []
            op_for_finalize.last_expected_writes = []
            op_for_finalize.last_stage_data = {}
            op_for_finalize.restage_count = 0
            op_for_finalize.last_error = None
            return op_for_finalize, self._finalize_op(handler, op_for_finalize)

        def _checkpoint(cur: PendingOp, _now: Any) -> None:
            cur.committed_batches = [*cur.committed_batches, dict(entry)]
            cur.batch_index = next_index
            cur.state = STATE_RESERVED
            cur.turn_id = None
            cur.staged_handoffs = []
            cur.expected_writes = []
            cur.stage_data = {}
            cur.last_staged_handoffs = []
            cur.last_expected_writes = []
            cur.last_stage_data = {}
            cur.restage_count = 0
            cur.last_error = None

        updated = self._fenced_update(op, _checkpoint)
        return updated, None

    def _finalize_op(self, handler: OpHandler, op: PendingOp) -> tuple[OpOutcome, str]:
        def _txn(txn: Any) -> FinalizeResult:
            raw = get_meta_json(txn, op_meta_key(op.op_id))
            if raw is None:
                raise _OpMissingError()
            cur = PendingOp.from_dict(raw)
            if cur.lease_generation != op.lease_generation:
                raise _LeaseLostError()
            fin = handler.finalize_in_txn(txn, op)
            if cur.idem_key_hash:
                write_idempotency_in_txn(
                    txn,
                    key_hash=cur.idem_key_hash,
                    route=cur.route or "",
                    actor=cur.actor or "",
                    status_code=fin.status_code,
                    response=fin.response,
                    fingerprint=cur.fingerprint,
                )
            _delete_op_and_locks_in_txn(txn, cur)
            return fin

        try:
            fin = self.db.run_in_transaction(_txn)
        except _OpMissingError:
            return OpOutcome(200, {}, (), replayed=True), "already_done"
        except _LeaseLostError:
            raise PendingOpError(
                "Operation lease was superseded",
                status_code=503,
                code="OPERATION_IN_PROGRESS",
                retryable=True,
            ) from None
        return (
            OpOutcome(
                status_code=int(fin.status_code),
                response=dict(fin.response),
                outbox=tuple(fin.outbox),
                replayed=False,
            ),
            "finalized",
        )
