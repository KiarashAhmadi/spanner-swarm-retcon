"""Shared constants, public dataclasses, and internal lineage record types."""

from __future__ import annotations

import datetime
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from google.api_core import datetime_helpers

# Core namespace, tracking modes, and schema-qualified object names (M6.1)
SCHEMA_RETCON = "retcon"
SYSTEM_SCHEMAS = frozenset({"INFORMATION_SCHEMA", "SPANNER_SYS", SCHEMA_RETCON})

TRACKING_MODE_INLINE = "INLINE"
TRACKING_MODE_SIDECAR = "SIDECAR"
VALID_TRACKING_MODES = frozenset({TRACKING_MODE_INLINE, TRACKING_MODE_SIDECAR})

# Core tables (retcon named schema)
TABLE_AGENT_STEPS = f"{SCHEMA_RETCON}.AgentSteps"
TABLE_ROW_WRITES = f"{SCHEMA_RETCON}.RowWrites"
TABLE_STEP_INPUTS = f"{SCHEMA_RETCON}.StepInputs"
TABLE_STEP_SCOPES = f"{SCHEMA_RETCON}.StepScopes"
TABLE_HANDOFFS = f"{SCHEMA_RETCON}.Handoffs"
TABLE_ESCROW_POLICIES = f"{SCHEMA_RETCON}.EscrowPolicies"
TABLE_ACTIONS = f"{SCHEMA_RETCON}.Actions"
TABLE_INCIDENTS = f"{SCHEMA_RETCON}.Incidents"
TABLE_QUARANTINED_ROWS = f"{SCHEMA_RETCON}.QuarantinedRows"
TABLE_REVIEW_ITEMS = f"{SCHEMA_RETCON}.ReviewItems"
TABLE_DRIFT_EVENTS = f"{SCHEMA_RETCON}.DriftEvents"
TABLE_STREAM_PARTITIONS = f"{SCHEMA_RETCON}.StreamPartitions"
TABLE_TRACKED_TABLES = f"{SCHEMA_RETCON}.TrackedTables"
TABLE_ROW_HEADS = f"{SCHEMA_RETCON}.RowHeads"
TABLE_TABLE_POLICIES = f"{SCHEMA_RETCON}.TablePolicies"
TABLE_DRIFT_RULES = f"{SCHEMA_RETCON}.DriftRules"
TABLE_ALERTS = f"{SCHEMA_RETCON}.Alerts"
TABLE_GUARD_RULES = f"{SCHEMA_RETCON}.GuardRules"
TABLE_GUARD_TRIGGERS = f"{SCHEMA_RETCON}.GuardTriggers"
TABLE_PENDING_TURNS = f"{SCHEMA_RETCON}.PendingTurns"
TABLE_NAMED_QUERIES = f"{SCHEMA_RETCON}.NamedQueries"

# Per-table recovery policies (retcon.TablePolicies.Policy, M7.1)
POLICY_MVCC_RESTORE = "MVCC_RESTORE"
POLICY_APPEND_REVERSAL = "APPEND_REVERSAL"
POLICY_DELTA_RECONCILE = "DELTA_RECONCILE"
POLICY_REVIEW_ALWAYS = "REVIEW_ALWAYS"
POLICY_READ_ONLY_TRACKED = "READ_ONLY_TRACKED"
VALID_POLICIES = frozenset(
    {
        POLICY_MVCC_RESTORE,
        POLICY_APPEND_REVERSAL,
        POLICY_DELTA_RECONCILE,
        POLICY_REVIEW_ALWAYS,
        POLICY_READ_ONLY_TRACKED,
    }
)

# Core secondary indexes (retcon named schema)
INDEX_AGENT_STEPS_BY_CONVERSATION = f"{SCHEMA_RETCON}.AgentStepsByConversation"
INDEX_AGENT_STEPS_BY_INCIDENT = f"{SCHEMA_RETCON}.AgentStepsByIncident"
INDEX_ROW_WRITES_BY_ROW = f"{SCHEMA_RETCON}.RowWritesByRow"
INDEX_STEP_INPUTS_BY_ROW = f"{SCHEMA_RETCON}.StepInputsByRow"
INDEX_STEP_INPUTS_BY_STEP = f"{SCHEMA_RETCON}.StepInputsByStep"
INDEX_HANDOFFS_BY_STEP = f"{SCHEMA_RETCON}.HandoffsByStep"
INDEX_HANDOFFS_BY_CONSUMER = f"{SCHEMA_RETCON}.HandoffsByConsumer"
INDEX_HANDOFFS_BY_REPLAY_OF = f"{SCHEMA_RETCON}.HandoffsByReplayOf"
INDEX_ACTIONS_BY_STEP = f"{SCHEMA_RETCON}.ActionsByStep"
INDEX_ACTIONS_BY_STATUS = f"{SCHEMA_RETCON}.ActionsByStatus"
INDEX_INCIDENTS_BY_STEP = f"{SCHEMA_RETCON}.IncidentsByStep"
INDEX_QUARANTINED_ROWS_BY_INCIDENT = f"{SCHEMA_RETCON}.QuarantinedRowsByIncident"

# Core property graph (retcon named schema)
GRAPH_RETCON = f"{SCHEMA_RETCON}.RetconGraph"

# Core queues and TVFs (top-level non-interleaved; Spanner does not support queues in named schemas)
QUEUE_HANDOFF = "retcon_HandoffQueue"
QUEUE_ACTION = "retcon_ActionQueue"
TVF_RECEIVE_HANDOFF_QUEUE = f"RECEIVE_{QUEUE_HANDOFF}"
TVF_RECEIVE_ACTION_QUEUE = f"RECEIVE_{QUEUE_ACTION}"

# Core change stream and TVF (top-level; Spanner does not support change streams in named schemas)
DEFAULT_CHANGE_STREAM = "RetconChanges"
TVF_READ_CHANGE_STREAM = f"READ_{DEFAULT_CHANGE_STREAM}"

# Step kinds (retcon.AgentSteps.Kind)
KIND_AGENT = "AGENT"
KIND_HUMAN = "HUMAN"
KIND_RETCON = "RETCON"
KIND_IMPORT = "IMPORT"
VALID_STEP_KINDS = frozenset({KIND_AGENT, KIND_HUMAN, KIND_RETCON, KIND_IMPORT})

# Step statuses (retcon.AgentSteps.Status)
STATUS_CLEAN = "CLEAN"
STATUS_QUARANTINED = "QUARANTINED"

# retcon.StepInputs.Kind
INPUT_READ = "READ"
INPUT_TURN = "TURN"
INPUT_HANDOFF = "HANDOFF"

# retcon.StepScopes.Kind
SCOPE_GET = "GET"
SCOPE_QUERY = "QUERY"
SCOPE_AGGREGATE = "AGGREGATE"
SCOPE_VECTOR = "VECTOR"
SCOPE_SQL = "SQL"

# retcon.RowWrites.Op
OP_INSERT = "INSERT"
OP_UPDATE = "UPDATE"
OP_DELETE = "DELETE"

# retcon.Handoffs.Status
HANDOFF_QUEUED = "QUEUED"
HANDOFF_CONSUMED = "CONSUMED"
HANDOFF_CANCELLED = "CANCELLED"

# retcon.Actions.Status
ACTION_PENDING = "PENDING"
ACTION_SENDING = "SENDING"
ACTION_SENT = "SENT"
ACTION_CANCELLED = "CANCELLED"
ACTION_COMPENSATION_REQUIRED = "COMPENSATION_REQUIRED"

# Business-table tracking columns (docs/contracts.md §2)
RETCON_STEP_ID_COL = "RetconStepId"
RETCON_COMMIT_TS_COL = "RetconCommitTs"
TRACKING_COLUMNS = frozenset({RETCON_STEP_ID_COL, RETCON_COMMIT_TS_COL})

# Sentinel source step ID for rows without a RetconStepId (docs/contracts.md §3)
UNTRACKED_STEP_ID = "untracked"

# Default escrow hold window in seconds for unknown action types (docs/contracts.md §12)
DEFAULT_HOLD_SECONDS = 900

# Row limit for local aggregate computation (docs/contracts.md §12)
AGGREGATE_ROW_LIMIT = 1000


_RFC3339_RE = re.compile(
    r"^(?P<year>\d{4})-(?P<month>\d{2})-(?P<day>\d{2})"
    r"[Tt]"
    r"(?P<hour>\d{2}):(?P<minute>\d{2}):(?P<second>\d{2})"
    r"(?:\.(?P<frac>\d{1,9}))?"
    r"(?P<tz>[Zz]|[+-]\d{2}:\d{2})$"
)
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def normalize_timestamp(ts: datetime.datetime) -> datetime_helpers.DatetimeWithNanoseconds:
    """Convert any datetime/proto timestamp to a UTC google.api_core DatetimeWithNanoseconds.

    google-cloud-spanner's value encoder only preserves nanosecond precision for
    google.api_core.datetime_helpers.DatetimeWithNanoseconds (not proto-plus's subclass).
    Normalizing here also avoids DatetimeWithNanoseconds.astimezone() resetting .nanosecond to 0.
    """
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
    """Format a datetime as UTC RFC3339Nano with 'Z' and no trailing fractional zeros or dot."""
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
    """Parse an RFC 3339 timestamp string (Z or ±HH:MM, up to 9 fractional digits) to UTC."""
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


def format_date_iso(value: datetime.date) -> str:
    """Format a date as zero-padded ISO 8601 YYYY-MM-DD."""
    return f"{value.year:04d}-{value.month:02d}-{value.day:02d}"


def parse_date_iso(value: str) -> datetime.date:
    """Parse a strict ISO 8601 YYYY-MM-DD date string."""
    if not _ISO_DATE_RE.match(value):
        raise ValueError(f"Invalid ISO 8601 DATE (expected YYYY-MM-DD): {value!r}")
    return datetime.date.fromisoformat(value)


@dataclass(frozen=True)
class RowSource:
    """Describes how a business table's keys and step column appear in turn.sql() results."""

    table: str
    key: Sequence[str]
    step: str | None = RETCON_STEP_ID_COL

    def __post_init__(self) -> None:
        if not self.table:
            raise ValueError("RowSource.table must be non-empty")
        if isinstance(self.key, str):
            object.__setattr__(self, "key", (self.key,))
        else:
            object.__setattr__(self, "key", tuple(self.key))
        if not self.key:
            raise ValueError("RowSource.key must contain at least one column name")
        if self.step is not None and not self.step:
            raise ValueError("RowSource.step must be non-empty when provided")


@dataclass(frozen=True)
class CommitResult:
    """Result returned by turn.commit()."""

    step_id: str
    commit_ts: datetime.datetime


@dataclass(frozen=True)
class Handoff:
    """A handoff message sent by an agent turn via retcon.Handoffs + retcon_HandoffQueue."""

    handoff_id: str
    step_id: str
    to_agent: str
    payload: Any
    status: str = HANDOFF_QUEUED
    created_at: datetime.datetime | None = None
    replay_of: str | None = None


@dataclass(frozen=True)
class ReadRecord:
    """Lineage record for a single row read in a turn (IDs and timestamp only; I10)."""

    table: str
    row_key: str
    source_step_id: str
    snapshot_ts: datetime.datetime


@dataclass(frozen=True)
class ScopeRecord:
    """Lineage record for a queried scope in a turn (equality filters only; I10)."""

    table: str
    kind: str
    filters: dict[str, Any] = field(default_factory=dict)
    row_limit: int | None = None
    snapshot_ts: datetime.datetime = field(
        default_factory=lambda: datetime.datetime.now(datetime.UTC)
    )


@dataclass(frozen=True)
class WriteOp:
    """Staged business-table mutation in a turn."""

    op: str
    table: str
    row_key: str
    key_values: tuple[Any, ...]
    row: dict[str, Any] | None = None


@dataclass(frozen=True)
class PendingHandoff:
    """Staged handoff to be inserted into retcon.Handoffs and sent to retcon_HandoffQueue on commit."""

    handoff_id: str
    to_agent: str
    payload: Any


@dataclass(frozen=True)
class PendingAction:
    """Staged external action to be inserted into retcon.Actions and sent to retcon_ActionQueue on commit."""

    action_id: str
    action_type: str
    payload: Any
