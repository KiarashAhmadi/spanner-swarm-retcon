"""Shared constants, public dataclasses, and internal lineage record types."""

from __future__ import annotations

import datetime
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from google.api_core import datetime_helpers

# Step kinds (AgentSteps.Kind)
KIND_AGENT = "AGENT"
KIND_HUMAN = "HUMAN"
KIND_RETCON = "RETCON"
KIND_IMPORT = "IMPORT"
VALID_STEP_KINDS = frozenset({KIND_AGENT, KIND_HUMAN, KIND_RETCON, KIND_IMPORT})

# Step statuses (AgentSteps.Status)
STATUS_CLEAN = "CLEAN"
STATUS_QUARANTINED = "QUARANTINED"

# StepInputs.Kind
INPUT_READ = "READ"
INPUT_TURN = "TURN"
INPUT_HANDOFF = "HANDOFF"

# StepScopes.Kind
SCOPE_GET = "GET"
SCOPE_QUERY = "QUERY"
SCOPE_AGGREGATE = "AGGREGATE"
SCOPE_VECTOR = "VECTOR"
SCOPE_SQL = "SQL"

# RowWrites.Op
OP_INSERT = "INSERT"
OP_UPDATE = "UPDATE"
OP_DELETE = "DELETE"

# Handoffs.Status
HANDOFF_QUEUED = "QUEUED"
HANDOFF_CONSUMED = "CONSUMED"
HANDOFF_CANCELLED = "CANCELLED"

# Actions.Status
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


def normalize_timestamp(ts: datetime.datetime) -> datetime_helpers.DatetimeWithNanoseconds:
    """Convert any datetime/proto timestamp to a UTC google.api_core DatetimeWithNanoseconds.

    google-cloud-spanner's value encoder only preserves nanosecond precision for
    google.api_core.datetime_helpers.DatetimeWithNanoseconds (not proto-plus's subclass).
    Normalizing here guarantees nanosecond fidelity for SnapshotTs storage and comparisons.
    """
    if isinstance(ts, datetime_helpers.DatetimeWithNanoseconds):
        if ts.tzinfo is None:
            return datetime_helpers.DatetimeWithNanoseconds(
                ts.year,
                ts.month,
                ts.day,
                ts.hour,
                ts.minute,
                ts.second,
                nanosecond=ts.nanosecond,
                tzinfo=datetime.UTC,
            )
        return ts

    utc_dt = ts.astimezone(datetime.UTC) if ts.tzinfo is not None else ts
    nanosecond = getattr(ts, "nanosecond", None)
    if nanosecond is None:
        nanosecond = utc_dt.microsecond * 1000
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


@dataclass(frozen=True)
class RowSource:
    """Describes how a business table's keys and step column appear in turn.sql() results."""

    table: str
    key: Sequence[str]
    step: str = RETCON_STEP_ID_COL

    def __post_init__(self) -> None:
        if not self.table:
            raise ValueError("RowSource.table must be non-empty")
        if isinstance(self.key, str):
            object.__setattr__(self, "key", (self.key,))
        else:
            object.__setattr__(self, "key", tuple(self.key))
        if not self.key:
            raise ValueError("RowSource.key must contain at least one column name")
        if not self.step:
            raise ValueError("RowSource.step must be non-empty")


@dataclass(frozen=True)
class CommitResult:
    """Result returned by turn.commit()."""

    step_id: str
    commit_ts: datetime.datetime


@dataclass(frozen=True)
class Handoff:
    """A handoff message sent by an agent turn via Handoffs + HandoffQueue."""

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
    """Staged handoff to be inserted into Handoffs and sent to HandoffQueue on commit."""

    handoff_id: str
    to_agent: str
    payload: Any


@dataclass(frozen=True)
class PendingAction:
    """Staged external action to be inserted into Actions and sent to ActionQueue on commit."""

    action_id: str
    action_type: str
    payload: Any
