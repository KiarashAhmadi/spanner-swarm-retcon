"""High-level Retcon Client, Agent, and Turn APIs (M1.1–M1.3)."""

from __future__ import annotations

import datetime
import json
import re
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any, Self, TypeVar

from google.cloud import spanner
from google.cloud.spanner_v1 import param_types
from google.cloud.spanner_v1.data_types import JsonObject

from retcon.catalog import Catalog, TableSchema
from retcon.committer import TurnCommitter
from retcon.errors import DuplicateWriteError, ReadOnlyTableError, TransactionStateError
from retcon.reader import SnapshotReader
from retcon.rowkey import extract_table_key
from retcon.types import (
    HANDOFF_QUEUED,
    INDEX_AGENT_STEPS_BY_CONVERSATION,
    KIND_AGENT,
    OP_DELETE,
    OP_INSERT,
    OP_UPDATE,
    POLICY_READ_ONLY_TRACKED,
    TABLE_AGENT_STEPS,
    TABLE_HANDOFFS,
    TRACKING_COLUMNS,
    TVF_RECEIVE_HANDOFF_QUEUE,
    VALID_STEP_KINDS,
    CommitResult,
    Handoff,
    PendingAction,
    PendingHandoff,
    RowSource,
    WriteOp,
    normalize_timestamp,
)

T = TypeVar("T")

_DURATION_STR_RE = re.compile(r"^\d+(?:ms|s|m|h)$")


def format_receive_duration(max_duration: str | float | datetime.timedelta) -> str:
    """Format max_duration for Spanner RECEIVE_<Queue>(max_duration => '...')."""
    if isinstance(max_duration, str):
        stripped = max_duration.strip()
        if not _DURATION_STR_RE.match(stripped):
            raise ValueError(
                f"Invalid max_duration string {max_duration!r}; "
                "expected e.g. '5s', '500ms', '2m', or '1h'"
            )
        return stripped
    if isinstance(max_duration, datetime.timedelta):
        total_ms = round(max_duration.total_seconds() * 1000)
    elif isinstance(max_duration, (int, float)) and not isinstance(max_duration, bool):
        total_ms = round(float(max_duration) * 1000)
    else:
        raise TypeError(f"Unsupported max_duration type: {type(max_duration).__name__}")

    if total_ms <= 0:
        raise ValueError("max_duration must be positive")
    if total_ms % 1000 == 0:
        return f"{total_ms // 1000}s"
    return f"{total_ms}ms"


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


class Turn:
    """A single Read -> Think -> Commit agent turn."""

    def __init__(
        self,
        agent: Agent,
        database: Any,
        catalog: Catalog,
        *,
        handoff: Handoff | None = None,
    ) -> None:
        self._agent = agent
        self._database = database
        self._catalog = catalog
        self._handoff = handoff
        self._prev_step_id = agent.last_step_id
        self._turn_seq = agent.next_turn_seq
        self._reader = SnapshotReader(
            database,
            catalog,
            prev_step_id=self._prev_step_id,
            consumed_handoff_id=handoff.handoff_id if handoff is not None else None,
            consumed_handoff_step_id=handoff.step_id if handoff is not None else None,
        )
        self._committer = TurnCommitter(database, catalog)
        self._writes: list[WriteOp] = []
        self._written_keys: set[tuple[str, str]] = set()
        self._pending_handoffs: list[PendingHandoff] = []
        self._pending_actions: list[PendingAction] = []
        self._in_commit = False
        self._committed = False
        self._commit_result: CommitResult | None = None

    @property
    def snapshot_ts(self) -> datetime.datetime | None:
        return self._reader.snapshot_ts

    @property
    def prev_step_id(self) -> str | None:
        return self._prev_step_id

    @property
    def turn_seq(self) -> int:
        return self._turn_seq

    @property
    def committed(self) -> bool:
        return self._committed

    def _ensure_open(self) -> None:
        if self._committed:
            raise TransactionStateError("Turn has already been committed")
        if self._in_commit:
            raise TransactionStateError("Turn operation cannot run while commit() is active")

    def export_read_state(self) -> dict[str, Any]:
        """Export this turn's snapshot timestamp and recorded read lineage as JSON-safe state."""
        return self._reader.export_state()

    def restore_read_state(self, state: Mapping[str, Any]) -> None:
        """Restore exported read state into this open turn before any reads are executed."""
        self._ensure_open()
        self._reader.restore_state(state)

    # ------------------------------------------------------------------
    # Read phase (single consistent snapshot; early quarantine check D8)
    # ------------------------------------------------------------------

    def get(self, table: str, key: Any) -> dict[str, Any] | None:
        self._ensure_open()
        return self._reader.get(table, key)

    def query(
        self,
        table: str,
        where: Mapping[str, Any] | None = None,
        order_by: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        self._ensure_open()
        return self._reader.query(table, where=where, order_by=order_by, limit=limit)

    def aggregate(
        self,
        table: str,
        op: str,
        column: str | None = None,
        where: Mapping[str, Any] | None = None,
    ) -> Any:
        self._ensure_open()
        return self._reader.aggregate(table, op, column=column, where=where)

    def vector_search(
        self,
        table: str,
        column: str,
        vector: Sequence[float],
        k: int = 5,
        where: Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        self._ensure_open()
        return self._reader.vector_search(table, column, vector, k=k, where=where)

    def sql(
        self,
        statement: str,
        params: Mapping[str, Any] | None = None,
        param_types: Mapping[str, Any] | None = None,
        sources: Sequence[RowSource] | None = None,
        max_rows: int | None = None,
    ) -> list[dict[str, Any]]:
        self._ensure_open()
        return self._reader.sql(
            statement,
            params=params,
            param_types_map=param_types,
            sources=sources,
            max_rows=max_rows,
        )

    # ------------------------------------------------------------------
    # Think phase (outside any Spanner transaction; I3)
    # ------------------------------------------------------------------

    def think(self, fn: Callable[..., T], *args: Any, **kwargs: Any) -> T:
        """Execute an LLM/reasoning callback strictly outside any Spanner transaction (I3)."""
        if self._committed:
            raise TransactionStateError("Cannot call turn.think() after commit()")
        db_local = getattr(self._database, "_local", None)
        if self._in_commit or getattr(db_local, "transaction_running", False):
            raise TransactionStateError(
                "Cannot call turn.think() while a Spanner transaction/commit is active (I3)"
            )
        return fn(*args, **kwargs)

    # ------------------------------------------------------------------
    # Staged write / handoff / action methods
    # ------------------------------------------------------------------

    def _validate_row_columns(
        self, table_meta: TableSchema, row: Mapping[str, Any]
    ) -> dict[str, Any]:
        col_map = table_meta.column_map
        cleaned: dict[str, Any] = {}
        for col_name, value in row.items():
            if col_name in TRACKING_COLUMNS:
                continue
            if col_name not in col_map:
                raise ValueError(f"Unknown column {col_name!r} on table {table_meta.name!r}")
            if col_map[col_name].is_generated:
                raise ValueError(f"Cannot write generated column {table_meta.name}.{col_name}")
            cleaned[col_name] = value
        return cleaned

    def _register_write_key(self, table_name: str, row_key: str) -> None:
        pair = (table_name, row_key)
        if pair in self._written_keys:
            raise DuplicateWriteError(
                f"Cannot write the same row ({table_name}, {row_key}) more than once in one turn"
            )
        self._written_keys.add(pair)

    def _ensure_writable(self, table_meta: TableSchema, op: str) -> None:
        if table_meta.policy == POLICY_READ_ONLY_TRACKED:
            raise ReadOnlyTableError(
                f"Cannot {op.lower()} on table {table_meta.name!r}: "
                f"table policy is {POLICY_READ_ONLY_TRACKED}"
            )

    def insert(self, table: str, row: Mapping[str, Any]) -> None:
        self._ensure_open()
        table_meta = self._catalog.get_table(table)
        self._ensure_writable(table_meta, OP_INSERT)
        row_key, key_values = extract_table_key(table_meta, row)
        cleaned = self._validate_row_columns(table_meta, row)
        self._register_write_key(table_meta.name, row_key)
        self._writes.append(
            WriteOp(
                op=OP_INSERT,
                table=table_meta.name,
                row_key=row_key,
                key_values=key_values,
                row=cleaned,
            )
        )

    def update(self, table: str, row: Mapping[str, Any]) -> None:
        self._ensure_open()
        table_meta = self._catalog.get_table(table)
        self._ensure_writable(table_meta, OP_UPDATE)
        row_key, key_values = extract_table_key(table_meta, row)
        cleaned = self._validate_row_columns(table_meta, row)
        self._register_write_key(table_meta.name, row_key)
        self._writes.append(
            WriteOp(
                op=OP_UPDATE,
                table=table_meta.name,
                row_key=row_key,
                key_values=key_values,
                row=cleaned,
            )
        )

    def delete(self, table: str, key: Any) -> None:
        self._ensure_open()
        table_meta = self._catalog.get_table(table)
        self._ensure_writable(table_meta, OP_DELETE)
        row_key, key_values = extract_table_key(table_meta, key)
        self._register_write_key(table_meta.name, row_key)
        self._writes.append(
            WriteOp(
                op=OP_DELETE,
                table=table_meta.name,
                row_key=row_key,
                key_values=key_values,
                row=None,
            )
        )

    def handoff(self, to_agent: str, payload: Any, *, handoff_id: str | None = None) -> str:
        self._ensure_open()
        if not to_agent:
            raise ValueError("to_agent must be non-empty")
        if handoff_id is not None and (not isinstance(handoff_id, str) or not handoff_id):
            raise ValueError("handoff_id must be a non-empty string when provided")
        resolved_handoff_id = handoff_id if handoff_id is not None else str(uuid.uuid4())
        self._pending_handoffs.append(
            PendingHandoff(handoff_id=resolved_handoff_id, to_agent=to_agent, payload=payload)
        )
        return resolved_handoff_id

    def action(self, action_type: str, payload: Any, *, action_id: str | None = None) -> str:
        self._ensure_open()
        if not action_type:
            raise ValueError("action_type must be non-empty")
        if action_id is not None and (not isinstance(action_id, str) or not action_id):
            raise ValueError("action_id must be a non-empty string when provided")
        resolved_action_id = action_id if action_id is not None else str(uuid.uuid4())
        self._pending_actions.append(
            PendingAction(action_id=resolved_action_id, action_type=action_type, payload=payload)
        )
        return resolved_action_id

    # ------------------------------------------------------------------
    # Commit phase (serializable quarantine gate + atomic mutations; I1, I2)
    # ------------------------------------------------------------------

    def commit(
        self,
        *,
        step_id: str | None = None,
        in_transaction: Callable[[Any], None] | None = None,
    ) -> CommitResult:
        self._ensure_open()
        self._in_commit = True
        try:
            result = self._committer.commit(
                agent_id=self._agent.agent_id,
                run_id=self._agent.run_id,
                turn_seq=self._turn_seq,
                kind=self._agent.kind,
                prev_step_id=self._prev_step_id,
                snapshot_ts=self._reader.snapshot_ts,
                reads=self._reader.reads,
                checked_rows=tuple(self._reader.checked_rows),
                scopes=self._reader.scopes,
                writes=self._writes,
                pending_handoffs=self._pending_handoffs,
                pending_actions=self._pending_actions,
                consumed_handoff=self._handoff,
                step_id=step_id,
                in_transaction=in_transaction,
            )
        finally:
            self._in_commit = False

        self._committed = True
        self._commit_result = result
        self._agent._advance_turn(result.step_id, self._turn_seq + 1)
        return result


class Agent:
    """Represents a logical agent conversation (AgentId, RunId) chaining turns (M1.3)."""

    def __init__(
        self,
        client: Client,
        *,
        agent_id: str,
        run_id: str,
        kind: str,
        last_step_id: str | None,
        next_turn_seq: int,
    ) -> None:
        self._client = client
        self.agent_id = agent_id
        self.run_id = run_id
        self.kind = kind
        self._last_step_id = last_step_id
        self._next_turn_seq = next_turn_seq

    @property
    def last_step_id(self) -> str | None:
        return self._last_step_id

    @property
    def next_turn_seq(self) -> int:
        return self._next_turn_seq

    def _advance_turn(self, step_id: str, next_turn_seq: int) -> None:
        self._last_step_id = step_id
        self._next_turn_seq = next_turn_seq

    def turn(self, handoff: Handoff | None = None) -> Turn:
        """Start a new Read -> Think -> Commit turn chained to this agent's previous turn."""
        return Turn(
            self,
            self._client.database,
            self._client.catalog,
            handoff=handoff,
        )


class Client:
    """Retcon Python SDK client backed by a Cloud Spanner database."""

    def __init__(
        self,
        project: str,
        instance: str,
        database: str,
        *,
        spanner_client: Any = None,
        spanner_database: Any = None,
        catalog: Catalog | None = None,
    ) -> None:
        self.project = project
        self.instance_id = instance
        self.database_id = database
        self._owns_spanner_client = False

        if spanner_database is not None:
            self._spanner_client = spanner_client
            self._database = spanner_database
        else:
            if spanner_client is None:
                self._spanner_client = spanner.Client(project=project)
                self._owns_spanner_client = True
            else:
                self._spanner_client = spanner_client
            self._database = self._spanner_client.instance(instance).database(database)

        self._catalog: Catalog | None = catalog

    @property
    def database(self) -> Any:
        return self._database

    @property
    def catalog(self) -> Catalog:
        if self._catalog is None:
            self._catalog = Catalog.load(self._database)
        return self._catalog

    def refresh_catalog(self) -> Catalog:
        """Reload business-table metadata from INFORMATION_SCHEMA and retcon.TrackedTables."""
        self._catalog = Catalog.load(self._database)
        return self._catalog

    def close(self) -> None:
        """Close the underlying Spanner client if owned by this Client."""
        if self._owns_spanner_client and self._spanner_client is not None:
            self._spanner_client.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def agent(
        self,
        agent_id: str,
        run_id: str | None = None,
        kind: str = KIND_AGENT,
    ) -> Agent:
        """Create or resume an Agent conversation, chaining from its last committed step (M1.3)."""
        if not agent_id:
            raise ValueError("agent_id must be non-empty")
        if kind not in VALID_STEP_KINDS:
            raise ValueError(
                f"Invalid step kind {kind!r}; expected one of {sorted(VALID_STEP_KINDS)}"
            )

        last_step_id: str | None = None
        next_turn_seq = 0

        if run_id is None:
            resolved_run_id = str(uuid.uuid4())
        else:
            resolved_run_id = run_id
            with self._database.snapshot() as snap:
                rows = list(
                    snap.execute_sql(
                        "SELECT StepId, TurnSeq "
                        f"FROM {TABLE_AGENT_STEPS}"
                        f"@{{FORCE_INDEX=`{INDEX_AGENT_STEPS_BY_CONVERSATION}`}} "
                        "WHERE AgentId = @agent_id AND RunId = @run_id "
                        "ORDER BY TurnSeq DESC LIMIT 1",
                        params={"agent_id": agent_id, "run_id": resolved_run_id},
                        param_types={
                            "agent_id": param_types.STRING,
                            "run_id": param_types.STRING,
                        },
                    )
                )
            if rows:
                last_step_id = rows[0][0]
                next_turn_seq = int(rows[0][1]) + 1

        return Agent(
            self,
            agent_id=agent_id,
            run_id=resolved_run_id,
            kind=kind,
            last_step_id=last_step_id,
            next_turn_seq=next_turn_seq,
        )

    def resume_turn(
        self,
        *,
        agent_id: str,
        run_id: str,
        kind: str = KIND_AGENT,
        prev_step_id: str | None = None,
        turn_seq: int = 0,
        handoff: Handoff | None = None,
    ) -> Turn:
        """Reconstruct a Turn directly from persisted metadata without querying Spanner."""
        if not isinstance(agent_id, str) or not agent_id:
            raise ValueError("agent_id must be non-empty")
        if not isinstance(run_id, str) or not run_id:
            raise ValueError("run_id must be non-empty")
        if kind not in VALID_STEP_KINDS:
            raise ValueError(
                f"Invalid step kind {kind!r}; expected one of {sorted(VALID_STEP_KINDS)}"
            )
        if isinstance(turn_seq, bool) or not isinstance(turn_seq, int) or turn_seq < 0:
            raise ValueError("turn_seq must be a non-negative integer")
        if prev_step_id is not None and (not isinstance(prev_step_id, str) or not prev_step_id):
            raise ValueError("prev_step_id must be a non-empty string when provided")

        agent = Agent(
            self,
            agent_id=agent_id,
            run_id=run_id,
            kind=kind,
            last_step_id=prev_step_id,
            next_turn_seq=turn_seq,
        )
        return Turn(agent, self._database, self.catalog, handoff=handoff)

    def receive_handoffs(
        self,
        max_duration: str | float | datetime.timedelta = "5s",
        *,
        to_agent: str | None = None,
    ) -> Iterator[Handoff]:
        """Stream queued handoffs from retcon_HandoffQueue via RECEIVE_retcon_HandoffQueue."""
        duration_literal = format_receive_duration(max_duration)
        sql = (
            f"SELECT HandoffId, Payload "
            f"FROM {TVF_RECEIVE_HANDOFF_QUEUE}(max_duration => '{duration_literal}')"
        )
        with self._database.snapshot() as snap:
            for row in snap.execute_sql(sql):
                handoff_id = row[0]
                queue_payload = _decode_json_payload(row[1])
                if (
                    to_agent is not None
                    and isinstance(queue_payload, Mapping)
                    and queue_payload.get("to_agent") != to_agent
                ):
                    continue

                with self._database.snapshot() as detail_snap:
                    detail_rows = list(
                        detail_snap.execute_sql(
                            "SELECT HandoffId, StepId, ToAgent, Payload, Status, "
                            "CreatedAt, ReplayOf "
                            f"FROM {TABLE_HANDOFFS} WHERE HandoffId = @handoff_id",
                            params={"handoff_id": handoff_id},
                            param_types={"handoff_id": param_types.STRING},
                        )
                    )
                if not detail_rows:
                    continue
                h_id, step_id, h_to_agent, h_payload, status, created_at, replay_of = detail_rows[0]
                if status != HANDOFF_QUEUED:
                    continue
                if to_agent is not None and h_to_agent != to_agent:
                    continue
                yield Handoff(
                    handoff_id=h_id,
                    step_id=step_id,
                    to_agent=h_to_agent,
                    payload=_decode_json_payload(h_payload),
                    status=status,
                    created_at=normalize_timestamp(created_at) if created_at is not None else None,
                    replay_of=replay_of,
                )
