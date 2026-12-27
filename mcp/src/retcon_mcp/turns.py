"""In-process turn state manager for the Retcon MCP server (D25)."""

from __future__ import annotations

import json
import threading
import uuid
from collections import OrderedDict
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from google.cloud.spanner_v1 import param_types
from google.cloud.spanner_v1.data_types import JsonObject
from retcon.client import Client, Turn
from retcon.errors import HandoffConsumedError, QuarantinedError
from retcon.types import (
    KIND_AGENT,
    TABLE_HANDOFFS,
    CommitResult,
    Handoff,
    normalize_timestamp,
)


class UnknownTurnError(KeyError):
    """Raised when a tool references a turn_id that is not active."""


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


@dataclass
class ManagedTurn:
    """In-process wrapper holding an active SDK Turn and its metadata."""

    turn_id: str
    agent_id: str
    run_id: str
    turn_seq: int
    prev_step_id: str | None
    turn: Turn
    lock: threading.Lock = field(default_factory=threading.Lock)


class TurnManager:
    """Thread-safe registry of active Retcon turns held in process (D25).

    Each active turn holds only its SDK Turn object (which uses single-use snapshots and
    holds no open Spanner transaction between tool calls, preserving I3).
    """

    _MAX_CACHED_HANDOFFS = 1024

    def __init__(self, client: Client) -> None:
        self._client = client
        self._lock = threading.Lock()
        self._turns: dict[str, ManagedTurn] = {}
        self._handoff_cache: OrderedDict[str, Handoff] = OrderedDict()

    @property
    def active_turn_count(self) -> int:
        with self._lock:
            return len(self._turns)

    def cache_handoffs(self, handoffs: Sequence[Handoff]) -> None:
        """Remember recently received handoffs so begin_turn(handoff_id=...) can attach them."""
        with self._lock:
            for handoff in handoffs:
                self._handoff_cache[handoff.handoff_id] = handoff
                self._handoff_cache.move_to_end(handoff.handoff_id)
                while len(self._handoff_cache) > self._MAX_CACHED_HANDOFFS:
                    self._handoff_cache.popitem(last=False)

    def _resolve_handoff(self, handoff_id: str) -> Handoff:
        with self._lock:
            cached = self._handoff_cache.get(handoff_id)
        if cached is not None:
            return cached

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

    def begin_turn(
        self,
        *,
        agent_id: str,
        run_id: str | None = None,
        handoff_id: str | None = None,
        kind: str = KIND_AGENT,
    ) -> ManagedTurn:
        """Start a new Retcon turn and register it under a fresh turn_id."""
        handoff = self._resolve_handoff(handoff_id) if handoff_id else None
        agent = self._client.agent(agent_id, run_id=run_id, kind=kind)
        turn = agent.turn(handoff=handoff)
        turn_id = str(uuid.uuid4())
        managed = ManagedTurn(
            turn_id=turn_id,
            agent_id=agent.agent_id,
            run_id=agent.run_id,
            turn_seq=turn.turn_seq,
            prev_step_id=turn.prev_step_id,
            turn=turn,
        )
        with self._lock:
            self._turns[turn_id] = managed
        return managed

    def get_turn(self, turn_id: str) -> ManagedTurn:
        """Look up an active turn by ID."""
        if not turn_id or not isinstance(turn_id, str):
            raise UnknownTurnError("turn_id must be a non-empty string")
        with self._lock:
            managed = self._turns.get(turn_id)
        if managed is None:
            raise UnknownTurnError(f"Unknown or closed turn_id: {turn_id!r}")
        return managed

    def commit_turn(self, turn_id: str) -> tuple[ManagedTurn, CommitResult]:
        """Commit an active turn via the SDK quarantine gate and release its turn_id."""
        managed = self.get_turn(turn_id)
        with managed.lock:
            # Verify turn is still registered in case another caller committed/aborted it.
            with self._lock:
                if self._turns.get(turn_id) is not managed:
                    raise UnknownTurnError(f"Unknown or closed turn_id: {turn_id!r}")
            try:
                result = managed.turn.commit()
            except (QuarantinedError, HandoffConsumedError):
                # Once quarantined or handoff-consumed, this turn can never commit cleanly.
                with self._lock:
                    self._turns.pop(turn_id, None)
                raise
            with self._lock:
                self._turns.pop(turn_id, None)
            return managed, result

    def abort_turn(self, turn_id: str) -> None:
        """Discard an active turn without writing anything to Spanner."""
        with self._lock:
            removed = self._turns.pop(turn_id, None)
        if removed is None:
            raise UnknownTurnError(f"Unknown or closed turn_id: {turn_id!r}")
