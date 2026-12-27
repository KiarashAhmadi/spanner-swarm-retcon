"""Unit and integration tests for M7.3 dynamic escrow HoldRules and approval gating (I9)."""

from __future__ import annotations

import datetime
import json
import uuid
from pathlib import Path
from typing import Any

import pytest

from retcon.catalog import Catalog
from retcon.client import Client
from retcon.committer import APPROVAL_REQUIRED, evaluate_hold_rules
from retcon.types import QUEUE_ACTION, TABLE_ACTIONS, TABLE_ESCROW_POLICIES, normalize_timestamp

_VECTORS_PATH = Path(__file__).resolve().parents[2] / "schema" / "hold_rule_vectors.json"
_VECTORS: list[dict[str, Any]] = json.loads(_VECTORS_PATH.read_text(encoding="utf-8"))


class _FakeTxn:
    def __init__(
        self,
        now_ts: datetime.datetime,
        commit_ts: datetime.datetime,
        policies: dict[str, tuple[int, list[dict[str, Any]]]],
    ) -> None:
        self._now_ts = now_ts
        self._commit_ts = commit_ts
        self._policies = policies
        self.committed: datetime.datetime | None = None
        self.ops: list[tuple[Any, ...]] = []

    def execute_sql(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        param_types: dict[str, Any] | None = None,
    ) -> list[list[Any]]:
        params = params or {}
        if "CURRENT_TIMESTAMP()" in sql:
            return [[self._now_ts]]
        if f"FROM {TABLE_ESCROW_POLICIES} " in sql:
            out: list[list[Any]] = []
            for at in params.get("action_types", []):
                if at in self._policies:
                    hold_sec, rules = self._policies[at]
                    out.append([at, hold_sec, json.dumps(rules)])
            return out
        return []

    def insert(self, table: str, columns: list[str], values: list[list[Any]]) -> None:
        self.ops.append(("insert", table, columns, values))

    def send(
        self,
        queue: str,
        key: list[Any],
        payload: Any = None,
        deliver_time: datetime.datetime | None = None,
    ) -> None:
        self.ops.append(("send", queue, key, payload, deliver_time))


class _FakeDB:
    def __init__(
        self,
        now_ts: datetime.datetime,
        commit_ts: datetime.datetime,
        policies: dict[str, tuple[int, list[dict[str, Any]]]],
    ) -> None:
        self._now_ts = now_ts
        self._commit_ts = commit_ts
        self._policies = policies
        self.txns: list[_FakeTxn] = []

    def run_in_transaction(self, func: Any, *args: Any, **kwargs: Any) -> Any:
        txn = _FakeTxn(self._now_ts, self._commit_ts, self._policies)
        self.txns.append(txn)
        result = func(txn, *args, **kwargs)
        txn.committed = self._commit_ts
        return result


@pytest.mark.parametrize("vector", _VECTORS, ids=[v["name"] for v in _VECTORS])
def test_I9_hold_rule_vectors(vector: dict[str, Any]) -> None:
    """I9: Python hold-rule evaluator matches every shared golden vector in schema/hold_rule_vectors.json."""
    hold_seconds, require_approval = evaluate_hold_rules(
        vector["base_hold_seconds"],
        vector["rules"],
        vector["payload"],
    )
    assert hold_seconds == vector["expected_hold_seconds"]
    assert require_approval is vector["expected_require_approval"]


def test_I9_committer_dynamic_hold_and_approval_gating() -> None:
    """I9 & D23: Committer extends HoldUntil from HoldRules and skips retcon_ActionQueue when approval is required."""
    now_ts = normalize_timestamp(datetime.datetime(2026, 12, 27, 10, 0, 5, tzinfo=datetime.UTC))
    commit_ts = normalize_timestamp(datetime.datetime(2026, 12, 27, 10, 0, 6, tzinfo=datetime.UTC))

    policies = {
        "refund.issue": (
            300,
            [
                {
                    "path": "amount",
                    "op": ">=",
                    "value": 500,
                    "hold_seconds": 1800,
                    "require_approval": False,
                },
                {
                    "path": "amount",
                    "op": ">=",
                    "value": 1000,
                    "hold_seconds": 86400,
                    "require_approval": True,
                },
            ],
        )
    }
    db = _FakeDB(now_ts, commit_ts, policies)
    catalog = Catalog.from_rows(
        [
            ("", "Entities", "EntityId", "STRING(64)", "NO", "NEVER"),
            ("", "Entities", "RetconStepId", "STRING(36)", "YES", "NEVER"),
            ("", "Entities", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        ],
        [("", "Entities", "EntityId", 1)],
    )
    client = Client("p", "i", "d", spanner_database=db, catalog=catalog)
    turn = client.agent("a1").turn()
    small_id = turn.action("refund.issue", {"amount": 100})
    medium_id = turn.action("refund.issue", {"amount": 750})
    large_id = turn.action("refund.issue", {"amount": 2500})
    turn.commit()

    ops = db.txns[0].ops
    action_inserts = [
        dict(zip(op[2], op[3][0], strict=True))
        for op in ops
        if op[0] == "insert" and op[1] == TABLE_ACTIONS
    ]
    by_id = {row["ActionId"]: row for row in action_inserts}

    assert by_id[small_id]["HoldUntil"] == now_ts + datetime.timedelta(seconds=300)
    assert by_id[small_id]["ApprovalStatus"] is None

    assert by_id[medium_id]["HoldUntil"] == now_ts + datetime.timedelta(seconds=1800)
    assert by_id[medium_id]["ApprovalStatus"] is None

    assert by_id[large_id]["HoldUntil"] == now_ts + datetime.timedelta(seconds=86400)
    assert by_id[large_id]["ApprovalStatus"] == APPROVAL_REQUIRED

    # Approval-gated action must NOT be sent to retcon_ActionQueue at commit time (D23).
    queue_sends = {op[2][0]: op[4] for op in ops if op[0] == "send" and op[1] == QUEUE_ACTION}
    assert small_id in queue_sends
    assert queue_sends[small_id] == now_ts + datetime.timedelta(seconds=300)
    assert medium_id in queue_sends
    assert queue_sends[medium_id] == now_ts + datetime.timedelta(seconds=1800)
    assert large_id not in queue_sends


@pytest.mark.integration
def test_I9_sdk_dynamic_hold_and_approval_gating_integration(
    spanner_config: Any,
    spanner_database: Any,
) -> None:
    """I9 & D23 (real Spanner): SDK commit evaluates HoldRules, extends HoldUntil, and skips queueing when approval is required."""
    from google.cloud.spanner_v1 import param_types
    from google.cloud.spanner_v1.data_types import JsonObject

    action_type = f"sdk_m73_{uuid.uuid4().hex[:8]}"
    rules = [
        {
            "path": "amount",
            "op": ">=",
            "value": 500,
            "hold_seconds": 1200,
            "require_approval": False,
        },
        {
            "path": "amount",
            "op": ">=",
            "value": 1000,
            "hold_seconds": 3600,
            "require_approval": True,
        },
    ]
    with spanner_database.batch() as batch:
        batch.insert_or_update(
            table=TABLE_ESCROW_POLICIES,
            columns=("ActionType", "RiskTier", "HoldSeconds", "HoldRules"),
            values=[(action_type, "HIGH", 60, JsonObject(rules))],
        )

    client = Client(
        spanner_config.project,
        spanner_config.instance,
        spanner_config.database,
        spanner_database=spanner_database,
    )
    turn = client.agent(f"agent-{uuid.uuid4().hex[:8]}").turn()
    normal_id = turn.action(action_type, {"amount": 600})
    gated_id = turn.action(action_type, {"amount": 2000})
    res = turn.commit()

    with spanner_database.snapshot(multi_use=True) as snap:
        rows = {
            r[0]: (r[1], r[2], r[3])
            for r in snap.execute_sql(
                f"SELECT ActionId, ApprovalStatus, HoldUntil, CreatedAt "
                f"FROM {TABLE_ACTIONS} WHERE ActionId IN UNNEST(@ids)",
                params={"ids": [normal_id, gated_id]},
                param_types={"ids": param_types.Array(param_types.STRING)},
            )
        }
        q_ids = {
            r[0]
            for r in snap.execute_sql(
                f"SELECT ActionId FROM {QUEUE_ACTION} WHERE ActionId IN UNNEST(@ids)",
                params={"ids": [normal_id, gated_id]},
                param_types={"ids": param_types.Array(param_types.STRING)},
            )
        }

    normal_approval, normal_hold_until, _ = rows[normal_id]
    gated_approval, gated_hold_until, _ = rows[gated_id]

    assert normal_approval is None
    assert gated_approval == APPROVAL_REQUIRED
    assert (normal_hold_until - res.commit_ts).total_seconds() >= 1150
    assert (gated_hold_until - res.commit_ts).total_seconds() >= 3550
    assert normal_id in q_ids
    assert gated_id not in q_ids
