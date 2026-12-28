"""Pure budget scope-key helpers and transactional Spanner budget metering.

All counters represent model-attempt ceilings (not a currency guarantee).
Counters live in the untracked ``portal.BudgetCounters`` table and are checked
and incremented atomically inside Spanner read-write transactions before every
Gemini generate or embed call.
"""

from __future__ import annotations

import datetime
from dataclasses import dataclass
from typing import Any

from google.cloud import spanner
from google.cloud.spanner_v1 import param_types

TABLE_BUDGET_COUNTERS = "portal.BudgetCounters"


def day_scope_key(now: datetime.datetime | None = None) -> str:
    ts = now if now is not None else datetime.datetime.now(datetime.UTC)
    utc_ts = ts.astimezone(datetime.UTC) if ts.tzinfo is not None else ts
    return f"day:{utc_ts.strftime('%Y-%m-%d')}"


def run_scope_key(run_id: str) -> str:
    return f"run:{run_id}"


def case_scope_key(ticket_id: str) -> str:
    return f"case:{ticket_id}"


@dataclass(frozen=True)
class BudgetCounter:
    scope_key: str
    max_attempts: int
    used_attempts: int
    input_tokens: int = 0
    output_tokens: int = 0
    throttled_count: int = 0
    failed_count: int = 0

    @property
    def remaining(self) -> int:
        return max(0, self.max_attempts - self.used_attempts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "scope_key": self.scope_key,
            "max_attempts": self.max_attempts,
            "used_attempts": self.used_attempts,
            "remaining": self.remaining,
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "throttled_count": self.throttled_count,
            "failed_count": self.failed_count,
        }


def _read_counters(txn_or_snap: Any, scope_keys: list[str]) -> dict[str, BudgetCounter]:
    if not scope_keys:
        return {}
    rows = list(
        txn_or_snap.execute_sql(
            "SELECT ScopeKey, MaxAttempts, UsedAttempts, InputTokens, "
            "OutputTokens, ThrottledCount, FailedCount "
            f"FROM {TABLE_BUDGET_COUNTERS} "
            "WHERE ScopeKey IN UNNEST(@keys)",
            params={"keys": scope_keys},
            param_types={"keys": param_types.Array(param_types.STRING)},
        )
    )
    out: dict[str, BudgetCounter] = {}
    for row in rows:
        out[str(row[0])] = BudgetCounter(
            scope_key=str(row[0]),
            max_attempts=int(row[1]),
            used_attempts=int(row[2]),
            input_tokens=int(row[3]),
            output_tokens=int(row[4]),
            throttled_count=int(row[5]),
            failed_count=int(row[6]),
        )
    return out


def init_counter_in_txn(txn: Any, scope_key: str, max_attempts: int) -> None:
    """Insert a fresh budget counter row inside an existing RW transaction."""
    txn.insert_or_update(
        TABLE_BUDGET_COUNTERS,
        columns=[
            "ScopeKey",
            "MaxAttempts",
            "UsedAttempts",
            "InputTokens",
            "OutputTokens",
            "ThrottledCount",
            "FailedCount",
            "UpdatedAt",
        ],
        values=[[scope_key, int(max_attempts), 0, 0, 0, 0, 0, spanner.COMMIT_TIMESTAMP]],
    )


def reserve_attempt_in_txn(
    txn: Any,
    *,
    day_key: str,
    day_max: int,
    case_key: str,
    case_max: int,
    run_key: str | None = None,
    run_max: int | None = None,
) -> tuple[bool, dict[str, int | None]]:
    """Atomically verify and reserve 1 attempt across day, optional run, and case scopes.

    Returns ``(allowed, remaining)`` where ``remaining`` holds
    ``{"day": int, "run": int | None, "case": int}``.
    Uses buffered mutations only (never DML with PENDING_COMMIT_TIMESTAMP followed by reads).
    """
    keys = [day_key, case_key]
    if run_key is not None:
        keys.append(run_key)
    existing = _read_counters(txn, keys)

    day_c = existing.get(day_key) or BudgetCounter(day_key, int(day_max), 0)
    case_c = existing.get(case_key) or BudgetCounter(case_key, int(case_max), 0)
    run_c: BudgetCounter | None = None
    if run_key is not None:
        effective_run_max = int(run_max) if run_max is not None else 0
        run_c = existing.get(run_key) or BudgetCounter(run_key, effective_run_max, 0)

    if day_c.used_attempts >= day_c.max_attempts:
        return False, {
            "day": 0,
            "run": run_c.remaining if run_c is not None else None,
            "case": case_c.remaining,
        }
    if run_c is not None and run_c.used_attempts >= run_c.max_attempts:
        return False, {
            "day": day_c.remaining,
            "run": 0,
            "case": case_c.remaining,
        }
    if case_c.used_attempts >= case_c.max_attempts:
        return False, {
            "day": day_c.remaining,
            "run": run_c.remaining if run_c is not None else None,
            "case": 0,
        }

    to_write = [
        (day_c, day_key in existing),
        (case_c, case_key in existing),
    ]
    if run_c is not None and run_key is not None:
        to_write.append((run_c, run_key in existing))

    for counter, exists in to_write:
        new_used = counter.used_attempts + 1
        if exists:
            txn.update(
                TABLE_BUDGET_COUNTERS,
                columns=["ScopeKey", "UsedAttempts", "UpdatedAt"],
                values=[[counter.scope_key, new_used, spanner.COMMIT_TIMESTAMP]],
            )
        else:
            txn.insert(
                TABLE_BUDGET_COUNTERS,
                columns=[
                    "ScopeKey",
                    "MaxAttempts",
                    "UsedAttempts",
                    "InputTokens",
                    "OutputTokens",
                    "ThrottledCount",
                    "FailedCount",
                    "UpdatedAt",
                ],
                values=[
                    [
                        counter.scope_key,
                        counter.max_attempts,
                        new_used,
                        0,
                        0,
                        0,
                        0,
                        spanner.COMMIT_TIMESTAMP,
                    ]
                ],
            )

    return True, {
        "day": max(0, day_c.max_attempts - (day_c.used_attempts + 1)),
        "run": max(0, run_c.max_attempts - (run_c.used_attempts + 1))
        if run_c is not None
        else None,
        "case": max(0, case_c.max_attempts - (case_c.used_attempts + 1)),
    }


def reserve_attempt(
    database: Any,
    *,
    day_max: int,
    ticket_id: str,
    case_max: int,
    run_id: str | None = None,
    run_max: int | None = None,
    now: datetime.datetime | None = None,
) -> tuple[bool, dict[str, int | None]]:
    """Standalone transactional wrapper around ``reserve_attempt_in_txn``."""
    d_key = day_scope_key(now)
    c_key = case_scope_key(ticket_id)
    r_key = run_scope_key(run_id) if run_id else None

    def _txn(txn: Any) -> tuple[bool, dict[str, int | None]]:
        return reserve_attempt_in_txn(
            txn,
            day_key=d_key,
            day_max=day_max,
            case_key=c_key,
            case_max=case_max,
            run_key=r_key,
            run_max=run_max,
        )

    return database.run_in_transaction(_txn)


def record_usage_in_txn(
    txn: Any,
    *,
    scope_keys: list[str],
    input_tokens: int,
    output_tokens: int,
    throttled: bool = False,
    failed: bool = False,
) -> None:
    """Increment token, throttled, and failed counts for existing budget counters."""
    existing = _read_counters(txn, scope_keys)
    in_tok = max(0, int(input_tokens))
    out_tok = max(0, int(output_tokens))
    t_inc = 1 if throttled else 0
    f_inc = 1 if failed else 0
    for key in scope_keys:
        counter = existing.get(key)
        if counter is None:
            continue
        txn.update(
            TABLE_BUDGET_COUNTERS,
            columns=[
                "ScopeKey",
                "InputTokens",
                "OutputTokens",
                "ThrottledCount",
                "FailedCount",
                "UpdatedAt",
            ],
            values=[
                [
                    key,
                    counter.input_tokens + in_tok,
                    counter.output_tokens + out_tok,
                    counter.throttled_count + t_inc,
                    counter.failed_count + f_inc,
                    spanner.COMMIT_TIMESTAMP,
                ]
            ],
        )


def record_usage(
    database: Any,
    *,
    scope_keys: list[str],
    input_tokens: int,
    output_tokens: int,
    throttled: bool = False,
    failed: bool = False,
) -> None:
    """Standalone transactional wrapper around ``record_usage_in_txn``."""
    database.run_in_transaction(
        lambda txn: record_usage_in_txn(
            txn,
            scope_keys=scope_keys,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            throttled=throttled,
            failed=failed,
        )
    )


def get_budget_snapshot(
    snap: Any,
    *,
    day_max: int,
    case_max: int,
    rush_max: int,
    vip_max: int,
    active_run_ids: list[str] | None = None,
    now: datetime.datetime | None = None,
) -> dict[str, Any]:
    """Read current daily UTC counter and any active run counters on a snapshot."""
    d_key = day_scope_key(now)
    keys = [d_key]
    for rid in active_run_ids or []:
        keys.append(run_scope_key(rid))
    counters = _read_counters(snap, keys)
    day_c = counters.get(d_key) or BudgetCounter(d_key, int(day_max), 0)
    runs_map: dict[str, dict[str, Any]] = {}
    for rid in active_run_ids or []:
        rk = run_scope_key(rid)
        if rk in counters:
            runs_map[rid] = counters[rk].to_dict()
    return {
        "note": "Model-attempt ceilings (UTC day / run / case), not a currency guarantee.",
        "day": day_c.to_dict(),
        "defaults": {
            "daily_max": int(day_max),
            "case_max": int(case_max),
            "rush_max": int(rush_max),
            "vip_max": int(vip_max),
        },
        "runs": runs_map,
    }
