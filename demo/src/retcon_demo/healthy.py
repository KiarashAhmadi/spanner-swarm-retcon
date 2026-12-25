"""Healthy background load generator for the e-commerce support swarm.

Runs 20 simulated agents concurrently against healthy customers (h01..h20),
always filtering by CustomerId (including vector_search) so they never read
c42's poisoned rows.
"""

from __future__ import annotations

import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any


@dataclass(frozen=True)
class HealthyCommit:
    agent_id: str
    customer_id: str
    step_id: str
    commit_ts: datetime
    wall_time: float
    commit_latency_ms: float = 0.0


@dataclass(frozen=True)
class ThroughputReport:
    baseline_commits: int
    baseline_seconds: float
    baseline_rate: float
    baseline_p50_ms: float
    baseline_p95_ms: float
    during_commits: int
    during_seconds: float
    during_rate: float
    during_p50_ms: float
    during_p95_ms: float
    ratio: float
    total_commits: int
    quarantined_errors: int
    other_errors: int


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = (len(ordered) - 1) * (pct / 100.0)
    lo = int(idx)
    hi = min(lo + 1, len(ordered) - 1)
    frac = idx - lo
    return ordered[lo] + (ordered[hi] - ordered[lo]) * frac


class HealthyTrafficRunner:
    """Runs N simulated healthy support agents in background threads."""

    def __init__(
        self,
        client: Any,
        customer_ids: list[str],
        query_vector: list[float],
        *,
        run_id: str | None = None,
        think_seconds: float = 0.35,
    ) -> None:
        self._client = client
        self._customer_ids = list(customer_ids)
        self._query_vector = list(query_vector)
        self._run_id = run_id or f"demo-healthy-{uuid.uuid4().hex[:8]}"
        self._think_seconds = think_seconds

        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._threads: list[threading.Thread] = []
        self.commits: list[HealthyCommit] = []
        self.quarantined_errors: list[tuple[str, Exception]] = []
        self.other_errors: list[tuple[str, Exception]] = []

    def start(self) -> None:
        if self._threads:
            raise RuntimeError("HealthyTrafficRunner already started")
        for idx, cid in enumerate(self._customer_ids, start=1):
            t = threading.Thread(
                target=self._worker,
                args=(idx, cid),
                name=f"healthy-{idx:02d}",
                daemon=True,
            )
            self._threads.append(t)
            t.start()

    def stop(self, timeout: float = 15.0) -> None:
        self._stop.set()
        for t in self._threads:
            t.join(timeout=timeout)
        self._threads.clear()

    def snapshot_commits(self) -> list[HealthyCommit]:
        with self._lock:
            return list(self.commits)

    def _is_quarantined_error(self, exc: Exception) -> bool:
        return exc.__class__.__name__ == "QuarantinedError"

    def _worker(self, idx: int, customer_id: str) -> None:
        agent_id = f"healthy-{idx:02d}"
        # Stagger start slightly so commits distribute evenly across time windows.
        stagger = (idx - 1) * (self._think_seconds / max(len(self._customer_ids), 1))
        if self._stop.wait(stagger):
            return

        agent = self._client.agent(agent_id, run_id=self._run_id)
        iteration = 0
        while not self._stop.is_set():
            iteration += 1
            try:
                turn = agent.turn()
                turn.get("Customers", [customer_id])
                if iteration % 2 == 0:
                    turn.vector_search(
                        "AgentMemory",
                        "Embedding",
                        self._query_vector,
                        k=2,
                        where={"CustomerId": customer_id},
                    )
                else:
                    turn.query("Orders", where={"CustomerId": customer_id}, limit=5)

                turn.think(self._sleep_interruptible, self._think_seconds)
                if self._stop.is_set():
                    break

                turn.update(
                    "Customers",
                    {
                        "CustomerId": customer_id,
                        "Notes": f"Healthy check-in #{iteration} by {agent_id}",
                    },
                )
                t_commit_start = time.monotonic()
                res = turn.commit()
                commit_latency_ms = (time.monotonic() - t_commit_start) * 1000.0
                with self._lock:
                    self.commits.append(
                        HealthyCommit(
                            agent_id=agent_id,
                            customer_id=customer_id,
                            step_id=res.step_id,
                            commit_ts=res.commit_ts,
                            wall_time=time.monotonic(),
                            commit_latency_ms=commit_latency_ms,
                        )
                    )
            except Exception as exc:  # noqa: BLE001
                with self._lock:
                    if self._is_quarantined_error(exc):
                        self.quarantined_errors.append((agent_id, exc))
                    else:
                        self.other_errors.append((agent_id, exc))
                if self._stop.wait(0.1):
                    break

    def _sleep_interruptible(self, seconds: float) -> None:
        self._stop.wait(seconds)

    def compute_throughput(
        self,
        *,
        flag_ts: datetime,
        contained_ts: datetime,
        baseline_seconds: float = 10.0,
        post_contain_seconds: float = 2.0,
    ) -> ThroughputReport:
        """Compute healthy commits/s before flag vs [flag_ts, contained_ts + 2s] using Spanner timestamps."""
        baseline_start = flag_ts - timedelta(seconds=baseline_seconds)
        during_end = contained_ts + timedelta(seconds=post_contain_seconds)
        during_seconds = (during_end - flag_ts).total_seconds()
        if during_seconds <= 0:
            raise ValueError("during_end must be after flag_ts")

        with self._lock:
            commits = list(self.commits)
            q_errs = len(self.quarantined_errors)
            o_errs = len(self.other_errors)

        baseline_list = [c for c in commits if baseline_start <= c.commit_ts < flag_ts]
        during_list = [c for c in commits if flag_ts <= c.commit_ts <= during_end]

        baseline_commits = len(baseline_list)
        during_commits = len(during_list)

        baseline_rate = baseline_commits / baseline_seconds
        during_rate = during_commits / during_seconds
        ratio = (during_rate / baseline_rate) if baseline_rate > 0 else 0.0

        baseline_lats = [c.commit_latency_ms for c in baseline_list]
        during_lats = [c.commit_latency_ms for c in during_list]

        return ThroughputReport(
            baseline_commits=baseline_commits,
            baseline_seconds=baseline_seconds,
            baseline_rate=baseline_rate,
            baseline_p50_ms=_percentile(baseline_lats, 50.0),
            baseline_p95_ms=_percentile(baseline_lats, 95.0),
            during_commits=during_commits,
            during_seconds=during_seconds,
            during_rate=during_rate,
            during_p50_ms=_percentile(during_lats, 50.0),
            during_p95_ms=_percentile(during_lats, 95.0),
            ratio=ratio,
            total_commits=len(commits),
            quarantined_errors=q_errs,
            other_errors=o_errs,
        )
