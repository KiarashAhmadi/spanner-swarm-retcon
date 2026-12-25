"""Metrics collection and formatting for the M5.2 PoC acceptance run."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class DemoAcceptanceMetrics:
    llm_mode: str
    llm_model: str
    llm_calls: int
    embedding_calls: int
    downstream_agents: int
    derived_rows: int
    containment_duration_ms: float
    containment_sweeps: int
    quarantined_steps: int
    baseline_commits: int
    baseline_rate_cps: float
    during_commits: int
    during_rate_cps: float
    throughput_ratio: float
    quarantined_healthy_steps: int
    mid_thought_rejected: bool
    cancelled_actions: int
    compensation_actions: int
    payment_server_requests: int
    restored_rows: int
    open_review_items: int
    rogue_drift_events: int
    false_positive_drift_events: int


def format_metrics_report(m: DemoAcceptanceMetrics) -> str:
    lines = [
        "=== Retcon M5.2 PoC Acceptance Metrics ===",
        f"LLM backend:               {m.llm_mode} ({m.llm_model}; {m.llm_calls} LLM calls, {m.embedding_calls} embedding calls)",
        f"Poisoned cone:             1 root + {m.downstream_agents} downstream agents ({m.quarantined_steps} quarantined steps), {m.derived_rows} derived rows",
        f"Check 1 - Containment:     {m.containment_duration_ms:.1f} ms ({m.containment_sweeps} sweeps) [< 1000 ms]",
        (
            f"Check 1 - Healthy rate:    baseline={m.baseline_rate_cps:.2f} commits/s "
            f"({m.baseline_commits} in 10s), during={m.during_rate_cps:.2f} commits/s "
            f"({m.during_commits}), ratio={m.throughput_ratio * 100:.1f}% [>= 80%]"
        ),
        f"Check 1 - Healthy impact:  {m.quarantined_healthy_steps} quarantined healthy steps [== 0]",
        f"Check 2 - Mid-thought:     rejected={m.mid_thought_rejected} [True]",
        (
            f"Check 3 - Escrow actions:  {m.cancelled_actions} CANCELLED, "
            f"{m.compensation_actions} COMPENSATION_REQUIRED, "
            f"{m.payment_server_requests} external payment POST(s)"
        ),
        f"Check 4 - Surgical undo:   {m.restored_rows} poisoned rows restored/removed, {m.open_review_items} OPEN review item(s)",
        f"Check 5 - Drift detector:  {m.rogue_drift_events} rogue write(s) flagged, {m.false_positive_drift_events} false positive(s) [== 0]",
    ]
    return "\n".join(lines)
