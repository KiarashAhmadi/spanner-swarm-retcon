"""Offline unit tests for retcon_e2e (metrics formatting)."""

from __future__ import annotations

from retcon_e2e import DemoAcceptanceMetrics, format_metrics_report


def test_format_metrics_report_contains_all_checks() -> None:
    m = DemoAcceptanceMetrics(
        llm_mode="gemini",
        llm_model="gemini-3.8-flash",
        llm_calls=15,
        embedding_calls=3,
        downstream_agents=14,
        derived_rows=60,
        containment_duration_ms=320.5,
        containment_sweeps=2,
        quarantined_steps=15,
        baseline_commits=380,
        baseline_rate_cps=38.0,
        baseline_p50_ms=28.0,
        baseline_p95_ms=54.0,
        during_commits=88,
        during_rate_cps=37.9,
        during_p50_ms=30.0,
        during_p95_ms=58.0,
        throughput_ratio=0.997,
        total_healthy_commits=500,
        healthy_other_errors=0,
        quarantined_healthy_steps=0,
        mid_thought_rejected=True,
        deleted_refund_rows=2,
        merged_refund_rows=1,
        refund_note_preserved=True,
        restored_rows=62,
        retcon_written_rows=62,
        open_review_items=1,
        direct_disjoint_preserved=True,
        direct_overlap_routed_to_review=True,
        unexpected_alerts=0,
    )
    report = format_metrics_report(m)
    for needle in (
        "Check 1 - Containment",
        "Check 1 - Healthy latency",
        "Check 2 - Mid-thought",
        "Check 3 - Refund rows",
        "2 deleted",
        "1 merged",
        "refund_note_preserved=True",
        "Check 4 - Surgical undo",
        "Check 5 - Direct edits",
        "disjoint_preserved=True",
        "overlap_review=True",
        "unexpected_alerts=0 [== 0]",
        "gemini-3.8-flash",
    ):
        assert needle in report
