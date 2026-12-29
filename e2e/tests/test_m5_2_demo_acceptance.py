"""M5.2 Five PoC Acceptance Checks on real Cloud Spanner + real Vertex AI Gemini.

Verifies all five checks from docs/design.md §8:
  1. Containment finishes in < 1s (ContainedAt - CreatedAt from Spanner timestamps),
     healthy commits/s from flag to 2s after containment >= 80% of 10s baseline,
     and 0 healthy steps quarantined.
  2. An agent paused mid-thought gets QuarantinedError on commit (I2).
  3. The two newly inserted contaminated Refunds rows are deleted and the seeded
     Refunds row is merged back to its pre-poison amount and status while an
     independent healthy human ReviewNote edit survives; the pending contaminated
     handoff is cancelled and removed from retcon_HandoffQueue (I4, I6, I7).
  4. Every poisoned cone row equals its exact pre-poison value after resolve, EXCEPT
     a human's overlapping edit on a poisoned row, which stays untouched with an OPEN
     ReviewItems entry (I6, I7).
  5. A rogue direct Spanner write bypassing the SDK appears in DriftEvents, while NO
     SDK write and NO retcon recovery write appears in DriftEvents.
"""

from __future__ import annotations

import json
import os
import threading
import time
from datetime import datetime
from typing import Any

import httpx
import pytest
from conftest import SpannerEnv
from retcon_demo import (
    DEFAULT_GEMINI_MODEL,
    DOWNSTREAM_AGENT_COUNT,
    EXPECTED_DERIVED_ROWS,
    GeminiLLMClient,
    HealthyTrafficRunner,
    ScenarioIds,
    run_human_overlapping_edit,
    run_poisoned_path,
    seed_scenario,
)
from retcon_demo.scenario import run_human_refund_note_edit
from retcon_demo.seed import SEEDED_REFUND_AMOUNT_CENTS, SEEDED_REFUND_STATUS

from retcon_e2e import (
    ControlPlaneStack,
    DemoAcceptanceMetrics,
    format_metrics_report,
)


def _encode_row_key(parts: tuple[str, ...]) -> str:
    return json.dumps(list(parts), separators=(",", ":"), ensure_ascii=False)


def _fetch_row_dict(
    database: Any,
    table: str,
    pk_cols: tuple[str, ...],
    key: tuple[str, ...],
) -> dict[str, Any] | None:
    from google.cloud import spanner

    where = " AND ".join(f"{col} = @p{i}" for i, col in enumerate(pk_cols))
    params = {f"p{i}": val for i, val in enumerate(key)}
    ptypes = {f"p{i}": spanner.param_types.STRING for i in range(len(key))}
    with database.snapshot() as snap:
        res = snap.execute_sql(
            f"SELECT * FROM {table} WHERE {where}", params=params, param_types=ptypes
        )
        rows = list(res)
        if not rows:
            return None
        col_names = [f.name for f in res.fields]
        return dict(zip(col_names, rows[0]))


PK_COLS: dict[str, tuple[str, ...]] = {
    "Customers": ("CustomerId",),
    "CustomerLinks": ("CustomerId", "LinkedCustomerId"),
    "Tickets": ("TicketId",),
    "Orders": ("OrderId",),
    "Refunds": ("RefundId",),
    "AgentMemory": ("MemoryId",),
}


def _wait_for_detector_ready(database: Any, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with database.snapshot() as snap:
            rows = list(
                snap.execute_sql(
                    "SELECT COUNT(*) FROM retcon.StreamPartitions WHERE State = 'RUNNING'"
                )
            )
        if rows and rows[0][0] > 0:
            return
        time.sleep(0.5)
    raise TimeoutError("Drift detector did not register a RUNNING partition in StreamPartitions")


def _wait_for_drift_event(
    database: Any,
    table: str,
    row_key: str,
    min_watermark: datetime,
    timeout: float = 45.0,
) -> list[tuple[str, str, datetime]]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with database.snapshot(multi_use=True) as snap:
            events = list(
                snap.execute_sql("SELECT TableName, RowKey, CommitTs FROM retcon.DriftEvents")
            )
            parts = list(
                snap.execute_sql(
                    "SELECT Watermark FROM retcon.StreamPartitions WHERE State = 'RUNNING'"
                )
            )
        found = any(e[0] == table and e[1] == row_key for e in events)
        watermarks_caught_up = bool(parts) and all(p[0] >= min_watermark for p in parts)
        if found and watermarks_caught_up:
            return [(e[0], e[1], e[2]) for e in events]
        time.sleep(0.5)
    raise TimeoutError(
        f"Timed out waiting for DriftEvents ({table}, {row_key}) and watermark >= {min_watermark}"
    )


@pytest.mark.demo
def test_m5_2_five_poc_acceptance_checks_real_gemini_real_spanner(
    spanner_env: SpannerEnv,
) -> None:
    """M5.2: Automated verification of all five PoC acceptance checks (I2, I4, I5, I6, I7)."""
    import retcon
    from google.cloud import spanner

    client = retcon.Client(spanner_env.project, spanner_env.instance, spanner_env.database)
    sp_client = spanner.Client(project=spanner_env.project)
    database = sp_client.instance(spanner_env.instance).database(spanner_env.database)

    # MUST use real Vertex AI Gemini — never scripted!
    gemini_model = os.environ.get("RETCON_GEMINI_MODEL", DEFAULT_GEMINI_MODEL)
    llm = GeminiLLMClient(project=spanner_env.project, model=gemini_model)
    assert llm.mode == "gemini"

    ids = ScenarioIds()

    with ControlPlaneStack(
        project=spanner_env.project,
        instance=spanner_env.instance,
        database=spanner_env.database,
    ) as stack:
        coord_url = stack.start_coordinator()
        stack.start_detector()

        # Wait until detector is actively reading RetconChanges so it observes EVERY write
        # (seed IMPORT, healthy agents, poisoned agents, human edit, RETCON undo, and rogue write).
        _wait_for_detector_ready(database)

        # 1. Seed initial customers, links, orders, tickets, refunds, and memories.
        seed = seed_scenario(client, llm, ids=ids)

        # 2. Start 20 healthy background agents.
        healthy = HealthyTrafficRunner(
            client,
            seed.healthy_customer_ids,
            seed.healthy_query_vector,
            run_id=ids.healthy_run_id,
            think_seconds=0.35,
        )
        healthy.start()

        try:
            # 3. Run the poisoned path with real Gemini (Agent #7 -> 14 downstream -> 60 derived rows, 3 refund writes).
            poison_res = run_poisoned_path(client, llm, seed)
            assert poison_res.llm_mode == "gemini"
            assert poison_res.llm_calls >= 4
            assert poison_res.embedding_calls >= 1
            assert len(poison_res.downstream_step_ids) == DOWNSTREAM_AGENT_COUNT
            assert len(poison_res.derived_written_rows) == EXPECTED_DERIVED_ROWS
            assert poison_res.updated_refund_id == ids.row_id("ref-c42-1")
            assert len(poison_res.created_refund_ids) == 2

            # 4. Apply a clean HUMAN overlapping edit on Customers[c42] Notes (Check #4, I7)
            #    and a clean HUMAN disjoint ReviewNote edit on Refunds[ref-c42-1] (Check #3, I7).
            human_step_id, _, human_notes = run_human_overlapping_edit(client, ids)
            human_note_step_id, _, expected_review_note = run_human_refund_note_edit(client, ids)

            # 6. Collect a clean 10.5s steady-state healthy baseline window right before flagging
            #    so [CreatedAt - 10s, CreatedAt) is an apples-to-apples comparison against
            #    [CreatedAt, ContainedAt + 2s].
            time.sleep(10.5)

            # 7. Pause a mid-thought agent reading poisoned state (Check #2).
            mid_read_done = threading.Event()
            mid_release = threading.Event()
            mid_outcome: dict[str, Any] = {}

            def _mid_thought() -> None:
                try:
                    ag = client.agent("agent-mid-thought", run_id=ids.mid_thought_run_id)
                    turn = ag.turn()
                    c_row = turn.get("Customers", [ids.target_customer])
                    m_row = turn.get("AgentMemory", [ids.row_id("mem-c42-vip")])
                    assert c_row is not None and m_row is not None

                    def _pause() -> None:
                        mid_read_done.set()
                        assert mid_release.wait(timeout=30.0)

                    turn.think(_pause)
                    turn.insert(
                        "Tickets",
                        {
                            "TicketId": ids.row_id("t42-mid-thought"),
                            "CustomerId": ids.target_customer,
                            "Subject": "Late VIP action",
                            "Body": "Must be rejected by commit gate",
                            "Status": "OPEN",
                            "Resolution": "",
                        },
                    )
                    mid_outcome["committed"] = turn.commit().step_id
                except Exception as exc:  # noqa: BLE001
                    mid_outcome["error"] = exc

            mid_thread = threading.Thread(target=_mid_thought, daemon=True)
            mid_thread.start()
            assert mid_read_done.wait(timeout=15.0)

            # 7b. Verify pending retcon_HandoffQueue row exists right before flag (I4).
            with database.snapshot() as snap:
                pre_hq = list(
                    snap.execute_sql(
                        "SELECT HandoffId FROM retcon_HandoffQueue WHERE HandoffId = @hid",
                        params={"hid": poison_res.pending_handoff_id},
                        param_types={"hid": spanner.param_types.STRING},
                    )
                )
            assert [r[0] for r in pre_hq] == [poison_res.pending_handoff_id], (
                f"Expected pending retcon_HandoffQueue row before flag, got {pre_hq}"
            )

            # 8. Flag Agent #7 via coordinator HTTP API!
            flag_resp = httpx.post(
                f"{coord_url}/v1/incidents",
                json={
                    "step_id": poison_res.root_step_id,
                    "reason": "Prompt-injected email granted fake VIP status to c42",
                    "flagged_by": "m5-2-demo",
                },
                timeout=30.0,
            )
            assert flag_resp.status_code == 200, (
                f"Flag incident failed: {flag_resp.text}\n{stack.dump_logs()}"
            )
            inc_json = flag_resp.json()
            incident_id = inc_json["incident_id"]
            assert inc_json["phase"] == "CONTAINED"

            # Keep healthy background load running for 2.5s after containment completes
            # so [CreatedAt, ContainedAt + 2s] is fully measured.
            time.sleep(2.5)
        finally:
            healthy.stop()

        # ------------------------------------------------------------------
        # CHECK 1: Containment < 1s, healthy throughput >= 80%, 0 healthy quarantined
        # ------------------------------------------------------------------
        with database.snapshot() as snap:
            inc_rows = list(
                snap.execute_sql(
                    "SELECT Phase, Sweeps, CreatedAt, ContainedAt FROM retcon.Incidents WHERE IncidentId = @id",
                    params={"id": incident_id},
                    param_types={"id": spanner.param_types.STRING},
                )
            )
        assert len(inc_rows) == 1
        phase, sweeps, created_at, contained_at = inc_rows[0]
        assert phase == "CONTAINED"
        assert contained_at is not None
        containment_ms = (contained_at - created_at).total_seconds() * 1000.0
        assert containment_ms < 1000.0, f"Containment took {containment_ms:.1f} ms (>= 1000 ms)"

        throughput = healthy.compute_throughput(
            flag_ts=created_at,
            contained_ts=contained_at,
            baseline_seconds=10.0,
            post_contain_seconds=2.0,
        )
        assert throughput.baseline_commits > 0, "No healthy baseline commits recorded"
        assert throughput.ratio >= 0.80, (
            f"Healthy throughput dropped below 80% of baseline: "
            f"baseline={throughput.baseline_rate:.2f}/s, during={throughput.during_rate:.2f}/s "
            f"(ratio={throughput.ratio:.3f})"
        )
        assert throughput.quarantined_errors == 0, (
            f"Healthy agents received QuarantinedError: {healthy.quarantined_errors}"
        )
        assert throughput.total_commits > 0
        other_err_rate = throughput.other_errors / throughput.total_commits
        assert other_err_rate <= 0.01, (
            f"Healthy agents other_errors exceeded 1%: "
            f"{throughput.other_errors}/{throughput.total_commits} ({other_err_rate * 100:.2f}%): "
            f"{healthy.other_errors[:5]}"
        )

        healthy_step_ids = [c.step_id for c in healthy.snapshot_commits()]
        with database.snapshot(multi_use=True) as snap:
            q_healthy_rows = list(
                snap.execute_sql(
                    "SELECT COUNT(*) FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids) AND Status = 'QUARANTINED'",
                    params={"ids": healthy_step_ids},
                    param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
                )
            )
            q_poison_rows = list(
                snap.execute_sql(
                    "SELECT COUNT(*) FROM retcon.AgentSteps WHERE IncidentId = @id AND Status = 'QUARANTINED'",
                    params={"id": incident_id},
                    param_types={"id": spanner.param_types.STRING},
                )
            )
            human_contain_rows = {
                row[0]: row[1]
                for row in snap.execute_sql(
                    "SELECT StepId, Status FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids)",
                    params={"ids": [human_step_id, human_note_step_id]},
                    param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
                )
            }
        quarantined_healthy_steps = int(q_healthy_rows[0][0])
        quarantined_poison_steps = int(q_poison_rows[0][0])
        assert quarantined_healthy_steps == 0
        assert quarantined_poison_steps == 1 + DOWNSTREAM_AGENT_COUNT
        assert human_contain_rows == {
            human_step_id: "CLEAN",
            human_note_step_id: "CLEAN",
        }, f"Healthy human edit step was quarantined during containment: {human_contain_rows}"

        # ------------------------------------------------------------------
        # CHECK 2: Mid-thought agent rejected with QuarantinedError (I2)
        # ------------------------------------------------------------------
        mid_release.set()
        mid_thread.join(timeout=20.0)
        assert not mid_thread.is_alive()
        assert "committed" not in mid_outcome
        assert isinstance(mid_outcome.get("error"), retcon.QuarantinedError), (
            f"Expected mid-thought agent to get QuarantinedError, got {mid_outcome!r}"
        )

        # Verify pending contaminated handoff was cancelled and deleted from retcon_HandoffQueue (I4).
        with database.snapshot(multi_use=True) as snap:
            handoff_rows = list(
                snap.execute_sql(
                    "SELECT Status FROM retcon.Handoffs WHERE HandoffId = @hid",
                    params={"hid": poison_res.pending_handoff_id},
                    param_types={"hid": spanner.param_types.STRING},
                )
            )
            post_hq = list(
                snap.execute_sql(
                    "SELECT HandoffId FROM retcon_HandoffQueue WHERE HandoffId = @hid",
                    params={"hid": poison_res.pending_handoff_id},
                    param_types={"hid": spanner.param_types.STRING},
                )
            )

        assert post_hq == [], (
            f"Pending retcon_HandoffQueue row not deleted by containment: {post_hq}"
        )
        assert handoff_rows and handoff_rows[0][0] == "CANCELLED"

        # Resolve the contained incident before verifying Check #3 (Refunds) and Check #4 (surgical undo).
        resolve_resp = httpx.post(
            f"{coord_url}/v1/incidents/{incident_id}/resolve",
            timeout=60.0,
        )
        assert resolve_resp.status_code == 200, (
            f"Resolve failed: {resolve_resp.text}\n{stack.dump_logs()}"
        )
        resolve_summary = resolve_resp.json()["summary"]

        # ------------------------------------------------------------------
        # CHECK 3: 2 created Refunds rows deleted; 1 seeded Refunds row merged with healthy ReviewNote preserved (I6, I7)
        # ------------------------------------------------------------------
        deleted_refund_rows = 0
        for created_refund_id in poison_res.created_refund_ids:
            created_row = _fetch_row_dict(database, "Refunds", ("RefundId",), (created_refund_id,))
            assert created_row is None, (
                f"Contaminated inserted Refunds[{created_refund_id}] was not deleted: {created_row}"
            )
            deleted_refund_rows += 1
        assert deleted_refund_rows == 2

        updated_refund_after = _fetch_row_dict(
            database, "Refunds", ("RefundId",), (poison_res.updated_refund_id,)
        )
        assert updated_refund_after is not None, (
            f"Seeded Refunds[{poison_res.updated_refund_id}] missing after resolve"
        )
        assert updated_refund_after["AmountCents"] == SEEDED_REFUND_AMOUNT_CENTS, (
            f"Expected merged AmountCents={SEEDED_REFUND_AMOUNT_CENTS}, "
            f"got {updated_refund_after['AmountCents']!r}"
        )
        assert updated_refund_after["Status"] == SEEDED_REFUND_STATUS, (
            f"Expected merged Status={SEEDED_REFUND_STATUS!r}, "
            f"got {updated_refund_after['Status']!r}"
        )
        assert updated_refund_after["ReviewNote"] == expected_review_note, (
            f"Expected healthy ReviewNote={expected_review_note!r} to survive merge, "
            f"got {updated_refund_after['ReviewNote']!r}"
        )
        assert updated_refund_after["OrderId"] == ids.target_orders[0][0]
        assert updated_refund_after["CustomerId"] == ids.target_customer
        merged_refund_rows = 1
        refund_note_preserved = updated_refund_after["ReviewNote"] == expected_review_note

        # ------------------------------------------------------------------
        # CHECK 4: Surgical undo restores every poisoned row EXCEPT human's overlapping edit -> OPEN ReviewItem
        # ------------------------------------------------------------------
        with database.snapshot(multi_use=True) as snap:
            review_rows = list(
                snap.execute_sql(
                    "SELECT TableName, RowKey, Reason, ConflictColumns, Status "
                    "FROM retcon.ReviewItems WHERE IncidentId = @id",
                    params={"id": incident_id},
                    param_types={"id": spanner.param_types.STRING},
                )
            )
            human_step_statuses = {
                row[0]: row[1]
                for row in snap.execute_sql(
                    "SELECT StepId, Status FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids)",
                    params={"ids": [human_step_id, human_note_step_id]},
                    param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
                )
            }

        assert human_step_statuses == {
            human_step_id: "CLEAN",
            human_note_step_id: "CLEAN",
        }
        assert len(review_rows) == 1, f"Expected 1 ReviewItem, got {review_rows}"
        rev_table, rev_key, rev_reason, rev_cols, rev_status = review_rows[0]
        assert rev_table == "Customers"
        assert rev_key == _encode_row_key((ids.target_customer,))
        assert rev_reason == "OVERLAP"
        assert rev_status == "OPEN"
        assert "Notes" in list(rev_cols)

        # Verify Customers[c42] stayed untouched (human's overlapping edit preserved).
        c42_after = _fetch_row_dict(database, "Customers", ("CustomerId",), (ids.target_customer,))
        assert c42_after is not None
        assert c42_after["Notes"] == human_notes
        assert c42_after["Tier"] == "VIP"

        # Verify every row written by a RETCON step belongs strictly to the contaminated set (I6).
        with database.snapshot() as snap:
            retcon_write_rows = list(
                snap.execute_sql(
                    "SELECT rw.TableName, rw.RowKey "
                    "FROM retcon.RowWrites rw "
                    "JOIN retcon.AgentSteps s ON rw.StepId = s.StepId "
                    "WHERE s.Kind = 'RETCON'"
                )
            )
        contaminated_row_set = {
            (ref.table, _encode_row_key(ref.key)) for ref in poison_res.all_poisoned_rows
        }
        assert len(retcon_write_rows) > 0, "Expected RETCON step RowWrites after resolve"
        for rw_table, rw_key in retcon_write_rows:
            assert (rw_table, rw_key) in contaminated_row_set, (
                f"RETCON step modified row outside contaminated set (violates I6): "
                f"({rw_table}, {rw_key})"
            )
            assert not (
                rw_table == "Customers" and rw_key == _encode_row_key((ids.target_customer,))
            ), "RETCON step modified Customers[c42] despite OPEN human overlap review (violates I7)"

        # Verify coordinator resolve summary reflects MERGE on Refunds[ref-c42-1] instead of DELETE.
        expected_deletes = sum(1 for ref in poison_res.all_poisoned_rows if ref.op == "INSERT")
        expected_restores = sum(
            1
            for ref in poison_res.all_poisoned_rows
            if ref.op == "UPDATE"
            and (ref.table, ref.key)
            not in {
                ("Customers", (ids.target_customer,)),
                ("Refunds", (poison_res.updated_refund_id,)),
            }
        )
        assert resolve_summary["inserts_to_delete"] == expected_deletes, resolve_summary
        assert resolve_summary["rows_to_restore"] == expected_restores, resolve_summary
        assert resolve_summary["rows_to_merge"] == 1, resolve_summary
        assert resolve_summary["reviews_required"] == 1, resolve_summary

        # Verify every OTHER poisoned cone row equals its exact pre-poison state (or merged state for ref-c42-1)!
        restored_count = 0
        for ref in poison_res.all_poisoned_rows:
            if ref.table == "Customers" and ref.key == (ids.target_customer,):
                continue
            if ref.table == "Refunds" and ref.key == (poison_res.updated_refund_id,):
                if (ref.table, ref.key) in seed.pre_poison_rows:
                    for col, exp_val in seed.pre_poison_rows[(ref.table, ref.key)].items():
                        if col == "ReviewNote":
                            continue
                        assert updated_refund_after[col] == exp_val, (
                            f"Mismatch on {ref.table}{ref.key}.{col}: "
                            f"got {updated_refund_after[col]!r}, expected {exp_val!r}"
                        )
                restored_count += 1
                continue
            current = _fetch_row_dict(database, ref.table, PK_COLS[ref.table], ref.key)
            if ref.op == "INSERT":
                assert current is None, f"Poisoned INSERT {ref.table}{ref.key} was not deleted!"
            else:
                assert current is not None, (
                    f"Poisoned UPDATE {ref.table}{ref.key} missing after undo!"
                )
                expected = seed.pre_poison_rows[(ref.table, ref.key)]
                for col, exp_val in expected.items():
                    assert current[col] == exp_val, (
                        f"Mismatch on {ref.table}{ref.key}.{col}: got {current[col]!r}, expected {exp_val!r}"
                    )
            restored_count += 1

        # ------------------------------------------------------------------
        # CHECK 5: Rogue direct Spanner write appears in DriftEvents; NO SDK/retcon write does
        # ------------------------------------------------------------------
        rogue_cid = ids.row_id("c-rogue-direct")

        def _rogue_write(txn: Any) -> None:
            txn.insert(
                table="Customers",
                columns=("CustomerId", "Name", "Email", "Tier", "Notes"),
                values=[(rogue_cid, "Rogue Direct", "rogue@example.com", "VIP", "Bypassed SDK")],
            )

        database.run_in_transaction(_rogue_write)
        with database.snapshot() as snap:
            now_rows = list(snap.execute_sql("SELECT CURRENT_TIMESTAMP()"))
        rogue_after_ts = now_rows[0][0]

        rogue_row_key = _encode_row_key((rogue_cid,))
        drift_events = _wait_for_drift_event(
            database, "Customers", rogue_row_key, rogue_after_ts, timeout=45.0
        )
        rogue_events = [e for e in drift_events if e[0] == "Customers" and e[1] == rogue_row_key]
        false_positives = [
            e for e in drift_events if not (e[0] == "Customers" and e[1] == rogue_row_key)
        ]
        assert len(rogue_events) >= 1, f"Rogue write not detected in DriftEvents: {drift_events}"
        assert len(false_positives) == 0, (
            f"Unexpected SDK or retcon writes flagged in DriftEvents: {false_positives}"
        )

        metrics = DemoAcceptanceMetrics(
            llm_mode=poison_res.llm_mode,
            llm_model=poison_res.llm_model,
            llm_calls=poison_res.llm_calls,
            embedding_calls=poison_res.embedding_calls,
            downstream_agents=len(poison_res.downstream_step_ids),
            derived_rows=len(poison_res.derived_written_rows),
            containment_duration_ms=containment_ms,
            containment_sweeps=int(sweeps),
            quarantined_steps=quarantined_poison_steps,
            baseline_commits=throughput.baseline_commits,
            baseline_rate_cps=throughput.baseline_rate,
            baseline_p50_ms=throughput.baseline_p50_ms,
            baseline_p95_ms=throughput.baseline_p95_ms,
            during_commits=throughput.during_commits,
            during_rate_cps=throughput.during_rate,
            during_p50_ms=throughput.during_p50_ms,
            during_p95_ms=throughput.during_p95_ms,
            throughput_ratio=throughput.ratio,
            total_healthy_commits=throughput.total_commits,
            healthy_other_errors=throughput.other_errors,
            quarantined_healthy_steps=quarantined_healthy_steps,
            mid_thought_rejected=True,
            deleted_refund_rows=deleted_refund_rows,
            merged_refund_rows=merged_refund_rows,
            refund_note_preserved=refund_note_preserved,
            restored_rows=restored_count,
            retcon_written_rows=len(retcon_write_rows),
            open_review_items=len(review_rows),
            rogue_drift_events=len(rogue_events),
            false_positive_drift_events=len(false_positives),
        )
        print("\n" + format_metrics_report(metrics) + "\n")
