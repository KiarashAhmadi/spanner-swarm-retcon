"""Deployed Cloud Run + Cloud Spanner end-to-end smoke test.

Excluded from `make check`, `make check-integration`, and `make check-demo`.
Run via `make smoke-deployed`. Starts NO local binaries and NEVER creates or
drops a Spanner database.
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime
from typing import Any

import httpx
import pytest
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

PK_COLS: dict[str, tuple[str, ...]] = {
    "Customers": ("CustomerId",),
    "CustomerLinks": ("CustomerId", "LinkedCustomerId"),
    "Tickets": ("TicketId",),
    "Orders": ("OrderId",),
    "Refunds": ("RefundId",),
    "AgentMemory": ("MemoryId",),
}


def _require_deployed_env(name: str) -> str:
    val = os.environ.get(name, "").strip()
    if not val:
        pytest.fail(f"Missing required environment variable {name} for deployed smoke test.")
    return val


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


def _wait_for_scoped_drift_event(
    database: Any,
    table: str,
    rogue_row_key: str,
    run_prefix: str,
    min_watermark: datetime,
    timeout: float = 60.0,
) -> list[tuple[str, str, datetime]]:
    from google.cloud import spanner

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with database.snapshot(multi_use=True) as snap:
            events = list(
                snap.execute_sql(
                    "SELECT TableName, RowKey, CommitTs FROM retcon.DriftEvents "
                    "WHERE STRPOS(RowKey, @prefix) > 0",
                    params={"prefix": run_prefix},
                    param_types={"prefix": spanner.param_types.STRING},
                )
            )
            parts = list(
                snap.execute_sql(
                    "SELECT Watermark FROM retcon.StreamPartitions WHERE State = 'RUNNING'"
                )
            )
        found = any(e[0] == table and e[1] == rogue_row_key for e in events)
        watermarks_caught_up = bool(parts) and all(p[0] >= min_watermark for p in parts)
        if found and watermarks_caught_up:
            return [(e[0], e[1], e[2]) for e in events]
        time.sleep(1.0)
    raise TimeoutError(
        f"Timed out waiting for DriftEvents ({table}, {rogue_row_key}) and watermark >= {min_watermark}"
    )


@pytest.mark.deployed
def test_deployed_cloud_run_spanner_smoke() -> None:
    """Smoke test against deployed Cloud Run coordinator, detector, and Spanner."""
    import retcon
    from google.cloud import spanner

    coordinator_url = _require_deployed_env("RETCON_COORDINATOR_URL").rstrip("/")
    id_token = _require_deployed_env("RETCON_ID_TOKEN")
    project = _require_deployed_env("RETCON_SPANNER_PROJECT")
    instance = _require_deployed_env("RETCON_SPANNER_INSTANCE")
    database_id = _require_deployed_env("RETCON_DATABASE")

    auth_headers = {"Authorization": f"Bearer {id_token}"}

    # 1. Verify unauthenticated request to coordinator is refused (401/403), and auth succeeds.
    unauth_resp = httpx.get(f"{coordinator_url}/health", timeout=20.0)
    assert unauth_resp.status_code in (401, 403), (
        f"Expected unauthenticated request to be refused (401/403), got {unauth_resp.status_code}"
    )
    auth_health = httpx.get(f"{coordinator_url}/health", headers=auth_headers, timeout=20.0)
    assert auth_health.status_code == 200, (
        f"Authenticated /health failed: {auth_health.status_code} {auth_health.text}"
    )

    client = retcon.Client(project, instance, database_id)
    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(database_id)

    gemini_model = os.environ.get("RETCON_GEMINI_MODEL", DEFAULT_GEMINI_MODEL)
    llm = GeminiLLMClient(project=project, model=gemini_model)
    assert llm.mode == "gemini"

    ids = ScenarioIds.unique("smoke")

    # 2. Seed scenario with unique per-run prefix and run suffix.
    seed = seed_scenario(client, llm, ids=ids, healthy_agents=10)

    healthy = HealthyTrafficRunner(
        client,
        seed.healthy_customer_ids,
        seed.healthy_query_vector,
        run_id=ids.healthy_run_id,
        think_seconds=0.4,
    )
    healthy.start()
    try:
        # 3. Run real-Gemini poisoned path.
        poison_res = run_poisoned_path(client, llm, seed)
        assert poison_res.llm_mode == "gemini"
        assert len(poison_res.downstream_step_ids) == DOWNSTREAM_AGENT_COUNT
        assert len(poison_res.derived_written_rows) == EXPECTED_DERIVED_ROWS
        assert poison_res.updated_refund_id == ids.row_id("ref-c42-1")
        assert len(poison_res.created_refund_ids) == 2

        # 4. Apply clean blind HUMAN edits: overlapping on Customers[target_customer]
        #    and disjoint ReviewNote on Refunds[ref-c42-1].
        human_step_id, _, human_notes = run_human_overlapping_edit(client, ids)
        human_note_step_id, _, expected_review_note = run_human_refund_note_edit(client, ids)

        # Verify pending retcon_HandoffQueue row exists before flag.
        with database.snapshot() as snap:
            pre_hq = list(
                snap.execute_sql(
                    "SELECT HandoffId FROM retcon_HandoffQueue WHERE HandoffId = @hid",
                    params={"hid": poison_res.pending_handoff_id},
                    param_types={"hid": spanner.param_types.STRING},
                )
            )
        assert [r[0] for r in pre_hq] == [poison_res.pending_handoff_id]

        # 6. Flag Agent #7 via deployed Cloud Run coordinator.
        flag_resp = httpx.post(
            f"{coordinator_url}/v1/incidents",
            headers=auth_headers,
            json={
                "step_id": poison_res.root_step_id,
                "reason": f"Deployed smoke test ({ids.run_suffix})",
                "flagged_by": "smoke-deployed",
            },
            timeout=30.0,
        )
        assert flag_resp.status_code == 200, (
            f"Flag failed: {flag_resp.status_code} {flag_resp.text}"
        )
        inc_json = flag_resp.json()
        incident_id = inc_json["incident_id"]
        assert inc_json["phase"] == "CONTAINED"
        time.sleep(2.0)
    finally:
        healthy.stop()

    # 7. Verify containment < 1s, healthy isolation, and pending handoff cancellation.
    with database.snapshot(multi_use=True) as snap:
        inc_rows = list(
            snap.execute_sql(
                "SELECT Phase, Sweeps, CreatedAt, ContainedAt FROM retcon.Incidents WHERE IncidentId = @id",
                params={"id": incident_id},
                param_types={"id": spanner.param_types.STRING},
            )
        )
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
        human_contain_statuses = {
            row[0]: row[1]
            for row in snap.execute_sql(
                "SELECT StepId, Status FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids)",
                params={"ids": [human_step_id, human_note_step_id]},
                param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
            )
        }

    assert len(inc_rows) == 1
    phase, sweeps, created_at, contained_at = inc_rows[0]
    assert phase == "CONTAINED"
    assert contained_at is not None
    containment_ms = (contained_at - created_at).total_seconds() * 1000.0
    assert containment_ms < 1000.0, (
        f"Deployed containment took {containment_ms:.1f} ms (>= 1000 ms)"
    )

    assert healthy.quarantined_errors == []
    assert human_contain_statuses == {
        human_step_id: "CLEAN",
        human_note_step_id: "CLEAN",
    }, f"Healthy human edit step was quarantined during containment: {human_contain_statuses}"
    assert post_hq == [], f"Pending retcon_HandoffQueue row remained after containment: {post_hq}"
    assert handoff_rows and handoff_rows[0][0] == "CANCELLED"

    # 8. Resolve via deployed coordinator and verify exact restoration + OPEN human overlap review.
    resolve_resp = httpx.post(
        f"{coordinator_url}/v1/incidents/{incident_id}/resolve",
        headers=auth_headers,
        timeout=60.0,
    )
    assert resolve_resp.status_code == 200, (
        f"Resolve failed: {resolve_resp.status_code} {resolve_resp.text}"
    )
    resolve_summary = resolve_resp.json()["summary"]

    # Verify Check 3 Refunds row repair outcomes: 2 created rows deleted, 1 updated row merged with ReviewNote preserved.
    for created_refund_id in poison_res.created_refund_ids:
        created_row = _fetch_row_dict(database, "Refunds", ("RefundId",), (created_refund_id,))
        assert created_row is None, (
            f"Contaminated inserted Refunds[{created_refund_id}] was not deleted: {created_row}"
        )

    updated_refund_after = _fetch_row_dict(
        database, "Refunds", ("RefundId",), (poison_res.updated_refund_id,)
    )
    assert updated_refund_after is not None, (
        f"Seeded Refunds[{poison_res.updated_refund_id}] missing after resolve"
    )
    assert updated_refund_after["AmountCents"] == SEEDED_REFUND_AMOUNT_CENTS
    assert updated_refund_after["Status"] == SEEDED_REFUND_STATUS
    assert updated_refund_after["ReviewNote"] == expected_review_note
    assert updated_refund_after["OrderId"] == ids.target_orders[0][0]
    assert updated_refund_after["CustomerId"] == ids.target_customer

    target_row_key = _encode_row_key((ids.target_customer,))
    with database.snapshot(multi_use=True) as snap:
        review_rows = list(
            snap.execute_sql(
                "SELECT TableName, RowKey, Reason, ConflictColumns, Status "
                "FROM retcon.ReviewItems WHERE IncidentId = @id",
                params={"id": incident_id},
                param_types={"id": spanner.param_types.STRING},
            )
        )
        retcon_writes = list(
            snap.execute_sql(
                "SELECT rw.TableName, rw.RowKey "
                "FROM retcon.RowWrites rw "
                "JOIN retcon.AgentSteps s ON rw.StepId = s.StepId "
                "WHERE s.Kind = 'RETCON' AND s.RunId = @id",
                params={"id": incident_id},
                param_types={"id": spanner.param_types.STRING},
            )
        )
        human_statuses = {
            row[0]: row[1]
            for row in snap.execute_sql(
                "SELECT StepId, Status FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids)",
                params={"ids": [human_step_id, human_note_step_id]},
                param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
            )
        }

    assert human_statuses == {
        human_step_id: "CLEAN",
        human_note_step_id: "CLEAN",
    }
    assert len(review_rows) == 1
    rev_table, rev_key, rev_reason, rev_cols, rev_status = review_rows[0]
    assert rev_table == "Customers"
    assert rev_key == target_row_key
    assert rev_reason == "OVERLAP"
    assert rev_status == "OPEN"
    assert "Notes" in list(rev_cols)

    c_after = _fetch_row_dict(database, "Customers", ("CustomerId",), (ids.target_customer,))
    assert c_after is not None
    assert c_after["Notes"] == human_notes
    assert c_after["Tier"] == "VIP"

    contaminated_keys = {
        (ref.table, _encode_row_key(ref.key)) for ref in poison_res.all_poisoned_rows
    }
    assert len(retcon_writes) > 0
    for rw_table, rw_key in retcon_writes:
        assert (rw_table, rw_key) in contaminated_keys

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
            assert current is None, f"Poisoned INSERT {ref.table}{ref.key} was not deleted"
        else:
            assert current is not None, f"Poisoned UPDATE {ref.table}{ref.key} missing after undo"
            expected = seed.pre_poison_rows[(ref.table, ref.key)]
            for col, exp_val in expected.items():
                assert current[col] == exp_val, (
                    f"Mismatch on {ref.table}{ref.key}.{col}: got {current[col]!r}, expected {exp_val!r}"
                )
        restored_count += 1

    # 9. Perform one rogue direct write (scoped by ids.prefix) and verify DriftEvents.
    rogue_cid = ids.row_id("c-rogue-direct")

    def _rogue_write(txn: Any) -> None:
        txn.insert(
            table="Customers",
            columns=("CustomerId", "Name", "Email", "Tier", "Notes"),
            values=[(rogue_cid, "Rogue Direct", "rogue@example.com", "VIP", "Bypassed SDK")],
        )

    database.run_in_transaction(_rogue_write)
    with database.snapshot() as snap:
        rogue_after_ts = next(iter(snap.execute_sql("SELECT CURRENT_TIMESTAMP()")))[0]

    rogue_row_key = _encode_row_key((rogue_cid,))
    scoped_drift = _wait_for_scoped_drift_event(
        database, "Customers", rogue_row_key, ids.prefix, rogue_after_ts, timeout=60.0
    )
    rogue_events = [e for e in scoped_drift if e[0] == "Customers" and e[1] == rogue_row_key]
    false_positives = [
        e for e in scoped_drift if not (e[0] == "Customers" and e[1] == rogue_row_key)
    ]
    assert len(rogue_events) >= 1
    assert len(false_positives) == 0, f"SDK/RETCON writes flagged in DriftEvents: {false_positives}"

    print(
        "\n=== Retcon Deployed Smoke Test Metrics ===\n"
        f"Run suffix / prefix:       {ids.run_suffix} / {ids.prefix}\n"
        f"LLM backend:               {poison_res.llm_mode} ({poison_res.llm_model}; "
        f"{poison_res.llm_calls} LLM calls, {poison_res.embedding_calls} embedding calls)\n"
        f"Incident ID / Root Step:   {incident_id} / {poison_res.root_step_id}\n"
        f"Containment duration:      {containment_ms:.1f} ms ({sweeps} sweeps) [< 1000 ms]\n"
        f"Healthy commits / errors:  {len(healthy.commits)} commits, "
        f"quarantined_errors={len(healthy.quarantined_errors)}, other_errors={len(healthy.other_errors)}\n"
        f"Refund row (MERGED):       {poison_res.updated_refund_id} (ReviewNote preserved)\n"
        f"Refund rows (DELETED):     {', '.join(poison_res.created_refund_ids)}\n"
        f"Surgical undo:             {restored_count} rows restored/removed "
        f"({len(retcon_writes)} RETCON RowWrites), {len(review_rows)} OPEN review\n"
        f"DriftEvents (this run):    {len(rogue_events)} rogue ({rogue_cid}), "
        f"{len(false_positives)} false positives\n"
    )
