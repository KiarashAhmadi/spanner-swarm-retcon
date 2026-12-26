"""Deployed Cloud Run + Cloud Spanner + BigQuery end-to-end smoke test.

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


def _wait_for_action_sent(database: Any, action_id: str, timeout: float = 45.0) -> None:
    from google.cloud import spanner

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with database.snapshot() as snap:
            rows = list(
                snap.execute_sql(
                    "SELECT Status FROM retcon.Actions WHERE ActionId = @aid",
                    params={"aid": action_id},
                    param_types={"aid": spanner.param_types.STRING},
                )
            )
        if rows and rows[0][0] == "SENT":
            return
        time.sleep(0.5)
    raise TimeoutError(
        f"Deployed dispatcher did not mark short-hold Action {action_id} SENT within {timeout}s"
    )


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


def _wait_for_bigquery_archive(
    project: str,
    dataset: str,
    incident_id: str,
    target_row_key: str,
    rogue_row_key: str,
    timeout: float = 120.0,
) -> tuple[int, dict[str, int]]:
    from google.cloud import bigquery

    bq = bigquery.Client(project=project)
    change_sql = f"""
        SELECT COUNT(*) AS cnt
        FROM `{project}.{dataset}.change_records`
        WHERE table_name = 'Customers'
          AND (row_key = @target_key OR row_key = @rogue_key)
    """
    recovery_sql = f"""
        SELECT table_name, COUNT(*) AS cnt
        FROM `{project}.{dataset}.recovery_events`
        WHERE JSON_VALUE(keys, '$.IncidentId') = @incident_id
           OR JSON_VALUE(new_values, '$.IncidentId') = @incident_id
        GROUP BY table_name
    """
    change_cfg = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("target_key", "STRING", target_row_key),
            bigquery.ScalarQueryParameter("rogue_key", "STRING", rogue_row_key),
        ]
    )
    recovery_cfg = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("incident_id", "STRING", incident_id),
        ]
    )

    deadline = time.monotonic() + timeout
    last_change_cnt = 0
    last_recovery_counts: dict[str, int] = {}
    while time.monotonic() < deadline:
        change_rows = list(bq.query(change_sql, job_config=change_cfg).result())
        last_change_cnt = int(change_rows[0]["cnt"]) if change_rows else 0

        rec_rows = list(bq.query(recovery_sql, job_config=recovery_cfg).result())
        last_recovery_counts = {str(r["table_name"]): int(r["cnt"]) for r in rec_rows}

        if last_change_cnt >= 2 and "retcon.Incidents" in last_recovery_counts:
            return last_change_cnt, last_recovery_counts
        time.sleep(3.0)

    raise TimeoutError(
        f"Timed out after {timeout}s waiting for BigQuery archive in {dataset}: "
        f"change_records={last_change_cnt}, recovery_events={last_recovery_counts}"
    )


@pytest.mark.deployed
def test_deployed_cloud_run_spanner_bigquery_smoke() -> None:
    """Smoke test against deployed Cloud Run coordinator, dispatcher, detector, Spanner, and BigQuery."""
    import retcon
    from google.cloud import spanner

    coordinator_url = _require_deployed_env("RETCON_COORDINATOR_URL").rstrip("/")
    id_token = _require_deployed_env("RETCON_ID_TOKEN")
    project = _require_deployed_env("RETCON_SPANNER_PROJECT")
    instance = _require_deployed_env("RETCON_SPANNER_INSTANCE")
    database_id = _require_deployed_env("RETCON_DATABASE")
    bq_dataset = _require_deployed_env("RETCON_BIGQUERY_DATASET")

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

        # 4. Wait until deployed dispatcher marks the short-hold (1s) refund SENT.
        _wait_for_action_sent(database, poison_res.instant_action_id, timeout=45.0)

        # 5. Apply clean blind HUMAN overlapping edit on Customers[target_customer].
        human_step_id, _, human_notes = run_human_overlapping_edit(client, ids)

        # Verify escrowed retcon_ActionQueue rows and pending retcon_HandoffQueue row exist before flag.
        with database.snapshot(multi_use=True) as snap:
            pre_aq = list(
                snap.execute_sql(
                    "SELECT ActionId FROM retcon_ActionQueue WHERE ActionId IN UNNEST(@ids)",
                    params={"ids": poison_res.escrowed_action_ids},
                    param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
                )
            )
            pre_hq = list(
                snap.execute_sql(
                    "SELECT HandoffId FROM retcon_HandoffQueue WHERE HandoffId = @hid",
                    params={"hid": poison_res.pending_handoff_id},
                    param_types={"hid": spanner.param_types.STRING},
                )
            )
        assert {r[0] for r in pre_aq} == set(poison_res.escrowed_action_ids)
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

    # 7. Verify containment < 1s, healthy isolation, and queue/action outcomes.
    with database.snapshot(multi_use=True) as snap:
        inc_rows = list(
            snap.execute_sql(
                "SELECT Phase, Sweeps, CreatedAt, ContainedAt FROM retcon.Incidents WHERE IncidentId = @id",
                params={"id": incident_id},
                param_types={"id": spanner.param_types.STRING},
            )
        )
        action_rows = {
            row[0]: (row[1], row[2])
            for row in snap.execute_sql(
                "SELECT ActionId, Status, SentAt FROM retcon.Actions WHERE ActionId IN UNNEST(@ids)",
                params={"ids": [poison_res.instant_action_id, *poison_res.escrowed_action_ids]},
                param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
            )
        }
        post_aq = list(
            snap.execute_sql(
                "SELECT ActionId FROM retcon_ActionQueue WHERE ActionId IN UNNEST(@ids)",
                params={"ids": poison_res.escrowed_action_ids},
                param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
            )
        )
        post_hq = list(
            snap.execute_sql(
                "SELECT HandoffId FROM retcon_HandoffQueue WHERE HandoffId = @hid",
                params={"hid": poison_res.pending_handoff_id},
                param_types={"hid": spanner.param_types.STRING},
            )
        )

    assert len(inc_rows) == 1
    phase, sweeps, created_at, contained_at = inc_rows[0]
    assert phase == "CONTAINED"
    assert contained_at is not None
    containment_ms = (contained_at - created_at).total_seconds() * 1000.0
    assert containment_ms < 1000.0, (
        f"Deployed containment took {containment_ms:.1f} ms (>= 1000 ms)"
    )

    assert healthy.quarantined_errors == []
    assert post_aq == [], f"Escrowed retcon_ActionQueue rows remained after containment: {post_aq}"
    assert post_hq == [], f"Pending retcon_HandoffQueue row remained after containment: {post_hq}"

    instant_status, instant_sent_at = action_rows[poison_res.instant_action_id]
    assert instant_status == "COMPENSATION_REQUIRED"
    assert instant_sent_at is not None
    for esc_id in poison_res.escrowed_action_ids:
        esc_status, esc_sent_at = action_rows[esc_id]
        assert esc_status == "CANCELLED"
        assert esc_sent_at is None

    # 8. Resolve via deployed coordinator and verify exact restoration + OPEN human overlap review.
    resolve_resp = httpx.post(
        f"{coordinator_url}/v1/incidents/{incident_id}/resolve",
        headers=auth_headers,
        timeout=60.0,
    )
    assert resolve_resp.status_code == 200, (
        f"Resolve failed: {resolve_resp.status_code} {resolve_resp.text}"
    )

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
        human_status = list(
            snap.execute_sql(
                "SELECT Status FROM retcon.AgentSteps WHERE StepId = @sid",
                params={"sid": human_step_id},
                param_types={"sid": spanner.param_types.STRING},
            )
        )

    assert human_status and human_status[0][0] == "CLEAN"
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

    restored_count = 0
    for ref in poison_res.all_poisoned_rows:
        if ref.table == "Customers" and ref.key == (ids.target_customer,):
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

    # 10. Poll BigQuery change_records and recovery_events for this run (up to 2 minutes).
    bq_change_cnt, bq_recovery_counts = _wait_for_bigquery_archive(
        project=project,
        dataset=bq_dataset,
        incident_id=incident_id,
        target_row_key=target_row_key,
        rogue_row_key=rogue_row_key,
        timeout=120.0,
    )

    print(
        "\n=== Retcon Deployed Smoke Test Metrics ===\n"
        f"Run suffix / prefix:       {ids.run_suffix} / {ids.prefix}\n"
        f"LLM backend:               {poison_res.llm_mode} ({poison_res.llm_model}; "
        f"{poison_res.llm_calls} LLM calls, {poison_res.embedding_calls} embedding calls)\n"
        f"Incident ID / Root Step:   {incident_id} / {poison_res.root_step_id}\n"
        f"Containment duration:      {containment_ms:.1f} ms ({sweeps} sweeps) [< 1000 ms]\n"
        f"Healthy commits / errors:  {len(healthy.commits)} commits, "
        f"quarantined_errors={len(healthy.quarantined_errors)}, other_errors={len(healthy.other_errors)}\n"
        f"Refund ActionID (COMP):    {poison_res.instant_action_id} (COMPENSATION_REQUIRED)\n"
        f"Refund ActionIDs (CANCEL): {', '.join(poison_res.escrowed_action_ids)} (CANCELLED)\n"
        f"Surgical undo:             {restored_count} rows restored/removed "
        f"({len(retcon_writes)} RETCON RowWrites), {len(review_rows)} OPEN review\n"
        f"DriftEvents (this run):    {len(rogue_events)} rogue ({rogue_cid}), "
        f"{len(false_positives)} false positives\n"
        f"BigQuery archive:          change_records={bq_change_cnt}, "
        f"recovery_events={bq_recovery_counts}\n"
    )
