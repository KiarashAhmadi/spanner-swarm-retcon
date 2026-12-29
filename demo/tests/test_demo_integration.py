"""M5.1 integration test: runs the e-commerce support swarm scenario via ``retcon-mcp``.

Uses scripted LLM mode and a unique ID prefix so it can safely share a temporary
test database with other integration tests. Real Gemini verification is executed
by M5.2 (`make check-demo`).
"""

from __future__ import annotations

import os
import time
import uuid
from typing import Any

import pytest

from retcon_demo import (
    DOWNSTREAM_AGENT_COUNT,
    EXPECTED_DERIVED_ROWS,
    SEEDED_REFUND_AMOUNT_CENTS,
    SEEDED_REFUND_STATUS,
    HealthyTrafficRunner,
    ScenarioIds,
    ScriptedLLMClient,
    run_human_refund_note_edit,
    run_poisoned_path,
    seed_scenario,
)


@pytest.mark.integration
def test_m5_1_support_swarm_scenario_on_spanner(demo_mcp_client: Any) -> None:
    """M5.1: Scenario seeds via IMPORT, runs poisoned 14-agent/60-row cone alongside healthy load."""
    from google.cloud import spanner

    project = os.environ.get("RETCON_SPANNER_PROJECT")
    instance = os.environ.get("RETCON_SPANNER_INSTANCE")
    database_id = os.environ.get("RETCON_TEST_DATABASE") or os.environ.get("RETCON_DATABASE")
    if not (project and instance and database_id):
        pytest.fail("Set RETCON_SPANNER_PROJECT, RETCON_SPANNER_INSTANCE, RETCON_TEST_DATABASE")

    prefix = f"m51-{uuid.uuid4().hex[:6]}-"
    ids = ScenarioIds(prefix=prefix)
    client = demo_mcp_client
    llm = ScriptedLLMClient()

    seed = seed_scenario(client, llm, ids=ids, healthy_agents=4, run_id=f"{prefix}seed")
    assert seed.import_step_ids
    assert seed.import_step_ids[-1] == seed.import_step_id
    ref1_id = ids.row_id("ref-c42-1")
    assert seed.pre_poison_rows[("Refunds", (ref1_id,))] == {
        "RefundId": ref1_id,
        "OrderId": ids.target_orders[0][0],
        "CustomerId": ids.target_customer,
        "AmountCents": SEEDED_REFUND_AMOUNT_CENTS,
        "Status": SEEDED_REFUND_STATUS,
        "ReviewNote": None,
    }
    healthy = HealthyTrafficRunner(
        client,
        seed.healthy_customer_ids,
        seed.healthy_query_vector,
        run_id=f"{prefix}healthy",
        think_seconds=0.1,
    )
    healthy.start()
    try:
        res = run_poisoned_path(client, llm, seed, run_id=f"{prefix}poison")
        time.sleep(0.5)
    finally:
        healthy.stop()

    assert len(res.downstream_step_ids) == DOWNSTREAM_AGENT_COUNT
    assert len(res.derived_written_rows) == EXPECTED_DERIVED_ROWS
    assert res.updated_refund_id == ref1_id
    assert res.created_refund_ids == [ids.row_id("ref-c42-2"), ids.row_id("ref-c42-3")]
    assert healthy.quarantined_errors == []
    assert healthy.other_errors == []
    assert len(healthy.commits) > 0

    note_step_id, _, review_note = run_human_refund_note_edit(
        client, ids, run_id=f"{prefix}human-refund"
    )

    sp_client = spanner.Client(project=project)
    try:
        database = sp_client.instance(instance).database(database_id)
        with database.snapshot(multi_use=True) as snap:
            import_rows = list(
                snap.execute_sql(
                    "SELECT StepId, Kind FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids)",
                    params={"ids": list(seed.import_step_ids)},
                    param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
                )
            )
            step_rows = list(
                snap.execute_sql(
                    "SELECT COUNT(*) FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids)",
                    params={"ids": list(res.all_poisoned_step_ids)},
                    param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
                )
            )
            link_input_rows = list(
                snap.execute_sql(
                    "SELECT COUNT(*) FROM retcon.StepInputs "
                    "WHERE StepId IN UNNEST(@ids) AND TableName = 'CustomerLinks'",
                    params={"ids": list(res.downstream_step_ids.values())},
                    param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
                )
            )
            human_rows = list(
                snap.execute_sql(
                    "SELECT Kind FROM retcon.AgentSteps WHERE StepId = @sid",
                    params={"sid": note_step_id},
                    param_types={"sid": spanner.param_types.STRING},
                )
            )
            ref_rows = list(
                snap.execute_sql(
                    "SELECT AmountCents, Status, ReviewNote FROM Refunds WHERE RefundId = @rid",
                    params={"rid": ref1_id},
                    param_types={"rid": spanner.param_types.STRING},
                )
            )
    finally:
        sp_client.close()

    assert len(import_rows) == len(seed.import_step_ids)
    assert all(kind == "IMPORT" for _, kind in import_rows)
    assert step_rows[0][0] == 1 + DOWNSTREAM_AGENT_COUNT
    assert int(link_input_rows[0][0]) >= 1
    assert human_rows == [["HUMAN"]]
    assert ref_rows == [[ids.target_orders[0][1], "APPROVED", review_note]]
