"""M5.1 integration test: runs the e-commerce support swarm scenario against real Spanner.

Uses scripted LLM mode and a unique ID prefix so it can safely share a temporary
test database with other integration tests. Real Gemini verification is executed
by M5.2 (`make check-demo`).
"""

from __future__ import annotations

import os
import time
import uuid

import pytest

from retcon_demo import (
    DOWNSTREAM_AGENT_COUNT,
    EXPECTED_DERIVED_ROWS,
    HealthyTrafficRunner,
    ScenarioIds,
    ScriptedLLMClient,
    run_poisoned_path,
    seed_scenario,
)


@pytest.mark.integration
def test_m5_1_support_swarm_scenario_on_spanner() -> None:
    """M5.1: Scenario seeds via IMPORT, runs poisoned 14-agent/60-row cone alongside healthy load."""
    import retcon
    from google.cloud import spanner

    project = os.environ.get("RETCON_SPANNER_PROJECT")
    instance = os.environ.get("RETCON_SPANNER_INSTANCE")
    database_id = os.environ.get("RETCON_TEST_DATABASE") or os.environ.get("RETCON_DATABASE")
    if not (project and instance and database_id):
        pytest.fail("Set RETCON_SPANNER_PROJECT, RETCON_SPANNER_INSTANCE, RETCON_TEST_DATABASE")

    prefix = f"m51-{uuid.uuid4().hex[:6]}-"
    ids = ScenarioIds(prefix=prefix)
    client = retcon.Client(project, instance, database_id)
    llm = ScriptedLLMClient()

    seed = seed_scenario(client, llm, ids=ids, healthy_agents=4, run_id=f"{prefix}seed")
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
    assert len(res.escrowed_action_ids) == 2
    assert healthy.quarantined_errors == []
    assert healthy.other_errors == []
    assert len(healthy.commits) > 0

    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(database_id)
    with database.snapshot() as snap:
        step_rows = list(
            snap.execute_sql(
                "SELECT COUNT(*) FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids)",
                params={"ids": list(res.all_poisoned_step_ids)},
                param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
            )
        )
    assert step_rows[0][0] == 1 + DOWNSTREAM_AGENT_COUNT
