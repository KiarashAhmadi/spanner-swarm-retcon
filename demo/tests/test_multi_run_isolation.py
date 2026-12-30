"""Multi-run isolation integration test on a shared Cloud Spanner database.

Verifies that running the support swarm scenario twice in the same database —
with the first run's Agent #7 flagged and quarantined in between — never causes
the second run to resume the quarantined Agent #7 conversation or collide on rows.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

import httpx
import pytest
from conftest import SpannerEnv, ensure_retcon_e2e

from retcon_demo import (
    DOWNSTREAM_AGENT_COUNT,
    EXPECTED_DERIVED_ROWS,
    HealthyTrafficRunner,
    ScenarioIds,
    ScriptedLLMClient,
    run_human_overlapping_edit,
    run_poisoned_path,
    seed_scenario,
)
from retcon_demo.portal.mcp_client import SyncStreamableHTTPMCPClient

if TYPE_CHECKING:
    from retcon_e2e import ManagedMCPServer


@pytest.mark.integration
def test_multi_run_isolation_after_quarantine(
    spanner_env: SpannerEnv,
    demo_mcp_server: ManagedMCPServer,
    demo_mcp_client: SyncStreamableHTTPMCPClient,
) -> None:
    """Running the scenario twice in one DB after flagging Run 1 lets Run 2 commit cleanly."""
    ensure_retcon_e2e()
    from google.cloud import spanner
    from retcon_e2e import ControlPlaneStack

    client = demo_mcp_client
    sp_client = spanner.Client(project=spanner_env.project)
    database = sp_client.instance(spanner_env.instance).database(spanner_env.database)
    llm = ScriptedLLMClient()

    ids1 = ScenarioIds.unique("multi1")
    ids2 = ScenarioIds.unique("multi2")
    assert ids1.poison_run_id != ids2.poison_run_id
    assert ids1.seed_run_id != ids2.seed_run_id
    assert ids1.healthy_run_id != ids2.healthy_run_id
    assert ids1.human_run_id != ids2.human_run_id
    assert ids1.mid_thought_run_id != ids2.mid_thought_run_id

    try:
        with ControlPlaneStack(
            project=spanner_env.project,
            instance=spanner_env.instance,
            database=spanner_env.database,
        ) as stack:
            coord_url = stack.start_coordinator()

            # Run 1: seed -> poison -> flag agent-07 -> quarantine entire cone.
            seed1 = seed_scenario(client, llm, ids=ids1, healthy_agents=2)
            assert seed1.import_step_ids and seed1.import_step_ids[-1] == seed1.import_step_id
            res1 = run_poisoned_path(client, llm, seed1)
            assert len(res1.downstream_step_ids) == DOWNSTREAM_AGENT_COUNT
            assert len(res1.derived_written_rows) == EXPECTED_DERIVED_ROWS

            flag_resp = httpx.post(
                f"{coord_url}/v1/incidents",
                json={
                    "step_id": res1.root_step_id,
                    "reason": "Multi-run isolation test: flag Run 1",
                    "flagged_by": "test-multi-run",
                },
                timeout=30.0,
            )
            assert flag_resp.status_code == 200, (
                f"Flag Run 1 failed: {flag_resp.text}\n"
                f"{stack.dump_logs()}\n{demo_mcp_server.dump_logs()}"
            )
            assert flag_resp.json()["phase"] == "CONTAINED"

            # Run 2 in the SAME database: must NOT resume Run 1's quarantined agent-07 conversation.
            seed2 = seed_scenario(client, llm, ids=ids2, healthy_agents=2)
            assert seed2.import_step_ids and seed2.import_step_ids[-1] == seed2.import_step_id
            healthy2 = HealthyTrafficRunner(
                client,
                seed2.healthy_customer_ids,
                seed2.healthy_query_vector,
                run_id=ids2.healthy_run_id,
                think_seconds=0.1,
            )
            healthy2.start()
            try:
                res2 = run_poisoned_path(client, llm, seed2)
                human2_step_id, _, _ = run_human_overlapping_edit(client, ids2)
                time.sleep(0.4)
            finally:
                healthy2.stop()

        assert len(res2.downstream_step_ids) == DOWNSTREAM_AGENT_COUNT
        assert len(res2.derived_written_rows) == EXPECTED_DERIVED_ROWS
        assert healthy2.quarantined_errors == []
        assert healthy2.other_errors == []
        assert len(healthy2.commits) > 0

        run1_steps = list(res1.all_poisoned_step_ids)
        run2_steps = [*res2.all_poisoned_step_ids, *seed2.import_step_ids, human2_step_id]
        with database.snapshot(multi_use=True) as snap:
            r1_rows = list(
                snap.execute_sql(
                    "SELECT StepId, Status FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids)",
                    params={"ids": run1_steps},
                    param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
                )
            )
            r2_rows = list(
                snap.execute_sql(
                    "SELECT StepId, Status, PrevStepId FROM retcon.AgentSteps "
                    "WHERE StepId IN UNNEST(@ids)",
                    params={"ids": run2_steps},
                    param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
                )
            )
    finally:
        sp_client.close()

    assert len(r1_rows) == len(run1_steps)
    assert all(status == "QUARANTINED" for _, status in r1_rows)

    assert len(r2_rows) == len(run2_steps)
    assert all(status == "CLEAN" for _, status, _ in r2_rows)
    # Run 2's agent-07 must start a fresh conversation (PrevStepId is NULL, never Run 1's step).
    r2_root = next(row for row in r2_rows if row[0] == res2.root_step_id)
    assert r2_root[2] is None, f"Run 2 agent-07 unexpectedly chained from {r2_root[2]!r}"
