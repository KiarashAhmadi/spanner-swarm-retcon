"""Command-line entry point to run the support swarm demo workload against Spanner."""

from __future__ import annotations

import argparse
import os
import time

from retcon_demo.healthy import HealthyTrafficRunner
from retcon_demo.llm import DEFAULT_GEMINI_MODEL, build_llm_client
from retcon_demo.scenario import run_poisoned_path
from retcon_demo.seed import DEFAULT_HEALTHY_AGENT_COUNT, ScenarioIds, seed_scenario


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Retcon e-commerce support swarm scenario.")
    parser.add_argument(
        "--llm",
        choices=("gemini", "scripted"),
        default="gemini",
        help="LLM backend for the poisoned path (default: gemini).",
    )
    parser.add_argument(
        "--model",
        default=os.environ.get("RETCON_GEMINI_MODEL", DEFAULT_GEMINI_MODEL),
        help="Gemini model name when --llm=gemini.",
    )
    parser.add_argument(
        "--healthy-agents",
        type=int,
        default=DEFAULT_HEALTHY_AGENT_COUNT,
        help="Number of concurrent healthy background agents.",
    )
    parser.add_argument(
        "--healthy-seconds",
        type=float,
        default=5.0,
        help="Seconds to run healthy background load after poisoning.",
    )
    parser.add_argument(
        "--prefix",
        default="",
        help="Optional ID prefix for isolating rows in a shared database.",
    )
    args = parser.parse_args(argv)

    project = os.environ["RETCON_SPANNER_PROJECT"]
    instance = os.environ["RETCON_SPANNER_INSTANCE"]
    database = os.environ.get("RETCON_DATABASE") or os.environ["RETCON_TEST_DATABASE"]

    import retcon

    client = retcon.Client(project, instance, database)
    llm = build_llm_client(args.llm, project=project, model=args.model)

    ids = ScenarioIds(prefix=args.prefix)
    seed = seed_scenario(client, llm, ids=ids, healthy_agents=args.healthy_agents)
    print(f"Seeded scenario (import_step_id={seed.import_step_id}, run_suffix={ids.run_suffix})")

    healthy = HealthyTrafficRunner(
        client,
        seed.healthy_customer_ids,
        seed.healthy_query_vector,
        run_id=ids.healthy_run_id,
    )
    healthy.start()
    try:
        result = run_poisoned_path(client, llm, seed)
        print(
            f"Poisoned path complete: root={result.root_step_id}, "
            f"downstream_agents={len(result.downstream_step_ids)}, "
            f"derived_rows={len(result.derived_written_rows)}, "
            f"llm={result.llm_mode}:{result.llm_model} "
            f"(llm_calls={result.llm_calls}, embed_calls={result.embedding_calls})"
        )
        time.sleep(args.healthy_seconds)
    finally:
        healthy.stop()

    print(
        f"Healthy traffic stopped: commits={len(healthy.commits)}, "
        f"quarantined_errors={len(healthy.quarantined_errors)}, "
        f"other_errors={len(healthy.other_errors)}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
