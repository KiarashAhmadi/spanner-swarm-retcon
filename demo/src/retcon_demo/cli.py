"""Command-line entry point to run the support swarm demo workload via retcon-mcp."""

from __future__ import annotations

import argparse
import os
import time

from retcon_demo.healthy import HealthyTrafficRunner
from retcon_demo.llm import DEFAULT_GEMINI_MODEL, build_llm_client
from retcon_demo.portal.mcp_client import (
    AUTH_MODE_CLOUD_RUN,
    AUTH_MODE_NONE,
    SyncOIDCTokenProvider,
    SyncStreamableHTTPMCPClient,
)
from retcon_demo.scenario import run_poisoned_path
from retcon_demo.seed import DEFAULT_HEALTHY_AGENT_COUNT, ScenarioIds, seed_scenario


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run Retcon e-commerce support swarm scenario via retcon-mcp."
    )
    parser.add_argument(
        "--mcp-url",
        default=os.environ.get("RETCON_MCP_URL", ""),
        help="Base URL (or /mcp endpoint) of the retcon-mcp server (default: RETCON_MCP_URL).",
    )
    parser.add_argument(
        "--auth-mode",
        choices=(AUTH_MODE_CLOUD_RUN, AUTH_MODE_NONE),
        default=(os.environ.get("RETCON_MCP_AUTH_MODE") or AUTH_MODE_CLOUD_RUN).strip(),
        help=(
            "Authentication mode for retcon-mcp requests "
            f"(default: RETCON_MCP_AUTH_MODE or {AUTH_MODE_CLOUD_RUN!r})."
        ),
    )
    parser.add_argument(
        "--mcp-audience",
        default=os.environ.get("RETCON_MCP_AUDIENCE") or None,
        help="Optional OIDC token audience override (default: RETCON_MCP_AUDIENCE or MCP origin).",
    )
    parser.add_argument(
        "--project",
        default=(
            os.environ.get("GOOGLE_CLOUD_PROJECT")
            or os.environ.get("RETCON_SPANNER_PROJECT")
            or None
        ),
        help=(
            "GCP project ID for Vertex AI Gemini (required only when --llm=gemini; "
            "default: GOOGLE_CLOUD_PROJECT or RETCON_SPANNER_PROJECT)."
        ),
    )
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

    mcp_url = args.mcp_url.strip()
    if not mcp_url:
        parser.error("--mcp-url or RETCON_MCP_URL is required")

    project = args.project.strip() if args.project else None
    if args.llm == "gemini" and not project:
        parser.error(
            "--project (or GOOGLE_CLOUD_PROJECT / RETCON_SPANNER_PROJECT) is required "
            "when --llm=gemini"
        )

    audience = args.mcp_audience.strip() if args.mcp_audience else None
    # Prefer the built-in cloud-run OIDC provider; allow an optional explicit token only via env
    # (never CLI argv, which is visible in process listings).
    id_token = (os.environ.get("RETCON_MCP_ID_TOKEN") or "").strip() or None
    token_provider = (
        SyncOIDCTokenProvider(
            auth_mode=args.auth_mode,
            token_fetcher=lambda _aud, tok=id_token: tok,
        )
        if id_token is not None
        else None
    )

    llm = build_llm_client(args.llm, project=project, model=args.model)
    ids = ScenarioIds(prefix=args.prefix)

    with SyncStreamableHTTPMCPClient(
        mcp_url,
        auth_mode=args.auth_mode,
        audience=audience,
        token_provider=token_provider,
        max_keepalive_connections=max(32, args.healthy_agents + 4),
        max_connections=max(64, args.healthy_agents * 2 + 8),
        client_name="retcon-demo-cli",
    ) as client:
        seed = seed_scenario(client, llm, ids=ids, healthy_agents=args.healthy_agents)
        print(
            f"Seeded scenario (import_step_id={seed.import_step_id}, "
            f"batches={len(seed.import_step_ids)}, run_suffix={ids.run_suffix})"
        )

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
