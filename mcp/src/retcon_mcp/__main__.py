"""CLI entrypoint for `retcon-mcp` (streamable HTTP or stdio transport)."""

from __future__ import annotations

import argparse
import os
import sys

import anyio
import uvicorn
from retcon.client import Client

from retcon_mcp.server import RetconMCPServer
from retcon_mcp.turns import DEFAULT_TURN_TTL_SECONDS


def _require_setting(cli_val: str | None, env_name: str) -> str:
    val = (cli_val or os.environ.get(env_name) or "").strip()
    if not val:
        raise SystemExit(
            f"error: {env_name} is required (set environment variable or pass CLI flag)"
        )
    return val


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="retcon-mcp",
        description="Retcon Spanner MCP server (streamable HTTP and stdio transports).",
    )
    parser.add_argument(
        "--transport",
        choices=("http", "stdio"),
        default=os.environ.get("RETCON_MCP_TRANSPORT", "http"),
        help="MCP transport mode (default: RETCON_MCP_TRANSPORT or 'http').",
    )
    parser.add_argument(
        "--host",
        default=os.environ.get("HOST", "0.0.0.0"),
        help="Bind host for HTTP transport (default: HOST or '0.0.0.0').",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("PORT", "8080")),
        help="Bind port for HTTP transport (default: PORT or 8080).",
    )
    parser.add_argument(
        "--project",
        default=None,
        help="GCP project ID (default: RETCON_SPANNER_PROJECT).",
    )
    parser.add_argument(
        "--instance",
        default=None,
        help="Cloud Spanner instance ID (default: RETCON_SPANNER_INSTANCE).",
    )
    parser.add_argument(
        "--database",
        default=None,
        help="Cloud Spanner database ID (default: RETCON_DATABASE).",
    )
    parser.add_argument(
        "--turn-ttl-seconds",
        type=int,
        default=int(os.environ.get("RETCON_MCP_TURN_TTL_SECONDS", str(DEFAULT_TURN_TTL_SECONDS))),
        help=(
            "Pending turn TTL in seconds "
            f"(default: RETCON_MCP_TURN_TTL_SECONDS or {DEFAULT_TURN_TTL_SECONDS})."
        ),
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    project = _require_setting(args.project, "RETCON_SPANNER_PROJECT")
    instance = _require_setting(args.instance, "RETCON_SPANNER_INSTANCE")
    database = _require_setting(args.database, "RETCON_DATABASE")

    client = Client(project, instance, database)
    try:
        server = RetconMCPServer(client, turn_ttl_seconds=args.turn_ttl_seconds)
        if args.transport == "stdio":
            anyio.run(server.run_stdio)
        else:
            app = server.streamable_http_app(host=args.host, streamable_http_path="/mcp")
            uvicorn.run(app, host=args.host, port=args.port, log_level="info")
    finally:
        client.close()


if __name__ == "__main__":
    main(sys.argv[1:])
