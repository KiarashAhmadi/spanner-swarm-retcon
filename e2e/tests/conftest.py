"""Pytest fixtures for e2e integration and demo tests."""

from __future__ import annotations

import os
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import pytest

from retcon_e2e import (
    DEMO_NAMED_QUERIES,
    ManagedMCPServer,
    load_manifest_named_queries,
    seed_named_queries_from_manifest,
    verify_mcp_named_query_tools,
)


@dataclass(frozen=True)
class SpannerEnv:
    project: str
    instance: str
    database: str


def _require_env(name: str, fallback: str | None = None) -> str:
    val = os.environ.get(name)
    if not val and fallback:
        val = os.environ.get(fallback)
    if not val:
        hint = f"{name} (or {fallback})" if fallback else name
        pytest.fail(
            f"Missing required environment variable {hint}. "
            "Run via `go run ./internal/testdb/withdb -- ...` or set RETCON_TEST_DATABASE."
        )
    return val


@pytest.fixture
def spanner_env() -> SpannerEnv:
    return SpannerEnv(
        project=_require_env("RETCON_SPANNER_PROJECT"),
        instance=_require_env("RETCON_SPANNER_INSTANCE"),
        database=_require_env("RETCON_TEST_DATABASE", fallback="RETCON_DATABASE"),
    )


@pytest.fixture
def mcp_server(spanner_env: SpannerEnv) -> Iterator[ManagedMCPServer]:
    """Start a loopback ``retcon-mcp`` HTTP server against the temporary test database."""
    with ManagedMCPServer(
        project=spanner_env.project,
        instance=spanner_env.instance,
        database=spanner_env.database,
    ) as server:
        yield server


@pytest.fixture
def mcp_client(mcp_server: ManagedMCPServer) -> Iterator[Any]:
    """Provide a thread-safe sync MCP client connected to ``mcp_server``."""
    from retcon_demo.portal.mcp_client import AUTH_MODE_NONE, SyncStreamableHTTPMCPClient

    with SyncStreamableHTTPMCPClient(
        mcp_server.base_url,
        auth_mode=AUTH_MODE_NONE,
        timeout=60.0,
    ) as client:
        yield client


@pytest.fixture
def demo_mcp_server(spanner_env: SpannerEnv) -> Iterator[ManagedMCPServer]:
    """Seed demo named queries from ``demo/infra/support-swarm.example.yaml``, then start ``retcon-mcp``."""
    from google.cloud import spanner

    sp_client = spanner.Client(project=spanner_env.project)
    try:
        database = sp_client.instance(spanner_env.instance).database(spanner_env.database)
        seed_named_queries_from_manifest(database, query_names=DEMO_NAMED_QUERIES)
    finally:
        sp_client.close()

    with ManagedMCPServer(
        project=spanner_env.project,
        instance=spanner_env.instance,
        database=spanner_env.database,
    ) as server:
        yield server


@pytest.fixture
def demo_mcp_client(demo_mcp_server: ManagedMCPServer) -> Iterator[Any]:
    """Provide a thread-safe sync MCP client connected to ``demo_mcp_server``."""
    from retcon_demo.portal.mcp_client import AUTH_MODE_NONE, SyncStreamableHTTPMCPClient

    expected = load_manifest_named_queries(query_names=DEMO_NAMED_QUERIES)
    with SyncStreamableHTTPMCPClient(
        demo_mcp_server.base_url,
        auth_mode=AUTH_MODE_NONE,
        timeout=60.0,
    ) as client:
        verify_mcp_named_query_tools(client.list_tools(), expected)
        yield client
