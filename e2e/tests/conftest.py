"""Pytest fixtures for e2e integration tests."""

from __future__ import annotations

import os
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import pytest

from retcon_e2e import ManagedMCPServer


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
    from retcon_e2e.mcp_client import AUTH_MODE_NONE, SyncStreamableHTTPMCPClient

    with SyncStreamableHTTPMCPClient(
        mcp_server.base_url,
        auth_mode=AUTH_MODE_NONE,
        timeout=60.0,
    ) as client:
        yield client
