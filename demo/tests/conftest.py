"""Test-only pytest fixtures wiring ``demo/tests`` to the ``e2e`` MCP launcher.

Adds ``e2e/src`` to ``sys.path`` lazily inside integration and manifest helpers so
``retcon-demo`` never takes a production dependency on ``retcon-e2e``.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

_DEMO_INFRA_DIR = Path(__file__).resolve().parents[1] / "infra"
SWARM_MANIFEST_PATH = _DEMO_INFRA_DIR / "support-swarm.example.yaml"
PORTAL_MANIFEST_PATH = _DEMO_INFRA_DIR / "support-portal.example.yaml"
SWARM_DATABASE_ID = "support-swarm"
PORTAL_DATABASE_ID = "support-portal"
DEMO_NAMED_QUERIES: tuple[str, ...] = ("demo_customer_tier", "demo_support_links")
PORTAL_NAMED_QUERIES: tuple[str, ...] = ("customer_links",)


@dataclass(frozen=True)
class SpannerEnv:
    project: str
    instance: str
    database: str


def ensure_retcon_e2e() -> None:
    """Append ``e2e/src`` to ``sys.path`` when invoking shared E2E test helpers."""
    e2e_src = Path(__file__).resolve().parents[2] / "e2e" / "src"
    if not e2e_src.is_dir():
        pytest.fail(f"Expected E2E test harness directory at {e2e_src}")
    src_str = str(e2e_src)
    if src_str not in sys.path:
        sys.path.append(src_str)


def _require_spanner_env() -> tuple[str, str, str]:
    project = os.environ.get("RETCON_SPANNER_PROJECT", "").strip()
    instance = os.environ.get("RETCON_SPANNER_INSTANCE", "").strip()
    database = (
        os.environ.get("RETCON_TEST_DATABASE") or os.environ.get("RETCON_DATABASE") or ""
    ).strip()
    if not (project and instance and database):
        pytest.fail("Set RETCON_SPANNER_PROJECT, RETCON_SPANNER_INSTANCE, RETCON_TEST_DATABASE")
    return project, instance, database


@pytest.fixture
def spanner_env() -> SpannerEnv:
    project, instance, database = _require_spanner_env()
    return SpannerEnv(project=project, instance=instance, database=database)


@pytest.fixture
def demo_mcp_server() -> Iterator[Any]:
    """Seed demo named queries from ``demo/infra/support-swarm.example.yaml``, then start ``retcon-mcp``."""
    ensure_retcon_e2e()
    from google.cloud import spanner
    from retcon_e2e import ManagedMCPServer, seed_named_queries_from_manifest

    project, instance, database_id = _require_spanner_env()
    sp_client = spanner.Client(project=project)
    try:
        database = sp_client.instance(instance).database(database_id)
        seed_named_queries_from_manifest(
            database,
            query_names=DEMO_NAMED_QUERIES,
            database_id=SWARM_DATABASE_ID,
            manifest_path=SWARM_MANIFEST_PATH,
        )
    finally:
        sp_client.close()

    with ManagedMCPServer(project=project, instance=instance, database=database_id) as server:
        yield server


@pytest.fixture
def demo_mcp_client(demo_mcp_server: Any) -> Iterator[Any]:
    """Provide a thread-safe sync MCP client connected to ``demo_mcp_server``."""
    ensure_retcon_e2e()
    from retcon_e2e import load_manifest_named_queries, verify_mcp_named_query_tools

    from retcon_demo.portal.mcp_client import AUTH_MODE_NONE, SyncStreamableHTTPMCPClient

    expected = load_manifest_named_queries(
        query_names=DEMO_NAMED_QUERIES,
        database_id=SWARM_DATABASE_ID,
        manifest_path=SWARM_MANIFEST_PATH,
    )
    with SyncStreamableHTTPMCPClient(
        demo_mcp_server.base_url,
        auth_mode=AUTH_MODE_NONE,
        timeout=60.0,
    ) as client:
        verify_mcp_named_query_tools(client.list_tools(), expected)
        yield client


@pytest.fixture(scope="module")
def portal_mcp_server() -> Iterator[Any]:
    """Seed portal named queries from ``demo/infra/support-portal.example.yaml``, then start ``retcon-mcp``."""
    ensure_retcon_e2e()
    from google.cloud import spanner
    from retcon_e2e import ManagedMCPServer, seed_named_queries_from_manifest

    project, instance, database_id = _require_spanner_env()
    sp_client = spanner.Client(project=project)
    try:
        database = sp_client.instance(instance).database(database_id)
        seed_named_queries_from_manifest(
            database,
            query_names=PORTAL_NAMED_QUERIES,
            database_id=PORTAL_DATABASE_ID,
            manifest_path=PORTAL_MANIFEST_PATH,
        )
    finally:
        sp_client.close()

    with ManagedMCPServer(project=project, instance=instance, database=database_id) as server:
        yield server


@pytest.fixture(scope="module")
def portal_mcp_client(portal_mcp_server: Any) -> Iterator[Any]:
    """Provide a thread-safe sync MCP client connected to ``portal_mcp_server``."""
    ensure_retcon_e2e()
    from retcon_e2e import load_manifest_named_queries, verify_mcp_named_query_tools

    from retcon_demo.portal.mcp_client import AUTH_MODE_NONE, SyncStreamableHTTPMCPClient

    expected = load_manifest_named_queries(
        query_names=PORTAL_NAMED_QUERIES,
        database_id=PORTAL_DATABASE_ID,
        manifest_path=PORTAL_MANIFEST_PATH,
    )
    with SyncStreamableHTTPMCPClient(
        portal_mcp_server.base_url,
        auth_mode=AUTH_MODE_NONE,
        timeout=60.0,
    ) as client:
        verify_mcp_named_query_tools(client.list_tools(), expected)
        yield client
