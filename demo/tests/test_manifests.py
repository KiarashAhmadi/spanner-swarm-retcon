"""Offline manifest, registry, and named-query tests for the demo workloads.

Exercises the real Go ``retcon registry`` CLI alongside ``retcon_e2e``'s manifest
named-query loader/seeding/parity helpers across:

- ``demo/infra/support-swarm.example.yaml`` (two-database demo/smoke fixture)
- ``demo/infra/support-portal.example.yaml`` (isolated Cloud Support Portal)

Also verifies that ``infra/retcon.example.yaml`` stays free of demo fixture tokens.
The named-query seeding/parity test covers invariants I1 and I11.
"""

from __future__ import annotations

import json
import os
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
import yaml
from conftest import (
    DEMO_NAMED_QUERIES,
    PORTAL_DATABASE_ID,
    PORTAL_MANIFEST_PATH,
    SWARM_DATABASE_ID,
    SWARM_MANIFEST_PATH,
    ensure_retcon_e2e,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PLATFORM_MANIFEST = REPO_ROOT / "infra" / "retcon.example.yaml"
SWARM_SMOKE_MANIFEST = REPO_ROOT / "demo" / "infra" / "swarm-smoke.example.yaml"

EXPECTED_PORTAL_TABLES = (
    "Customers",
    "CustomerLinks",
    "Tickets",
    "Orders",
    "Refunds",
    "AgentMemory",
    "OrderItems",
    "ShipmentEvents",
    "CaseMessages",
    "WorkReceipts",
)


@pytest.fixture(scope="module")
def retcon_cli(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Build the real ``retcon`` CLI binary once for offline manifest checks."""
    out = tmp_path_factory.mktemp("retcon-cli") / "retcon"
    res = subprocess.run(
        ["go", "build", "-o", str(out), "./cmd/retcon"],
        cwd=REPO_ROOT / "controlplane",
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"go build ./cmd/retcon failed:\n{res.stdout}\n{res.stderr}"
    return out


def _run_registry(
    retcon_cli: Path, manifest: Path, env_vars: dict[str, str]
) -> subprocess.CompletedProcess[str]:
    """Run ``retcon registry -f <manifest>`` with a clean, explicit environment."""
    env = {"PATH": os.environ.get("PATH", ""), **env_vars}
    return subprocess.run(
        [str(retcon_cli), "registry", "-f", str(manifest)],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


class _FakeNamedQueriesDB:
    """In-memory Spanner database double supporting ``retcon.NamedQueries`` upsert/read."""

    def __init__(self) -> None:
        self.rows: dict[str, list[Any]] = {}

    def run_in_transaction(self, fn: Any) -> None:
        class _Txn:
            def __init__(self, store: dict[str, list[Any]]) -> None:
                self._store = store

            def insert_or_update(
                self,
                table: str,
                *,
                columns: list[str],
                values: list[list[Any]],
            ) -> None:
                assert table == "retcon.NamedQueries"
                assert columns == [
                    "QueryName",
                    "Description",
                    "Statement",
                    "Params",
                    "Sources",
                    "MaxRows",
                    "Enabled",
                ]
                for row in values:
                    self._store[str(row[0])] = list(row)

        fn(_Txn(self.rows))

    @contextmanager
    def snapshot(self) -> Iterator[Any]:
        rows = self.rows

        class _Snap:
            def execute_sql(
                self,
                _sql: str,
                *,
                params: dict[str, Any],
                param_types: dict[str, Any],
            ) -> list[list[Any]]:
                assert "names" in param_types
                return [list(rows[name]) for name in params["names"] if name in rows]

        yield _Snap()


def test_support_swarm_manifest_registry_and_queries(retcon_cli: Path) -> None:
    """Contract test: moved two-database fixture keeps registry order and query metadata."""
    assert SWARM_MANIFEST_PATH.is_file()

    base_env = {
        "RETCON_SPANNER_PROJECT": "demo-proj",
        "RETCON_SPANNER_INSTANCE": "demo-inst",
    }
    res = _run_registry(retcon_cli, SWARM_MANIFEST_PATH, base_env)
    assert res.returncode == 0, res.stderr
    assert json.loads(res.stdout) == [
        {
            "id": "support-swarm",
            "project": "demo-proj",
            "instance": "demo-inst",
            "database": "support-swarm",
        },
        {
            "id": "brownfield-db",
            "project": "demo-proj",
            "instance": "demo-inst",
            "database": "brownfield-db",
        },
    ]

    for missing in base_env:
        partial = {k: v for k, v in base_env.items() if k != missing}
        failed = _run_registry(retcon_cli, SWARM_MANIFEST_PATH, partial)
        assert failed.returncode != 0
        assert missing in failed.stderr

    ensure_retcon_e2e()
    from retcon_e2e import load_manifest_named_queries

    queries = load_manifest_named_queries(
        manifest_path=SWARM_MANIFEST_PATH,
        database_id=SWARM_DATABASE_ID,
    )
    assert [q.name for q in queries] == [
        "customer_links",
        "demo_customer_tier",
        "demo_support_links",
    ]
    assert all(q.enabled for q in queries)
    assert tuple(q.name for q in queries[1:]) == DEMO_NAMED_QUERIES

    q_customer, q_tier, q_links = queries
    assert q_customer.max_rows == 200
    assert len(q_customer.params) == 1
    assert len(q_customer.sources) == 3

    assert q_tier.max_rows == 1
    assert len(q_tier.params) == 1
    assert len(q_tier.sources) == 1

    assert q_links.max_rows == 200
    assert len(q_links.params) == 2
    assert len(q_links.sources) == 3

    assert (
        load_manifest_named_queries(
            manifest_path=SWARM_MANIFEST_PATH,
            database_id="brownfield-db",
        )
        == []
    )


def test_support_portal_manifest_registry_and_queries(retcon_cli: Path) -> None:
    """Contract test: moved portal manifest keeps 10 tables, guard, and customer_links query."""
    assert PORTAL_MANIFEST_PATH.is_file()

    base_env = {
        "RETCON_SPANNER_PROJECT": "demo-proj",
        "RETCON_SPANNER_INSTANCE": "demo-inst",
    }
    res_default = _run_registry(retcon_cli, PORTAL_MANIFEST_PATH, base_env)
    assert res_default.returncode == 0, res_default.stderr
    assert json.loads(res_default.stdout) == [
        {
            "id": "support-portal",
            "project": "demo-proj",
            "instance": "demo-inst",
            "database": "support-portal",
        }
    ]

    res_override = _run_registry(
        retcon_cli,
        PORTAL_MANIFEST_PATH,
        {**base_env, "RETCON_PORTAL_DATABASE": "custom-portal-db"},
    )
    assert res_override.returncode == 0, res_override.stderr
    assert json.loads(res_override.stdout) == [
        {
            "id": "support-portal",
            "project": "demo-proj",
            "instance": "demo-inst",
            "database": "custom-portal-db",
        }
    ]

    for missing in base_env:
        partial = {k: v for k, v in base_env.items() if k != missing}
        failed = _run_registry(retcon_cli, PORTAL_MANIFEST_PATH, partial)
        assert failed.returncode != 0
        assert missing in failed.stderr

    doc = yaml.safe_load(PORTAL_MANIFEST_PATH.read_text(encoding="utf-8"))
    assert len(doc["databases"]) == 1
    db = doc["databases"][0]
    assert [
        (tbl["name"], tbl["tracking"], tbl["policy"], tbl["clean_view"]) for tbl in db["tables"]
    ] == [(name, "inline", "MVCC_RESTORE", True) for name in EXPECTED_PORTAL_TABLES]
    assert [(g["name"], g["mode"]) for g in db["guards"]] == [("refund-velocity", "preview")]

    ensure_retcon_e2e()
    from retcon_e2e import load_manifest_named_queries

    queries = load_manifest_named_queries(
        manifest_path=PORTAL_MANIFEST_PATH,
        database_id=PORTAL_DATABASE_ID,
    )
    assert [q.name for q in queries] == ["customer_links"]
    assert set(DEMO_NAMED_QUERIES).isdisjoint({q.name for q in queries})
    q_customer = queries[0]
    assert q_customer.enabled is True
    assert q_customer.max_rows == 200
    assert len(q_customer.params) == 1
    assert len(q_customer.sources) == 3


def test_generic_platform_manifest_omits_demo_fixtures() -> None:
    """Contract test: generic platform example omits demo fixture names and named queries."""
    assert PLATFORM_MANIFEST.is_file()

    raw_text = PLATFORM_MANIFEST.read_text(encoding="utf-8")
    for forbidden in (
        "support-swarm",
        "brownfield-db",
        "support-portal",
        "customer_links",
        "demo_customer_tier",
        "demo_support_links",
    ):
        assert forbidden not in raw_text, f"generic manifest mentions demo token {forbidden!r}"

    smoke_manifest = REPO_ROOT / "e2e" / "schemas" / "runtime_smoke.example.yaml"
    assert smoke_manifest.is_file()
    smoke_text = smoke_manifest.read_text(encoding="utf-8")
    for forbidden in (
        "support-swarm",
        "support-portal",
        "smoke-demo",
        "smoke_demo",
        "Customers",
        "CustomerLinks",
        "customer_links",
        "demo_customer_tier",
        "demo_support_links",
    ):
        assert forbidden not in smoke_text, (
            f"runtime smoke manifest mentions demo token {forbidden!r}"
        )


def test_m13_2_i1_i11_demo_manifest_named_queries_load_seed_and_parity() -> None:
    """I1, I11: Support-swarm manifest defines bounded demo queries with lineage sources and parity."""
    ensure_retcon_e2e()
    from retcon_e2e import (
        load_manifest_named_queries,
        seed_named_queries_from_manifest,
        verify_mcp_named_query_tools,
        verify_named_queries_parity,
    )

    all_queries = {
        q.name: q
        for q in load_manifest_named_queries(
            manifest_path=SWARM_MANIFEST_PATH,
            database_id=SWARM_DATABASE_ID,
        )
    }
    assert "customer_links" in all_queries
    assert set(DEMO_NAMED_QUERIES).issubset(all_queries)

    selected = load_manifest_named_queries(
        manifest_path=SWARM_MANIFEST_PATH,
        database_id=SWARM_DATABASE_ID,
        query_names=DEMO_NAMED_QUERIES,
    )
    assert [q.name for q in selected] == list(DEMO_NAMED_QUERIES)
    tier, links = selected

    assert tier.max_rows == 1
    assert tier.enabled is True
    assert tier.params == [{"name": "cid", "type": "STRING", "required": True}]
    assert tier.sources == [{"table": "Customers", "key": ["CustomerId"], "step": "RetconStepId"}]

    assert links.max_rows == 200
    assert links.enabled is True
    assert "GRAPH SupportGraph" in links.statement
    assert "LinkedTo" in links.statement
    assert links.params == [
        {"name": "cid", "type": "STRING", "required": True},
        {"name": "rel", "type": "STRING", "required": True},
    ]
    assert links.sources == [
        {"table": "Customers", "key": ["SrcCustomerId"], "step": "SrcStepId"},
        {"table": "CustomerLinks", "key": ["SrcCustomerId", "DstCustomerId"], "step": "LinkStepId"},
        {"table": "Customers", "key": ["DstCustomerId"], "step": "DstStepId"},
    ]

    fake_db = _FakeNamedQueriesDB()
    seeded = seed_named_queries_from_manifest(
        fake_db,
        manifest_path=SWARM_MANIFEST_PATH,
        database_id=SWARM_DATABASE_ID,
        query_names=DEMO_NAMED_QUERIES,
    )
    assert [q.name for q in seeded] == list(DEMO_NAMED_QUERIES)
    assert set(fake_db.rows) == set(DEMO_NAMED_QUERIES)

    fake_db.rows["demo_customer_tier"][5] = 999
    with pytest.raises(AssertionError, match="MaxRows mismatch"):
        verify_named_queries_parity(fake_db, seeded)

    matching_tools = [
        {
            "name": "run_demo_customer_tier",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "turn_id": {"type": "string"},
                    "params": {
                        "type": "object",
                        "properties": {"cid": {"type": "string"}},
                        "required": ["cid"],
                    },
                },
                "required": ["turn_id", "params"],
            },
        },
        {
            "name": "run_demo_support_links",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "turn_id": {"type": "string"},
                    "params": {
                        "type": "object",
                        "properties": {"cid": {"type": "string"}, "rel": {"type": "string"}},
                        "required": ["cid", "rel"],
                    },
                },
                "required": ["turn_id", "params"],
            },
        },
    ]
    verify_mcp_named_query_tools(matching_tools, seeded)
    with pytest.raises(AssertionError, match="run_demo_support_links"):
        verify_mcp_named_query_tools(matching_tools[:1], seeded)


def test_swarm_smoke_manifest_registry_and_queries(retcon_cli: Path) -> None:
    """Contract test: single-DB swarm smoke manifest requires explicit DB and keeps 6 tables + 3 queries."""
    assert SWARM_SMOKE_MANIFEST.is_file() and not SWARM_SMOKE_MANIFEST.is_symlink()

    base_env = {
        "RETCON_SPANNER_PROJECT": "demo-proj",
        "RETCON_SPANNER_INSTANCE": "demo-inst",
        "RETCON_DATABASE": "swarm-run-db",
    }
    res = _run_registry(retcon_cli, SWARM_SMOKE_MANIFEST, base_env)
    assert res.returncode == 0, res.stderr
    assert json.loads(res.stdout) == [
        {
            "id": "swarm-run-db",
            "project": "demo-proj",
            "instance": "demo-inst",
            "database": "swarm-run-db",
        }
    ]

    for missing in base_env:
        partial = {k: v for k, v in base_env.items() if k != missing}
        failed = _run_registry(retcon_cli, SWARM_SMOKE_MANIFEST, partial)
        assert failed.returncode != 0, missing
        assert missing in failed.stderr

    doc = yaml.safe_load(SWARM_SMOKE_MANIFEST.read_text(encoding="utf-8"))
    assert len(doc["databases"]) == 1
    db = doc["databases"][0]
    assert db["id"] == "${RETCON_DATABASE}"
    assert [(t["name"], t["tracking"], t["policy"]) for t in db["tables"]] == [
        (name, "inline", "MVCC_RESTORE") for name in EXPECTED_PORTAL_TABLES[:6]
    ]
    assert [(g["name"], g["mode"]) for g in db["guards"]] == [("refund-velocity", "preview")]

    ensure_retcon_e2e()
    from retcon_e2e import load_manifest_named_queries

    queries = load_manifest_named_queries(
        manifest_path=SWARM_SMOKE_MANIFEST,
        database_id=db["id"],
    )
    assert [q.name for q in queries] == [
        "customer_links",
        "demo_customer_tier",
        "demo_support_links",
    ]
    assert all(q.enabled for q in queries)
