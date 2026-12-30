"""Offline cross-component manifest and registry tests.

Exercises the real Go ``retcon registry`` CLI (which runs strict YAML parsing,
env-placeholder interpolation, obsolete-field checks, and full schema
validation) alongside the Python ``retcon_e2e`` manifest query loader across:

- ``demo/infra/support-swarm.example.yaml`` (two-database demo/smoke fixture)
- ``demo/infra/support-portal.example.yaml`` (isolated Cloud Support Portal)
- ``infra/retcon.example.yaml`` (generic platform onboarding example)

Covers no recovery invariant directly (checks manifest/registry contracts and
named-query metadata without executing a Spanner transaction or agent turn;
live/seeding named-query checks remain in ``test_m8_1_mcp_e2e.py`` and
``test_mcp_integration.py``).
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest
import yaml

from retcon_e2e import (
    DEMO_NAMED_QUERIES,
    default_manifest_path,
    load_manifest_named_queries,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PLATFORM_MANIFEST = REPO_ROOT / "infra" / "retcon.example.yaml"
SWARM_MANIFEST = REPO_ROOT / "demo" / "infra" / "support-swarm.example.yaml"
PORTAL_MANIFEST = REPO_ROOT / "demo" / "infra" / "support-portal.example.yaml"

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


def test_support_swarm_manifest_registry_and_queries(retcon_cli: Path) -> None:
    """Contract test: moved two-database fixture keeps registry order and query metadata."""
    assert default_manifest_path() == SWARM_MANIFEST
    assert SWARM_MANIFEST.is_file()

    base_env = {
        "RETCON_SPANNER_PROJECT": "demo-proj",
        "RETCON_SPANNER_INSTANCE": "demo-inst",
    }
    res = _run_registry(retcon_cli, SWARM_MANIFEST, base_env)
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
        failed = _run_registry(retcon_cli, SWARM_MANIFEST, partial)
        assert failed.returncode != 0
        assert missing in failed.stderr

    queries = load_manifest_named_queries()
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

    assert load_manifest_named_queries(database_id="brownfield-db") == []


def test_support_portal_manifest_registry_and_queries(retcon_cli: Path) -> None:
    """Contract test: moved portal manifest keeps 10 tables, guard, and customer_links query."""
    assert PORTAL_MANIFEST.is_file()

    base_env = {
        "RETCON_SPANNER_PROJECT": "demo-proj",
        "RETCON_SPANNER_INSTANCE": "demo-inst",
    }
    res_default = _run_registry(retcon_cli, PORTAL_MANIFEST, base_env)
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
        PORTAL_MANIFEST,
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
        failed = _run_registry(retcon_cli, PORTAL_MANIFEST, partial)
        assert failed.returncode != 0
        assert missing in failed.stderr

    doc = yaml.safe_load(PORTAL_MANIFEST.read_text(encoding="utf-8"))
    assert len(doc["databases"]) == 1
    db = doc["databases"][0]
    assert [
        (tbl["name"], tbl["tracking"], tbl["policy"], tbl["clean_view"]) for tbl in db["tables"]
    ] == [(name, "inline", "MVCC_RESTORE", True) for name in EXPECTED_PORTAL_TABLES]
    assert [(g["name"], g["mode"]) for g in db["guards"]] == [("refund-velocity", "preview")]

    queries = load_manifest_named_queries(
        database_id="support-portal", manifest_path=PORTAL_MANIFEST
    )
    assert [q.name for q in queries] == ["customer_links"]
    assert set(DEMO_NAMED_QUERIES).isdisjoint({q.name for q in queries})
    q_customer = queries[0]
    assert q_customer.enabled is True
    assert q_customer.max_rows == 200
    assert len(q_customer.params) == 1
    assert len(q_customer.sources) == 3


def test_generic_platform_manifest_registry_and_placeholders(retcon_cli: Path) -> None:
    """Contract test: generic platform example resolves placeholders and omits demo fixtures."""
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

    base_env = {
        "RETCON_SPANNER_PROJECT": "example-proj",
        "RETCON_SPANNER_INSTANCE": "example-inst",
        "RETCON_DATABASE": "example-db",
    }
    res = _run_registry(retcon_cli, PLATFORM_MANIFEST, base_env)
    assert res.returncode == 0, res.stderr
    assert json.loads(res.stdout) == [
        {
            "id": "example-db",
            "project": "example-proj",
            "instance": "example-inst",
            "database": "example-db",
        }
    ]

    for missing in base_env:
        partial = {k: v for k, v in base_env.items() if k != missing}
        failed = _run_registry(retcon_cli, PLATFORM_MANIFEST, partial)
        assert failed.returncode != 0
        assert missing in failed.stderr

    doc = yaml.safe_load(raw_text)
    assert len(doc["databases"]) == 1
    assert (
        load_manifest_named_queries(
            database_id=doc["databases"][0]["id"],
            manifest_path=PLATFORM_MANIFEST,
        )
        == []
    )
