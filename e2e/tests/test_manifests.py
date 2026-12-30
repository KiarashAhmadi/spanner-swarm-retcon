"""Offline cross-component manifest and registry tests for the generic platform example.

Exercises the real Go ``retcon registry`` CLI (which runs strict YAML parsing,
env-placeholder interpolation, obsolete-field checks, and full schema
validation) alongside the Python ``retcon_e2e`` manifest query loader for
``infra/retcon.example.yaml``.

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

from retcon_e2e import load_manifest_named_queries

REPO_ROOT = Path(__file__).resolve().parents[2]
PLATFORM_MANIFEST = REPO_ROOT / "infra" / "retcon.example.yaml"
RUNTIME_SMOKE_MANIFEST = REPO_ROOT / "e2e" / "schemas" / "runtime_smoke.example.yaml"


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


def test_generic_platform_manifest_registry_and_placeholders(retcon_cli: Path) -> None:
    """Contract test: generic platform example resolves placeholders with no default named queries."""
    assert PLATFORM_MANIFEST.is_file()

    raw_text = PLATFORM_MANIFEST.read_text(encoding="utf-8")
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


def test_runtime_smoke_manifest_registry_and_queries(retcon_cli: Path) -> None:
    """Contract test: neutral 2-DB runtime smoke manifest resolves placeholders with no workload tokens."""
    assert RUNTIME_SMOKE_MANIFEST.is_file() and not RUNTIME_SMOKE_MANIFEST.is_symlink()
    raw_text = RUNTIME_SMOKE_MANIFEST.read_text(encoding="utf-8")

    base_env = {
        "RETCON_SPANNER_PROJECT": "example-proj",
        "RETCON_SPANNER_INSTANCE": "example-inst",
        "RETCON_DATABASE": "primary-db",
        "RETCON_DATABASE_B": "secondary-db",
    }
    res = _run_registry(retcon_cli, RUNTIME_SMOKE_MANIFEST, base_env)
    assert res.returncode == 0, res.stderr
    assert json.loads(res.stdout) == [
        {
            "id": "primary-db",
            "project": "example-proj",
            "instance": "example-inst",
            "database": "primary-db",
        },
        {
            "id": "secondary-db",
            "project": "example-proj",
            "instance": "example-inst",
            "database": "secondary-db",
        },
    ]

    for missing in base_env:
        partial = {k: v for k, v in base_env.items() if k != missing}
        failed = _run_registry(retcon_cli, RUNTIME_SMOKE_MANIFEST, partial)
        assert failed.returncode != 0, missing
        assert missing in failed.stderr

    doc = yaml.safe_load(raw_text)
    assert len(doc["databases"]) == 2
    db_a, db_b = doc["databases"]
    assert db_a["id"] == "${RETCON_DATABASE}"
    assert [(t["name"], t["tracking"], t["policy"]) for t in db_a["tables"]] == [
        ("Entities", "inline", "MVCC_RESTORE"),
        ("EntityLinks", "inline", "MVCC_RESTORE"),
        ("Records", "inline", "MVCC_RESTORE"),
    ]
    assert [(g["name"], g["mode"]) for g in db_a["guards"]] == [("record-velocity", "preview")]

    queries_a = load_manifest_named_queries(
        database_id=db_a["id"],
        manifest_path=RUNTIME_SMOKE_MANIFEST,
    )
    assert [q.name for q in queries_a] == ["entity_links"]
    q_links = queries_a[0]
    assert q_links.enabled is True
    assert q_links.max_rows == 200
    assert [p["name"] for p in q_links.params] == ["eid"]
    assert [s["table"] for s in q_links.sources] == ["Entities", "EntityLinks", "Entities"]

    assert db_b["id"] == "${RETCON_DATABASE_B}"
    assert [(t["name"], t["tracking"], t["policy"]) for t in db_b["tables"]] == [
        ("Accounts", "inline", "DELTA_RECONCILE"),
        ("AccountHolds", "inline", "MVCC_RESTORE"),
        ("Transfers", "inline", "REVIEW_ALWAYS"),
        ("ledger.LedgerEntries", "sidecar", "APPEND_REVERSAL"),
        ("ledger.ComplianceTags", "sidecar", "READ_ONLY_TRACKED"),
    ]
    assert db_b["tables"][0]["clean_view"] is True
    assert [(g["name"], g["mode"]) for g in db_b["guards"]] == [
        ("negative-balance-guard", "contain")
    ]
    assert (
        load_manifest_named_queries(
            database_id=db_b["id"],
            manifest_path=RUNTIME_SMOKE_MANIFEST,
        )
        == []
    )
