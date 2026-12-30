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
