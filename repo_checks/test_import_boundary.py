"""Repository-wide AST import-boundary checks (offline; runs in ``make check``).

Enforces across the full repository:
- No Python file outside ``mcp/`` (including ``demo/``, ``repo_checks/``, and root
  ``*.py`` files) imports ``retcon``, ``retcon_sdk``, or ``retcon_mcp._internal``
  (D38, I1).
- No platform Python file (or root ``*.py`` file) imports ``retcon_demo`` (M14.1
  one-way dependency direction: ``demo -> Retcon`` only).
- The standalone ``sdk/`` package is absent.
- ``mcp/``, ``demo/``, and ``e2e/`` drop ``retcon-sdk`` and declare
  ``google-cloud-spanner`` explicitly; ``mcp/`` and ``e2e/`` do not reference
  ``retcon-demo`` or ``../demo``; ``demo/`` does not take a runtime dependency on
  ``retcon-e2e``.
"""

from __future__ import annotations

import ast
import subprocess
import tomllib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

_PLATFORM_DIRS = ("controlplane", "dashboard", "e2e", "infra", "mcp", "schema")
_REQUIRED_PY_DIRS = ("demo", "e2e", "repo_checks")
_FORBIDDEN_SDK_EXACT = frozenset({"retcon", "retcon_sdk", "retcon_mcp._internal"})
_FORBIDDEN_SDK_PREFIXES = ("retcon.", "retcon_sdk.", "retcon_mcp._internal.")
_REVERSE_DEMO_EXACT = frozenset({"retcon_demo"})
_REVERSE_DEMO_PREFIXES = ("retcon_demo.",)


def _matches_module(name: str, exact: frozenset[str], prefixes: tuple[str, ...]) -> bool:
    return name in exact or name.startswith(prefixes)


def _find_forbidden_sdk_imports(source: str, filename: str) -> list[str]:
    tree = ast.parse(source, filename=filename)
    violations: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if _matches_module(alias.name, _FORBIDDEN_SDK_EXACT, _FORBIDDEN_SDK_PREFIXES):
                    violations.append(f"{filename}:{node.lineno}: import {alias.name}")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if _matches_module(mod, _FORBIDDEN_SDK_EXACT, _FORBIDDEN_SDK_PREFIXES):
                violations.append(f"{filename}:{node.lineno}: from {mod} import ...")
            elif mod == "retcon_mcp":
                for alias in node.names:
                    if alias.name in {"_internal", "*"}:
                        violations.append(
                            f"{filename}:{node.lineno}: from retcon_mcp import {alias.name}"
                        )
    return violations


def _find_reverse_demo_imports(source: str, filename: str) -> list[str]:
    tree = ast.parse(source, filename=filename)
    violations: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if _matches_module(alias.name, _REVERSE_DEMO_EXACT, _REVERSE_DEMO_PREFIXES):
                    violations.append(f"{filename}:{node.lineno}: import {alias.name}")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if _matches_module(mod, _REVERSE_DEMO_EXACT, _REVERSE_DEMO_PREFIXES):
                violations.append(f"{filename}:{node.lineno}: from {mod} import ...")
    return violations


def _tracked_or_unignored_files() -> list[str]:
    result = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    return [line for line in result.stdout.splitlines() if line and (REPO_ROOT / line).is_file()]


def _is_platform_or_root(rel: str) -> bool:
    return "/" not in rel or rel.startswith(tuple(f"{d}/" for d in _PLATFORM_DIRS))


def test_m14_1_i1_repo_no_sdk_private_engine_or_reverse_demo_imports() -> None:
    """I1/D38/M14.1: Enforce SDK/private-engine boundary repo-wide and forbid platform->demo imports."""
    for bad_sdk in (
        "import retcon as r\n",
        "from retcon.client import Client as C\n",
        "import retcon_sdk\n",
        "from retcon_sdk import foo\n",
        "import retcon_mcp._internal.rowkey as rk\n",
        "from retcon_mcp._internal import client\n",
        "from retcon_mcp import _internal as eng\n",
        "from retcon_mcp import *\n",
    ):
        assert _find_forbidden_sdk_imports(bad_sdk, "<snippet>"), f"Detector missed: {bad_sdk!r}"
    for ok_sdk in (
        "from retcon_demo.portal.mcp_client import SyncMCPClient\n",
        "from retcon_e2e.mcp_client import SyncStreamableHTTPMCPClient\n",
        "from retcon_mcp import RetconMCPServer\n",
    ):
        assert not _find_forbidden_sdk_imports(ok_sdk, "<snippet>"), f"False positive: {ok_sdk!r}"

    for bad_demo in (
        "import retcon_demo\n",
        "import retcon_demo as d\n",
        "from retcon_demo import seed\n",
        "from retcon_demo.portal.mcp_client import SyncMCPClient\n",
    ):
        assert _find_reverse_demo_imports(bad_demo, "<snippet>"), f"Detector missed: {bad_demo!r}"
    for ok_demo in (
        "from retcon_e2e.mcp_client import SyncStreamableHTTPMCPClient\n",
        "from retcon_mcp import RetconMCPServer\n",
    ):
        assert not _find_reverse_demo_imports(ok_demo, "<snippet>"), f"False positive: {ok_demo!r}"

    files = _tracked_or_unignored_files()
    sdk_files = [f for f in files if f == "sdk" or f.startswith("sdk/")]
    assert not sdk_files, f"Standalone sdk/ files remain in repo: {sdk_files}"

    py_files = [rel for rel in sorted(files) if rel.endswith(".py")]
    for req_dir in _REQUIRED_PY_DIRS:
        assert any(rel.startswith(f"{req_dir}/") for rel in py_files), (
            f"Expected at least one Python file under {req_dir}/"
        )

    sdk_violations: list[str] = []
    reverse_violations: list[str] = []
    for rel in py_files:
        source = (REPO_ROOT / rel).read_text(encoding="utf-8")
        if not rel.startswith("mcp/"):
            sdk_violations.extend(_find_forbidden_sdk_imports(source, rel))
        if _is_platform_or_root(rel):
            reverse_violations.extend(_find_reverse_demo_imports(source, rel))

    assert not sdk_violations, "Forbidden SDK/private-engine imports outside mcp/:\n" + "\n".join(
        sdk_violations
    )
    assert not reverse_violations, "Forbidden reverse platform->demo imports:\n" + "\n".join(
        reverse_violations
    )

    for pkg_dir in ("mcp", "demo", "e2e"):
        raw = (REPO_ROOT / pkg_dir / "pyproject.toml").read_text(encoding="utf-8")
        assert "retcon-sdk" not in raw, f"{pkg_dir}/pyproject.toml still references retcon-sdk"
        parsed = tomllib.loads(raw)
        deps = [str(d) for d in parsed.get("project", {}).get("dependencies", [])]
        assert any(d.startswith("google-cloud-spanner") for d in deps), (
            f"{pkg_dir}/pyproject.toml must declare google-cloud-spanner explicitly"
        )
        if pkg_dir in ("mcp", "e2e"):
            for forbidden in ("retcon-demo", "retcon_demo", "../demo"):
                assert forbidden not in raw, (
                    f"{pkg_dir}/pyproject.toml must not reference {forbidden!r}"
                )
        elif pkg_dir == "demo":
            assert not any(d.startswith("retcon-e2e") for d in deps), (
                "demo/pyproject.toml must not declare a runtime dependency on retcon-e2e"
            )
