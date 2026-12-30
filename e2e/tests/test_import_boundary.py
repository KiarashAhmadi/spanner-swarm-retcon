"""Platform AST import-boundary and export-surface checks for M13.5 (D38, docs/contracts.md §14.2).

Verifies within the platform source trees (never enumerating external workloads):
- No platform Python file outside ``mcp/`` imports ``retcon``, ``retcon_sdk``, or
  ``retcon_mcp._internal`` (including ``from ... import ...`` and aliases).
- The standalone ``sdk/`` package is gone (no tracked/unignored files remain).
- ``mcp/`` and ``e2e/`` drop ``retcon-sdk`` and declare ``google-cloud-spanner`` explicitly.
- ``mcp/src/retcon_mcp/__init__.py`` neither imports nor re-exports private
  engine internals in ``__all__``.
"""

from __future__ import annotations

import ast
import subprocess
import tomllib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

_PLATFORM_DIRS = ("controlplane", "dashboard", "e2e", "infra", "schema")
_FORBIDDEN_EXACT = frozenset({"retcon", "retcon_sdk", "retcon_mcp._internal"})
_FORBIDDEN_PREFIXES = ("retcon.", "retcon_sdk.", "retcon_mcp._internal.")
_PRIVATE_ENGINE_EXPORTS = frozenset(
    {
        "Agent",
        "Catalog",
        "Client",
        "ColumnSchema",
        "CommitResult",
        "DuplicateWriteError",
        "Handoff",
        "HandoffConsumedError",
        "QuarantinedError",
        "ReadOnlyTableError",
        "RetconError",
        "RowSource",
        "SnapshotReader",
        "TableSchema",
        "TransactionStateError",
        "Turn",
        "TurnCommitter",
        "UnboundedQueryError",
        "encode_row_key",
        "encode_row_key_typed",
        "parse_row_key",
    }
)


def _is_forbidden_module(name: str) -> bool:
    return name in _FORBIDDEN_EXACT or name.startswith(_FORBIDDEN_PREFIXES)


def _find_forbidden_imports(source: str, filename: str) -> list[str]:
    tree = ast.parse(source, filename=filename)
    violations: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if _is_forbidden_module(alias.name):
                    violations.append(f"{filename}:{node.lineno}: import {alias.name}")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if _is_forbidden_module(mod):
                violations.append(f"{filename}:{node.lineno}: from {mod} import ...")
            elif mod == "retcon_mcp":
                for alias in node.names:
                    if alias.name in {"_internal", "*"}:
                        violations.append(
                            f"{filename}:{node.lineno}: from retcon_mcp import {alias.name}"
                        )
    return violations


def _tracked_or_unignored_files(*paths: str) -> list[str]:
    cmd = ["git", "ls-files", "--cached", "--others", "--exclude-standard"]
    if paths:
        cmd.extend(["--", *paths])
    result = subprocess.run(
        cmd,
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    return [line for line in result.stdout.splitlines() if line and (REPO_ROOT / line).is_file()]


def test_m13_5_i1_no_sdk_or_private_engine_imports_outside_mcp() -> None:
    """I1/D38: No platform Python file outside mcp/ imports retcon, retcon_sdk, or retcon_mcp._internal."""
    # Self-check AST detector on aliases, from-imports, wildcards, and allowed imports.
    for bad in (
        "import retcon as r\n",
        "from retcon.client import Client as C\n",
        "import retcon_sdk\n",
        "from retcon_sdk import foo\n",
        "import retcon_mcp._internal.rowkey as rk\n",
        "from retcon_mcp._internal import client\n",
        "from retcon_mcp import _internal as eng\n",
        "from retcon_mcp import *\n",
    ):
        assert _find_forbidden_imports(bad, "<snippet>"), f"Detector missed: {bad!r}"
    for ok in (
        "from retcon_e2e.mcp_client import SyncStreamableHTTPMCPClient\n",
        "from retcon_e2e import ManagedMCPServer\n",
        "from retcon_mcp import RetconMCPServer\n",
    ):
        assert not _find_forbidden_imports(ok, "<snippet>"), f"False positive: {ok!r}"

    sdk_files = _tracked_or_unignored_files("sdk")
    assert not sdk_files, f"Standalone sdk/ files remain in repo: {sdk_files}"

    files = _tracked_or_unignored_files(*_PLATFORM_DIRS)
    py_files = [rel for rel in sorted(files) if rel.endswith(".py")]
    assert any(rel.startswith("e2e/") for rel in py_files), "No Python files found under e2e/"

    violations: list[str] = []
    for rel in py_files:
        source = (REPO_ROOT / rel).read_text(encoding="utf-8")
        violations.extend(_find_forbidden_imports(source, rel))
    joined = "\n".join(violations)
    assert not violations, f"Forbidden SDK/private-engine imports outside mcp/:\n{joined}"

    for pkg_dir in ("mcp", "e2e"):
        raw = (REPO_ROOT / pkg_dir / "pyproject.toml").read_text(encoding="utf-8")
        assert "retcon-sdk" not in raw, f"{pkg_dir}/pyproject.toml still references retcon-sdk"
        parsed = tomllib.loads(raw)
        deps = parsed.get("project", {}).get("dependencies", [])
        assert any(str(d).startswith("google-cloud-spanner") for d in deps), (
            f"{pkg_dir}/pyproject.toml must declare google-cloud-spanner explicitly"
        )


def test_m13_5_i1_mcp_init_exports_no_internal_symbols() -> None:
    """I1/D38: retcon_mcp.__init__ never imports or re-exports _internal engine symbols."""
    init_path = REPO_ROOT / "mcp" / "src" / "retcon_mcp" / "__init__.py"
    source = init_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(init_path))

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                name = alias.name
                assert "_internal" not in name.split("."), f"retcon_mcp.__init__ imports {name}"
                assert not _is_forbidden_module(name), f"retcon_mcp.__init__ imports {name}"
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            assert "_internal" not in mod.split("."), f"retcon_mcp.__init__ imports from {mod}"
            assert not _is_forbidden_module(mod), f"retcon_mcp.__init__ imports from {mod}"
            for alias in node.names:
                assert alias.name not in {"_internal", "*"}, (
                    f"retcon_mcp.__init__ imports {alias.name}"
                )

    exported: list[str] | None = None
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "__all__":
                    exported = list(ast.literal_eval(node.value))
        elif (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id == "__all__"
            and node.value is not None
        ):
            exported = list(ast.literal_eval(node.value))

    assert exported is not None, "retcon_mcp.__init__ must define __all__"
    private_names = [name for name in exported if name.startswith("_")]
    assert not private_names, f"retcon_mcp.__all__ exports private names: {private_names}"
    leaked = sorted(set(exported) & _PRIVATE_ENGINE_EXPORTS)
    assert not leaked, f"retcon_mcp.__all__ leaks private engine symbols: {leaked}"
