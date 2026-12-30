"""Repository-wide static boundary, Makefile fail-closed, and checkout-helper tests (M14.5).

Runs inside ``make check-repo-tests`` / ``make check`` (outside platform-only
``make check-platform``) to keep ``demo -> Retcon`` strictly one-way:

- AST reverse-import checks across all platform and root Python files (including
  gated-off branches such as ``if False:``, ``if TYPE_CHECKING:``, and
  ``try/except ImportError``, plus dynamic ``importlib`` / ``__import__`` calls).
- Cross-language reverse-path and workload build-rule literal checks across all
  non-Markdown tracked/unignored platform files, with only the single intentional
  negative-assertion test file ``dashboard/server_test.go`` allowlisted for its
  two exact removed-mode tokens (and failing if any allowlist entry goes stale).
- Negative unit tests proving the detectors reject gated-off imports, paths, and
  workload build rules without false positives on benign UI/comment text.
- Fast fail-closed missing-tree tests for ``Makefile`` gates in a disposable
  directory with trap stubs (never recursively invoking full gates or cloud tools).
- Unit tests for ``repo_checks/verify_platform_checkout.py`` exported helpers.
"""

from __future__ import annotations

import ast
import importlib.util
import json
import os
import re
import shutil
import stat
import subprocess
import sys
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
PLATFORM_DIRS = ("controlplane", "dashboard", "e2e", "infra", "mcp", "schema")
_SKIP_WALK_DIRS = frozenset({".git", ".terraform", ".venv", "__pycache__", "dist", "node_modules"})

_FORBIDDEN_LITERALS: tuple[str, ...] = (
    "retcon_demo",
    "retcon-demo",
    "retcon-portal-web",
    "--with-portal",
    "--portal-only",
    "portal-backend",
    "portal-web",
    "support-portal",
    "support_portal",
    "support-swarm",
    "support_swarm",
    "catalog-marker",
    "catalog-decide",
    "invoke-seed",
    "Dockerfile.support",
    "cloudbuild.support.yaml",
    "support.html",
    "vite.support.config.ts",
    "dist-support",
    "dist_support",
    "/src/support/",
    "RETCON_APP_MODE",
    "smoke-demo",
    "smoke_demo",
    "demo_customer_tier",
    "demo_support_links",
)
_FORBIDDEN_CASE_INSENSITIVE: tuple[str, ...] = (
    "solstice supply",
    "supportapp",
)

_DEMO_PATH_RE = re.compile(r"(?:\.\./)+demo(?:/|\b)|(?<![A-Za-z0-9_.-])demo/")
_GO_DEMO_IMPORT_RE = re.compile(r'spanner-swarm-retcon/demo(?:/|")')
_GO_REPLACE_DEMO_RE = re.compile(r"=>\s*(?:\.\./)+demo(?:/|\s|$)")

# Single intentional negative-assertion allowlist: dashboard/ is outside M14.5 scope and
# TestOperatorHasNoSupportModeOrDeskHandler verifies RETCON_APP_MODE and ./web/dist-support
# are ignored. Zero exceptions on e2e/, zero on non-test code, zero on AST reverse imports.
_LITERAL_ALLOWLIST: dict[str, frozenset[str]] = {
    "dashboard/server_test.go": frozenset({"RETCON_APP_MODE", "dist-support"}),
}

_TRAP_TOOLS: tuple[str, ...] = (
    "go",
    "uv",
    "npm",
    "node",
    "terraform",
    "gcloud",
    "gsutil",
    "curl",
    "wget",
)

_GIT_ENV_KEYS: tuple[str, ...] = (
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_COMMON_DIR",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
)


def _is_platform_file(rel: str) -> bool:
    return rel.startswith(tuple(f"{d}/" for d in PLATFORM_DIRS))


def _is_platform_or_root(rel: str) -> bool:
    return "/" not in rel or _is_platform_file(rel)


def _is_demo_module(name: str) -> bool:
    return name == "retcon_demo" or name.startswith("retcon_demo.")


def _const_str(node: ast.AST) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left = _const_str(node.left)
        right = _const_str(node.right)
        if left is not None and right is not None:
            return left + right
    if isinstance(node, ast.JoinedStr):
        parts: list[str] = []
        for value in node.values:
            if isinstance(value, ast.Constant) and isinstance(value.value, str):
                parts.append(value.value)
            else:
                return None
        return "".join(parts)
    return None


def _call_target_module(node: ast.Call, kw_name: str = "name") -> str | None:
    if node.args:
        return _const_str(node.args[0])
    for kw in node.keywords:
        if kw.arg == kw_name:
            return _const_str(kw.value)
    return None


def find_reverse_demo_imports(source: str, filename: str) -> list[str]:
    """Return violations for any static, gated-off, or dynamic import of ``retcon_demo``."""
    tree = ast.parse(source, filename=filename)
    importlib_aliases = {"importlib"}
    importlib_util_aliases: set[str] = set()
    import_module_aliases: set[str] = set()
    find_spec_aliases: set[str] = set()
    builtins_aliases = {"builtins"}
    dunder_import_aliases = {"__import__"}

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                local = alias.asname or alias.name
                if alias.name == "importlib":
                    importlib_aliases.add(local)
                elif alias.name == "importlib.util":
                    importlib_util_aliases.add(local)
                elif alias.name == "builtins":
                    builtins_aliases.add(local)
        elif isinstance(node, ast.ImportFrom) and node.level == 0:
            mod = node.module or ""
            for alias in node.names:
                local = alias.asname or alias.name
                if mod == "importlib" and alias.name == "import_module":
                    import_module_aliases.add(local)
                elif mod == "importlib" and alias.name == "util":
                    importlib_util_aliases.add(local)
                elif mod == "importlib.util" and alias.name == "find_spec":
                    find_spec_aliases.add(local)
                elif mod == "builtins" and alias.name == "__import__":
                    dunder_import_aliases.add(local)

    violations: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if _is_demo_module(alias.name):
                    violations.append(f"{filename}:{node.lineno}: import {alias.name}")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if _is_demo_module(mod):
                violations.append(f"{filename}:{node.lineno}: from {mod} import ...")
        elif isinstance(node, ast.Call):
            fn = node.func
            matched_kind: str | None = None
            if isinstance(fn, ast.Name):
                if fn.id in import_module_aliases:
                    matched_kind = "import_module"
                elif fn.id in find_spec_aliases:
                    matched_kind = "find_spec"
                elif fn.id in dunder_import_aliases:
                    matched_kind = "__import__"
            elif isinstance(fn, ast.Attribute):
                if (
                    fn.attr == "import_module"
                    and isinstance(fn.value, ast.Name)
                    and fn.value.id in importlib_aliases
                ):
                    matched_kind = "importlib.import_module"
                elif (
                    fn.attr == "find_spec"
                    and isinstance(fn.value, ast.Name)
                    and fn.value.id in importlib_util_aliases
                ) or (
                    fn.attr == "find_spec"
                    and isinstance(fn.value, ast.Attribute)
                    and fn.value.attr == "util"
                    and isinstance(fn.value.value, ast.Name)
                    and fn.value.value.id in importlib_aliases
                ):
                    matched_kind = "importlib.util.find_spec"
                elif (
                    fn.attr == "__import__"
                    and isinstance(fn.value, ast.Name)
                    and fn.value.id in builtins_aliases
                ):
                    matched_kind = "builtins.__import__"
            if matched_kind is not None:
                target = _call_target_module(node)
                if target is not None and _is_demo_module(target):
                    violations.append(f"{filename}:{node.lineno}: {matched_kind}({target!r})")
    return violations


def scan_platform_literals(
    repo_root: Path, files: Iterable[str]
) -> tuple[list[str], dict[str, set[str]]]:
    """Scan non-Markdown platform files for forbidden workload paths and build-rule tokens."""
    violations: list[str] = []
    used_allowlist: dict[str, set[str]] = {}

    for rel in sorted(files):
        if not _is_platform_file(rel) or rel.endswith(".md"):
            continue
        path = repo_root / rel
        if not path.is_file() or path.is_symlink():
            continue
        raw = path.read_bytes()
        if b"\x00" in raw:
            continue
        text = raw.decode("utf-8", errors="replace")
        allowed = _LITERAL_ALLOWLIST.get(rel, frozenset())

        for lineno, line in enumerate(text.splitlines(), start=1):
            for token in _FORBIDDEN_LITERALS:
                if token in line:
                    if token in allowed:
                        used_allowlist.setdefault(rel, set()).add(token)
                    else:
                        violations.append(f"{rel}:{lineno}: forbidden token {token!r}")
            lower = line.lower()
            for token in _FORBIDDEN_CASE_INSENSITIVE:
                if token in lower:
                    violations.append(f"{rel}:{lineno}: forbidden token {token!r}")
            if _DEMO_PATH_RE.search(line):
                violations.append(f"{rel}:{lineno}: forbidden demo path reference")
            if rel.endswith((".go", "go.mod")) and (
                _GO_DEMO_IMPORT_RE.search(line) or _GO_REPLACE_DEMO_RE.search(line)
            ):
                violations.append(f"{rel}:{lineno}: forbidden Go demo module/replace reference")
    return violations, used_allowlist


def _tracked_or_unignored_files(repo_root: Path) -> list[str]:
    env = {k: v for k, v in os.environ.items() if k not in _GIT_ENV_KEYS}
    result = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard"],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    return [line for line in result.stdout.splitlines() if line]


def _load_verify_module() -> Any:
    mod_path = REPO_ROOT / "repo_checks" / "verify_platform_checkout.py"
    assert mod_path.is_file() and not mod_path.is_symlink(), f"missing {mod_path}"
    spec = importlib.util.spec_from_file_location("retcon_verify_platform_checkout", mod_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_m14_5_platform_has_no_reverse_imports_paths_or_build_rules() -> None:
    """M14.5: Platform files contain no reverse demo imports, paths, build rules, or symlinks."""
    files = _tracked_or_unignored_files(REPO_ROOT)
    assert any(f.startswith("demo/") for f in files), "Expected demo/ files in full checkout"
    assert any(f.startswith("repo_checks/") for f in files), (
        "Expected repo_checks/ files in full checkout"
    )
    for req_dir in PLATFORM_DIRS:
        assert (REPO_ROOT / req_dir).is_dir(), f"Missing platform dir {req_dir}/"
        assert not (REPO_ROOT / req_dir).is_symlink(), f"Platform dir is a symlink: {req_dir}/"
        assert any(f.startswith(f"{req_dir}/") for f in files), f"No files under {req_dir}/"

    ast_violations: list[str] = []
    for rel in sorted(files):
        if rel.endswith(".py") and _is_platform_or_root(rel):
            path = REPO_ROOT / rel
            if path.is_file() and not path.is_symlink():
                ast_violations.extend(
                    find_reverse_demo_imports(path.read_text(encoding="utf-8"), rel)
                )
    assert not ast_violations, "Forbidden reverse demo imports:\n" + "\n".join(ast_violations)

    literal_violations, used_allowlist = scan_platform_literals(REPO_ROOT, files)
    assert not literal_violations, (
        "Forbidden workload paths or build rules in platform files:\n"
        + "\n".join(literal_violations)
    )
    assert {k: frozenset(v) for k, v in used_allowlist.items()} == _LITERAL_ALLOWLIST, (
        f"Stale or unexpected literal allowlist entry: used={used_allowlist!r}, "
        f"declared={_LITERAL_ALLOWLIST!r}"
    )

    symlinks: list[str] = []
    for req_dir in PLATFORM_DIRS:
        for dirpath, dirnames, filenames in os.walk(REPO_ROOT / req_dir, followlinks=False):
            dirnames[:] = [d for d in dirnames if d not in _SKIP_WALK_DIRS]
            for name in (*dirnames, *filenames):
                entry = Path(dirpath) / name
                if entry.is_symlink():
                    symlinks.append(entry.relative_to(REPO_ROOT).as_posix())
    assert not symlinks, f"Unexpected symlinks under platform dirs: {symlinks}"


def test_m14_5_boundary_detectors_catch_gated_imports_paths_and_rules(tmp_path: Path) -> None:
    """M14.5 negative tests: gated-off imports, paths, build rules, and stale allowlists fail."""
    bad_python = (
        "import retcon_demo\n",
        "import retcon_demo.llm as llm\n",
        "from retcon_demo import seed\n",
        "if False:\n    import retcon_demo\n",
        "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from retcon_demo.llm import X\n",
        "try:\n    import retcon_demo.portal.mcp_client as c\nexcept ImportError:\n    c = None\n",
        "import importlib\nimportlib.import_module('retcon_demo.llm')\n",
        "import importlib as il\nil.import_module(name='retcon_demo')\n",
        "from importlib import import_module as im\nim('retcon_' + 'demo')\n",
        "import importlib.util\nimportlib.util.find_spec('retcon_demo')\n",
        "import importlib.util as iu\niu.find_spec('retcon_demo.seed')\n",
        "from importlib.util import find_spec as fs\nfs('retcon_demo')\n",
        "__import__('retcon_demo')\n",
        "import builtins\nbuiltins.__import__('retcon_demo.llm')\n",
        "import builtins as b\nb.__import__('retcon_demo')\n",
        "from builtins import __import__ as bi\nbi('retcon_demo')\n",
        "def f():\n    return __import__(f'retcon_demo')\n",
    )
    for snippet in bad_python:
        assert find_reverse_demo_imports(snippet, "<bad>"), f"AST detector missed:\n{snippet}"

    ok_python = (
        "import importlib\nimportlib.import_module('json')\n",
        "from retcon_e2e import mcp_client\nfrom retcon_mcp import RetconMCPServer\n",
        "import builtins\nbuiltins.__import__('os')\n",
    )
    for snippet in ok_python:
        assert not find_reverse_demo_imports(snippet, "<ok>"), f"False positive:\n{snippet}"

    bad_files: dict[str, str] = {
        "e2e/tests/a.py": "p = 'demo/portal/main.go'\n",
        "e2e/tests/b.py": "p = '../demo/schema/support_swarm.sql'\n",
        "infra/build.sh": "echo --with-portal\n",
        "infra/build2.sh": "echo --portal-only\n",
        "infra/img.py": "IMG = 'portal-backend'\n",
        "infra/img2.py": "IMG = 'portal-web'\n",
        "infra/stack.sh": "STACK=support-portal\n",
        "infra/plan.py": "CMD = 'catalog-marker'\n",
        "infra/plan2.py": "CMD = 'catalog-decide'\n",
        "infra/plan3.py": "CMD = 'invoke-seed'\n",
        "dashboard/go.mod": "replace example.com/p => ../demo/portal\n",
        "dashboard/main.go": 'import _ "github.com/KiarashAhmadi/spanner-swarm-retcon/demo/portal"\n',
        "dashboard/web/src/a.ts": "import x from '../../../demo/portal/web/src/support/api';\n",
        "dashboard/web/src/b.ts": "const p = '/src/support/main.tsx';\n",
        "dashboard/web/src/c.ts": "const brand = 'Solstice Supply';\n",
        "dashboard/web/src/d.ts": "const app = 'SupportApp';\n",
        "infra/terraform/live/runtime/x.tf": 'module "x" { source = "../../../../demo/infra" }\n',
        "infra/Dockerfile.x": "COPY demo/ /app/demo/\n",
        "dashboard/x.yaml": "dockerfile: Dockerfile.support\n",
        "dashboard/y.yaml": "cfg: cloudbuild.support.yaml\n",
        "dashboard/z.txt": "support.html vite.support.config.ts dist-support dist_support\n",
        "dashboard/env.go": 'const k = "RETCON_APP_MODE"\n',
        "e2e/tests/c.py": "x = 'smoke-demo smoke_demo demo_customer_tier demo_support_links'\n",
    }
    for rel, content in bad_files.items():
        case_root = tmp_path / rel.replace("/", "_")
        target = case_root / rel
        target.parent.mkdir(parents=True)
        target.write_text(content, encoding="utf-8")
        violations, _ = scan_platform_literals(case_root, [rel])
        assert violations, f"Literal detector missed {rel}: {content!r}"

    # Benign comments and identifier names must not false-positive.
    ok_root = tmp_path / "benign"
    benign_files = {
        "controlplane/x.sql": "-- non-demo test schema\n",
        "e2e/schemas/b.sql": "-- unrelated to the demo domain\n",
        "dashboard/web/src/Shell.tsx": "{/* Overlay glass portal */}\ncreatePortal(a, b);\n",
        "e2e/tests/test_x.py": "def test_i12_standalone_runtime_without_demo_tree():\n    pass\n",
        "infra/README.md": "demo/portal support-portal --with-portal\n",
    }
    for rel, content in benign_files.items():
        target = ok_root / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    violations, used = scan_platform_literals(ok_root, benign_files.keys())
    assert not violations, violations
    assert used == {}

    # Stale allowlist detection catches when an allowlisted token is no longer present.
    stale_root = tmp_path / "stale"
    srv_test = stale_root / "dashboard" / "server_test.go"
    srv_test.parent.mkdir(parents=True)
    srv_test.write_text("package main\n// only RETCON_APP_MODE left\n", encoding="utf-8")
    s_violations, s_used = scan_platform_literals(stale_root, ["dashboard/server_test.go"])
    assert not s_violations
    assert {k: frozenset(v) for k, v in s_used.items()} != _LITERAL_ALLOWLIST


def test_m14_5_makefile_gates_fail_closed_when_required_trees_missing(tmp_path: Path) -> None:
    """M14.5: Full, demo, repo, and platform Makefile gates fail closed before invoking tools."""
    makefile_src = REPO_ROOT / "Makefile"
    makefile_text = makefile_src.read_text(encoding="utf-8")
    assert "check-integration-core" not in makefile_text, (
        "check-integration-core should be replaced by check-integration-platform (D39)"
    )
    assert re.search(r"^check-demo:\s", makefile_text, re.MULTILINE)
    check_demo_block = makefile_text.split("check-demo:", 1)[1].split("\n\n", 1)[0]
    assert "withdb" in check_demo_block and "-m demo" in check_demo_block
    check_block = makefile_text.split("\ncheck:", 1)[1].split("\n\n", 1)[0]
    assert "check-demo-offline" in check_block
    assert not re.search(r"(?<![A-Za-z0-9_-])check-demo(?![A-Za-z0-9_-])", check_block)

    stub_bin = tmp_path / "stub-bin"
    stub_bin.mkdir()
    trap_log = tmp_path / "trap.log"
    for tool in _TRAP_TOOLS:
        script = stub_bin / tool
        script.write_text(
            f'#!/usr/bin/env bash\necho "{tool} $*" >> "{trap_log}"\nexit 99\n',
            encoding="utf-8",
        )
        script.chmod(0o755)

    sys_dirs = list(
        dict.fromkeys(
            str(Path(p).parent) for t in ("make", "bash", "mkdir") if (p := shutil.which(t))
        )
    )
    base_env = {
        "PATH": os.pathsep.join([str(stub_bin), *sys_dirs]),
        "HOME": str(tmp_path),
        "TMPDIR": str(tmp_path),
    }

    required_skeleton = (
        "controlplane",
        "dashboard",
        "mcp",
        "e2e",
        "schema",
        "infra/terraform/modules/retcon",
        "infra/terraform/modules/retcon-build",
        "infra/terraform/examples/basic",
        "infra/terraform/examples/private",
        "infra/terraform/live/build",
        "infra/terraform/live/runtime",
        "demo/infra/terraform/live/support-portal",
        "demo/infra/terraform/live/swarm-smoke",
        "repo_checks",
    )

    cases: tuple[tuple[str, tuple[str, ...]], ...] = (
        (
            "demo",
            (
                "check",
                "check-demo-offline",
                "check-repo",
                "check-repo-tests",
                "check-terraform",
                "check-terraform-demo",
                "check-integration",
                "check-integration-demo",
                "check-integration-swarm",
                "check-integration-portal",
            ),
        ),
        ("repo_checks", ("check", "check-repo", "check-repo-tests", "check-python")),
        (
            "controlplane",
            (
                "check",
                "check-platform",
                "check-demo-offline",
                "check-repo",
                "check-repo-tests",
                "check-integration",
                "check-integration-platform",
                "check-integration-demo",
            ),
        ),
        (
            "infra",
            (
                "check",
                "check-platform",
                "check-terraform",
                "check-terraform-platform",
                "check-terraform-demo",
                "check-integration",
                "check-integration-platform",
            ),
        ),
        ("e2e", ("check", "check-platform", "check-repo", "check-repo-tests")),
        ("dashboard", ("check", "check-platform", "check-demo-offline")),
        ("mcp", ("check", "check-platform")),
        ("schema", ("check", "check-platform")),
        ("demo/infra/terraform/live/swarm-smoke", ("check-terraform", "check-terraform-demo")),
        ("infra/terraform/live/runtime", ("check-terraform", "check-terraform-platform")),
    )

    for idx, (missing_dir, targets) in enumerate(cases):
        case_dir = tmp_path / f"mk-{idx}"
        case_dir.mkdir()
        shutil.copy2(makefile_src, case_dir / "Makefile")
        for rel in required_skeleton:
            (case_dir / rel).mkdir(parents=True, exist_ok=True)
        shutil.rmtree(case_dir / missing_dir)

        for target in targets:
            trap_log.write_text("", encoding="utf-8")
            proc = subprocess.run(
                ["make", "-C", str(case_dir), "--no-print-directory", target],
                env=base_env,
                capture_output=True,
                text=True,
                check=False,
            )
            combined = proc.stdout + proc.stderr
            assert proc.returncode != 0, (
                f"Expected make {target} to fail when {missing_dir}/ is missing; got rc=0"
            )
            assert "missing" in combined.lower(), (
                f"Expected 'missing' error for make {target} without {missing_dir}/: {combined!r}"
            )
            invoked = trap_log.read_text(encoding="utf-8").strip()
            assert invoked == "", (
                f"make {target} invoked external tool before failing on missing {missing_dir}/: "
                f"{invoked!r}"
            )


def test_m14_5_verify_platform_checkout_helpers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """M14.5: Unit-test verify_platform_checkout.py materialization, env reset, and shim guards."""
    vpc = _load_verify_module()
    assert tuple(vpc.PLATFORM_REQUIRED_DIRS) == PLATFORM_DIRS
    assert set(vpc.EXCLUDED_TOP_LEVEL) >= {"demo", "repo_checks"}
    assert tuple(vpc.CORE_IMAGES) == ("controlplane", "dashboard", "mcp")

    src = tmp_path / "src"
    src.mkdir()
    clean_git_env = {k: v for k, v in os.environ.items() if k not in _GIT_ENV_KEYS} | {
        "GIT_AUTHOR_NAME": "test",
        "GIT_AUTHOR_EMAIL": "test@example.test",
        "GIT_COMMITTER_NAME": "test",
        "GIT_COMMITTER_EMAIL": "test@example.test",
    }

    def _git(cwd: Path, *args: str) -> subprocess.CompletedProcess[str]:
        res = subprocess.run(
            ["git", *args], cwd=cwd, env=clean_git_env, capture_output=True, text=True, check=False
        )
        assert res.returncode == 0, f"git {args} failed: {res.stderr}"
        return res

    _git(src, "init", "-q")
    initial_files = {
        ".gitignore": (
            ".env\n.env.*\n.venv/\nnode_modules/\ndist/\n.terraform/\n.retcon/\n"
            "uv.lock\n*.tfvars\nbackend.hcl\n*.backend.hcl\n*.tfstate*\n*.pem\n*.key\n"
        ),
        "Makefile": "all:\n\t@true\n",
        "controlplane/go.mod": "module example.test/cp\n",
        "dashboard/go.mod": "module example.test/dash\n",
        "dashboard/web/package.json": '{"name":"dash"}\n',
        "e2e/pyproject.toml": '[project]\nname="retcon-e2e"\n',
        "infra/deploy.sh": "#!/usr/bin/env bash\necho v1\n",
        "mcp/pyproject.toml": '[project]\nname="retcon-mcp"\n',
        "schema/0001.sql": "SELECT 1;\n",
        "demo/secret.py": "DEMO = True\n",
        "demo/portal/main.go": "package main\n",
        "repo_checks/extra.py": "REPO = True\n",
    }
    for rel, content in initial_files.items():
        p = src / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(content, encoding="utf-8")
    (src / "infra" / "deploy.sh").chmod(0o755)
    _git(src, "add", "-A")
    _git(src, "commit", "-qm", "initial with demo history")

    # Apply uncommitted edit, add new untracked non-ignored file, and drop ignored/secret files.
    (src / "infra" / "deploy.sh").write_text("#!/usr/bin/env bash\necho v2\n", encoding="utf-8")
    (src / "e2e" / "tests" / "new_test.py").parent.mkdir(parents=True, exist_ok=True)
    (src / "e2e" / "tests" / "new_test.py").write_text("def test_ok(): pass\n", encoding="utf-8")

    ignored_or_secret = (
        ".env",
        ".env.local",
        "e2e/.venv/bin/python",
        "dashboard/web/node_modules/pkg/index.js",
        "dashboard/web/dist/app.js",
        "infra/terraform/live/runtime/.terraform/terraform.tfstate",
        ".retcon/deploy-state/state.json",
        "mcp/uv.lock",
        "infra/local.tfvars",
        "infra/terraform.tfvars",
        "infra/prod.auto.tfvars",
        "infra/backend.hcl",
        "infra/dev.backend.hcl",
        "infra/key.pem",
        "infra/sa.key",
    )
    for rel in ignored_or_secret:
        p = src / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("SECRET\n", encoding="utf-8")

    # Force-track a secret file to prove the defense-in-depth denylist still excludes it.
    (src / "infra" / ".env").write_text("TOP_SECRET\n", encoding="utf-8")
    _git(src, "add", "-f", "infra/.env")

    # Pollute GIT_* env vars to verify materialize_platform_tree strips them.
    for key in _GIT_ENV_KEYS:
        monkeypatch.setenv(key, str(tmp_path / "bogus-git"))

    dest = tmp_path / "dest"
    dest.mkdir()
    copied = vpc.materialize_platform_tree(src, dest)
    assert "infra/deploy.sh" in copied
    assert "e2e/tests/new_test.py" in copied
    assert not any(f.startswith(("demo/", "repo_checks/")) for f in copied)
    assert "infra/.env" not in copied

    assert not (dest / "demo").exists()
    assert not (dest / "repo_checks").exists()
    assert not (dest / "infra" / ".env").exists()
    for rel in ignored_or_secret:
        assert not (dest / rel).exists(), f"leaked ignored/secret file {rel}"

    assert (dest / "infra" / "deploy.sh").read_text(encoding="utf-8") == (
        "#!/usr/bin/env bash\necho v2\n"
    )
    assert stat.S_IMODE((dest / "infra" / "deploy.sh").stat().st_mode) & stat.S_IXUSR
    assert (dest / "e2e" / "tests" / "new_test.py").read_text(encoding="utf-8") == (
        "def test_ok(): pass\n"
    )

    # Fresh local git index has zero commits (no demo history) and zero demo/repo_checks entries.
    log_res = subprocess.run(
        ["git", "rev-list", "--all", "--count"],
        cwd=dest,
        env=clean_git_env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert log_res.returncode == 0 and log_res.stdout.strip() == "0"
    dest_files = _git(dest, "ls-files").stdout.splitlines()
    assert dest_files and not any(f.startswith(("demo/", "repo_checks/")) for f in dest_files)

    # Symlink in platform tree fails closed.
    (src / "e2e" / "evil.py").symlink_to("/etc/hosts")
    dest_bad = tmp_path / "dest-bad"
    dest_bad.mkdir()
    with pytest.raises((vpc.VerificationError, ValueError)):
        vpc.materialize_platform_tree(src, dest_bad)
    (src / "e2e" / "evil.py").unlink()

    # build_clean_env strips inherited workspace/cloud/make/git vars and preserves caches.
    polluted = {
        "HOME": "/home/tester",
        "PATH": "/usr/bin:/bin",
        "UV_CACHE_DIR": "/cache/uv",
        "GOCACHE": "/cache/go",
        "GOMODCACHE": "/cache/gomod",
        "GOPATH": "/cache/gopath",
        "npm_config_cache": "/cache/npm",
        "PYTHONPATH": "/evil/py",
        "PYTHONHOME": "/evil/pyhome",
        "VIRTUAL_ENV": "/evil/venv",
        "CONDA_PREFIX": "/evil/conda",
        "UV_PROJECT_ENVIRONMENT": "/evil/uvvenv",
        "RETCON_DATABASE": "prod-db",
        "PORTAL_WEB_URL": "https://portal.example",
        "GOOGLE_CLOUD_PROJECT": "real-proj",
        "CLOUDSDK_CORE_PROJECT": "real-proj",
        "GCLOUD_PROJECT": "real-proj",
        "TF_VAR_project_id": "real-proj",
        "TF_DATA_DIR": "/evil/tf",
        "AWS_SECRET_ACCESS_KEY": "secret",
        "VERTEX_LOCATION": "us-central1",
        "GEMINI_API_KEY": "secret",
        "MAKEFLAGS": "-j8",
        "MAKELEVEL": "2",
        "MFLAGS": "-j8",
        "GNUMAKEFLAGS": "-j8",
        "GIT_DIR": "/evil/.git",
        "GIT_WORK_TREE": "/evil",
        "GIT_INDEX_FILE": "/evil/index",
    }
    prefix_dir = tmp_path / "shim-bin"
    prefix_dir.mkdir()
    cleaned = vpc.build_clean_env(polluted, path_prefix=prefix_dir, extra={"CUSTOM_FLAG": "1"})
    for stripped in (
        "PYTHONPATH",
        "PYTHONHOME",
        "VIRTUAL_ENV",
        "CONDA_PREFIX",
        "UV_PROJECT_ENVIRONMENT",
        "RETCON_DATABASE",
        "PORTAL_WEB_URL",
        "GOOGLE_CLOUD_PROJECT",
        "CLOUDSDK_CORE_PROJECT",
        "GCLOUD_PROJECT",
        "TF_VAR_project_id",
        "TF_DATA_DIR",
        "AWS_SECRET_ACCESS_KEY",
        "VERTEX_LOCATION",
        "GEMINI_API_KEY",
        "MAKEFLAGS",
        "MAKELEVEL",
        "MFLAGS",
        "GNUMAKEFLAGS",
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
    ):
        assert stripped not in cleaned, f"build_clean_env failed to strip {stripped}"
    assert cleaned["UV_CACHE_DIR"] == "/cache/uv"
    assert cleaned["GOCACHE"] == "/cache/go"
    assert cleaned["GOMODCACHE"] == "/cache/gomod"
    assert cleaned["GOPATH"] == "/cache/gopath"
    assert cleaned["npm_config_cache"] == "/cache/npm"
    assert cleaned["PATH"].startswith(f"{prefix_dir}{os.pathsep}")
    assert cleaned["CUSTOM_FLAG"] == "1"
    assert cleaned["UV_OFFLINE"] == "1"
    assert cleaned["npm_config_offline"] == "true"
    assert cleaned["GOPROXY"] == "off"
    assert cleaned["GOTOOLCHAIN"] == "local"
    assert cleaned["PYTHONDONTWRITEBYTECODE"] == "1"

    # Preview shims fail closed on trap binaries and validate_recorded_commands rejects mutations.
    shim_bin = tmp_path / "preview-bin"
    shim_bin.mkdir()
    shim_log = tmp_path / "preview.jsonl"
    vpc.install_preview_shims(shim_bin, shim_log, real_go=shutil.which("go"))
    shim_env = vpc.build_clean_env({"PATH": os.environ.get("PATH", ""), "HOME": str(tmp_path)})
    shim_env["PATH"] = os.pathsep.join([str(shim_bin), shim_env["PATH"]])
    for forbidden_bin in ("gsutil", "bq", "curl", "wget", "docker", "podman"):
        res = subprocess.run(
            [str(shim_bin / forbidden_bin), "ls"],
            env=shim_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 99, (forbidden_bin, res.returncode, res.stderr)
    logged = [json.loads(ln) for ln in shim_log.read_text(encoding="utf-8").splitlines() if ln]
    assert len(logged) == 6
    with pytest.raises(vpc.VerificationError):
        vpc.validate_recorded_commands(logged)

    for bad_cmd in (
        ["gcloud", "builds", "submit", "."],
        ["terraform", "-chdir=infra/terraform/live/runtime", "apply", "-auto-approve"],
        ["terraform", "-chdir=infra/terraform/live/runtime", "destroy", "-auto-approve"],
    ):
        res = subprocess.run(
            [str(shim_bin / bad_cmd[0]), *bad_cmd[1:]],
            env=shim_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode != 0, bad_cmd

    valid_log = [
        {"tool": "gcloud", "args": ["storage", "buckets", "describe", "gs://b"]},
        {"tool": "go", "args": ["run", "./cmd/retcon", "registry", "-f", "m.yaml"]},
        {"tool": "terraform", "args": ["-chdir=r", "init", "-reconfigure"]},
        {"tool": "terraform", "args": ["-chdir=r", "output", "-json"]},
        {"tool": "terraform", "args": ["-chdir=r", "plan", "-detailed-exitcode"]},
    ]
    vpc.validate_recorded_commands(valid_log)
    for bad_entry in (
        {"tool": "terraform", "args": ["-chdir=r", "apply", "p"]},
        {"tool": "terraform", "args": ["-chdir=r", "destroy"]},
        {"tool": "gcloud", "args": ["builds", "submit", "."]},
        {"tool": "go", "args": ["run", "./cmd/retcon", "apply", "-f", "m.yaml"]},
        {"tool": "gsutil", "args": ["ls"]},
        {"tool": "curl", "args": ["https://example.test"]},
    ):
        with pytest.raises(vpc.VerificationError):
            vpc.validate_recorded_commands([*valid_log, bad_entry])
