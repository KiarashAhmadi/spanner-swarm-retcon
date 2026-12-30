#!/usr/bin/env python3
"""Verify Retcon as a standalone platform checkout without ``demo/`` (M14.5).

Materializes only platform inputs from the start (including uncommitted edits
and untracked non-ignored files, excluding ``demo/``, ``repo_checks/``,
secrets, credentials, and ignored build/environment outputs) into a fresh
disposable directory with a clean empty-history Git index. Installs Python and
Node dependencies strictly offline from prepared local caches, resets inherited
Python/Make/Git/cloud environment variables, asserts ``retcon_demo`` is not
importable, runs ``make check-platform`` (never ``make check`` or
``check-repo``), verifies exact three-image staging, and runs a command-recorded
deployment preview with zero real cloud access.

Stdlib-only so ``make check-repo`` can run it directly with ``python3``.
"""

from __future__ import annotations

import argparse
import fnmatch
import hashlib
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
from collections.abc import Mapping, Sequence
from pathlib import Path, PurePosixPath
from typing import Any

PLATFORM_REQUIRED_DIRS: tuple[str, ...] = (
    "controlplane",
    "dashboard",
    "e2e",
    "infra",
    "mcp",
    "schema",
)
EXCLUDED_TOP_LEVEL: frozenset[str] = frozenset({"demo", "repo_checks"})
CORE_IMAGES: tuple[str, ...] = ("controlplane", "dashboard", "mcp")

_EXCLUDED_DIR_NAMES: frozenset[str] = frozenset(
    {
        ".git",
        ".venv",
        "venv",
        "node_modules",
        ".terraform",
        ".retcon",
        "dist",
        "dist-support",
        "__pycache__",
        ".pytest_cache",
        ".ruff_cache",
    }
)
_EXCLUDED_FILE_NAMES: frozenset[str] = frozenset(
    {
        ".env",
        "uv.lock",
        "local.tfvars",
        "terraform.tfvars",
        "backend.hcl",
    }
)
_EXCLUDED_FILE_GLOBS: tuple[str, ...] = (
    ".env.*",
    "*.tfstate",
    "*.tfstate.*",
    "*.auto.tfvars",
    "*.auto.tfvars.json",
    "*.backend.hcl",
    "*.pem",
    "*.key",
    "*.p12",
    "*.pfx",
    "*.pyc",
    "*.pyo",
)
_EXCLUDED_REL_PATHS: frozenset[str] = frozenset(
    {
        "dashboard/dashboard",
        "demo/portal/portal",
    }
)
_ALLOWED_ENV_KEYS: frozenset[str] = frozenset(
    {
        "HOME",
        "PATH",
        "USER",
        "LOGNAME",
        "TMPDIR",
        "GOPATH",
        "GOMODCACHE",
        "GOCACHE",
        "UV_CACHE_DIR",
        "XDG_CACHE_HOME",
        "npm_config_cache",
        "NPM_CONFIG_CACHE",
        "LANG",
        "LC_ALL",
        "TERM",
        "SHELL",
        "TZ",
    }
)
_TRAP_BINARIES: tuple[str, ...] = ("gsutil", "bq", "curl", "wget", "docker", "podman")
_ALLOWED_GCLOUD_PREFIXES: tuple[tuple[str, ...], ...] = (
    ("config", "get-value", "account"),
    ("storage", "buckets", "describe"),
)
_ALLOWED_TF_SUBCOMMANDS: frozenset[str] = frozenset({"init", "output", "plan"})
_ALLOWED_GO_PREFIX: tuple[str, ...] = ("run", "./cmd/retcon", "registry")


class VerificationError(RuntimeError):
    """Raised when a platform checkout isolation or verification invariant fails."""


def _git_env(base_env: Mapping[str, str] | None = None) -> dict[str, str]:
    src = os.environ if base_env is None else base_env
    return {k: v for k, v in src.items() if not k.startswith("GIT_")}


def _is_excluded_rel(rel: str) -> bool:
    if rel in _EXCLUDED_REL_PATHS:
        return True
    parts = PurePosixPath(rel).parts
    if not parts:
        return True
    if parts[0] in EXCLUDED_TOP_LEVEL:
        return True
    if any(part in _EXCLUDED_DIR_NAMES for part in parts[:-1]):
        return True
    name = parts[-1]
    if name in _EXCLUDED_DIR_NAMES or name in _EXCLUDED_FILE_NAMES:
        return True
    return any(fnmatch.fnmatch(name, pat) for pat in _EXCLUDED_FILE_GLOBS)


def _validate_rel(rel: str) -> str:
    if not rel or rel.startswith("/") or rel.endswith("/") or "\\" in rel or "//" in rel:
        raise VerificationError(f"unsafe relative repository path: {rel!r}")
    parts = rel.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise VerificationError(f"path traversal segment in repository path: {rel!r}")
    return rel


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _run_checked(
    cmd: Sequence[str],
    *,
    cwd: Path,
    env: Mapping[str, str],
    label: str,
    hint: str = "",
) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        list(cmd),
        cwd=cwd,
        env=dict(env),
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        details = [f"{label} failed (exit {proc.returncode})."]
        if hint:
            details.append(hint)
        if proc.stdout.strip():
            details.append(f"--- stdout ---\n{proc.stdout.strip()[-4000:]}")
        if proc.stderr.strip():
            details.append(f"--- stderr ---\n{proc.stderr.strip()[-4000:]}")
        raise VerificationError("\n".join(details))
    return proc


def list_platform_files(repo_root: Path) -> list[str]:
    """Return sorted repo-relative POSIX paths of platform inputs to materialize."""
    root = repo_root.resolve()
    proc = _run_checked(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=root,
        env=_git_env(),
        label="git ls-files",
    )
    selected: list[str] = []
    for raw in proc.stdout.split("\0"):
        if not raw:
            continue
        rel = _validate_rel(raw)
        if _is_excluded_rel(rel):
            continue
        src = root / rel
        if src.is_symlink():
            raise VerificationError(f"symlink forbidden in platform inputs: {rel}")
        if not src.exists():
            # Uncommitted deletion tracked in index; omit cleanly.
            continue
        if not src.is_file():
            raise VerificationError(f"non-regular file forbidden in platform inputs: {rel}")
        selected.append(rel)
    return sorted(set(selected))


def materialize_platform_tree(repo_root: Path, dest: Path) -> list[str]:
    """Copy platform-only inputs into ``dest`` with SHA-256 verification and clean git index."""
    root = repo_root.resolve()
    target = dest.resolve()
    if target.exists() and any(target.iterdir()):
        raise VerificationError(f"destination directory must be empty: {target}")
    target.mkdir(parents=True, exist_ok=True)

    files = list_platform_files(root)
    if not files:
        raise VerificationError(f"no platform files discovered under {root}")

    for rel in files:
        src = root / rel
        dst = target / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, dst, follow_symlinks=False)
        mode = stat.S_IMODE(src.lstat().st_mode)
        os.chmod(dst, mode)
        if _sha256_file(src) != _sha256_file(dst):
            raise VerificationError(f"byte mismatch after copying {rel}")

    for forbidden in (*sorted(EXCLUDED_TOP_LEVEL), ".env"):
        if (target / forbidden).exists() or (target / forbidden).is_symlink():
            raise VerificationError(f"excluded path present in materialized tree: {forbidden}")

    git_env = build_clean_env()
    _run_checked(["git", "init", "-q"], cwd=target, env=git_env, label="git init (disposable)")
    _run_checked(["git", "add", "-A"], cwd=target, env=git_env, label="git add -A (disposable)")
    return files


def _offline_goproxy(
    env: Mapping[str, str], *, resolve_go_env: bool = False
) -> tuple[str, str | None]:
    """Return ``(goproxy, gomodcache)`` using the local Go module download cache, or ``off``.

    Go queries module deprecation metadata via ``GOPROXY`` for ``go run pkg@version``
    (such as pinned ``staticcheck`` and ``deadcode``) even when the version is already
    cached. Pointing ``GOPROXY`` at the local ``cache/download`` directory without
    ``,direct`` (paired with ``GOSUMDB=off``) keeps tool resolution strictly offline.
    """
    gomodcache = env.get("GOMODCACHE", "").strip()
    resolved_cache: str | None = None
    if gomodcache:
        modcache: Path | None = Path(gomodcache)
    else:
        modcache = None
        if resolve_go_env:
            go_bin = shutil.which("go", path=env.get("PATH"))
            if go_bin:
                proc = subprocess.run(
                    [go_bin, "env", "GOMODCACHE"],
                    env=dict(env),
                    capture_output=True,
                    text=True,
                    check=False,
                )
                if proc.returncode == 0 and proc.stdout.strip():
                    resolved_cache = proc.stdout.strip()
                    modcache = Path(resolved_cache)
        if modcache is None:
            gopath = env.get("GOPATH", "").strip()
            first_gopath = gopath.split(os.pathsep, 1)[0].strip() if gopath else ""
            if first_gopath:
                modcache = Path(first_gopath) / "pkg" / "mod"
            else:
                home = env.get("HOME", "").strip()
                modcache = Path(home) / "go" / "pkg" / "mod" if home else None

    if modcache is not None:
        download_dir = modcache / "cache" / "download"
        if download_dir.is_dir():
            return download_dir.resolve().as_uri(), resolved_cache
    return "off", resolved_cache


def build_clean_env(
    base_env: Mapping[str, str] | None = None,
    *,
    path_prefix: Path | None = None,
    extra: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build an allowlist-sanitized offline environment free of Python/Make/Git/cloud vars."""
    src = os.environ if base_env is None else base_env
    env = {k: src[k] for k in _ALLOWED_ENV_KEYS if k in src and src[k] != ""}
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["UV_OFFLINE"] = "1"
    env["npm_config_offline"] = "true"
    env["npm_config_audit"] = "false"
    env["npm_config_fund"] = "false"
    env["GOPROXY"] = "off"
    env["GOSUMDB"] = "off"
    env["GOTOOLCHAIN"] = "local"
    if extra:
        env.update(extra)
    if path_prefix is not None:
        existing_path = env.get("PATH", "")
        env["PATH"] = f"{path_prefix}:{existing_path}" if existing_path else str(path_prefix)
    return env


def _parse_collected_count(output: str, label: str) -> int:
    count = 0
    for line in output.splitlines():
        stripped = line.strip()
        if "::" in stripped:
            count += 1
    if count <= 0:
        raise VerificationError(f"{label} collected 0 tests:\n{output}")
    return count


def install_platform_deps(checkout: Path, env: Mapping[str, str]) -> dict[str, int]:
    """Install ``mcp/``, ``e2e/``, and ``dashboard/web/`` dependencies strictly offline."""
    for pkg in ("mcp", "e2e"):
        _run_checked(
            ["uv", "sync", "--offline", "--no-progress"],
            cwd=checkout / pkg,
            env=env,
            label=f"uv sync --offline ({pkg})",
            hint=f"Warm the uv cache by running '(cd {pkg} && uv sync)' online once first.",
        )

    _run_checked(
        ["npm", "ci", "--offline", "--no-audit", "--no-fund"],
        cwd=checkout / "dashboard" / "web",
        env=env,
        label="npm ci --offline (dashboard/web)",
        hint="Warm the npm cache by running '(cd dashboard/web && npm ci)' online once first.",
    )

    for pkg, expected_mod in (("e2e", "retcon_e2e"), ("mcp", "retcon_mcp")):
        py = checkout / pkg / ".venv" / "bin" / "python"
        if not py.is_file():
            raise VerificationError(f"expected virtualenv interpreter missing: {py}")
        _run_checked(
            [
                str(py),
                "-c",
                (
                    "import importlib.util, sys; "
                    "assert importlib.util.find_spec('retcon_demo') is None, 'retcon_demo importable!'; "
                    f"assert importlib.util.find_spec({expected_mod!r}) is not None, '{expected_mod} missing!'"
                ),
            ],
            cwd=checkout / pkg,
            env=env,
            label=f"import isolation check ({pkg})",
        )

    collected: dict[str, int] = {}
    for pkg in ("mcp", "e2e"):
        pytest_bin = checkout / pkg / ".venv" / "bin" / "pytest"
        proc = _run_checked(
            [str(pytest_bin), "--strict-markers", "--collect-only", "-q"],
            cwd=checkout / pkg,
            env=env,
            label=f"pytest collect ({pkg})",
        )
        collected[pkg] = _parse_collected_count(proc.stdout, f"pytest collect ({pkg})")
    return collected


def run_platform_checks(checkout: Path, env: Mapping[str, str], *, jobs: int = 2) -> None:
    """Run ``make check-platform`` inside the disposable checkout (never full ``make check``)."""
    run_env = dict(env)
    run_env.setdefault("GOSUMDB", "off")
    if run_env.get("GOPROXY", "off") == "off":
        goproxy, resolved_cache = _offline_goproxy(run_env)
        if resolved_cache and "GOMODCACHE" not in run_env:
            run_env["GOMODCACHE"] = resolved_cache
        run_env["GOPROXY"] = goproxy
    _run_checked(
        ["make", f"-j{jobs}", "check-platform"],
        cwd=checkout,
        env=run_env,
        label=f"make -j{jobs} check-platform (disposable)",
    )


def verify_three_image_staging(
    checkout: Path, env: Mapping[str, str], stage_root: Path
) -> dict[str, int]:
    """Verify exact three-image fingerprinting, staging, and rejection of non-core targets."""
    script = checkout / "infra" / "deploy_inputs.py"
    fp_proc = _run_checked(
        [
            sys.executable,
            str(script),
            "fingerprint",
            "--stack",
            "runtime",
            "--include-files",
            "--repo-root",
            str(checkout),
        ],
        cwd=checkout,
        env=env,
        label="deploy_inputs.py fingerprint --stack runtime",
    )
    data = json.loads(fp_proc.stdout)
    if data.get("input_warnings"):
        raise VerificationError(f"unexpected runtime input warnings: {data['input_warnings']}")
    images = data.get("images") or {}
    if set(images) != set(CORE_IMAGES):
        raise VerificationError(f"expected images {CORE_IMAGES}, got {sorted(images)}")

    expected_counts: dict[str, int] = {}
    for img in CORE_IMAGES:
        files = images[img].get("files") or []
        if not files:
            raise VerificationError(f"image {img!r} staged 0 files")
        for rel in files:
            if rel.startswith(("demo/", "repo_checks/")):
                raise VerificationError(f"image {img!r} included excluded path: {rel}")
        if img == "dashboard":
            bad_dash = [f for f in files if "support" in PurePosixPath(f).parts or ".support" in f]
            if bad_dash:
                raise VerificationError(f"dashboard image included support file(s): {bad_dash}")
        expected_counts[img] = len(files)

    stage_root.mkdir(parents=True, exist_ok=True)
    _run_checked(
        [
            sys.executable,
            str(script),
            "build-prep",
            "--images",
            ",".join(CORE_IMAGES),
            "--tag",
            "plat-verify",
            "--dest-root",
            str(stage_root),
            "--repo-root",
            str(checkout),
        ],
        cwd=checkout,
        env=env,
        label="deploy_inputs.py build-prep",
    )
    for img in CORE_IMAGES:
        sdir = stage_root / "stage" / img
        cfg = stage_root / "config" / f"{img}.yaml"
        if not sdir.is_dir() or not cfg.is_file():
            raise VerificationError(f"missing staged artifacts for {img} under {stage_root}")
        actual = sum(1 for p in sdir.rglob("*") if p.is_file() or p.is_symlink())
        if actual != expected_counts[img]:
            raise VerificationError(
                f"staged file count mismatch for {img}: got {actual}, expected {expected_counts[img]}"
            )

    for bad_args in (
        ["fingerprint", "--images", "portal-backend"],
        ["fingerprint", "--images", "portal-web"],
        ["fingerprint", "--stack", "support-portal"],
    ):
        proc = subprocess.run(
            [sys.executable, str(script), *bad_args, "--repo-root", str(checkout)],
            cwd=checkout,
            env=dict(env),
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0:
            raise VerificationError(f"deploy_inputs.py unexpectedly accepted {bad_args}")

    return expected_counts


def install_preview_shims(
    bin_dir: Path,
    log_file: Path,
    *,
    real_go: str | None = None,
) -> None:
    """Install recording shims (gcloud, terraform, go) and fail-closed cloud/network traps."""
    bin_dir.mkdir(parents=True, exist_ok=True)
    resolved_go = real_go or shutil.which("go") or ""

    shim_body = f"""#!{sys.executable}
import json, os, sys
from pathlib import Path

tool = Path(sys.argv[0]).name
args = sys.argv[1:]
log_path = Path({str(log_file)!r})
log_path.parent.mkdir(parents=True, exist_ok=True)
with log_path.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({{"tool": tool, "args": args, "cwd": os.getcwd()}}) + "\\n")

if tool == "gcloud":
    if args[:3] == ["config", "get-value", "account"]:
        print("preview@example.test")
        sys.exit(0)
    if args[:3] == ["storage", "buckets", "describe"]:
        sys.exit(0)
    print(f"forbidden gcloud invocation during offline preview: {{args}}", file=sys.stderr)
    sys.exit(99)

if tool == "terraform":
    rest = [a for a in args if not a.startswith("-chdir=")]
    sub = rest[0] if rest else ""
    if sub == "init":
        sys.exit(0)
    if sub == "output":
        print("{{}}")
        sys.exit(0)
    if sub == "plan":
        if "-destroy" in rest or any(a == "-out" or a.startswith("-out=") for a in rest):
            print(f"forbidden terraform plan flag during preview: {{args}}", file=sys.stderr)
            sys.exit(99)
        print("Plan: 3 to add, 0 to change, 0 to destroy.")
        rc = int(os.environ.get("RETCON_PREVIEW_PLAN_EXIT", "2"))
        sys.exit(rc if "-detailed-exitcode" in rest else 0)
    print(f"forbidden terraform invocation during offline preview: {{args}}", file=sys.stderr)
    sys.exit(99)

if tool == "go":
    if args[:3] == ["run", "./cmd/retcon", "registry"]:
        real_go = {resolved_go!r}
        if not real_go:
            print("go binary not found for offline retcon registry", file=sys.stderr)
            sys.exit(99)
        os.execv(real_go, [real_go, *args])
    print(f"forbidden go invocation during offline preview: {{args}}", file=sys.stderr)
    sys.exit(99)

print(f"forbidden external command invoked during offline preview: {{tool}} {{args}}", file=sys.stderr)
sys.exit(99)
"""
    for name in ("gcloud", "terraform", "go", *_TRAP_BINARIES):
        path = bin_dir / name
        path.write_text(shim_body, encoding="utf-8")
        os.chmod(path, 0o755)


def validate_recorded_commands(commands: Sequence[Mapping[str, Any]]) -> None:
    """Assert every recorded preview command is strictly read-only and platform-scoped."""
    if not commands:
        raise VerificationError("preview recorded 0 commands")

    saw_tf_plan = False
    saw_retcon_registry = False
    for entry in commands:
        tool = str(entry.get("tool") or "")
        raw_args = entry.get("args")
        args = [str(a) for a in raw_args] if isinstance(raw_args, list) else []

        if tool in _TRAP_BINARIES or tool not in {"gcloud", "terraform", "go"}:
            raise VerificationError(f"forbidden command recorded during preview: {tool} {args}")

        if tool == "gcloud":
            if tuple(args[:3]) not in _ALLOWED_GCLOUD_PREFIXES:
                raise VerificationError(f"forbidden gcloud command recorded: {args}")
        elif tool == "terraform":
            for arg in args:
                for forbidden in ("demo/", "support-portal", "swarm-smoke"):
                    if forbidden in arg:
                        raise VerificationError(
                            f"terraform preview command referenced {forbidden!r}: {args}"
                        )
            rest = [a for a in args if not a.startswith("-chdir=")]
            sub = rest[0] if rest else ""
            if sub not in _ALLOWED_TF_SUBCOMMANDS:
                raise VerificationError(f"forbidden terraform command recorded: {args}")
            if sub == "plan":
                if "-destroy" in rest or any(a == "-out" or a.startswith("-out=") for a in rest):
                    raise VerificationError(f"forbidden terraform plan flags recorded: {args}")
                saw_tf_plan = True
        elif tool == "go":
            if tuple(args[:3]) != _ALLOWED_GO_PREFIX:
                raise VerificationError(f"forbidden go command recorded: {args}")
            saw_retcon_registry = True

    if not saw_tf_plan:
        raise VerificationError("preview did not execute terraform plan")
    if not saw_retcon_registry:
        raise VerificationError("preview did not execute go run ./cmd/retcon registry")


def run_recorded_preview(
    checkout: Path,
    env: Mapping[str, str],
    work_dir: Path,
) -> list[dict[str, Any]]:
    """Run ``infra/deploy.sh --plan-only`` under recording shims with zero real cloud access."""
    bin_dir = work_dir / "shims"
    log_file = work_dir / "preview-commands.jsonl"
    state_dir = work_dir / "deploy-state"
    real_go = shutil.which("go", path=env.get("PATH"))
    install_preview_shims(bin_dir, log_file, real_go=real_go)

    digest = "0" * 64
    reg = "europe-west1-docker.pkg.dev/plat-verify/retcon"
    preview_env = build_clean_env(
        env,
        path_prefix=bin_dir,
        extra={
            "RETCON_SPANNER_PROJECT": "plat-verify",
            "RETCON_SPANNER_INSTANCE": "plat-inst",
            "RETCON_REGION": "europe-west1",
            "RETCON_DATABASE": "plat-a",
            "RETCON_DATABASE_B": "plat-b",
            "RETCON_MCP_DATABASE_ID_B": "plat-b",
            "RETCON_TFSTATE_PREFIX": "verify/plat-preview/runtime",
            "RETCON_NAME_PREFIX": "plat-prev",
            "RETCON_DEPLOY_STATE_DIR": str(state_dir),
            "RETCON_CONTROLPLANE_IMAGE": f"{reg}/controlplane@sha256:{digest}",
            "RETCON_DASHBOARD_IMAGE": f"{reg}/dashboard@sha256:{digest}",
            "RETCON_MCP_IMAGE": f"{reg}/mcp@sha256:{digest}",
        },
    )
    manifest = checkout / "e2e" / "schemas" / "runtime_smoke.example.yaml"
    _run_checked(
        [
            str(checkout / "infra" / "deploy.sh"),
            "--config",
            str(manifest),
            "--smoke-fixtures",
            "--plan-only",
        ],
        cwd=checkout,
        env=preview_env,
        label="infra/deploy.sh --plan-only (recorded preview)",
    )

    if (state_dir / "ownership").exists():
        raise VerificationError(
            "preview created ownership directory (must remain strictly read-only, I12)"
        )

    if not log_file.is_file():
        raise VerificationError("preview shim did not produce command log")
    commands = [
        json.loads(line)
        for line in log_file.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    validate_recorded_commands(commands)
    return commands


def verify_platform_checkout(repo_root: Path) -> dict[str, Any]:
    """Execute the full disposable platform-only verification and return a summary dict."""
    root = repo_root.resolve()
    for req in PLATFORM_REQUIRED_DIRS:
        if not (root / req).is_dir():
            raise VerificationError(f"required platform directory missing: {req}/")

    with tempfile.TemporaryDirectory(prefix="retcon-platform-check-") as td:
        base = Path(td)
        checkout = base / "checkout"
        stage_root = base / "stage"
        preview_work = base / "preview"

        files = materialize_platform_tree(root, checkout)
        env = build_clean_env()
        goproxy, resolved_cache = _offline_goproxy(env, resolve_go_env=True)
        if resolved_cache and "GOMODCACHE" not in env:
            env["GOMODCACHE"] = resolved_cache
        env["GOPROXY"] = goproxy
        collected = install_platform_deps(checkout, env)
        run_platform_checks(checkout, env, jobs=2)
        staged_counts = verify_three_image_staging(checkout, env, stage_root)
        commands = run_recorded_preview(checkout, env, preview_work)

        return {
            "file_count": len(files),
            "collected_tests": collected,
            "staged_counts": staged_counts,
            "preview_command_count": len(commands),
        }


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="verify_platform_checkout.py",
        description="Verify Retcon in a disposable clean checkout without demo/.",
    )
    p.add_argument(
        "--repo-root",
        default=str(Path(__file__).resolve().parents[1]),
        help="Repository root to materialize platform inputs from.",
    )
    p.add_argument(
        "--json",
        action="store_true",
        help="Emit JSON summary on success.",
    )
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        summary = verify_platform_checkout(Path(args.repo_root))
    except VerificationError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(summary, sort_keys=True))
    else:
        print(
            "Disposable platform checkout verified: "
            f"{summary['file_count']} files, "
            f"collected mcp={summary['collected_tests']['mcp']} e2e={summary['collected_tests']['e2e']}, "
            f"staged {summary['staged_counts']}, "
            f"preview_cmds={summary['preview_command_count']}."
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
