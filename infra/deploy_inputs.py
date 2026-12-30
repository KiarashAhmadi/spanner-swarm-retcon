#!/usr/bin/env python3
"""Deterministic image input selection, narrow staging, and atomic baseline records.

Single source of truth for ``infra/build-images.sh`` and the deployment wrappers:
walks the live working tree, stages narrow upload contexts while hashing the exact
copied bytes, separates ``dashboard`` and ``portal-web`` with conservative
fail-closed source-boundary rules, rejects unsafe/unexpected/credential files, and
stores atomic ``0o600`` baseline records keyed by backend/project/region/repo/stack
(hashes, verified immutable digests, and nonsecret scope metadata only).
"""

from __future__ import annotations

import argparse
import datetime as dt
import errno
import fnmatch
import hashlib
import json
import os
import posixpath
import re
import secrets
import stat
import subprocess
import sys
import tempfile
from collections import deque
from pathlib import Path, PurePosixPath
from typing import Any

INPUT_FORMAT_VERSION = 1
RECORD_SCHEMA_VERSION = 1
DEFAULT_STATE_REL_DIR = ".retcon/deploy-state"
STATE_DIR_ENV = "RETCON_DEPLOY_STATE_DIR"

CANONICAL_IMAGES = ("controlplane", "dashboard", "mcp", "portal-backend", "portal-web")
STACK_IMAGES: dict[str, tuple[str, ...]] = {
    "runtime": ("controlplane", "dashboard", "mcp"),
    "support-portal": CANONICAL_IMAGES,
}
IMAGE_OUTPUT_KEYS = {img: f"{img.replace('-', '_')}_image" for img in CANONICAL_IMAGES}
IMAGE_CONTEXT_ROOTS = {
    "controlplane": "controlplane",
    "dashboard": "dashboard",
    "mcp": "mcp",
    "portal-backend": "",
    "portal-web": "dashboard",
}
IMAGE_CLOUDBUILD_FILES: dict[str, str] = {
    "controlplane": "controlplane/cloudbuild.yaml",
    "dashboard": "dashboard/cloudbuild.yaml",
    "mcp": "mcp/cloudbuild.yaml",
    "portal-backend": "demo/cloudbuild.yaml",
    "portal-web": "dashboard/cloudbuild.support.yaml",
}
SHARED_TERRAFORM_DIRS = (
    "infra/terraform/modules/retcon",
    "infra/terraform/modules/retcon-build",
    "infra/terraform/live/build",
)
STACK_TERRAFORM_ROOTS: dict[str, str] = {
    "runtime": "infra/terraform/live/runtime",
    "support-portal": "demo/infra/terraform/live/support-portal",
}
SHARED_WRAPPER_FILES = (
    "infra/build-images.sh",
    "infra/deploy-common.sh",
    "infra/deploy_inputs.py",
    "infra/deploy_plan.py",
)
STACK_WRAPPER_FILES: dict[str, tuple[str, ...]] = {
    "runtime": ("infra/deploy.sh",),
    "support-portal": ("demo/infra/portal-deploy.sh",),
}
PORTAL_BOOTSTRAP_SEED_FILES = (
    "demo/pyproject.toml",
    "demo/src/retcon_demo/__init__.py",
    "demo/src/retcon_demo/llm.py",
    "demo/src/retcon_demo/portal/__init__.py",
    "demo/src/retcon_demo/portal/bootstrap.py",
    "demo/src/retcon_demo/portal/budget.py",
    "demo/src/retcon_demo/portal/catalog.py",
    "demo/src/retcon_demo/portal/config.py",
    "demo/src/retcon_demo/portal/mcp_client.py",
    "demo/src/retcon_demo/portal/pending_ops.py",
    "demo/src/retcon_demo/portal/store.py",
    "demo/src/retcon_demo/portal/vip_seed.py",
    "demo/src/retcon_demo/seed.py",
)
PORTAL_MANIFEST_FILE = "demo/infra/support-portal.example.yaml"

SKIP_DIR_NAMES = frozenset(
    {
        ".git",
        ".retcon",
        ".venv",
        "__pycache__",
        ".pytest_cache",
        ".ruff_cache",
        ".terraform",
        "node_modules",
    }
)
SKIP_FILE_NAMES = frozenset(
    {
        ".env",
        ".DS_Store",
        ".terraform.lock.hcl",
        ".dockerignore",
        ".gcloudignore",
        "retcon.yaml",
        "uv.lock",
    }
)
SKIP_GLOBS = (
    ".env.*",
    "*.egg-info",
    "*.pyc",
    "*.pyo",
    "*.tfstate",
    "*.tfstate.*",
    "*.tfvars",
    "*.tfvars.json",
    "*.log",
)
SKIP_REL_PATHS = frozenset(
    {"dashboard/dashboard", "dashboard/web/dist", "dashboard/web/dist-support"}
)
FORBIDDEN_GLOBS = (
    "*.pem",
    "*.key",
    "*.p12",
    "*.pfx",
    "service-account*.json",
    "*credentials*.json",
    "id_rsa",
    "id_rsa.*",
    "id_ed25519",
    "id_ed25519.*",
)

SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
CTRL_RE = re.compile(r"[\x00-\x1f\x7f]")
GO_EMBED_RE = re.compile(r"^\s*//go:embed\s+(.+)$", re.MULTILINE)
GO_BAD_IMPORT_RE = re.compile(r'"[^"]*(?:internal/testdb|cmd/migrate)(?:/[^"]*)?"')
WEB_TEST_RE = re.compile(r"\.(?:test|spec)\.[cm]?[jt]sx?$")
WEB_DTS_RE = re.compile(r"\.d\.[cm]?ts$")
WEB_EXTS = (".ts", ".tsx", ".js", ".jsx", ".mts", ".mjs", ".css", ".json")
HTML_REF_RE = re.compile(
    r"""<(?:script|link)\b[^>]*(?:src|href)\s*=\s*['"]([^'"]+)['"]""", re.IGNORECASE
)
EXTERNAL_URL_RE = re.compile(r"^(?:[a-zA-Z][a-zA-Z0-9+.-]*:|//|#)")
TS_FROM_RE = re.compile(r"""\b(?:import|export)\b[^;'"]*?\bfrom\s*(['"])([^'"]+)\1""")
TS_BARE_IMPORT_RE = re.compile(r"""(?<![.\w$])\bimport\s*(['"])([^'"]+)\1""")
TS_DYN_IMPORT_RE = re.compile(r"""(?<![.\w$])\bimport\s*\(([^()]*)\)""")
TS_AMBIG_RE = re.compile(r"""(?<![.\w$])\brequire\s*\(|\bimport\s*\.\s*meta\s*\.\s*glob\s*\(""")
TS_NEW_URL_RE = re.compile(
    r"""\bnew\s+URL\s*\(\s*([^,]+?)\s*,\s*import\s*\.\s*meta\s*\.\s*url\s*\)"""
)
TS_AMBIENT_RE = re.compile(r"""\bdeclare\s+(?:global|module)\b|///\s*<reference\b""")
STR_LIT_RE = re.compile(r"""^\s*(['"])([^'"]+)\1\s*$""")
CSS_REF_RE = re.compile(
    r"""(?:@import\s+|url\(\s*)(?:url\(\s*)?(?:(['"])([^'"]+)\1|([^)'"\s;]+))""", re.IGNORECASE
)
_OPEN_FLAGS = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)


class InputError(RuntimeError):
    """Raised on unsafe, missing, unexpected, or invalid deployment inputs."""


class UsageError(RuntimeError):
    """Raised on invalid CLI arguments (maps to exit code 2)."""


def _match_any(name: str, globs: tuple[str, ...]) -> bool:
    return any(fnmatch.fnmatch(name, pat) for pat in globs)


def _is_skipped(name: str, rel: str) -> bool:
    return (
        rel in SKIP_REL_PATHS
        or name in SKIP_DIR_NAMES
        or name in SKIP_FILE_NAMES
        or _match_any(name, SKIP_GLOBS)
    )


def _safe_rel(name: str, parent: str) -> str:
    if not name or name in (".", "..") or "/" in name or "\\" in name or CTRL_RE.search(name):
        raise InputError(f"unsafe path segment {name!r} under {parent or '.'}")
    return f"{parent}/{name}" if parent else name


def _read_safe_file(repo_root: Path, rel: str) -> tuple[int, bytes]:
    """Validate no symlink/special-file in ``rel`` and return ``(mode, bytes)`` atomically."""
    parts = PurePosixPath(rel).parts
    if not parts or parts[0] in ("/", ".") or ".." in parts:
        raise InputError(f"unsafe relative path: {rel}")
    cur, acc = repo_root, ""
    for idx, part in enumerate(parts):
        acc = _safe_rel(part, acc)
        cur = cur / part
        try:
            st = os.lstat(cur)
        except FileNotFoundError as exc:
            raise InputError(f"required input file is missing: {rel}") from exc
        if stat.S_ISLNK(st.st_mode):
            raise InputError(f"unsafe symlink in build input tree: {acc}")
        if idx < len(parts) - 1:
            if not stat.S_ISDIR(st.st_mode):
                raise InputError(f"expected directory at {acc}")
            continue
        if not stat.S_ISREG(st.st_mode):
            raise InputError(f"unsafe non-regular file in build input tree: {acc}")
        if _match_any(part.lower(), FORBIDDEN_GLOBS):
            raise InputError(f"forbidden credential-like file: {acc} (remove or add to .gitignore)")
        try:
            cur.resolve().relative_to(repo_root.resolve())
        except (OSError, ValueError) as exc:
            raise InputError(f"path escapes repository root: {rel}") from exc
        try:
            fd = os.open(cur, _OPEN_FLAGS)
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise InputError(f"unsafe symlink in build input tree: {acc}") from exc
            raise InputError(f"cannot read {rel}: {exc}") from exc
        with os.fdopen(fd, "rb") as fh:
            fst = os.fstat(fh.fileno())
            if not stat.S_ISREG(fst.st_mode):
                raise InputError(f"unsafe non-regular file in build input tree: {acc}")
            return stat.S_IMODE(fst.st_mode), fh.read()
    raise InputError(f"invalid path: {rel}")


class _RepoScanner:
    """Walks non-ignored regular files using a single ``git ls-files`` ignore query."""

    def __init__(self, repo_root: Path) -> None:
        self.repo_root = repo_root.resolve()
        self._ignored = self._load_git_ignores()

    def _load_git_ignores(self) -> frozenset[str]:
        if not (self.repo_root / ".git").exists():
            return frozenset()
        proc = subprocess.run(
            [
                "git",
                "-C",
                str(self.repo_root),
                "ls-files",
                "--others",
                "--ignored",
                "--exclude-standard",
                "--directory",
                "-z",
            ],
            capture_output=True,
            check=False,
        )
        if proc.returncode != 0:
            err = proc.stderr.decode("utf-8", errors="replace").strip()
            raise InputError(f"git ls-files failed: {err or proc.returncode}")
        return frozenset(item.decode("utf-8") for item in proc.stdout.split(b"\x00") if item)

    def list_dir(self, rel_dir: str) -> tuple[list[str], list[str]]:
        path = self.repo_root / rel_dir if rel_dir else self.repo_root
        try:
            st = os.lstat(path)
        except FileNotFoundError:
            return [], []
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            raise InputError(f"unsafe or non-directory path: {rel_dir}")
        dirs: list[str] = []
        files: list[str] = []
        with os.scandir(path) as it:
            for entry in it:
                name = entry.name
                rel = _safe_rel(name, rel_dir)
                if _is_skipped(name, rel):
                    continue  # Prune ignored dirs/files before rejecting symlinks.
                est = os.lstat(entry.path)
                is_dir = stat.S_ISDIR(est.st_mode)
                if rel in self._ignored or (is_dir and f"{rel}/" in self._ignored):
                    continue
                if stat.S_ISLNK(est.st_mode):
                    raise InputError(f"unsafe symlink in build input tree: {rel}")
                if is_dir:
                    dirs.append(name)
                elif stat.S_ISREG(est.st_mode):
                    if _match_any(name.lower(), FORBIDDEN_GLOBS):
                        raise InputError(
                            f"forbidden credential-like file: {rel} (remove or add to .gitignore)"
                        )
                    files.append(name)
                else:
                    raise InputError(f"unsafe non-regular file in build input tree: {rel}")
        return sorted(dirs), sorted(files)

    def walk(
        self, rel_dir: str, *, skip_dirs: set[str] = frozenset(), skip_rel: set[str] = frozenset()
    ) -> list[str]:
        out: list[str] = []
        q: deque[str] = deque([rel_dir])
        while q:
            cur = q.popleft()
            dirs, files = self.list_dir(cur)
            for d in dirs:
                d_rel = f"{cur}/{d}"
                if d not in skip_dirs and d_rel not in skip_rel:
                    q.append(d_rel)
            out.extend(f"{cur}/{f}" for f in files)
        return sorted(out)


def _check_dir(
    rel: str,
    dirs: list[str],
    files: list[str],
    *,
    allowed_dirs: set[str],
    allowed_files: set[str],
    required_files: set[str],
    extra_file_ok: Any = None,
) -> None:
    for d in dirs:
        if d not in allowed_dirs:
            raise InputError(f"unexpected non-ignored directory: {rel}/{d}")
    for f in files:
        if f not in allowed_files and not (extra_file_ok and extra_file_ok(f)):
            raise InputError(f"unexpected non-ignored file: {rel}/{f}")
    for req in sorted(required_files):
        if req not in files:
            raise InputError(f"required file missing: {rel}/{req}")


def _resolve_web(web_root: str, importer: str, spec: str, pool: set[str]) -> str | None:
    clean = spec.split("?", 1)[0].split("#", 1)[0]
    if not clean:
        return None
    base = (
        posixpath.normpath(posixpath.join(web_root, clean.lstrip("/")))
        if clean.startswith("/")
        else posixpath.normpath(posixpath.join(posixpath.dirname(importer), clean))
    )
    if base != web_root and not base.startswith(web_root + "/"):
        raise InputError(f"web import escapes {web_root}: {importer} -> {spec}")
    stem, ext = posixpath.splitext(base)
    alt = (
        [stem + ".ts", stem + ".tsx"]
        if ext == ".js"
        else [stem + ".tsx"]
        if ext == ".jsx"
        else [stem + ".mts"]
        if ext == ".mjs"
        else []
    )
    cands = [base, *alt, *(base + e for e in WEB_EXTS), *(f"{base}/index{e}" for e in WEB_EXTS[:4])]
    return next((c for c in cands if c in pool), None)


def _scan_web_refs(repo_root: Path, rel: str) -> tuple[list[str], bool, list[str]]:
    """Scan raw lines (ignoring leading ``//`` lines) for local imports and ambiguity."""
    ext = posixpath.splitext(rel)[1].lower()
    if ext not in {".ts", ".tsx", ".js", ".jsx", ".mts", ".mjs", ".cts", ".cjs", ".css"}:
        return [], False, []
    try:
        raw = (repo_root / rel).read_text(encoding="utf-8")
    except UnicodeDecodeError as exc:
        raise InputError(f"non-UTF-8 web source file: {rel}") from exc
    if ext == ".css":
        refs = [
            s
            for m in CSS_REF_RE.finditer(raw)
            if (s := (m.group(2) or m.group(3) or "").strip())
            and s.startswith((".", "/"))
            and not EXTERNAL_URL_RE.match(s)
        ]
        return refs, False, []
    ambient = bool(WEB_DTS_RE.search(rel) or TS_AMBIENT_RE.search(raw))
    # Skip only pure leading-`//` comment lines so JS regex literals like `/https:\/\//` stay intact.
    code = "\n".join("" if ln.lstrip().startswith("//") else ln for ln in raw.splitlines())
    ambig: list[str] = []
    if TS_AMBIG_RE.search(code):
        ambig.append(f"dynamic require/import.meta.glob in {rel}")
    refs = [m.group(2) for m in TS_FROM_RE.finditer(code) if m.group(2).startswith((".", "/"))]
    refs += [
        m.group(2) for m in TS_BARE_IMPORT_RE.finditer(code) if m.group(2).startswith((".", "/"))
    ]
    for pat, label in ((TS_DYN_IMPORT_RE, "import()"), (TS_NEW_URL_RE, "new URL()")):
        for m in pat.finditer(code):
            lit = STR_LIT_RE.match(m.group(1))
            if not lit:
                ambig.append(f"non-literal {label} in {rel}")
            elif lit.group(2).startswith((".", "/")):
                refs.append(lit.group(2))
    return refs, ambient, ambig


def _partition_web(
    repo_root: Path, tsconfig_files: list[str], all_src: list[str]
) -> tuple[set[str], set[str], list[str]]:
    """Conservative split: operator = non-support, support = src/support + its local deps."""
    web_root = "dashboard/web"
    supp_prefix = f"{web_root}/src/support/"
    non_test = {f for f in all_src if not WEB_TEST_RE.search(f)}
    pool = set(all_src) | {
        f"{web_root}/{n}"
        for n in ("index.html", "support.html", "vite.config.ts", "vite.support.config.ts")
    }
    reasons: list[str] = []

    for tsc in tsconfig_files:
        try:
            data = json.loads((repo_root / tsc).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            reasons.append(f"unparseable {tsc}")
            continue
        opts = data.get("compilerOptions") if isinstance(data, dict) else None
        if (
            not isinstance(data, dict)
            or data.get("extends")
            or data.get("references")
            or (isinstance(opts, dict) and opts.get("paths"))
        ):
            reasons.append(f"{tsc} uses extends/references/paths")

    refs_map: dict[str, list[str]] = {}
    ambient_files: set[str] = set()
    for rel in sorted(non_test):
        refs, is_amb, amb_r = _scan_web_refs(repo_root, rel)
        refs_map[rel] = refs
        if is_amb:
            ambient_files.add(rel)
        reasons.extend(amb_r)

    def _html_refs(html_rel: str) -> list[str]:
        txt = (repo_root / html_rel).read_text(encoding="utf-8")
        return [
            r
            for r in HTML_REF_RE.findall(txt)
            if r.strip() and not EXTERNAL_URL_RE.match(r.strip())
        ]

    # Verify operator-side files never import into src/support/.
    for rel in sorted(non_test):
        if rel.startswith(supp_prefix):
            continue
        for spec in refs_map[rel]:
            tgt = _resolve_web(web_root, rel, spec, pool)
            if tgt is not None and tgt.startswith(supp_prefix):
                reasons.append(f"operator file {rel} imports {tgt}")
    for spec in _html_refs(f"{web_root}/index.html"):
        tgt = _resolve_web(web_root, f"{web_root}/index.html", spec, pool)
        if tgt is None or tgt.startswith(supp_prefix):
            reasons.append(f"index.html references {spec!r}")
    v_refs, _, v_amb = _scan_web_refs(repo_root, f"{web_root}/vite.config.ts")
    reasons.extend(v_amb)
    for spec in v_refs:
        tgt = _resolve_web(web_root, f"{web_root}/vite.config.ts", spec, pool)
        if (
            tgt is None
            or tgt.startswith(supp_prefix)
            or tgt == f"{web_root}/vite.support.config.ts"
        ):
            reasons.append(f"vite.config.ts imports {spec!r}")

    # Trace support closure from support.html, vite.support.config.ts, and all src/support/**.
    supp_set = {f for f in non_test if f.startswith(supp_prefix)} | ambient_files
    q: deque[str] = deque(sorted(supp_set))
    sv_refs, _, sv_amb = _scan_web_refs(repo_root, f"{web_root}/vite.support.config.ts")
    reasons.extend(sv_amb)
    for importer, specs in (
        (f"{web_root}/support.html", _html_refs(f"{web_root}/support.html")),
        (f"{web_root}/vite.support.config.ts", sv_refs),
    ):
        for spec in specs:
            tgt = _resolve_web(web_root, importer, spec, pool)
            if tgt is None or tgt == f"{web_root}/vite.config.ts":
                reasons.append(f"{importer} references {spec!r}")
            elif tgt.startswith(f"{web_root}/src/") and tgt not in supp_set:
                supp_set.add(tgt)
                q.append(tgt)
    while q:
        cur = q.popleft()
        if cur not in refs_map:
            refs, _, amb_r = _scan_web_refs(repo_root, cur)
            refs_map[cur] = refs
            reasons.extend(amb_r)
        for spec in refs_map[cur]:
            tgt = _resolve_web(web_root, cur, spec, pool)
            if tgt is None:
                reasons.append(f"unresolved import {spec!r} in {cur}")
            elif tgt.startswith(f"{web_root}/src/") and tgt not in supp_set:
                supp_set.add(tgt)
                q.append(tgt)

    if reasons:
        both = non_test | supp_set
        return both, set(both), ["dashboard/web fell back to shared: " + "; ".join(sorted(reasons))]
    dash_set = {f for f in non_test if not f.startswith(supp_prefix)} | ambient_files
    return dash_set, supp_set, []


def _collect_controlplane(scanner: _RepoScanner) -> list[str]:
    dirs, files = scanner.list_dir("controlplane")
    _check_dir(
        "controlplane",
        dirs,
        files,
        allowed_dirs={"cmd", "internal"},
        allowed_files={"Dockerfile", "cloudbuild.yaml", "go.mod", "go.sum", "README.md"},
        required_files={"Dockerfile", "cloudbuild.yaml", "go.mod", "go.sum"},
    )
    c_dirs, c_files = scanner.list_dir("controlplane/cmd")
    _check_dir(
        "controlplane/cmd",
        c_dirs,
        c_files,
        allowed_dirs={"coordinator", "guard", "retcon", "migrate"},
        allowed_files=set(),
        required_files=set(),
    )
    sel = ["controlplane/Dockerfile", "controlplane/go.mod", "controlplane/go.sum"]
    for b in ("coordinator", "guard", "retcon"):
        bf = [
            f
            for f in scanner.walk(f"controlplane/cmd/{b}", skip_dirs={"testdata"})
            if not f.endswith("_test.go")
        ]
        if not bf:
            raise InputError(f"required binary sources missing: controlplane/cmd/{b}")
        sel.extend(bf)
    sel.extend(
        f
        for f in scanner.walk(
            "controlplane/internal",
            skip_dirs={"testdata"},
            skip_rel={"controlplane/internal/testdb"},
        )
        if not f.endswith("_test.go")
    )
    sel_set = set(sel)
    for rel in sel:
        if not rel.endswith(".go"):
            continue
        text = (scanner.repo_root / rel).read_text(encoding="utf-8")
        if GO_BAD_IMPORT_RE.search(text):
            raise InputError(f"shipped Go source {rel} imports excluded package")
        pkg_dir = posixpath.dirname(rel)
        for m in GO_EMBED_RE.finditer(text):
            for tok in m.group(1).split():
                full = posixpath.normpath(posixpath.join(pkg_dir, tok.removeprefix("all:")))
                if not full.startswith("controlplane/") or not any(
                    fnmatch.fnmatch(c, full) or c == full or c.startswith(full + "/")
                    for c in sel_set
                ):
                    raise InputError(f"go:embed {tok!r} in {rel} matches no staged file")
    return sorted(sel_set)


def _collect_dashboard(scanner: _RepoScanner) -> tuple[list[str], list[str], list[str]]:
    dirs, files = scanner.list_dir("dashboard")
    req_root = {
        "Dockerfile",
        "Dockerfile.support",
        "cloudbuild.yaml",
        "cloudbuild.support.yaml",
        "go.mod",
        "go.sum",
    }
    _check_dir(
        "dashboard",
        dirs,
        files,
        allowed_dirs={"web"},
        allowed_files=req_root | {"README.md"},
        required_files=req_root,
        extra_file_ok=lambda f: f.endswith(".go"),
    )
    go_files = [f"dashboard/{f}" for f in files if f.endswith(".go") and not f.endswith("_test.go")]
    if not go_files:
        raise InputError("required Go proxy sources missing in dashboard/")

    w_dirs, w_files = scanner.list_dir("dashboard/web")
    req_web = {
        "package.json",
        "package-lock.json",
        "tsconfig.json",
        "index.html",
        "support.html",
        "vite.config.ts",
        "vite.support.config.ts",
    }
    _check_dir(
        "dashboard/web",
        w_dirs,
        w_files,
        allowed_dirs={"src", "public"},
        allowed_files=req_web,
        required_files=req_web,
        extra_file_ok=lambda f: fnmatch.fnmatch(f, "tsconfig*.json"),
    )
    tsconfigs = [f"dashboard/web/{f}" for f in w_files if fnmatch.fnmatch(f, "tsconfig*.json")]
    public = scanner.walk("dashboard/web/public") if "public" in w_dirs else []
    dash_src, supp_src, warns = _partition_web(
        scanner.repo_root, tsconfigs, scanner.walk("dashboard/web/src")
    )
    shared = {
        "dashboard/go.mod",
        "dashboard/go.sum",
        *go_files,
        "dashboard/web/package.json",
        "dashboard/web/package-lock.json",
        *tsconfigs,
        *public,
    }
    dash = sorted(
        shared
        | {"dashboard/Dockerfile", "dashboard/web/index.html", "dashboard/web/vite.config.ts"}
        | dash_src
    )
    supp = sorted(
        shared
        | {
            "dashboard/Dockerfile.support",
            "dashboard/web/support.html",
            "dashboard/web/vite.support.config.ts",
        }
        | supp_src
    )
    return dash, supp, warns


def _collect_py_pkg(
    scanner: _RepoScanner,
    pkg: str,
    *,
    dockerfile: bool,
    cloudbuild: bool,
    schema: bool,
    excluded_dirs: frozenset[str] = frozenset(),
) -> list[str]:
    dirs, files = scanner.list_dir(pkg)
    req = {"pyproject.toml", "README.md"} | ({"Dockerfile"} if dockerfile else set())
    if cloudbuild:
        req.add("cloudbuild.yaml")
    _check_dir(
        pkg,
        dirs,
        files,
        allowed_dirs={"src", "tests"} | ({"schema"} if schema else set()) | excluded_dirs,
        allowed_files=req,
        required_files=req,
    )
    sel = [f"{pkg}/pyproject.toml", f"{pkg}/README.md"] + (
        [f"{pkg}/Dockerfile"] if dockerfile else []
    )
    for sub in ("src", *(["schema"] if schema else [])):
        found = scanner.walk(f"{pkg}/{sub}")
        if not found:
            raise InputError(f"required files missing: {pkg}/{sub}")
        sel.extend(found)
    return sorted(sel)


def _build_config_bytes(repo_root: Path, image: str) -> bytes:
    return _read_safe_file(repo_root, IMAGE_CLOUDBUILD_FILES[image])[1]


def _hash_records(
    kind: str,
    name: str,
    entries: list[tuple[str, int, bytes]],
    *,
    ctx: str = "",
    cfg: bytes | None = None,
    extras: list[tuple[str, bytes]] = (),
) -> str:
    h = hashlib.sha256(
        f"retcon-deploy-inputs-v{INPUT_FORMAT_VERSION}\0{kind}\0{name}\0{ctx}\0".encode()
    )
    if cfg is not None:
        h.update(f"config\0{len(cfg)}\0".encode() + cfg)
    for k, v in extras:
        kb = k.encode()
        h.update(f"extra\0{len(kb)}\0".encode() + kb + f"\0{len(v)}\0".encode() + v)
    for rel, mode, data in sorted(entries, key=lambda item: item[0]):
        rb = rel.encode()
        h.update(
            f"file\0{len(rb)}\0".encode() + rb + f"\0{mode:04o}\0{len(data)}\0".encode() + data
        )
    return f"sha256:{h.hexdigest()}"


def _select_image_files(
    scanner: _RepoScanner, images: list[str]
) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    want = set(images)
    files: dict[str, list[str]] = {}
    warns: dict[str, list[str]] = {img: [] for img in want}
    if "controlplane" in want:
        files["controlplane"] = _collect_controlplane(scanner)
    if want & {"dashboard", "portal-web"}:
        d, s, w = _collect_dashboard(scanner)
        if "dashboard" in want:
            files["dashboard"], warns["dashboard"] = d, list(w)
        if "portal-web" in want:
            files["portal-web"], warns["portal-web"] = s, list(w)
    if "mcp" in want:
        files["mcp"] = _collect_py_pkg(
            scanner, "mcp", dockerfile=True, cloudbuild=True, schema=False
        )
    if "portal-backend" in want:
        demo = _collect_py_pkg(
            scanner,
            "demo",
            dockerfile=True,
            cloudbuild=True,
            schema=True,
            excluded_dirs=frozenset({"infra"}),
        )
        schema = scanner.walk("schema")
        if not schema:
            raise InputError("required schema files missing under schema/")
        files["portal-backend"] = sorted(set(demo) | set(schema))
    return files, warns


def compute_image_specs(
    repo_root: Path, images: list[str], *, scanner: _RepoScanner | None = None
) -> dict[str, dict[str, Any]]:
    sc = scanner or _RepoScanner(repo_root)
    files_map, warns_map = _select_image_files(sc, images)
    out: dict[str, dict[str, Any]] = {}
    for img in images:
        ctx = IMAGE_CONTEXT_ROOTS[img]
        cfg = _build_config_bytes(sc.repo_root, img)
        entries = [(rel, *_read_safe_file(sc.repo_root, rel)) for rel in files_map[img]]
        out[img] = {
            "fingerprint": _hash_records("image", img, entries, ctx=ctx, cfg=cfg),
            "context_root": ctx,
            "build_config_sha256": f"sha256:{hashlib.sha256(cfg).hexdigest()}",
            "file_count": len(files_map[img]),
            "files": files_map[img],
            "warnings": warns_map[img],
        }
    return out


def _stage_one(
    scanner: _RepoScanner,
    image: str,
    rel_files: list[str],
    warnings: list[str],
    dest: Path,
    config_out: Path | None,
) -> dict[str, Any]:
    """Read once (``O_NOFOLLOW``), write staged copy, and hash the exact staged bytes."""
    if dest.exists() and (not dest.is_dir() or any(dest.iterdir())):
        raise InputError(f"staging destination must not exist or be empty: {dest}")
    dest.mkdir(parents=True, exist_ok=True)
    ctx = IMAGE_CONTEXT_ROOTS[image]
    prefix = f"{ctx}/" if ctx else ""
    cfg = _build_config_bytes(scanner.repo_root, image)
    entries: list[tuple[str, int, bytes]] = []
    staged: list[str] = []
    for rel in sorted(rel_files):
        if prefix and not rel.startswith(prefix):
            raise InputError(f"file {rel} outside context root {ctx}")
        inner = rel[len(prefix) :]
        mode, data = _read_safe_file(scanner.repo_root, rel)
        target = dest / inner
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        os.chmod(target, mode)
        entries.append((rel, mode, data))
        staged.append(inner)
    if config_out is not None:
        config_out.parent.mkdir(parents=True, exist_ok=True)
        config_out.write_bytes(cfg)
    return {
        "image": image,
        "fingerprint": _hash_records("image", image, entries, ctx=ctx, cfg=cfg),
        "context_root": ctx,
        "build_config_sha256": f"sha256:{hashlib.sha256(cfg).hexdigest()}",
        "input_format_version": INPUT_FORMAT_VERSION,
        "file_count": len(rel_files),
        "files": sorted(rel_files),
        "staged_files": staged,
        "warnings": warnings,
    }


def compute_non_image_fingerprints(
    repo_root: Path,
    stack: str,
    config_file: str | None = None,
    *,
    scanner: _RepoScanner | None = None,
) -> dict[str, str]:
    if stack not in STACK_TERRAFORM_ROOTS:
        raise InputError(f"invalid stack {stack!r}")
    sc = scanner or _RepoScanner(repo_root)

    def hash_files(n: str, fs: list[str]) -> str:
        return _hash_records("non_image", n, [(r, *_read_safe_file(sc.repo_root, r)) for r in fs])

    def walk_required(rel_dir: str) -> list[str]:
        cur, acc = sc.repo_root, ""
        for part in PurePosixPath(rel_dir).parts:
            acc = _safe_rel(part, acc)
            cur = cur / part
            try:
                st = os.lstat(cur)
            except FileNotFoundError as exc:
                raise InputError(f"required input directory is missing: {rel_dir}") from exc
            if stat.S_ISLNK(st.st_mode):
                raise InputError(f"unsafe symlink in build input tree: {acc}")
            if not stat.S_ISDIR(st.st_mode):
                raise InputError(f"expected directory at {acc}")
        found = sc.walk(rel_dir)
        if not found:
            raise InputError(f"required input directory is empty: {rel_dir}")
        return found

    tf_dirs = (*SHARED_TERRAFORM_DIRS, STACK_TERRAFORM_ROOTS[stack])
    schema_dirs = ("schema/migrations", *(("demo/schema",) if stack == "support-portal" else ()))
    wrapper_files = [*SHARED_WRAPPER_FILES, *STACK_WRAPPER_FILES[stack]]
    out = {
        "terraform": hash_files("terraform", [f for d in tf_dirs for f in walk_required(d)]),
        "schema": hash_files("schema", [f for d in schema_dirs for f in walk_required(d)]),
        "wrappers": hash_files("wrappers", wrapper_files),
    }
    if stack == "support-portal":
        out["bootstrap_seed"] = hash_files("bootstrap_seed", list(PORTAL_BOOTSTRAP_SEED_FILES))
        out["manifest"] = hash_files("manifest", [PORTAL_MANIFEST_FILE])
    elif config_file:
        p = Path(config_file)
        if not p.is_file():
            raise InputError(f"config file is missing or not a regular file: {config_file}")
        out["manifest"] = f"sha256:{hashlib.sha256(p.read_bytes()).hexdigest()}"
    else:
        out["manifest"] = f"sha256:{hashlib.sha256(b'retcon-no-config').hexdigest()}"

    if stack == "support-portal" or config_file:
        cli = [
            r
            for r in ("controlplane/go.mod", "controlplane/go.sum")
            if (sc.repo_root / r).exists() or (sc.repo_root / r).is_symlink()
        ]
        for d in (
            "controlplane/cmd/retcon",
            "controlplane/internal/attach",
            "controlplane/internal/config",
            "controlplane/internal/migrate",
            "controlplane/internal/store",
        ):
            cli.extend(f for f in sc.walk(d, skip_dirs={"testdata"}) if not f.endswith("_test.go"))
        out["retcon_cli"] = hash_files("retcon_cli", cli)
    else:
        out["retcon_cli"] = f"sha256:{hashlib.sha256(b'retcon-cli-unused').hexdigest()}"
    return out


def _read_json_obj(path: str, label: str) -> dict[str, Any]:
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise InputError(f"failed to read {label} {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise InputError(f"{label} must contain a JSON object")
    return data


def hash_settings(settings_file: str | None) -> dict[str, str]:
    if not settings_file:
        return {}
    data = _read_json_obj(settings_file, "settings JSON")
    out: dict[str, str] = {}
    for k in sorted(data):
        if not isinstance(k, str) or not k or CTRL_RE.search(k):
            raise InputError(f"invalid settings key: {k!r}")
        canon = json.dumps(data[k], sort_keys=True, separators=(",", ":")).encode()
        out[k] = f"sha256:{hashlib.sha256(canon).hexdigest()}"
    return out


def _scope_from_args(args: argparse.Namespace) -> tuple[Path, dict[str, str], Path]:
    repo_root = Path(args.repo_root).resolve()
    scope = {k: getattr(args, k) for k in ("backend", "project", "region", "repository", "stack")}
    if scope["stack"] not in STACK_IMAGES:
        raise InputError(f"invalid stack {scope['stack']!r}")
    for k, v in scope.items():
        if not isinstance(v, str) or not v.strip() or CTRL_RE.search(v):
            raise InputError(f"invalid scope field {k!r}")
    raw_dir = args.state_dir or os.environ.get(STATE_DIR_ENV)
    state_dir = Path(raw_dir) if raw_dir else repo_root / DEFAULT_STATE_REL_DIR
    key = hashlib.sha256(
        json.dumps(scope, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()[:24]
    return repo_root, scope, state_dir / f"{scope['stack']}-{key}.json"


def is_valid_immutable_digest(scope: dict[str, str], image: str, ref: Any) -> bool:
    if not isinstance(ref, str):
        return False
    prefix = f"{scope['region']}-docker.pkg.dev/{scope['project']}/{scope['repository']}/{image}@"
    return ref.startswith(prefix) and bool(SHA256_RE.match(ref[len(prefix) :]))


def _load_hash_map(obj: Any) -> dict[str, str] | None:
    if not isinstance(obj, dict):
        return None
    if not all(
        isinstance(k, str) and isinstance(v, str) and SHA256_RE.match(v) for k, v in obj.items()
    ):
        return None
    return dict(obj)


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        os.chmod(tmp, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2, sort_keys=True)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _utc_now() -> str:
    return dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_image_csv(raw: str) -> list[str]:
    seen: set[str] = set()
    for tok in raw.split(","):
        name = tok.strip()
        if not name:
            raise UsageError("empty image name in --images list")
        if name not in CANONICAL_IMAGES:
            raise UsageError(
                f"unknown image {name!r}; expected subset of {','.join(CANONICAL_IMAGES)}"
            )
        if name in seen:
            raise UsageError(f"duplicate image {name!r} in --images list")
        seen.add(name)
    return [img for img in CANONICAL_IMAGES if img in seen]


def _load_valid_baseline(
    path: Path, scope: dict[str, str], stack_images: list[str]
) -> tuple[dict[str, Any] | None, str, str | None]:
    if path.is_symlink():
        return None, "corrupt", "local baseline record is a symlink; run a full deploy"
    if not path.exists():
        return None, "missing", "no local baseline record found; run a full deploy first"
    try:
        rec = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(rec, dict):
            raise TypeError("not a JSON object")
    except (OSError, TypeError, json.JSONDecodeError) as exc:
        return None, "corrupt", f"local baseline record is corrupt ({exc}); run a full deploy"
    sv, fv = rec.get("schema_version"), rec.get("input_format_version")
    if (
        type(sv) is not int
        or sv != RECORD_SCHEMA_VERSION
        or type(fv) is not int
        or fv != INPUT_FORMAT_VERSION
    ):
        return (
            None,
            "incompatible",
            f"baseline version mismatch (schema={sv}, format={fv}); run a full deploy",
        )
    st = rec.get("status")
    if st == "pending":
        return (
            None,
            "pending",
            "previous deployment did not complete (status=pending); run a full deploy",
        )
    if st != "complete":
        return None, "invalid", f"unexpected baseline status {st!r}; run a full deploy"
    if rec.get("scope") != scope:
        return (
            None,
            "scope_mismatch",
            "baseline scope does not match target scope; run a full deploy",
        )
    imgs = rec.get("images")
    if (
        not isinstance(imgs, dict)
        or set(imgs) != set(stack_images)
        or _load_hash_map(rec.get("non_image_fingerprints")) is None
        or _load_hash_map(rec.get("settings_hashes")) is None
        or any(
            not isinstance(imgs[i], dict)
            or not is_valid_immutable_digest(scope, i, imgs[i].get("digest"))
            or not isinstance(imgs[i].get("fingerprint"), str)
            or not SHA256_RE.match(imgs[i]["fingerprint"])
            for i in stack_images
        )
    ):
        return None, "invalid", "local baseline record is incomplete or invalid; run a full deploy"
    return rec, "valid", None


def cmd_fingerprint(args: argparse.Namespace) -> int:
    if args.images and args.stack:
        raise UsageError("cannot combine --images and --stack")
    images = (
        _parse_image_csv(args.images)
        if args.images
        else list(CANONICAL_IMAGES if args.stack in (None, "all") else STACK_IMAGES[args.stack])
    )
    sc = _RepoScanner(Path(args.repo_root))
    specs = compute_image_specs(sc.repo_root, images, scanner=sc)
    warns = list(dict.fromkeys(w for img in images for w in specs[img]["warnings"]))
    img_out = {
        img: {
            k: v
            for k, v in specs[img].items()
            if k != "warnings" and (args.include_files or k != "files")
        }
        for img in images
    }
    out: dict[str, Any] = {
        "input_format_version": INPUT_FORMAT_VERSION,
        "images": img_out,
        "input_warnings": warns,
    }
    if args.stack in STACK_IMAGES:
        out["stack"] = args.stack
        out["non_image_fingerprints"] = compute_non_image_fingerprints(
            sc.repo_root, args.stack, args.config_file, scanner=sc
        )
    print(json.dumps(out, indent=2, sort_keys=True))
    return 0


def cmd_stage(args: argparse.Namespace) -> int:
    sc = _RepoScanner(Path(args.repo_root))
    files_map, warns_map = _select_image_files(sc, [args.image])
    manifest = _stage_one(
        sc,
        args.image,
        files_map[args.image],
        warns_map[args.image],
        Path(args.dest),
        Path(args.config_out) if args.config_out else None,
    )
    if args.manifest_out:
        _atomic_write_json(Path(args.manifest_out), manifest)
    else:
        print(json.dumps(manifest, indent=2, sort_keys=True))
    return 0


def cmd_build_prep(args: argparse.Namespace) -> int:
    images = _parse_image_csv(args.images)
    safe_tag = re.sub(r"[^A-Za-z0-9_.-]", "-", args.tag).lstrip(".-")[:64] or "src"
    run_id = f"{dt.datetime.now(dt.UTC).strftime('%Y%m%dT%H%M%SZ')}-{secrets.token_hex(4)}"
    sc = _RepoScanner(Path(args.repo_root))
    files_map, warns_map = _select_image_files(sc, images)
    root = Path(args.dest_root)
    for img in images:
        manifest = _stage_one(
            sc,
            img,
            files_map[img],
            warns_map[img],
            root / "stage" / img,
            root / "config" / f"{img}.yaml",
        )
        _atomic_write_json(root / "manifest" / f"{img}.json", manifest)
    print(f"SAFE_TAG={safe_tag}")
    print(f"RUN_ID={run_id}")
    for img in images:
        print(f"IMAGE={img} {secrets.token_hex(4)}")
    return 0


def cmd_write_build_outputs(args: argparse.Namespace) -> int:
    root = Path(args.dest_root)
    images = _parse_image_csv(args.images)
    if args.fingerprints_out:
        fps = {
            img: _read_json_obj(str(root / "manifest" / f"{img}.json"), "manifest")["fingerprint"]
            for img in images
        }
        _atomic_write_json(Path(args.fingerprints_out), fps)
    if args.digests_out:
        dgs = {
            img: (root / "digests" / f"{img}.txt").read_text(encoding="utf-8").strip()
            for img in images
        }
        _atomic_write_json(Path(args.digests_out), dgs)
    return 0


def evaluate_state(
    repo_root: Path,
    scope: dict[str, str],
    record_path: Path,
    live_outputs: dict[str, Any],
    settings_file: str | None = None,
    config_file: str | None = None,
) -> dict[str, Any]:
    stack_images = list(STACK_IMAGES[scope["stack"]])
    sc = _RepoScanner(repo_root)
    specs = compute_image_specs(sc.repo_root, stack_images, scanner=sc)
    fps = {img: specs[img]["fingerprint"] for img in stack_images}
    warns = list(dict.fromkeys(w for img in stack_images for w in specs[img]["warnings"]))
    non_image = compute_non_image_fingerprints(
        sc.repo_root, scope["stack"], config_file, scanner=sc
    )
    settings_hashes = hash_settings(settings_file)

    rec, status, err = _load_valid_baseline(record_path, scope, stack_images)
    reasons = [err] if err else []
    changed_ni: list[str] = []
    changed_set: list[str] = []
    mismatched: list[str] = []
    build = list(stack_images)
    reuse: dict[str, str] = {}
    eligible = False

    if rec is not None:
        cand_reuse: dict[str, str] = {}
        build = []
        for img in stack_images:
            out_key = IMAGE_OUTPUT_KEYS[img]
            entry = live_outputs.get(out_key)
            live = entry.get("value") if isinstance(entry, dict) else None
            if not is_valid_immutable_digest(scope, img, live):
                mismatched.append(img)
                reasons.append(
                    f"live Terraform output '{out_key}' is missing or not an immutable digest in target repository"
                )
                build.append(img)
            elif live != rec["images"][img]["digest"]:
                mismatched.append(img)
                reasons.append(f"live Terraform output '{out_key}' does not match baseline digest")
                build.append(img)
            elif fps[img] == rec["images"][img]["fingerprint"]:
                cand_reuse[img] = live
            else:
                build.append(img)
        for k in sorted(set(rec["non_image_fingerprints"]) | set(non_image)):
            if rec["non_image_fingerprints"].get(k) != non_image.get(k):
                changed_ni.append(k)
                reasons.append(f"non-image input changed: {k}")
        for k in sorted(set(rec["settings_hashes"]) | set(settings_hashes)):
            if rec["settings_hashes"].get(k) != settings_hashes.get(k):
                changed_set.append(k)
                reasons.append(f"setting changed: {k}")
        if mismatched:
            status = "live_mismatch"
        elif changed_ni or changed_set:
            status = "non_image_changed"
        else:
            status, eligible, reuse = "valid", True, cand_reuse

    return {
        "stack": scope["stack"],
        "scope": scope,
        "eligible": eligible,
        "baseline_status": status,
        "reasons": reasons,
        "record_path": str(record_path),
        "build": build,
        "reuse": reuse,
        "fingerprints": fps,
        "non_image_fingerprints": non_image,
        "settings_hashes": settings_hashes,
        "changed_non_image": changed_ni,
        "changed_settings": changed_set,
        "mismatched_live_images": mismatched,
        "input_warnings": warns,
    }


def cmd_evaluate(args: argparse.Namespace) -> int:
    repo_root, scope, rec_path = _scope_from_args(args)
    live = _read_json_obj(args.live_outputs_file, "live outputs JSON")
    res = evaluate_state(repo_root, scope, rec_path, live, args.settings_file, args.config_file)
    print(json.dumps(res, indent=2, sort_keys=True))
    return 0


def cmd_record_begin(args: argparse.Namespace) -> int:
    _, scope, rec_path = _scope_from_args(args)
    _atomic_write_json(
        rec_path,
        {
            "schema_version": RECORD_SCHEMA_VERSION,
            "input_format_version": INPUT_FORMAT_VERSION,
            "status": "pending",
            "recorded_at": _utc_now(),
            "scope": scope,
        },
    )
    print(str(rec_path))
    return 0


def cmd_record_write(args: argparse.Namespace) -> int:
    _, scope, rec_path = _scope_from_args(args)
    stack_images = list(STACK_IMAGES[scope["stack"]])
    ev = _read_json_obj(args.evaluate_file, "evaluate file")
    if ev.get("stack") != scope["stack"] or ev.get("scope") != scope:
        raise InputError("evaluate file stack/scope is missing or does not match target scope")
    non_image = _load_hash_map(ev.get("non_image_fingerprints"))
    if non_image is None:
        raise InputError("evaluate file missing valid non_image_fingerprints")
    settings_hashes = (
        hash_settings(args.settings_file)
        if args.settings_file
        else _load_hash_map(ev.get("settings_hashes"))
    )
    if settings_hashes is None:
        raise InputError("evaluate file missing valid settings_hashes")
    if bool(args.built_digests_file) != bool(args.built_fingerprints_file):
        raise InputError(
            "--built-digests-file and --built-fingerprints-file must be provided together"
        )

    built: dict[str, dict[str, str]] = {}
    if args.built_digests_file and args.built_fingerprints_file:
        bd = _read_json_obj(args.built_digests_file, "built digests")
        bf = _read_json_obj(args.built_fingerprints_file, "built fingerprints")
        if set(bd) != set(bf):
            raise InputError("built digests and built fingerprints keys do not match")
        for img in bd:
            if img not in stack_images:
                raise InputError(f"built image {img!r} does not belong to stack {scope['stack']!r}")
            if not is_valid_immutable_digest(scope, img, bd[img]):
                raise InputError(f"invalid built digest for {img!r}: {bd[img]!r}")
            if not isinstance(bf[img], str) or not SHA256_RE.match(bf[img]):
                raise InputError(f"invalid built fingerprint for {img!r}: {bf[img]!r}")
            built[img] = {"digest": bd[img], "fingerprint": bf[img]}

    allow_reuse = ev.get("eligible") is True
    reuse_map = ev.get("reuse") if isinstance(ev.get("reuse"), dict) else {}
    fp_map = _load_hash_map(ev.get("fingerprints")) or {}
    images_rec: dict[str, dict[str, str]] = {}
    for img in stack_images:
        if img in built:
            images_rec[img] = built[img]
        elif allow_reuse and img in reuse_map and img in fp_map:
            if not is_valid_immutable_digest(scope, img, reuse_map[img]):
                raise InputError(f"invalid reused digest for {img!r}")
            images_rec[img] = {"digest": reuse_map[img], "fingerprint": fp_map[img]}
        else:
            raise InputError(
                f"cannot write baseline without verified digest/fingerprint for {img!r}"
            )

    _atomic_write_json(
        rec_path,
        {
            "schema_version": RECORD_SCHEMA_VERSION,
            "input_format_version": INPUT_FORMAT_VERSION,
            "status": "complete",
            "recorded_at": _utc_now(),
            "scope": scope,
            "images": images_rec,
            "non_image_fingerprints": non_image,
            "settings_hashes": settings_hashes,
        },
    )
    print(str(rec_path))
    return 0


def cmd_record_clear(args: argparse.Namespace) -> int:
    _, _, rec_path = _scope_from_args(args)
    try:
        rec_path.unlink()
    except FileNotFoundError:
        pass
    print(str(rec_path))
    return 0


def cmd_record_path(args: argparse.Namespace) -> int:
    _, _, rec_path = _scope_from_args(args)
    print(str(rec_path))
    return 0


def build_parser() -> argparse.ArgumentParser:
    root_default = str(Path(__file__).resolve().parent.parent)
    p = argparse.ArgumentParser(
        description="Retcon image input fingerprinting and baseline records."
    )
    sub = p.add_subparsers(dest="command", required=True)

    def add_scope(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--stack", required=True, choices=sorted(STACK_IMAGES))
        for flag in ("--backend", "--project", "--region", "--repository"):
            sp.add_argument(flag, required=True)
        sp.add_argument("--state-dir", default=None)
        sp.add_argument("--repo-root", default=root_default)

    s = sub.add_parser("fingerprint")
    s.add_argument("--stack", choices=[*sorted(STACK_IMAGES), "all"], default=None)
    s.add_argument("--images", default=None)
    s.add_argument("--config-file", default=None)
    s.add_argument("--include-files", action="store_true")
    s.add_argument("--repo-root", default=root_default)
    s.set_defaults(func=cmd_fingerprint)

    s = sub.add_parser("stage")
    s.add_argument("--image", required=True, choices=CANONICAL_IMAGES)
    s.add_argument("--dest", required=True)
    s.add_argument("--manifest-out", default=None)
    s.add_argument("--config-out", default=None)
    s.add_argument("--repo-root", default=root_default)
    s.set_defaults(func=cmd_stage)

    s = sub.add_parser("build-prep")
    s.add_argument("--images", required=True)
    s.add_argument("--tag", required=True)
    s.add_argument("--dest-root", required=True)
    s.add_argument("--repo-root", default=root_default)
    s.set_defaults(func=cmd_build_prep)

    s = sub.add_parser("write-build-outputs")
    s.add_argument("--images", required=True)
    s.add_argument("--dest-root", required=True)
    s.add_argument("--fingerprints-out", default=None)
    s.add_argument("--digests-out", default=None)
    s.set_defaults(func=cmd_write_build_outputs)

    s = sub.add_parser("evaluate")
    add_scope(s)
    s.add_argument("--live-outputs-file", required=True)
    s.add_argument("--settings-file", default=None)
    s.add_argument("--config-file", default=None)
    s.set_defaults(func=cmd_evaluate)

    s = sub.add_parser("record-write")
    add_scope(s)
    s.add_argument("--evaluate-file", required=True)
    s.add_argument("--built-digests-file", default=None)
    s.add_argument("--built-fingerprints-file", default=None)
    s.add_argument("--settings-file", default=None)
    s.set_defaults(func=cmd_record_write)

    for name, fn in (
        ("record-begin", cmd_record_begin),
        ("record-clear", cmd_record_clear),
        ("record-path", cmd_record_path),
    ):
        s = sub.add_parser(name)
        add_scope(s)
        s.set_defaults(func=fn)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return int(args.func(args))
    except UsageError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2
    except InputError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
