#!/usr/bin/env python3
"""Deterministic image input selection, narrow staging, and atomic baseline records.

Single source of truth for ``infra/build-images.sh`` and ``infra/deploy.sh``,
plus generic reusable primitives consumed by workload wrappers with explicit,
validated inputs. Walks the live working tree, stages narrow upload contexts
while hashing the exact copied bytes, rejects unsafe/unexpected/credential
files, and stores atomic ``0o600`` baseline records keyed by
backend/project/region/repo/stack (hashes, verified immutable digests, and
nonsecret scope metadata only).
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
from collections.abc import Mapping, Sequence
from pathlib import Path, PurePosixPath
from typing import Any

INPUT_FORMAT_VERSION = 1
RECORD_SCHEMA_VERSION = 1
DEFAULT_STATE_REL_DIR = ".retcon/deploy-state"
STATE_DIR_ENV = "RETCON_DEPLOY_STATE_DIR"

CORE_IMAGES: tuple[str, ...] = ("controlplane", "dashboard", "mcp")
CANONICAL_IMAGES: tuple[str, ...] = CORE_IMAGES
STACK_IMAGES: dict[str, tuple[str, ...]] = {"runtime": CORE_IMAGES}
IMAGE_OUTPUT_KEYS: dict[str, str] = {img: f"{img.replace('-', '_')}_image" for img in CORE_IMAGES}
CORE_IMAGE_CONTEXT_ROOTS: dict[str, str] = {
    "controlplane": "controlplane",
    "dashboard": "dashboard",
    "mcp": "mcp",
}
CORE_IMAGE_CLOUDBUILD_FILES: dict[str, str] = {
    "controlplane": "controlplane/cloudbuild.yaml",
    "dashboard": "dashboard/cloudbuild.yaml",
    "mcp": "mcp/cloudbuild.yaml",
}
SHARED_TERRAFORM_DIRS: tuple[str, ...] = (
    "infra/terraform/modules/retcon",
    "infra/terraform/modules/retcon-build",
    "infra/terraform/live/build",
)
RUNTIME_TERRAFORM_ROOT = "infra/terraform/live/runtime"
SHARED_WRAPPER_FILES: tuple[str, ...] = (
    "infra/deploy-common.sh",
    "infra/deploy_inputs.py",
    "infra/deploy_plan.py",
)
RUNTIME_WRAPPER_FILES: tuple[str, ...] = (
    "infra/build-images.sh",
    "infra/deploy.sh",
)
RETCON_CLI_DIRS: tuple[str, ...] = (
    "controlplane/cmd/retcon",
    "controlplane/internal/attach",
    "controlplane/internal/config",
    "controlplane/internal/migrate",
    "controlplane/internal/store",
)
_RESERVED_NON_IMAGE_GROUPS = frozenset(
    {"terraform", "schema", "wrappers", "manifest", "retcon_cli"}
)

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
# Retained until M14.3 removes the secondary web bundle from dashboard/.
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
_IMAGE_NAME_RE = re.compile(r"^[a-z][a-z0-9-]*$")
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


def image_output_key(image: str) -> str:
    """Return the Terraform output/variable key for an image name."""
    if not isinstance(image, str) or not _IMAGE_NAME_RE.fullmatch(image):
        raise InputError(f"invalid image name: {image!r}")
    return f"{image.replace('-', '_')}_image"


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


def read_safe_file(repo_root: Path, rel: str) -> tuple[int, bytes]:
    """Validate no symlink/special-file in ``rel`` and return ``(mode, bytes)`` atomically."""
    if not isinstance(rel, str) or not rel or rel.startswith("/"):
        raise InputError(f"unsafe relative path: {rel!r}")
    parts = PurePosixPath(rel).parts
    if not parts or parts[0] in ("/", ".") or ".." in parts:
        raise InputError(f"unsafe relative path: {rel}")
    resolved_root = repo_root.resolve()
    cur, acc = resolved_root, ""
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
            cur.resolve().relative_to(resolved_root)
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


class RepoScanner:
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
        if rel_dir:
            parts = PurePosixPath(rel_dir).parts
            if not parts or parts[0] in ("/", ".") or ".." in parts:
                raise InputError(f"unsafe relative directory: {rel_dir}")
            acc = ""
            for part in parts:
                acc = _safe_rel(part, acc)
                seg_path = self.repo_root / acc
                try:
                    seg_st = os.lstat(seg_path)
                except FileNotFoundError:
                    return [], []
                if stat.S_ISLNK(seg_st.st_mode) or not stat.S_ISDIR(seg_st.st_mode):
                    raise InputError(f"unsafe or non-directory path: {acc}")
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
        self,
        rel_dir: str,
        *,
        skip_dirs: set[str] | frozenset[str] = frozenset(),
        skip_rel: set[str] | frozenset[str] = frozenset(),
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

    def walk_required(self, rel_dir: str) -> list[str]:
        parts = PurePosixPath(rel_dir).parts
        if not parts or parts[0] in ("/", ".") or ".." in parts:
            raise InputError(f"unsafe relative directory: {rel_dir}")
        cur, acc = self.repo_root, ""
        for part in parts:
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
        found = self.walk(rel_dir)
        if not found:
            raise InputError(f"required input directory is empty: {rel_dir}")
        return found


def walk_required_dir(scanner: RepoScanner, rel_dir: str) -> list[str]:
    """Return sorted regular files under required directory ``rel_dir``."""
    return scanner.walk_required(rel_dir)


def check_dir(
    rel: str,
    dirs: list[str],
    files: list[str],
    *,
    allowed_dirs: set[str] | frozenset[str],
    allowed_files: set[str] | frozenset[str],
    required_files: set[str] | frozenset[str],
    extra_file_ok: Any = None,
) -> None:
    """Validate that a scanned directory contains only allowed and all required entries."""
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
    repo_root: Path,
    tsconfig_files: list[str],
    all_src: list[str],
    *,
    has_support_html: bool,
    has_support_vite: bool,
) -> tuple[set[str], set[str], list[str]]:
    """Conservative split: operator = non-support, support = src/support + its local deps."""
    web_root = "dashboard/web"
    supp_prefix = f"{web_root}/src/support/"
    non_test = {f for f in all_src if not WEB_TEST_RE.search(f)}
    entry_names = ["index.html", "vite.config.ts"]
    if has_support_html:
        entry_names.append("support.html")
    if has_support_vite:
        entry_names.append("vite.support.config.ts")
    pool = set(all_src) | {f"{web_root}/{n}" for n in entry_names}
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

    # Trace support closure from support entrypoints (when present) and all src/support/**.
    supp_set = {f for f in non_test if f.startswith(supp_prefix)} | ambient_files
    q: deque[str] = deque(sorted(supp_set))
    supp_entries: list[tuple[str, list[str]]] = []
    if has_support_html:
        supp_entries.append((f"{web_root}/support.html", _html_refs(f"{web_root}/support.html")))
    if has_support_vite:
        sv_refs, _, sv_amb = _scan_web_refs(repo_root, f"{web_root}/vite.support.config.ts")
        reasons.extend(sv_amb)
        supp_entries.append((f"{web_root}/vite.support.config.ts", sv_refs))
    for importer, specs in supp_entries:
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


def _collect_controlplane(scanner: RepoScanner) -> list[str]:
    dirs, files = scanner.list_dir("controlplane")
    check_dir(
        "controlplane",
        dirs,
        files,
        allowed_dirs={"cmd", "internal"},
        allowed_files={"Dockerfile", "cloudbuild.yaml", "go.mod", "go.sum", "README.md"},
        required_files={"Dockerfile", "cloudbuild.yaml", "go.mod", "go.sum"},
    )
    c_dirs, c_files = scanner.list_dir("controlplane/cmd")
    check_dir(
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


def collect_dashboard_sources(
    scanner: RepoScanner, *, require_support: bool = False
) -> tuple[list[str], list[str], list[str]]:
    """Collect operator and secondary ``dashboard/`` file sets (pre-M14.3 dual-tree bridge).

    Returns ``(operator_files, support_files, warnings)``. Until M14.3 moves the
    secondary web files out of ``dashboard/``, they remain permitted under
    ``dashboard/`` and ``dashboard/web/``; setting ``require_support=True``
    enforces their presence.
    """
    dirs, files = scanner.list_dir("dashboard")
    req_root = {"Dockerfile", "cloudbuild.yaml", "go.mod", "go.sum"}
    supp_root = {"Dockerfile.support", "cloudbuild.support.yaml"}
    check_dir(
        "dashboard",
        dirs,
        files,
        allowed_dirs={"web"},
        allowed_files=req_root | supp_root | {"README.md"},
        required_files=req_root | (supp_root if require_support else set()),
        extra_file_ok=lambda f: f.endswith(".go"),
    )
    go_files = [f"dashboard/{f}" for f in files if f.endswith(".go") and not f.endswith("_test.go")]
    if not go_files:
        raise InputError("required Go proxy sources missing in dashboard/")

    w_dirs, w_files = scanner.list_dir("dashboard/web")
    req_web = {"package.json", "package-lock.json", "tsconfig.json", "index.html", "vite.config.ts"}
    supp_web = {"support.html", "vite.support.config.ts"}
    check_dir(
        "dashboard/web",
        w_dirs,
        w_files,
        allowed_dirs={"src", "public"},
        allowed_files=req_web | supp_web,
        required_files=req_web | (supp_web if require_support else set()),
        extra_file_ok=lambda f: fnmatch.fnmatch(f, "tsconfig*.json"),
    )
    tsconfigs = [f"dashboard/web/{f}" for f in w_files if fnmatch.fnmatch(f, "tsconfig*.json")]
    public = scanner.walk("dashboard/web/public") if "public" in w_dirs else []
    has_supp_html = "support.html" in w_files
    has_supp_vite = "vite.support.config.ts" in w_files
    dash_src, supp_src, warns = _partition_web(
        scanner.repo_root,
        tsconfigs,
        scanner.walk("dashboard/web/src"),
        has_support_html=has_supp_html,
        has_support_vite=has_supp_vite,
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
    supp_entries = (
        ({"dashboard/Dockerfile.support"} if "Dockerfile.support" in files else set())
        | ({"dashboard/web/support.html"} if has_supp_html else set())
        | ({"dashboard/web/vite.support.config.ts"} if has_supp_vite else set())
    )
    supp = sorted(shared | supp_entries | supp_src) if (require_support or supp_entries) else []
    return dash, supp, warns


def collect_py_pkg(
    scanner: RepoScanner,
    pkg: str,
    *,
    dockerfile: bool,
    cloudbuild: bool,
    schema: bool,
    excluded_dirs: frozenset[str] = frozenset(),
) -> list[str]:
    """Collect shipped source files for a Python package directory ``pkg``."""
    dirs, files = scanner.list_dir(pkg)
    req = {"pyproject.toml", "README.md"} | ({"Dockerfile"} if dockerfile else set())
    if cloudbuild:
        req.add("cloudbuild.yaml")
    check_dir(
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


def hash_records(
    kind: str,
    name: str,
    entries: Sequence[tuple[str, int, bytes]],
    *,
    ctx: str = "",
    cfg: bytes | None = None,
    extras: Sequence[tuple[str, bytes]] = (),
) -> str:
    """Compute a length-prefixed SHA-256 fingerprint over file records and metadata."""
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


def hash_files(repo_root: Path, kind: str, name: str, rel_files: Sequence[str]) -> str:
    """Safely read ``rel_files`` under ``repo_root`` and compute their fingerprint."""
    return hash_records(kind, name, [(r, *read_safe_file(repo_root, r)) for r in rel_files])


def hash_retcon_cli(scanner: RepoScanner) -> str:
    """Compute the ``retcon_cli`` non-image fingerprint for ``scanner.repo_root``."""
    cli = [
        r
        for r in ("controlplane/go.mod", "controlplane/go.sum")
        if (scanner.repo_root / r).exists() or (scanner.repo_root / r).is_symlink()
    ]
    for d in RETCON_CLI_DIRS:
        cli.extend(f for f in scanner.walk(d, skip_dirs={"testdata"}) if not f.endswith("_test.go"))
    return hash_files(scanner.repo_root, "non_image", "retcon_cli", cli)


def collect_core_image_files(
    scanner: RepoScanner, images: Sequence[str]
) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    """Select file lists and warnings for a subset of ``CORE_IMAGES``."""
    for img in images:
        if img not in CORE_IMAGES:
            raise InputError(
                f"unknown core image {img!r}; expected subset of {','.join(CORE_IMAGES)}"
            )
    want = set(images)
    files: dict[str, list[str]] = {}
    warns: dict[str, list[str]] = {img: [] for img in want}
    if "controlplane" in want:
        files["controlplane"] = _collect_controlplane(scanner)
    if "dashboard" in want:
        dash_files, _, dash_warns = collect_dashboard_sources(scanner, require_support=False)
        files["dashboard"] = dash_files
        warns["dashboard"] = list(dash_warns)
    if "mcp" in want:
        files["mcp"] = collect_py_pkg(
            scanner, "mcp", dockerfile=True, cloudbuild=True, schema=False
        )
    return files, warns


def compute_image_specs_for(
    scanner: RepoScanner,
    images: Sequence[str],
    files_map: Mapping[str, Sequence[str]],
    warns_map: Mapping[str, Sequence[str]],
    context_roots: Mapping[str, str],
    cloudbuild_files: Mapping[str, str],
) -> dict[str, dict[str, Any]]:
    """Compute image fingerprint specs from explicit caller-selected file lists."""
    out: dict[str, dict[str, Any]] = {}
    for img in images:
        image_output_key(img)
        if img not in files_map or img not in context_roots or img not in cloudbuild_files:
            raise InputError(f"missing explicit image spec for {img!r}")
        ctx = context_roots[img]
        if ctx and (ctx.startswith("/") or ".." in PurePosixPath(ctx).parts):
            raise InputError(f"unsafe context root for {img!r}: {ctx!r}")
        cfg = read_safe_file(scanner.repo_root, cloudbuild_files[img])[1]
        rel_list = list(files_map[img])
        entries = [(rel, *read_safe_file(scanner.repo_root, rel)) for rel in rel_list]
        out[img] = {
            "fingerprint": hash_records("image", img, entries, ctx=ctx, cfg=cfg),
            "context_root": ctx,
            "build_config_sha256": f"sha256:{hashlib.sha256(cfg).hexdigest()}",
            "file_count": len(rel_list),
            "files": rel_list,
            "warnings": list(warns_map.get(img, ())),
        }
    return out


def compute_image_specs(
    repo_root: Path, images: Sequence[str], *, scanner: RepoScanner | None = None
) -> dict[str, dict[str, Any]]:
    """Compute image fingerprint specs for a subset of ``CORE_IMAGES``."""
    sc = scanner or RepoScanner(repo_root)
    files_map, warns_map = collect_core_image_files(sc, images)
    return compute_image_specs_for(
        sc,
        images,
        files_map,
        warns_map,
        CORE_IMAGE_CONTEXT_ROOTS,
        CORE_IMAGE_CLOUDBUILD_FILES,
    )


def stage_image(
    scanner: RepoScanner,
    image: str,
    rel_files: Sequence[str],
    warnings: Sequence[str],
    dest: Path,
    config_out: Path | None,
    *,
    context_root: str,
    cloudbuild_file: str,
) -> dict[str, Any]:
    """Read once (``O_NOFOLLOW``), write staged copy, and hash the exact staged bytes."""
    image_output_key(image)
    if context_root and (context_root.startswith("/") or ".." in PurePosixPath(context_root).parts):
        raise InputError(f"unsafe context root for {image!r}: {context_root!r}")
    if dest.exists() and (not dest.is_dir() or any(dest.iterdir())):
        raise InputError(f"staging destination must not exist or be empty: {dest}")
    dest.mkdir(parents=True, exist_ok=True)
    prefix = f"{context_root}/" if context_root else ""
    cfg = read_safe_file(scanner.repo_root, cloudbuild_file)[1]
    entries: list[tuple[str, int, bytes]] = []
    staged: list[str] = []
    sorted_files = sorted(rel_files)
    for rel in sorted_files:
        if prefix and not rel.startswith(prefix):
            raise InputError(f"file {rel} outside context root {context_root}")
        inner = rel[len(prefix) :]
        mode, data = read_safe_file(scanner.repo_root, rel)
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
        "fingerprint": hash_records("image", image, entries, ctx=context_root, cfg=cfg),
        "context_root": context_root,
        "build_config_sha256": f"sha256:{hashlib.sha256(cfg).hexdigest()}",
        "input_format_version": INPUT_FORMAT_VERSION,
        "file_count": len(sorted_files),
        "files": sorted_files,
        "staged_files": staged,
        "warnings": list(warnings),
    }


def compute_non_image_fingerprints_for(
    scanner: RepoScanner,
    *,
    terraform_dirs: Sequence[str],
    schema_dirs: Sequence[str],
    wrapper_files: Sequence[str],
    manifest_rel_files: Sequence[str] = (),
    manifest_external_file: str | None = None,
    extra_groups: Mapping[str, Sequence[str]] | None = None,
    include_retcon_cli: bool = True,
) -> dict[str, str]:
    """Compute non-image fingerprint groups from explicit validated repo inputs."""
    if manifest_rel_files and manifest_external_file:
        raise InputError("cannot specify both manifest_rel_files and manifest_external_file")
    out = {
        "terraform": hash_files(
            scanner.repo_root,
            "non_image",
            "terraform",
            [f for d in terraform_dirs for f in scanner.walk_required(d)],
        ),
        "schema": hash_files(
            scanner.repo_root,
            "non_image",
            "schema",
            [f for d in schema_dirs for f in scanner.walk_required(d)],
        ),
        "wrappers": hash_files(scanner.repo_root, "non_image", "wrappers", list(wrapper_files)),
    }
    if extra_groups:
        for group_name, group_files in extra_groups.items():
            if (
                not isinstance(group_name, str)
                or not group_name
                or CTRL_RE.search(group_name)
                or group_name in _RESERVED_NON_IMAGE_GROUPS
            ):
                raise InputError(f"invalid non-image fingerprint group: {group_name!r}")
            out[group_name] = hash_files(
                scanner.repo_root, "non_image", group_name, list(group_files)
            )
    if manifest_rel_files:
        out["manifest"] = hash_files(
            scanner.repo_root, "non_image", "manifest", list(manifest_rel_files)
        )
    elif manifest_external_file:
        p = Path(manifest_external_file)
        if not p.is_file():
            raise InputError(
                f"config file is missing or not a regular file: {manifest_external_file}"
            )
        out["manifest"] = f"sha256:{hashlib.sha256(p.read_bytes()).hexdigest()}"
    else:
        out["manifest"] = f"sha256:{hashlib.sha256(b'retcon-no-config').hexdigest()}"

    if include_retcon_cli:
        out["retcon_cli"] = hash_retcon_cli(scanner)
    else:
        out["retcon_cli"] = f"sha256:{hashlib.sha256(b'retcon-cli-unused').hexdigest()}"
    return out


def compute_non_image_fingerprints(
    repo_root: Path,
    stack: str = "runtime",
    config_file: str | None = None,
    *,
    scanner: RepoScanner | None = None,
) -> dict[str, str]:
    """Compute non-image fingerprints for the ``runtime`` stack."""
    if stack != "runtime":
        raise InputError(f"invalid stack {stack!r}")
    sc = scanner or RepoScanner(repo_root)
    return compute_non_image_fingerprints_for(
        sc,
        terraform_dirs=(*SHARED_TERRAFORM_DIRS, RUNTIME_TERRAFORM_ROOT),
        schema_dirs=("schema/migrations",),
        wrapper_files=(*SHARED_WRAPPER_FILES, *RUNTIME_WRAPPER_FILES),
        manifest_external_file=config_file,
        include_retcon_cli=bool(config_file),
    )


def read_json_obj(path: str, label: str) -> dict[str, Any]:
    """Read and validate a JSON object from ``path``."""
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise InputError(f"failed to read {label} {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise InputError(f"{label} must contain a JSON object")
    return data


def hash_settings(settings_file: str | None) -> dict[str, str]:
    """Return sorted SHA-256 hashes of each canonicalized value in ``settings_file``."""
    if not settings_file:
        return {}
    data = read_json_obj(settings_file, "settings JSON")
    out: dict[str, str] = {}
    for k in sorted(data):
        if not isinstance(k, str) or not k or CTRL_RE.search(k):
            raise InputError(f"invalid settings key: {k!r}")
        canon = json.dumps(data[k], sort_keys=True, separators=(",", ":")).encode()
        out[k] = f"sha256:{hashlib.sha256(canon).hexdigest()}"
    return out


def resolve_scope(
    *,
    repo_root: str | Path,
    backend: str,
    project: str,
    region: str,
    repository: str,
    stack: str,
    state_dir: str | Path | None = None,
    allowed_stacks: Sequence[str] = ("runtime",),
) -> tuple[Path, dict[str, str], Path]:
    """Validate deployment scope fields and compute the scoped baseline record path."""
    resolved_root = Path(repo_root).resolve()
    scope = {
        "backend": backend,
        "project": project,
        "region": region,
        "repository": repository,
        "stack": stack,
    }
    if stack not in allowed_stacks:
        raise InputError(f"invalid stack {stack!r}")
    for k, v in scope.items():
        if not isinstance(v, str) or not v.strip() or CTRL_RE.search(v):
            raise InputError(f"invalid scope field {k!r}")
    raw_dir = state_dir or os.environ.get(STATE_DIR_ENV)
    base_state_dir = Path(raw_dir) if raw_dir else resolved_root / DEFAULT_STATE_REL_DIR
    key = hashlib.sha256(
        json.dumps(scope, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()[:24]
    return resolved_root, scope, base_state_dir / f"{stack}-{key}.json"


def _scope_from_args(args: argparse.Namespace) -> tuple[Path, dict[str, str], Path]:
    return resolve_scope(
        repo_root=args.repo_root,
        backend=args.backend,
        project=args.project,
        region=args.region,
        repository=args.repository,
        stack=args.stack,
        state_dir=args.state_dir,
        allowed_stacks=("runtime",),
    )


def is_valid_immutable_digest(scope: Mapping[str, str], image: str, ref: Any) -> bool:
    """Return True iff ``ref`` is a pinned ``@sha256:`` digest in ``scope``'s repository."""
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


def atomic_write_json(path: Path, payload: Mapping[str, Any]) -> None:
    """Atomically write ``payload`` as indented JSON with mode ``0o600`` and ``fsync``."""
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


def parse_image_csv(raw: str, allowed_images: Sequence[str] = CORE_IMAGES) -> list[str]:
    """Parse a comma-separated image list in canonical ``allowed_images`` order."""
    canonical = tuple(allowed_images)
    for img in canonical:
        image_output_key(img)
    seen: set[str] = set()
    for tok in raw.split(","):
        name = tok.strip()
        if not name:
            raise UsageError("empty image name in --images list")
        if name not in canonical:
            raise UsageError(f"unknown image {name!r}; expected subset of {','.join(canonical)}")
        if name in seen:
            raise UsageError(f"duplicate image {name!r} in --images list")
        seen.add(name)
    return [img for img in canonical if img in seen]


def run_build_prep(
    scanner: RepoScanner,
    images: Sequence[str],
    files_map: Mapping[str, Sequence[str]],
    warns_map: Mapping[str, Sequence[str]],
    context_roots: Mapping[str, str],
    cloudbuild_files: Mapping[str, str],
    *,
    tag: str,
    dest_root: Path,
) -> None:
    """Stage selected images and emit ``SAFE_TAG``, ``RUN_ID``, and ``IMAGE`` lines."""
    safe_tag = re.sub(r"[^A-Za-z0-9_.-]", "-", tag).lstrip(".-")[:64] or "src"
    run_id = f"{dt.datetime.now(dt.UTC).strftime('%Y%m%dT%H%M%SZ')}-{secrets.token_hex(4)}"
    for img in images:
        if img not in files_map or img not in context_roots or img not in cloudbuild_files:
            raise InputError(f"missing explicit image spec for {img!r}")
        manifest = stage_image(
            scanner,
            img,
            files_map[img],
            warns_map.get(img, ()),
            dest_root / "stage" / img,
            dest_root / "config" / f"{img}.yaml",
            context_root=context_roots[img],
            cloudbuild_file=cloudbuild_files[img],
        )
        atomic_write_json(dest_root / "manifest" / f"{img}.json", manifest)
    print(f"SAFE_TAG={safe_tag}")
    print(f"RUN_ID={run_id}")
    for img in images:
        print(f"IMAGE={img} {secrets.token_hex(4)}")


def write_build_outputs(
    dest_root: Path,
    images: Sequence[str],
    *,
    fingerprints_out: str | None = None,
    digests_out: str | None = None,
) -> None:
    """Atomically write ``fingerprints_out`` and/or ``digests_out`` for ``images``."""
    if fingerprints_out:
        fps = {
            img: read_json_obj(str(dest_root / "manifest" / f"{img}.json"), "manifest")[
                "fingerprint"
            ]
            for img in images
        }
        atomic_write_json(Path(fingerprints_out), fps)
    if digests_out:
        dgs = {
            img: (dest_root / "digests" / f"{img}.txt").read_text(encoding="utf-8").strip()
            for img in images
        }
        atomic_write_json(Path(digests_out), dgs)


def _load_valid_baseline(
    path: Path, scope: Mapping[str, str], stack_images: Sequence[str]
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
    if rec.get("scope") != dict(scope):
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


def evaluate_stack(
    *,
    scope: Mapping[str, str],
    record_path: Path,
    stack_images: Sequence[str],
    image_specs: Mapping[str, Mapping[str, Any]],
    non_image_fingerprints: Mapping[str, str],
    live_outputs: Mapping[str, Any],
    settings_file: str | None = None,
) -> dict[str, Any]:
    """Compare live Terraform outputs and current fingerprints against the verified baseline."""
    imgs = list(stack_images)
    fps = {img: str(image_specs[img]["fingerprint"]) for img in imgs}
    warns = list(dict.fromkeys(w for img in imgs for w in image_specs[img].get("warnings", ())))
    non_image = dict(non_image_fingerprints)
    settings_hashes = hash_settings(settings_file)

    rec, status, err = _load_valid_baseline(record_path, scope, imgs)
    reasons = [err] if err else []
    changed_ni: list[str] = []
    changed_set: list[str] = []
    mismatched: list[str] = []
    build = list(imgs)
    reuse: dict[str, str] = {}
    eligible = False

    if rec is not None:
        cand_reuse: dict[str, str] = {}
        build = []
        for img in imgs:
            out_key = image_output_key(img)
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
        "scope": dict(scope),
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


def evaluate_state(
    repo_root: Path,
    scope: Mapping[str, str],
    record_path: Path,
    live_outputs: Mapping[str, Any],
    settings_file: str | None = None,
    config_file: str | None = None,
) -> dict[str, Any]:
    """Evaluate baseline eligibility for the ``runtime`` stack."""
    if scope.get("stack") != "runtime":
        raise InputError(f"invalid stack {scope.get('stack')!r}")
    sc = RepoScanner(repo_root)
    specs = compute_image_specs(sc.repo_root, CORE_IMAGES, scanner=sc)
    non_image = compute_non_image_fingerprints(sc.repo_root, "runtime", config_file, scanner=sc)
    return evaluate_stack(
        scope=scope,
        record_path=record_path,
        stack_images=CORE_IMAGES,
        image_specs=specs,
        non_image_fingerprints=non_image,
        live_outputs=live_outputs,
        settings_file=settings_file,
    )


def write_pending_record(scope: Mapping[str, str], record_path: Path) -> Path:
    """Atomically mark the baseline record ``pending`` before applying mutations."""
    atomic_write_json(
        record_path,
        {
            "schema_version": RECORD_SCHEMA_VERSION,
            "input_format_version": INPUT_FORMAT_VERSION,
            "status": "pending",
            "recorded_at": _utc_now(),
            "scope": dict(scope),
        },
    )
    return record_path


def write_complete_record(
    *,
    scope: Mapping[str, str],
    record_path: Path,
    stack_images: Sequence[str],
    evaluate_file: str,
    built_digests_file: str | None = None,
    built_fingerprints_file: str | None = None,
    settings_file: str | None = None,
) -> Path:
    """Atomically write a verified ``complete`` baseline record for ``stack_images``."""
    imgs = list(stack_images)
    ev = read_json_obj(evaluate_file, "evaluate file")
    if ev.get("stack") != scope["stack"] or ev.get("scope") != dict(scope):
        raise InputError("evaluate file stack/scope is missing or does not match target scope")
    non_image = _load_hash_map(ev.get("non_image_fingerprints"))
    if non_image is None:
        raise InputError("evaluate file missing valid non_image_fingerprints")
    settings_hashes = (
        hash_settings(settings_file) if settings_file else _load_hash_map(ev.get("settings_hashes"))
    )
    if settings_hashes is None:
        raise InputError("evaluate file missing valid settings_hashes")
    if bool(built_digests_file) != bool(built_fingerprints_file):
        raise InputError(
            "--built-digests-file and --built-fingerprints-file must be provided together"
        )

    built: dict[str, dict[str, str]] = {}
    if built_digests_file and built_fingerprints_file:
        bd = read_json_obj(built_digests_file, "built digests")
        bf = read_json_obj(built_fingerprints_file, "built fingerprints")
        if set(bd) != set(bf):
            raise InputError("built digests and built fingerprints keys do not match")
        for img in bd:
            if img not in imgs:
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
    for img in imgs:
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

    atomic_write_json(
        record_path,
        {
            "schema_version": RECORD_SCHEMA_VERSION,
            "input_format_version": INPUT_FORMAT_VERSION,
            "status": "complete",
            "recorded_at": _utc_now(),
            "scope": dict(scope),
            "images": images_rec,
            "non_image_fingerprints": non_image,
            "settings_hashes": settings_hashes,
        },
    )
    return record_path


def clear_record(record_path: Path) -> Path:
    """Remove ``record_path`` if present without touching sibling files."""
    try:
        record_path.unlink()
    except FileNotFoundError:
        pass
    return record_path


def cmd_fingerprint(args: argparse.Namespace) -> int:
    if args.images and args.stack:
        raise UsageError("cannot combine --images and --stack")
    images = parse_image_csv(args.images, CORE_IMAGES) if args.images else list(CORE_IMAGES)
    sc = RepoScanner(Path(args.repo_root))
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
    if args.stack == "runtime":
        out["stack"] = "runtime"
        out["non_image_fingerprints"] = compute_non_image_fingerprints(
            sc.repo_root, "runtime", args.config_file, scanner=sc
        )
    print(json.dumps(out, indent=2, sort_keys=True))
    return 0


def cmd_stage(args: argparse.Namespace) -> int:
    sc = RepoScanner(Path(args.repo_root))
    files_map, warns_map = collect_core_image_files(sc, [args.image])
    manifest = stage_image(
        sc,
        args.image,
        files_map[args.image],
        warns_map[args.image],
        Path(args.dest),
        Path(args.config_out) if args.config_out else None,
        context_root=CORE_IMAGE_CONTEXT_ROOTS[args.image],
        cloudbuild_file=CORE_IMAGE_CLOUDBUILD_FILES[args.image],
    )
    if args.manifest_out:
        atomic_write_json(Path(args.manifest_out), manifest)
    else:
        print(json.dumps(manifest, indent=2, sort_keys=True))
    return 0


def cmd_build_prep(args: argparse.Namespace) -> int:
    images = parse_image_csv(args.images, CORE_IMAGES)
    sc = RepoScanner(Path(args.repo_root))
    files_map, warns_map = collect_core_image_files(sc, images)
    run_build_prep(
        sc,
        images,
        files_map,
        warns_map,
        CORE_IMAGE_CONTEXT_ROOTS,
        CORE_IMAGE_CLOUDBUILD_FILES,
        tag=args.tag,
        dest_root=Path(args.dest_root),
    )
    return 0


def cmd_write_build_outputs(args: argparse.Namespace) -> int:
    images = parse_image_csv(args.images, CORE_IMAGES)
    write_build_outputs(
        Path(args.dest_root),
        images,
        fingerprints_out=args.fingerprints_out,
        digests_out=args.digests_out,
    )
    return 0


def cmd_evaluate(args: argparse.Namespace) -> int:
    repo_root, scope, rec_path = _scope_from_args(args)
    live = read_json_obj(args.live_outputs_file, "live outputs JSON")
    res = evaluate_state(repo_root, scope, rec_path, live, args.settings_file, args.config_file)
    print(json.dumps(res, indent=2, sort_keys=True))
    return 0


def cmd_record_begin(args: argparse.Namespace) -> int:
    _, scope, rec_path = _scope_from_args(args)
    print(str(write_pending_record(scope, rec_path)))
    return 0


def cmd_record_write(args: argparse.Namespace) -> int:
    _, scope, rec_path = _scope_from_args(args)
    path = write_complete_record(
        scope=scope,
        record_path=rec_path,
        stack_images=CORE_IMAGES,
        evaluate_file=args.evaluate_file,
        built_digests_file=args.built_digests_file,
        built_fingerprints_file=args.built_fingerprints_file,
        settings_file=args.settings_file,
    )
    print(str(path))
    return 0


def cmd_record_clear(args: argparse.Namespace) -> int:
    _, _, rec_path = _scope_from_args(args)
    print(str(clear_record(rec_path)))
    return 0


def cmd_record_path(args: argparse.Namespace) -> int:
    _, _, rec_path = _scope_from_args(args)
    print(str(rec_path))
    return 0


def build_parser() -> argparse.ArgumentParser:
    root_default = str(Path(__file__).resolve().parent.parent)
    p = argparse.ArgumentParser(
        description="Retcon core image input fingerprinting and baseline records."
    )
    sub = p.add_subparsers(dest="command", required=True)

    def add_scope(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--stack", required=True, choices=("runtime",))
        for flag in ("--backend", "--project", "--region", "--repository"):
            sp.add_argument(flag, required=True)
        sp.add_argument("--state-dir", default=None)
        sp.add_argument("--repo-root", default=root_default)

    s = sub.add_parser("fingerprint")
    s.add_argument("--stack", choices=("runtime",), default=None)
    s.add_argument("--images", default=None)
    s.add_argument("--config-file", default=None)
    s.add_argument("--include-files", action="store_true")
    s.add_argument("--repo-root", default=root_default)
    s.set_defaults(func=cmd_fingerprint)

    s = sub.add_parser("stage")
    s.add_argument("--image", required=True, choices=CORE_IMAGES)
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
