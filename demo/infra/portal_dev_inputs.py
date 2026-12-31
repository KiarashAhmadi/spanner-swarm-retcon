"""Compact read-only portal dev input helpers (M15.2).

Composes sibling ``portal_inputs.py`` and ``portal_plan.py`` (plus ``infra/deploy_inputs.py``
and ``infra/deploy_plan.py``; one-way ``demo -> infra``) without clobbering ``sys.modules``.
Strictly local and read-only (writes only the explicit ``out`` path in ``write_portal_settings``
at mode ``0o600``). Never emits raw secret or configuration values.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

_SCRIPT_DIR = Path(__file__).resolve().parent
_DEFAULT_REPO_ROOT = _SCRIPT_DIR.parents[1]

PORTAL_TRACKED_TOP_DIRS: tuple[str, ...] = (
    "controlplane",
    "dashboard",
    "mcp",
    "demo",
    "infra",
    "schema",
)

# Exact 21 TF_VAR_* names excluded by demo/infra/portal-deploy.sh in settings JSON.
PORTAL_EXCLUDED_TF_VARS: tuple[str, ...] = (
    "project_id",
    "region",
    "spanner_instance",
    "spanner_database",
    "name_prefix",
    "enable_iap",
    "staff_iap_members",
    "supervisor_emails",
    "operator_iap_members",
    "extra_invokers",
    "seed_invokers",
    "allow_web_impersonation",
    "schedules_paused",
    "intake_enabled",
    "mcp_catalog_revision",
    "work_queue_name",
    "controlplane_image",
    "dashboard_image",
    "mcp_image",
    "portal_backend_image",
    "portal_web_image",
)

_NON_IMAGE_REASONS: dict[str, str] = {
    "terraform": "Terraform configuration changed; review and run a full rollout.",
    "schema": (
        "Spanner schema DDL changed; retcon-portal-bootstrap --seed-only does not "
        "migrate existing DB DDL — review whether a DB reset or migration is needed "
        "alongside a full rollout."
    ),
    "wrappers": "Deployment wrapper/helper changed; run a reviewed full rollout.",
    "bootstrap_seed": (
        "Bootstrap/seed inputs changed; run a full rollout so POST /internal/seed runs "
        "(reset the dedicated dev DB first if existing seeded rows must be replaced)."
    ),
    "manifest": (
        "Catalog manifest (demo/infra/support-portal.example.yaml) changed; run a full "
        "rollout so retcon apply and any MCP catalog refresh execute."
    ),
    "retcon_cli": "retcon CLI sources changed; run a full rollout.",
}

_MARKER_STATES: frozenset[str] = frozenset({"none", "converged", "pending", "applying", "corrupt"})
_BLOCKING_MARKERS: frozenset[str] = frozenset({"pending", "applying", "corrupt"})
_INVALID_BASELINES: frozenset[str] = frozenset(
    {"missing", "pending", "corrupt", "incompatible", "invalid", "scope_mismatch"}
)


def _load_sibling(filename: str) -> Any:
    target = (_SCRIPT_DIR / filename).resolve()
    if not target.is_file():
        raise RuntimeError(f"Required demo helper missing: {target}")
    for mod in list(sys.modules.values()):
        mod_file = getattr(mod, "__file__", None)
        if mod_file is not None:
            try:
                if Path(mod_file).resolve() == target:
                    return mod
            except OSError:
                continue
    digest = hashlib.sha256(str(target).encode("utf-8")).hexdigest()[:16]
    mod_name = f"_retcon_demo_infra_{Path(filename).stem}_{digest}"
    spec = importlib.util.spec_from_file_location(mod_name, target)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load demo helper: {target}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    try:
        spec.loader.exec_module(mod)
    except BaseException:
        sys.modules.pop(mod_name, None)
        raise
    return mod


portal_inputs = _load_sibling("portal_inputs.py")
portal_plan = _load_sibling("portal_plan.py")
deploy_inputs = portal_inputs.deploy_inputs
deploy_plan = portal_plan.deploy_plan

InputError = portal_inputs.InputError
UsageError = portal_inputs.UsageError
PORTAL_STACK: str = portal_inputs.PORTAL_STACK
PORTAL_IMAGES: tuple[str, ...] = tuple(portal_inputs.PORTAL_IMAGES)


def _req(target: Mapping[str, Any], key: str) -> str:
    val = target.get(key)
    if not isinstance(val, str) or not val.strip():
        raise UsageError(f"target missing required string {key!r}")
    return val


def _opt_str(mapping: Mapping[str, Any] | None, key: str) -> str | None:
    if not mapping:
        return None
    val = mapping.get(key)
    if val is None or val == "":
        return None
    if not isinstance(val, str):
        raise UsageError(f"field {key!r} must be a string")
    return val


def _bool_str(val: Any, label: str) -> str:
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, str) and val in ("true", "false"):
        return val
    raise UsageError(f"{label} must be 'true' or 'false', got {val!r}")


def _opt_bool(mapping: Mapping[str, Any] | None, key: str) -> str | None:
    if not mapping:
        return None
    val = mapping.get(key)
    return None if val is None or val == "" else _bool_str(val, key)


def _resolve_scope(target: Mapping[str, Any]) -> tuple[Path, dict[str, str], Path]:
    if target.get("stack") not in (None, PORTAL_STACK):
        raise UsageError(f"target stack must be {PORTAL_STACK!r}")
    bucket, prefix = _opt_str(target, "tfstate_bucket"), _opt_str(target, "tfstate_prefix")
    derived = f"gs://{bucket}/{prefix}" if bucket and prefix else None
    backend = _opt_str(target, "backend") or derived
    if not backend:
        raise UsageError("target missing required 'backend'")
    if derived and backend != derived:
        raise UsageError("target 'backend' does not match gs://<tfstate_bucket>/<tfstate_prefix>")
    try:
        return tuple(  # type: ignore[return-value]
            deploy_inputs.resolve_scope(
                repo_root=_opt_str(target, "repo_root") or str(_DEFAULT_REPO_ROOT),
                backend=backend,
                project=_req(target, "project"),
                region=_req(target, "region"),
                repository=_req(target, "ar_repo"),
                stack=PORTAL_STACK,
                state_dir=_opt_str(target, "state_dir"),
                allowed_stacks=(PORTAL_STACK,),
            )
        )
    except InputError as exc:
        raise UsageError(str(exc)) from exc


def write_portal_settings(
    target: Mapping[str, Any], out: str | Path, environ: Mapping[str, str]
) -> Path:
    """Write ``0o600`` settings JSON matching ``demo/infra/portal-deploy.sh`` byte-for-byte."""
    project, invoker = _req(target, "project"), _req(target, "invoker_email")
    enable_iap = _opt_bool(target, "enable_iap") or _bool_str(
        environ.get("PORTAL_ENABLE_IAP", "true"), "PORTAL_ENABLE_IAP"
    )
    allow_web_imp = _opt_bool(target, "allow_web_impersonation") or _bool_str(
        environ.get("PORTAL_ALLOW_WEB_IMPERSONATION", "false"), "PORTAL_ALLOW_WEB_IMPERSONATION"
    )
    staff = _opt_str(target, "staff_users") or environ.get("PORTAL_STAFF_USERS") or invoker
    operator = _opt_str(target, "operator_users") or environ.get("PORTAL_OPERATOR_USERS") or staff
    supervisors = (
        _opt_str(target, "supervisor_emails") or environ.get("PORTAL_SUPERVISOR_EMAILS") or invoker
    )
    seed_sa = (
        str(target["seed_impersonate_sa"])
        if target.get("seed_impersonate_sa") is not None
        else environ.get("PORTAL_SEED_IMPERSONATE_SA", "")
    )
    # Match `${PORTAL_SEED_INVOKERS-${SEED_IMPERSONATE_SA:-${INVOKER_EMAIL}}}` (preserve "").
    if target.get("seed_invokers") is not None:
        seed_raw = str(target["seed_invokers"])
    elif "PORTAL_SEED_INVOKERS" in environ:
        seed_raw = environ["PORTAL_SEED_INVOKERS"]
    else:
        seed_raw = seed_sa or invoker
    max_slots = (
        str(target["portal_max_slots"])
        if target.get("portal_max_slots") is not None
        else environ.get("PORTAL_MAX_SLOTS", "")
    )
    # Match deploy_plan.py _cmd_csv (`json.dumps(...)` default separators).
    settings: dict[str, str] = {
        "project": project,
        "region": _req(target, "region"),
        "spanner_instance": _req(target, "instance"),
        "spanner_database": _req(target, "database"),
        "name_prefix": _req(target, "name_prefix"),
        "ar_repo": _req(target, "ar_repo"),
        "build_bucket": _opt_str(target, "build_bucket") or f"{project}-retcon-build-sources",
        "enable_iap": enable_iap,
        "staff_iap_members": json.dumps(deploy_plan.normalize_principals_csv(staff)),
        "operator_iap_members": json.dumps(deploy_plan.normalize_principals_csv(operator)),
        "supervisor_emails": json.dumps(deploy_plan.normalize_emails_csv(supervisors)),
        "extra_invokers": json.dumps(deploy_plan.normalize_principals_csv(invoker)),
        "seed_invokers": json.dumps(deploy_plan.normalize_principals_csv(seed_raw)),
        "allow_web_impersonation": allow_web_imp,
        "portal_max_slots": max_slots,
    }
    excluded = set(PORTAL_EXCLUDED_TF_VARS)
    for key in sorted(environ):
        if key.startswith("TF_VAR_"):
            tf_name = key.removeprefix("TF_VAR_")
            if tf_name not in excluded:
                settings[f"tf_var:{tf_name}"] = environ[key]
    out_path = Path(out)
    deploy_plan.atomic_write_json(out_path, settings, mode=0o600)
    return out_path


def _git(repo_root: Path, args: Sequence[str], *, text: bool = True) -> subprocess.CompletedProcess:
    try:
        return subprocess.run(
            ["git", "-C", str(repo_root), *args], capture_output=True, text=text, check=False
        )
    except FileNotFoundError as exc:
        raise InputError("git executable not found on PATH") from exc


def _git_sha(repo_root: Path, rev: str) -> str | None:
    proc = _git(repo_root, ["rev-parse", "--verify", "--quiet", f"{rev}^{{commit}}"])
    return proc.stdout.strip() or None if proc.returncode == 0 else None


def _git_dirty_files(repo_root: Path) -> list[str]:
    proc = _git(repo_root, ["status", "--porcelain=v1", "-z", "--untracked-files=all"], text=False)
    if proc.returncode != 0:
        raise InputError(f"git status failed: {proc.stderr.decode('utf-8', 'replace').strip()}")
    tokens, out, i = proc.stdout.split(b"\x00"), [], 0
    while i < len(tokens):
        tok = tokens[i]
        i += 1
        if len(tok) < 4:
            continue
        xy, path = tok[:2].decode("utf-8", "replace"), tok[3:].decode("utf-8", "replace")
        if path:
            out.append(path)
        if ("R" in xy or "C" in xy) and i < len(tokens):
            orig = tokens[i].decode("utf-8", "replace")
            if orig:
                out.append(orig)
            i += 1
    return sorted(set(out))


def _export_git_tree(repo_root: Path, commit_sha: str, dest: Path) -> None:
    """Export tracked portal subtrees with exact ``0644``/``0755`` modes (ignores export-ignore)."""
    proc = _git(
        repo_root, ["ls-tree", "-r", "-z", commit_sha, "--", *PORTAL_TRACKED_TOP_DIRS], text=False
    )
    if proc.returncode != 0:
        raise InputError(
            f"git ls-tree failed for {commit_sha}: {proc.stderr.decode('utf-8', 'replace').strip()}"
        )
    entries: list[tuple[str, str, str]] = []
    for rec in proc.stdout.split(b"\x00"):
        if not rec:
            continue
        tab = rec.find(b"\t")
        meta = rec[:tab].decode("utf-8", "replace").split() if tab > 0 else []
        if len(meta) != 3:
            raise InputError(f"malformed git ls-tree record for {commit_sha}")
        mode, obj_type, oid = meta
        rel = rec[tab + 1 :].decode("utf-8", "replace")
        deploy_inputs._validate_rel_posix_path(rel, label="git tree path")
        if mode == "160000" or obj_type == "commit":
            raise InputError(f"unsupported git submodule at {rel!r} in {commit_sha}")
        if obj_type != "blob" or mode not in ("100644", "100755", "120000"):
            raise InputError(f"unsupported git entry ({mode} {obj_type}) at {rel!r}")
        entries.append((mode, oid, rel))
    if not entries:
        raise InputError(f"commit {commit_sha} contains no tracked Retcon/portal directories")

    batch = subprocess.run(
        ["git", "-C", str(repo_root), "cat-file", "--batch"],
        input="".join(f"{oid}\n" for _, oid, _ in entries).encode("ascii"),
        capture_output=True,
        check=False,
    )
    if batch.returncode != 0:
        raise InputError(
            f"git cat-file --batch failed: {batch.stderr.decode('utf-8', 'replace').strip()}"
        )
    buf, pos, total = batch.stdout, 0, len(batch.stdout)
    for mode, oid, rel in entries:
        nl = buf.find(b"\n", pos)
        parts = buf[pos:nl].decode("utf-8", "replace").split() if nl > pos else []
        if len(parts) != 3 or parts[1] != "blob":
            raise InputError(f"missing or non-blob git object {oid} for {rel!r}")
        pos, end = nl + 1, nl + 1 + int(parts[2])
        if end > total:
            raise InputError(f"truncated git blob {oid} for {rel!r}")
        data, pos = buf[pos:end], end + 1
        dst = dest / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        if mode == "120000":
            os.symlink(data.decode("utf-8", "surrogateescape"), dst)
        else:
            fd = os.open(dst, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as fh:
                fh.write(data)
            os.chmod(dst, 0o755 if mode == "100755" else 0o644)


def compare_inputs(
    target: Mapping[str, Any],
    live_outputs: Mapping[str, Any] | None,
    *,
    settings_file: str | Path,
    catalog_marker_state: str,
    requested_ops: Mapping[str, Any] | None = None,
    ref: str | None = None,
) -> dict[str, Any]:
    """Compare worktree (or ``ref``) against the verified baseline and ``live_outputs``."""
    if catalog_marker_state not in _MARKER_STATES:
        raise UsageError(f"invalid catalog_marker_state: {catalog_marker_state!r}")
    repo_root, scope, rec_path = _resolve_scope(target)
    live_provided = live_outputs is not None
    live = {} if live_outputs is None else dict(live_outputs)

    if ref is not None:
        ref_sha = _git_sha(repo_root, ref)
        if not ref_sha:
            raise InputError(f"git ref not found: {ref!r}")
        with tempfile.TemporaryDirectory(prefix="retcon-ref-") as tmp:
            tree = Path(tmp) / "tree"
            tree.mkdir()
            _export_git_tree(repo_root, ref_sha, tree)
            ev = portal_inputs.evaluate_state(tree, scope, rec_path, live, str(settings_file))
        source = "git_ref"
    else:
        ref_sha = _git_sha(repo_root, "HEAD") if (repo_root / ".git").exists() else None
        ev = portal_inputs.evaluate_state(repo_root, scope, rec_path, live, str(settings_file))
        source = "worktree"

    rec, _, _ = deploy_inputs._load_valid_baseline(rec_path, scope, PORTAL_IMAGES)
    b_status = str(ev["baseline_status"])
    changed_ni: list[str] = list(ev["changed_non_image"])
    changed_set: list[str] = list(ev["changed_settings"])
    mismatched = list(ev["mismatched_live_images"]) if live_provided else []
    build_imgs: list[str] = list(ev["build"])
    if not live_provided and rec is not None:
        build_imgs = [
            i for i in PORTAL_IMAGES if ev["fingerprints"][i] != rec["images"][i]["fingerprint"]
        ]

    if rec is None:
        settings = {"status": "unverified", "added": [], "removed": [], "changed": []}
    else:
        cur_s, old_s = ev["settings_hashes"], rec["settings_hashes"]
        added = sorted(set(cur_s) - set(old_s))
        removed = sorted(set(old_s) - set(cur_s))
        mod = sorted(k for k in (set(cur_s) & set(old_s)) if cur_s[k] != old_s[k])
        settings = {
            "status": "changed" if (added or removed or mod) else "unchanged",
            "added": added,
            "removed": removed,
            "changed": mod,
        }

    missing_ops: list[str] = []
    conflicts: list[str] = []
    spanner_mm: list[str] = []
    if live_provided:
        try:
            ops, missing_ops = portal_plan.read_portal_ops(live)
        except TypeError as exc:
            ops, conflicts = {}, [str(exc)]
        if not ops.get("EXISTING_QUEUE") and "queue_name" not in missing_ops:
            missing_ops.append("queue_name")
        if not ops.get("CURRENT_REV") and "mcp_catalog_revision" not in missing_ops:
            missing_ops.append("mcp_catalog_revision")
        for tkey, okey in (("instance", "spanner_instance"), ("database", "spanner_database")):
            ok_v, lv = deploy_plan.tf_out_value(live, okey)
            tv = _opt_str(target, tkey)
            if tv and ok_v and isinstance(lv, str) and lv and tv != lv:
                spanner_mm.append(okey)
        checks = (
            (
                "schedules_paused",
                _opt_bool(requested_ops, "schedules_paused")
                or _opt_bool(target, "caller_schedules_paused"),
                ops.get("CURRENT_PAUSED", "unknown"),
                True,
            ),
            (
                "intake_enabled",
                _opt_bool(requested_ops, "intake_enabled")
                or _opt_bool(target, "caller_intake_enabled"),
                ops.get("CURRENT_INTAKE", "unknown"),
                True,
            ),
            (
                "mcp_catalog_revision",
                _opt_str(requested_ops, "catalog_revision")
                or _opt_str(target, "caller_catalog_revision"),
                ops.get("CURRENT_REV", ""),
                False,
            ),
            (
                "work_queue_name",
                _opt_str(requested_ops, "queue_name") or _opt_str(target, "caller_work_queue_name"),
                ops.get("EXISTING_QUEUE", ""),
                False,
            ),
        )
        for label, req_v, cur_v, show_vals in checks:
            if req_v is not None and cur_v not in ("", "unknown") and req_v != cur_v:
                conflicts.append(
                    f"requested {label} ({req_v}) differs from live ({cur_v})"
                    if show_vals
                    else f"requested {label} differs from live output"
                )

    marker_blocking = catalog_marker_state in _BLOCKING_MARKERS
    reasons: list[str] = []

    def _add(msg: str | None) -> None:
        if msg and msg not in reasons:
            reasons.append(msg)

    if not live_provided:
        _add("live Terraform outputs were not provided; cannot verify live match")
    for r in ev["reasons"]:
        if not live_provided and str(r).startswith("live Terraform output "):
            continue
        _add(str(r))
    for grp in changed_ni:
        _add(_NON_IMAGE_REASONS.get(grp))
    if marker_blocking:
        _add(f"pending/interrupted MCP catalog refresh marker (status={catalog_marker_state})")
    if live_provided and rec is not None and live and missing_ops:
        _add(f"live outputs missing operational key(s): {', '.join(missing_ops)}")
    if spanner_mm:
        _add(f"target mismatch with live output(s): {', '.join(spanner_mm)}")
    for c in conflicts:
        _add(c)
    if live_provided and not live and rec is not None:
        _add("live Terraform outputs are empty while a local baseline exists")

    if not live_provided:
        state, eligible, action = (
            "unverified",
            False,
            ("bootstrap" if b_status == "missing" else "full"),
        )
    elif not live and b_status == "missing":
        state, eligible, action = "uninitialized", False, "bootstrap"
    elif b_status in _INVALID_BASELINES:
        state, eligible, action = "unverified", False, "full"
    elif b_status == "live_mismatch" or spanner_mm:
        state, eligible, action = "drift", False, "full"
    elif (
        b_status == "non_image_changed"
        or changed_ni
        or changed_set
        or marker_blocking
        or missing_ops
        or conflicts
    ):
        state, eligible, action = "non_image_changed", False, "full"
    elif build_imgs:
        state, eligible, action = "image_only_changed", True, "incremental"
    else:
        state, eligible, action = "match", True, "none"

    expected = (
        {i: str(rec["images"][i]["digest"]) for i in PORTAL_IMAGES}
        if (state == "match" and rec is not None)
        else None
    )
    return {
        "ok": True,
        "source": source,
        "ref": ref,
        "ref_sha": ref_sha,
        "state": state,
        "baseline_status": b_status,
        "eligible_incremental": eligible,
        "recommended_action": action,
        "reset_recommended": "schema" in changed_ni or bool(spanner_mm),
        "build_images": build_imgs,
        "reuse_images": dict(ev["reuse"]) if eligible else {},
        "mismatched_live_images": mismatched,
        "changed_non_image": changed_ni,
        "settings": settings,
        "expected_images": expected,
        "reasons": reasons,
        "input_warnings": list(ev["input_warnings"]),
        "record_path": str(rec_path),
    }


def verify_main_inputs(
    target: Mapping[str, Any],
    live_outputs: Mapping[str, Any] | None,
    *,
    settings_file: str | Path,
    catalog_marker_state: str,
    ref: str = "origin/main",
    local_main_ref: str = "main",
) -> dict[str, Any]:
    """Strictly verify ``ref`` against baseline, live outputs, and clean ``HEAD == ref``."""
    repo_root, _, _ = _resolve_scope(target)
    head_sha = _git_sha(repo_root, "HEAD")
    ref_sha = _git_sha(repo_root, ref)
    head_matches = bool(head_sha and ref_sha and head_sha == ref_sha)
    dirty_files = _git_dirty_files(repo_root) if head_sha else []
    dirty = bool(dirty_files)

    lm_ahead: int | None = None
    lm_behind: int | None = None
    if ref_sha and _git_sha(repo_root, local_main_ref):
        ab = _git(repo_root, ["rev-list", "--left-right", "--count", f"{ref}...{local_main_ref}"])
        parts = ab.stdout.strip().split() if ab.returncode == 0 else []
        if len(parts) == 2 and all(p.isdigit() for p in parts):
            lm_behind, lm_ahead = int(parts[0]), int(parts[1])

    reasons: list[str] = []
    cmp_res: dict[str, Any] | None = None
    if not head_sha:
        reasons.append("HEAD commit could not be resolved")
    if not ref_sha:
        reasons.append(f"git ref {ref!r} not found locally (run 'git fetch origin' first)")
    else:
        try:
            cmp_res = compare_inputs(
                target,
                live_outputs,
                settings_file=settings_file,
                catalog_marker_state=catalog_marker_state,
                ref=ref,
            )
        except InputError as exc:
            reasons.append(f"failed to evaluate {ref}: {exc}")
        else:
            if cmp_res["state"] != "match":
                reasons.extend(cmp_res["reasons"])

    ref_matches = bool(cmp_res and cmp_res["state"] == "match")
    if dirty:
        reasons.append(f"working tree has {len(dirty_files)} uncommitted file(s)")
    if head_sha and ref_sha and not head_matches:
        reasons.append(f"HEAD ({head_sha[:12]}) does not match {ref} ({ref_sha[:12]})")

    ok = bool(head_sha and ref_sha and head_matches and not dirty and ref_matches and not reasons)
    return {
        "ok": ok,
        "ref": ref,
        "ref_sha": ref_sha,
        "head_sha": head_sha,
        "head_matches_ref": head_matches,
        "dirty": dirty,
        "dirty_files": dirty_files,
        "local_main_ahead": lm_ahead,
        "local_main_behind": lm_behind,
        "ref_matches_baseline": ref_matches,
        "expected_images": cmp_res["expected_images"] if ref_matches and cmp_res else None,
        "reasons": reasons,
        "compare": cmp_res,
    }
