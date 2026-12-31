"""Read-only target, ownership, backend, and live-resource verifier (M15.2).

Inspects a privately designated, isolated Cloud Support Portal stack without
mutating local state, GCS backend objects, Terraform state, or GCP resources.
Reuses ``infra/deploy_plan.py`` and ``demo/infra/portal_plan.py`` (one-way
``demo -> infra`` dependency) without clobbering ``sys.modules``.
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import importlib.util
import json
import os
import re
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 1
DEFAULT_REGION = "europe-west1"
DEFAULT_AR_REPO = "retcon"
DEFAULT_PORTAL_STATE_PREFIX = "retcon/support-portal"
PORTAL_TF_ROOT = "demo/infra/terraform/live/support-portal"
PORTAL_MANIFEST_REL = "demo/infra/support-portal.example.yaml"
FORBIDDEN_PREFIXES = ("retcon/build", "retcon/runtime", DEFAULT_PORTAL_STATE_PREFIX)
REQUIRED_LABELS = {"managed_by": "terraform", "component": "retcon-support-portal"}

_NAME_PREFIX_RE = re.compile(r"^[a-z][a-z0-9-]{1,14}$")
_DATABASE_RE = re.compile(r"^[a-z][a-z0-9-]{0,28}[a-z0-9]$")
_NOT_FOUND_RE = re.compile(
    r"not[_ ]found|cannot find|could not find|matched no objects|does not exist|404",
    re.IGNORECASE,
)
_MAX_EMPTY_TFSTATE_READ = 4097
_GCLOUD_TIMEOUT = 30.0
_TF_TIMEOUT = 120.0
_MAX_WORKERS = 8

# (service_key, name_suffix, image_key, sa_suffix, tf_address)
PORTAL_SERVICES: tuple[tuple[str, str, str, str, str], ...] = (
    (
        "coordinator",
        "coordinator",
        "controlplane",
        "coordinator",
        "module.retcon.google_cloud_run_v2_service.coordinator",
    ),
    (
        "dashboard",
        "dashboard",
        "dashboard",
        "dashboard",
        "module.retcon.google_cloud_run_v2_service.dashboard",
    ),
    ("mcp", "mcp", "mcp", "mcp", "module.retcon.google_cloud_run_v2_service.mcp"),
    (
        "controller",
        "controller",
        "portal-backend",
        "controller",
        "google_cloud_run_v2_service.controller",
    ),
    ("worker", "worker", "portal-backend", "worker", "google_cloud_run_v2_service.worker"),
    ("web", "web", "portal-web", "web", "google_cloud_run_v2_service.web"),
)
_URL_OUTPUTS = {
    "coordinator": "coordinator_url",
    "dashboard": "dashboard_url",
    "mcp": "mcp_url",
    "controller": "controller_url",
    "worker": "worker_url",
    "web": "portal_web_url",
}
_IAP_SERVICES = frozenset({"dashboard", "web"})
_UNVERIFIED_CODES = frozenset(
    {
        "backend_error",
        "backend_locked",
        "catalog_check_error",
        "catalog_registry_error",
        "database_describe_error",
        "database_meta_error",
        "guard_job_describe_error",
        "queue_describe_error",
        "revision_describe_error",
        "scheduler_describe_error",
        "service_describe_error",
        "terraform_outputs_error",
        "terraform_plan_drift_error",
        "terraform_state_error",
    }
)


def _load_sibling(path: Path, prefix: str) -> Any:
    target = path.resolve()
    if not target.is_file():
        raise RuntimeError(f"Required helper missing: {target}")
    for mod in list(sys.modules.values()):
        mf = getattr(mod, "__file__", None)
        if mf is not None:
            try:
                if Path(mf).resolve() == target:
                    return mod
            except OSError:
                continue
    name = f"_{prefix}_{hashlib.sha256(str(target).encode()).hexdigest()[:16]}"
    spec = importlib.util.spec_from_file_location(name, target)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load helper: {target}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    try:
        spec.loader.exec_module(mod)
    except BaseException:
        sys.modules.pop(name, None)
        raise
    return mod


_HERE = Path(__file__).resolve()
_DEFAULT_REPO_ROOT = _HERE.parents[2]
deploy_plan = _load_sibling(_DEFAULT_REPO_ROOT / "infra" / "deploy_plan.py", "retcon_deploy_plan")
portal_plan = _load_sibling(_HERE.parent / "portal_plan.py", "retcon_portal_plan")
PORTAL_STACK: str = portal_plan.PORTAL_STACK
PORTAL_IMAGE_SPECS: tuple[tuple[str, str, str], ...] = portal_plan.PORTAL_IMAGE_SPECS


@dataclass(frozen=True)
class CmdResult:
    returncode: int
    stdout: str
    stderr: str
    truncated: bool = False
    error: str | None = None


CmdRunner = Callable[..., CmdResult]


def default_runner(
    argv: Sequence[str],
    *,
    env: Mapping[str, str] | None = None,
    cwd: str | Path | None = None,
    timeout: float = _GCLOUD_TIMEOUT,
    max_stdout_bytes: int | None = None,
) -> CmdResult:
    run_env = dict(os.environ) if env is None else dict(env)
    cwd_s = str(cwd) if cwd is not None else None
    try:
        if max_stdout_bytes is None:
            proc = subprocess.run(
                list(argv),
                env=run_env,
                cwd=cwd_s,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
            return CmdResult(proc.returncode, proc.stdout, proc.stderr)
        with subprocess.Popen(
            list(argv), env=run_env, cwd=cwd_s, stdout=subprocess.PIPE, stderr=subprocess.PIPE
        ) as child:
            assert child.stdout is not None and child.stderr is not None
            raw = child.stdout.read(max_stdout_bytes)
            truncated = len(raw) >= max_stdout_bytes
            if truncated:
                child.stdout.close()
                child.kill()
                try:
                    _, err_b = child.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    err_b = b""
                return CmdResult(
                    child.returncode or 0,
                    raw.decode("utf-8", "replace"),
                    err_b.decode("utf-8", "replace"),
                    True,
                )
            _, err_b = child.communicate(timeout=timeout)
            return CmdResult(
                child.returncode,
                raw.decode("utf-8", "replace"),
                err_b.decode("utf-8", "replace"),
                False,
            )
    except FileNotFoundError as exc:
        return CmdResult(127, "", str(exc), error=f"command not found: {argv[0]}")
    except subprocess.TimeoutExpired:
        return CmdResult(124, "", "", error=f"command timed out after {timeout:.0f}s: {argv[0]}")
    except OSError as exc:
        return CmdResult(1, "", str(exc), error=f"failed to run {argv[0]}: {exc}")


@dataclass(frozen=True)
class Target:
    stack: str
    project: str
    instance: str
    database: str
    region: str
    name_prefix: str
    tfstate_bucket: str
    tfstate_prefix: str
    ar_repo: str
    state_dir: str
    ownership_file: str
    repo_root: str
    invoker_email: str = ""
    enable_iap: bool | None = None
    caller_work_queue_name: str | None = None
    caller_schedules_paused: bool | None = None


def _issue(code: str, component: str, severity: str, message: str) -> dict[str, str]:
    return {"code": code, "component": component, "severity": severity, "message": message}


def _as_bool(val: Any) -> bool | None:
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        low = val.strip().lower()
        if low in ("true", "false"):
            return low == "true"
    return None


def _normalize_target(raw: Mapping[str, Any]) -> tuple[Target, str | None]:
    if not isinstance(raw, Mapping):
        raise TypeError("target must be a mapping")
    repo_root = os.path.abspath(str(raw.get("repo_root") or _DEFAULT_REPO_ROOT))
    stack = str(raw.get("stack") or PORTAL_STACK)
    project = str(raw.get("project") or "")
    instance = str(raw.get("instance") or "")
    database = str(raw.get("database") or "")
    region = str(raw.get("region") or DEFAULT_REGION)
    name_prefix = str(raw.get("name_prefix") or "")
    bucket = str(raw.get("tfstate_bucket") or (f"{project}-retcon-tfstate" if project else ""))
    prefix = str(raw.get("tfstate_prefix") or "")
    ar_repo = str(raw.get("ar_repo") or DEFAULT_AR_REPO)
    state_dir = os.path.abspath(
        str(raw.get("state_dir") or os.path.join(repo_root, ".retcon", "deploy-state"))
    )
    own_raw = raw.get("ownership_file")
    ownership_file = os.path.abspath(str(own_raw)) if own_raw else ""
    invoker = str(raw.get("invoker_email") or "")
    q_raw = raw.get("caller_work_queue_name")
    queue = str(q_raw) if isinstance(q_raw, str) and q_raw else None
    err: str | None = None
    backend_raw = raw.get("backend")
    if backend_raw is not None:
        exp_be = f"gs://{bucket}/{prefix}".rstrip("/")
        if not isinstance(backend_raw, str) or backend_raw.rstrip("/") != exp_be:
            err = f"backend {backend_raw!r} does not match gs://{bucket}/{prefix}."
    if err is None and stack != PORTAL_STACK:
        err = f"stack must be {PORTAL_STACK!r}, got {stack!r}."
    if err is None and not all((project, instance, database, name_prefix, bucket, prefix)):
        err = "missing required target field(s)."
    if err is None and not _NAME_PREFIX_RE.fullmatch(name_prefix):
        err = f"name_prefix {name_prefix!r} must match {_NAME_PREFIX_RE.pattern}."
    if err is None and not _DATABASE_RE.fullmatch(database):
        err = f"database {database!r} must match {_DATABASE_RE.pattern}."
    if err is None and q_raw is not None and not isinstance(q_raw, str):
        err = "caller_work_queue_name must be a string or null."
    return Target(
        stack,
        project,
        instance,
        database,
        region,
        name_prefix,
        bucket,
        prefix,
        ar_repo,
        state_dir,
        ownership_file,
        repo_root,
        invoker,
        _as_bool(raw.get("enable_iap")),
        queue,
        _as_bool(raw.get("caller_schedules_paused")),
    ), err


def _tf_data_dir(t: Target) -> str:
    d = hashlib.sha256(
        f"{t.tfstate_bucket}:{PORTAL_STACK}:{t.tfstate_prefix}".encode()
    ).hexdigest()[:12]
    return os.path.join(t.state_dir, "tfdata", f"{PORTAL_STACK}-{d}")


def _cmd_err(res: CmdResult) -> str:
    if res.error:
        return res.error
    lines = [ln.strip() for ln in res.stderr.splitlines() if ln.strip()]
    tail = lines[-1][:300] if lines else ""
    return f"exit {res.returncode}: {tail}" if tail else f"exit {res.returncode}"


def _is_not_found(res: CmdResult) -> bool:
    return (
        res.error is None
        and res.returncode != 0
        and not res.stdout.strip()
        and bool(_NOT_FOUND_RE.search(res.stderr))
    )


def _check_tf_var_conflicts(t: Target, environ: Mapping[str, str]) -> list[dict[str, str]]:
    pairs = (
        ("TF_VAR_project_id", t.project),
        ("TF_VAR_region", t.region),
        ("TF_VAR_name_prefix", t.name_prefix),
        ("TF_VAR_spanner_instance", t.instance),
        ("TF_VAR_spanner_database", t.database),
    )
    return [
        _issue(
            "tf_var_conflict",
            "target",
            "error",
            f"conflicting {k} in environment does not match target.",
        )
        for k, v in pairs
        if k in environ and environ[k] != v
    ]


def _verify_ownership(
    t: Target,
    expect_statuses: set[str],
    *,
    queue_name: str | None = None,
    allow_partial_extras: bool = False,
    outputs: Mapping[str, Any] | None = None,
    scope_error: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    def fail(
        state: str, msg: str, path: str = "", rec: Mapping[str, Any] | None = None
    ) -> tuple[dict[str, Any], dict[str, Any] | None]:
        return {
            "ok": False,
            "state": state,
            "record_status": rec["status"] if rec else None,
            "path": path or t.ownership_file,
            "error": msg,
        }, dict(rec) if rec else None

    if scope_error:
        return fail("invalid", scope_error)
    dbs_json = json.dumps(
        [{"id": t.database, "project": t.project, "instance": t.instance, "database": t.database}],
        separators=(",", ":"),
    )
    extras_json = json.dumps(
        {"queue_name": queue_name} if queue_name else {}, separators=(",", ":")
    )
    ns = argparse.Namespace(
        stack=t.stack,
        project=t.project,
        instance=t.instance,
        region=t.region,
        root=PORTAL_TF_ROOT,
        bucket=t.tfstate_bucket,
        state_prefix=t.tfstate_prefix,
        name_prefix=t.name_prefix,
        databases_json=dbs_json,
        extras_json=extras_json,
        forbid_prefix=list(FORBIDDEN_PREFIXES),
        forbid_name_prefix=["portal"],
        forbid_database=["support-portal"],
    )
    try:
        scope = dict(deploy_plan._resolve_ownership_scope(ns))
        rec_path = deploy_plan.ownership_record_path(
            t.state_dir, scope["stack"], scope["bucket"], scope["state_prefix"], t.ownership_file
        )
    except (ValueError, TypeError) as exc:
        return fail("invalid", str(exc))
    ps = str(rec_path)
    try:
        record = deploy_plan._read_ownership_file(rec_path, allow_missing=True)
    except (ValueError, TypeError) as exc:
        return fail("corrupt", str(exc), ps)
    try:
        deploy_plan._scan_sibling_collisions(
            deploy_plan._ownership_dir(t.state_dir),
            bucket=scope["bucket"],
            state_prefix=scope["state_prefix"],
            project=scope["project"],
            region=scope["region"],
            name_prefix=scope["name_prefix"],
            databases=scope["databases"],
            skip_path=rec_path if record is not None else None,
        )
    except (ValueError, TypeError) as exc:
        msg = str(exc)
        return fail("mismatch" if "collision" in msg.lower() else "corrupt", msg, ps, record)
    if record is None:
        return fail("missing", f"ownership record not found: {ps}", ps)
    if record["status"] not in expect_statuses:
        return fail(
            "mismatch",
            f"ownership status {record['status']!r} not in {sorted(expect_statuses)}.",
            ps,
            record,
        )
    for f in (
        "stack",
        "project",
        "instance",
        "region",
        "root",
        "bucket",
        "state_prefix",
        "name_prefix",
        "databases",
    ):
        if record[f] != scope[f]:
            return fail(
                "mismatch",
                f"ownership mismatch on '{f}': expected {record[f]!r}, got {scope[f]!r}.",
                ps,
                record,
            )
    re_, ge_ = record["extras"], scope["extras"]
    if allow_partial_extras:
        for k, v in ge_.items():
            if k not in re_ or not deploy_plan._strict_val_eq(re_[k], v):
                return fail("mismatch", f"ownership mismatch on extras[{k!r}].", ps, record)
    elif set(re_) != set(ge_) or any(not deploy_plan._strict_val_eq(re_[k], ge_[k]) for k in re_):
        return fail(
            "mismatch",
            f"ownership mismatch on 'extras': expected {re_!r}, got {ge_!r}.",
            ps,
            record,
        )
    if outputs is not None:
        try:
            deploy_plan._verify_live_outputs(record, outputs)
        except (ValueError, TypeError) as exc:
            return fail("mismatch", str(exc), ps, record)
    return {
        "ok": True,
        "state": "verified",
        "record_status": record["status"],
        "path": ps,
        "error": None,
    }, record


def _read_catalog_marker(t: Target, current_rev: str = "") -> dict[str, Any]:
    path = portal_plan.catalog_marker_path(
        Path(t.state_dir),
        t.tfstate_bucket,
        t.tfstate_prefix,
        t.project,
        t.region,
        t.name_prefix,
        t.instance,
        t.database,
    )
    ps = str(path)
    if path.is_symlink() or path.parent.is_symlink():
        return {
            "exists": True,
            "corrupt": True,
            "status": "",
            "base_revision": "",
            "target_revision": "",
            "converged": False,
            "blocking": True,
            "path": ps,
        }
    if not path.exists():
        return {
            "exists": False,
            "corrupt": False,
            "status": "",
            "base_revision": "",
            "target_revision": "",
            "converged": False,
            "blocking": False,
            "path": ps,
        }
    try:
        if not path.is_file():
            raise ValueError("not a file")
        with os.fdopen(
            os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)), "r", encoding="utf-8"
        ) as fh:
            data = json.load(fh)
        st, br, tr = data.get("status"), data.get("base_revision"), data.get("target_revision")
        if (
            not isinstance(data, dict)
            or st not in ("applying", "pending")
            or not isinstance(br, str)
            or not isinstance(tr, str)
        ):
            raise ValueError("invalid marker")
    except (
        OSError,
        UnicodeDecodeError,
        ValueError,
        TypeError,
        AttributeError,
        json.JSONDecodeError,
    ):
        return {
            "exists": True,
            "corrupt": True,
            "status": "",
            "base_revision": "",
            "target_revision": "",
            "converged": False,
            "blocking": True,
            "path": ps,
        }
    conv = bool(st == "pending" and tr and current_rev and tr == current_rev)
    return {
        "exists": True,
        "corrupt": False,
        "status": st,
        "base_revision": br,
        "target_revision": tr,
        "converged": conv,
        "blocking": not conv,
        "path": ps,
    }


def _check_backend(t: Target, runner: CmdRunner, env: Mapping[str, str]) -> dict[str, Any]:
    bucket, prefix = t.tfstate_bucket, t.tfstate_prefix.rstrip("/")
    expected = f"gs://{bucket}/{prefix}/default.tfstate"
    out: dict[str, Any] = {
        "bucket": bucket,
        "prefix": prefix,
        "state": "unverified",
        "bucket_exists": None,
        "locked": False,
        "lock_objects": [],
        "objects": [],
        "extra_objects": [],
        "state_empty_initial": None,
        "error": None,
    }
    desc = runner(
        [
            "gcloud",
            "storage",
            "buckets",
            "describe",
            f"gs://{bucket}",
            f"--project={t.project}",
            "--quiet",
            "--format=value(name)",
        ],
        env=env,
        timeout=_GCLOUD_TIMEOUT,
    )
    if desc.returncode != 0:
        if _is_not_found(desc):
            out.update(bucket_exists=False, state="absent")
        else:
            out["error"] = f"failed to describe state bucket: {_cmd_err(desc)}"
        return out
    out["bucket_exists"] = True
    ls = runner(
        [
            "gcloud",
            "storage",
            "ls",
            f"gs://{bucket}/{prefix}/**",
            f"--project={t.project}",
            "--quiet",
        ],
        env=env,
        timeout=_GCLOUD_TIMEOUT,
    )
    if ls.returncode != 0:
        if _is_not_found(ls):
            out["state"] = "absent"
        else:
            out["error"] = f"failed to list state prefix: {_cmd_err(ls)}"
        return out
    objs = [ln.strip() for ln in ls.stdout.splitlines() if ln.strip()]
    out["objects"] = objs
    if not objs:
        out["state"] = "absent"
        return out
    locks = [o for o in objs if o.endswith(".tflock")]
    if locks:
        out.update(
            locked=True,
            lock_objects=locks,
            extra_objects=[o for o in objs if o != expected],
            state="locked",
        )
        return out
    if objs == [expected]:
        cat = runner(
            ["gcloud", "storage", "cat", expected, f"--project={t.project}", "--quiet"],
            env=env,
            timeout=_GCLOUD_TIMEOUT,
            max_stdout_bytes=_MAX_EMPTY_TFSTATE_READ,
        )
        raw = cat.stdout.encode()
        if cat.truncated or len(raw) >= _MAX_EMPTY_TFSTATE_READ:
            out.update(state_empty_initial=False, state="present")
        elif cat.returncode != 0:
            out["error"] = f"failed to read default.tfstate: {_cmd_err(cat)}"
        else:
            empty, _ = deploy_plan.is_empty_initial_tfstate(raw)
            out.update(
                state_empty_initial=bool(empty), state="empty_initial" if empty else "present"
            )
        return out
    out.update(extra_objects=[o for o in objs if o != expected], state="extra_objects")
    return out


def _tf_pointer_matches(tf_dir: str, bucket: str, prefix: str) -> bool:
    p = Path(tf_dir) / "terraform.tfstate"
    if not p.is_file() or p.is_symlink():
        return False
    try:
        be = (json.loads(p.read_text(encoding="utf-8")) or {}).get("backend") or {}
        cfg = be.get("config") or {}
        return (
            be.get("type") == "gcs"
            and cfg.get("bucket") == bucket
            and str(cfg.get("prefix") or "").rstrip("/") == prefix.rstrip("/")
        )
    except (OSError, AttributeError, json.JSONDecodeError):
        return False


def _tf_init(t: Target, tf_data: str, runner: CmdRunner, env: Mapping[str, str]) -> str | None:
    root = os.path.join(t.repo_root, PORTAL_TF_ROOT)
    Path(tf_data).mkdir(parents=True, exist_ok=True)
    res = runner(
        [
            "terraform",
            f"-chdir={root}",
            "init",
            "-reconfigure",
            "-input=false",
            "-no-color",
            f"-backend-config=bucket={t.tfstate_bucket}",
            f"-backend-config=prefix={t.tfstate_prefix}",
        ],
        env=env,
        timeout=_TF_TIMEOUT,
    )
    return None if res.returncode == 0 else f"terraform init failed: {_cmd_err(res)}"


def _tf_json(
    t: Target, tf_data: str, sub: Sequence[str], runner: CmdRunner, env: Mapping[str, str]
) -> tuple[dict[str, Any] | None, str | None]:
    root = os.path.join(t.repo_root, PORTAL_TF_ROOT)
    inited = False
    if not _tf_pointer_matches(tf_data, t.tfstate_bucket, t.tfstate_prefix):
        if err := _tf_init(t, tf_data, runner, env):
            return None, err
        inited = True
    res = runner(["terraform", f"-chdir={root}", *sub], env=env, timeout=_TF_TIMEOUT)
    if res.returncode != 0 and not inited:
        if err := _tf_init(t, tf_data, runner, env):
            return None, err
        res = runner(["terraform", f"-chdir={root}", *sub], env=env, timeout=_TF_TIMEOUT)
    if res.returncode != 0:
        return None, f"terraform {' '.join(sub)} failed: {_cmd_err(res)}"
    if not res.stdout.strip():
        return {}, None
    try:
        parsed = json.loads(res.stdout)
        return (
            (parsed, None)
            if isinstance(parsed, dict)
            else (None, f"terraform {' '.join(sub)} returned non-object JSON.")
        )
    except json.JSONDecodeError as exc:
        return None, f"terraform {' '.join(sub)} invalid JSON: {exc}"


def _validate_state(
    state: Mapping[str, Any], t: Target, record: Mapping[str, Any]
) -> tuple[dict[str, Any], dict[str, bool]]:
    rep: dict[str, Any] = {
        "checked": True,
        "ok": False,
        "resource_count": 0,
        "missing_addresses": [],
        "errors": [],
    }
    iap: dict[str, bool] = {}
    root_mod = (
        (state.get("values") or {}).get("root_module")
        if isinstance(state.get("values"), dict)
        else None
    )
    if not isinstance(root_mod, dict):
        rep["errors"].append("Terraform state JSON missing 'values.root_module'.")
        return rep, iap
    triples = {(d["project"], d["instance"], d["database"]) for d in record["databases"]}
    seen: set[str] = set()
    errs: list[str] = []

    def walk(mod: Mapping[str, Any]) -> None:
        for r in mod.get("resources") or ():
            if not isinstance(r, dict) or r.get("mode") != "managed":
                continue
            addr, rtype, rv = str(r.get("address") or ""), str(r.get("type") or ""), r.get("values")
            seen.add(addr)
            if not isinstance(rv, dict):
                errs.append(f"{addr or '<unnamed>'}: missing resource values.")
                continue
            errs.extend(
                deploy_plan._check_plan_resource_obj(addr, rtype, "state", rv, record, triples)
            )
            if addr == "module.retcon.google_cloud_run_v2_service.dashboard" and isinstance(
                rv.get("iap_enabled"), bool
            ):
                iap["dashboard"] = rv["iap_enabled"]
            elif addr == "google_cloud_run_v2_service.web" and isinstance(
                rv.get("iap_enabled"), bool
            ):
                iap["web"] = rv["iap_enabled"]
        for c in mod.get("child_modules") or ():
            if isinstance(c, dict):
                walk(c)

    walk(root_mod)
    expected = {a for _, _, _, _, a in PORTAL_SERVICES} | {
        f'module.retcon.google_cloud_run_v2_job.guard["{t.database}"]',
        "google_cloud_tasks_queue.work",
        "module.retcon.google_cloud_scheduler_job.resume",
        f'module.retcon.google_cloud_scheduler_job.guard["{t.database}"]',
        "google_cloud_scheduler_job.reconcile",
    }
    missing = sorted(expected - seen)
    if missing:
        errs.append(f"expected Terraform state resource(s) missing: {', '.join(missing)}")
    rep.update(resource_count=len(seen), missing_addresses=missing, errors=errs, ok=not errs)
    return rep, iap


def _build_plan_env(
    t: Target,
    base_env: Mapping[str, str],
    tf_data: str,
    live_imgs: Mapping[str, str],
    ops: Mapping[str, Any],
    queue: str,
) -> tuple[dict[str, str] | None, str | None]:
    if len(live_imgs) != len(PORTAL_IMAGE_SPECS):
        return None, "cannot run terraform plan without all five image outputs."
    invoker = t.invoker_email or str(base_env.get("RETCON_INVOKER_EMAIL") or "")
    if not invoker:
        return None, "cannot run terraform plan without invoker email (set RETCON_INVOKER_EMAIL)."
    if ops["intake_enabled"] is None or ops["schedules_paused"] is None:
        return (
            None,
            "cannot run terraform plan without intake_enabled and schedules_paused outputs.",
        )
    try:
        staff = str(base_env.get("PORTAL_STAFF_USERS") or invoker)
        oper = str(base_env.get("PORTAL_OPERATOR_USERS") or staff)
        sup = str(base_env.get("PORTAL_SUPERVISOR_EMAILS") or invoker)
        seed_imp = str(base_env.get("PORTAL_SEED_IMPERSONATE_SA") or "")
        seed_raw = base_env.get("PORTAL_SEED_INVOKERS", seed_imp or invoker)
        tf_vars = {
            "TF_VAR_project_id": t.project,
            "TF_VAR_region": t.region,
            "TF_VAR_spanner_instance": t.instance,
            "TF_VAR_spanner_database": t.database,
            "TF_VAR_name_prefix": t.name_prefix,
            "TF_VAR_enable_iap": (
                "true"
                if t.enable_iap is True
                else (
                    "false"
                    if t.enable_iap is False
                    else str(base_env.get("PORTAL_ENABLE_IAP") or "true")
                )
            ),
            "TF_VAR_allow_web_impersonation": str(
                base_env.get("PORTAL_ALLOW_WEB_IMPERSONATION") or "false"
            ),
            "TF_VAR_staff_iap_members": json.dumps(deploy_plan.normalize_principals_csv(staff)),
            "TF_VAR_operator_iap_members": json.dumps(deploy_plan.normalize_principals_csv(oper)),
            "TF_VAR_supervisor_emails": json.dumps(deploy_plan.normalize_emails_csv(sup)),
            "TF_VAR_extra_invokers": json.dumps(deploy_plan.normalize_principals_csv(invoker)),
            "TF_VAR_seed_invokers": json.dumps(deploy_plan.normalize_principals_csv(seed_raw)),
            "TF_VAR_mcp_catalog_revision": str(ops["mcp_catalog_revision"] or ""),
            "TF_VAR_intake_enabled": "true" if ops["intake_enabled"] else "false",
            "TF_VAR_schedules_paused": "true" if ops["schedules_paused"] else "false",
            "TF_VAR_work_queue_name": queue if queue != f"{t.name_prefix}-work" else "",
        }
        for name, _, key in PORTAL_IMAGE_SPECS:
            tf_vars[f"TF_VAR_{key}"] = live_imgs[name]
    except ValueError as exc:
        return None, f"invalid principal/email for terraform plan: {exc}"
    env = dict(base_env)
    env.update(tf_vars)
    env["CLOUDSDK_CORE_PROJECT"] = t.project
    env["TF_DATA_DIR"] = tf_data
    env["TF_IN_AUTOMATION"] = "1"
    return env, None


def _run_plan_drift(t: Target, plan_env: Mapping[str, str], runner: CmdRunner) -> dict[str, Any]:
    root = os.path.join(t.repo_root, PORTAL_TF_ROOT)
    res = runner(
        [
            "terraform",
            f"-chdir={root}",
            "plan",
            "-detailed-exitcode",
            "-input=false",
            "-lock=false",
            "-no-color",
        ],
        env=plan_env,
        timeout=_TF_TIMEOUT,
    )
    if res.returncode in (0, 2):
        return {
            "checked": True,
            "has_drift": res.returncode == 2,
            "exit_code": res.returncode,
            "error": None,
        }
    return {"checked": True, "has_drift": None, "exit_code": res.returncode, "error": _cmd_err(res)}


def _describe_json(
    argv: Sequence[str], t: Target, runner: CmdRunner, env: Mapping[str, str]
) -> tuple[dict[str, Any] | None, bool, str | None]:
    res = runner(
        [*argv, f"--project={t.project}", "--quiet", "--format=json"],
        env=env,
        timeout=_GCLOUD_TIMEOUT,
    )
    if res.returncode != 0:
        return (None, True, None) if _is_not_found(res) else (None, False, _cmd_err(res))
    try:
        parsed = json.loads(res.stdout)
        return (
            (parsed, False, None)
            if isinstance(parsed, dict)
            else (None, False, "non-object JSON from gcloud.")
        )
    except json.JSONDecodeError as exc:
        return None, False, f"invalid JSON from gcloud: {exc}"


def _env_map(container: Mapping[str, Any]) -> dict[str, str]:
    return {
        e["name"]: e["value"]
        for e in (container.get("env") or ())
        if isinstance(e, dict)
        and isinstance(e.get("name"), str)
        and isinstance(e.get("value"), str)
    }


def _ready_cond(status: Mapping[str, Any]) -> tuple[bool | None, str]:
    for c in status.get("conditions") or ():
        if isinstance(c, dict) and c.get("type") == "Ready":
            st = c.get("status")
            detail = f"{c.get('reason') or ''}: {c.get('message') or ''}".strip(": ")
            return (
                (True, detail)
                if st == "True"
                else (False, detail or f"Ready={st}")
                if st in ("False", "Unknown")
                else (None, detail)
            )
    return None, "no Ready condition"


def _check_service_env(
    key: str,
    em: Mapping[str, str],
    t: Target,
    *,
    rev: str,
    intake: bool | None,
    queue: str,
    urls: Mapping[str, str],
    exp_iap: bool | None,
) -> tuple[dict[str, Any], list[dict[str, str]]]:
    checks: dict[str, Any] = {}
    issues: list[dict[str, str]] = []
    pfx, proj, comp = t.name_prefix, t.project, f"service:{key}"

    def eq(name: str, expected: str) -> None:
        if not expected:
            return
        act = em.get(name)
        ok = act == expected
        checks[name] = {"ok": ok}
        if not ok:
            issues.append(
                _issue(
                    "service_env_drift", comp, "error", f"{key} env {name}={act!r} != {expected!r}."
                )
            )

    def check_iap() -> None:
        if exp_iap is True:
            ok = bool(em.get("RETCON_IAP_AUDIENCE")) and em.get("RETCON_IAP_DISABLED") != "true"
        elif exp_iap is False:
            ok = em.get("RETCON_IAP_DISABLED") == "true"
        else:
            return
        checks["iap_env"] = {"ok": ok}
        if not ok:
            issues.append(
                _issue(
                    "service_iap_env_drift",
                    comp,
                    "error",
                    f"{key} IAP env vars do not match enable_iap={exp_iap}.",
                )
            )

    if key == "coordinator":
        eq("RETCON_REGION", t.region)
        reg_ok, reg_err = False, "missing"
        if raw := em.get("RETCON_REGISTRY"):
            try:
                norm = deploy_plan.normalize_ownership_databases(json.loads(raw), proj)
                reg_ok = norm == [
                    {
                        "id": t.database,
                        "project": proj,
                        "instance": t.instance,
                        "database": t.database,
                    }
                ]
                reg_err = "" if reg_ok else "database list mismatch"
            except (json.JSONDecodeError, ValueError, TypeError) as exc:
                reg_err = str(exc)
        checks["RETCON_REGISTRY"] = {"ok": reg_ok}
        if not reg_ok:
            issues.append(
                _issue(
                    "service_env_drift",
                    comp,
                    "error",
                    f"coordinator RETCON_REGISTRY mismatch ({reg_err}).",
                )
            )
    elif key == "dashboard":
        eq("RETCON_COORDINATOR_AUTH", "oidc")
        eq("RETCON_COORDINATOR_URL", urls.get("coordinator", ""))
        check_iap()
    elif key == "mcp":
        eq("RETCON_SPANNER_PROJECT", proj)
        eq("RETCON_SPANNER_INSTANCE", t.instance)
        eq("RETCON_DATABASE", t.database)
        eq("RETCON_MCP_AUTH_MODE", "cloud-run")
        eq("RETCON_MCP_CATALOG_REVISION", rev)
    elif key == "controller":
        eq("RETCON_SPANNER_PROJECT", proj)
        eq("RETCON_SPANNER_INSTANCE", t.instance)
        eq("RETCON_DATABASE", t.database)
        eq("PORTAL_DATABASE_ID", t.database)
        eq("PORTAL_AUTH_MODE", "cloud-run")
        if intake is not None:
            eq("PORTAL_INTAKE_ENABLED", "true" if intake else "false")
        if queue:
            eq("PORTAL_TASKS_QUEUE", f"projects/{proj}/locations/{t.region}/queues/{queue}")
        eq("PORTAL_ALLOWED_WEB_SA", f"{pfx}-web@{proj}.iam.gserviceaccount.com")
        eq("PORTAL_ALLOWED_WORKER_SA", f"{pfx}-worker@{proj}.iam.gserviceaccount.com")
        eq("PORTAL_ALLOWED_SCHEDULER_SA", f"{pfx}-sched@{proj}.iam.gserviceaccount.com")
        eq("PORTAL_MCP_URL", urls.get("mcp", ""))
        eq("PORTAL_DASHBOARD_URL", urls.get("dashboard", ""))
    elif key == "worker":
        eq("GOOGLE_CLOUD_PROJECT", proj)
        eq("PORTAL_AUTH_MODE", "cloud-run")
        eq("PORTAL_ALLOWED_TASKS_SA", f"{pfx}-tasks@{proj}.iam.gserviceaccount.com")
        eq("PORTAL_CONTROLLER_URL", urls.get("controller", ""))
        eq("PORTAL_MCP_URL", urls.get("mcp", ""))
    elif key == "web":
        eq("RETCON_DATABASE_ID", t.database)
        eq("RETCON_COORDINATOR_AUTH", "oidc")
        eq("RETCON_CONTROLLER_URL", urls.get("controller", ""))
        eq("RETCON_DASHBOARD_URL", urls.get("dashboard", ""))
        check_iap()
    return checks, issues


def _inspect_service(
    key: str,
    name: str,
    img_key: str,
    exp_sa: str,
    exp_img: str,
    res: tuple[dict[str, Any] | None, bool, str | None],
    revs: Mapping[str, tuple[dict[str, Any] | None, bool, str | None]],
    t: Target,
    *,
    catalog_rev: str,
    intake: bool | None,
    queue: str,
    urls: Mapping[str, str],
    exp_iap: bool | None,
) -> tuple[dict[str, Any], list[dict[str, str]]]:
    comp = f"service:{key}"
    issues: list[dict[str, str]] = []
    rep: dict[str, Any] = {
        "name": name,
        "image_key": img_key,
        "exists": None,
        "ready": None,
        "labels_ok": None,
        "service_account": "",
        "url": "",
        "template_image": "",
        "expected_image": exp_img,
        "latest_created_revision": "",
        "latest_ready_revision": "",
        "traffic": [],
        "traffic_100_latest_ready": False,
        "serving_revisions": {},
        "image_match": False,
        "iap_enabled": None,
        "env_checks": {},
        "issues": issues,
        "error": res[2],
    }
    raw, nf, err = res
    if err is not None:
        issues.append(
            _issue("service_describe_error", comp, "error", f"cannot inspect {name}: {err}")
        )
        return rep, issues
    if nf or raw is None:
        rep["exists"] = False
        issues.append(
            _issue("service_missing", comp, "error", f"Cloud Run service {name} not found.")
        )
        return rep, issues

    rep["exists"] = True
    meta, spec, st = raw.get("metadata") or {}, raw.get("spec") or {}, raw.get("status") or {}
    ts = (spec.get("template") or {}).get("spec") or {}
    c0 = (
        (ts.get("containers") or [{}])[0]
        if isinstance(ts.get("containers"), list) and ts.get("containers")
        else {}
    )
    ready, rdetail = _ready_cond(st)
    rep["ready"] = ready
    if ready is not True:
        issues.append(
            _issue("service_not_ready", comp, "error", f"{name} is not Ready ({rdetail}).")
        )
    if (
        isinstance(meta.get("generation"), int)
        and isinstance(st.get("observedGeneration"), int)
        and meta["generation"] != st["observedGeneration"]
    ):
        issues.append(
            _issue(
                "service_reconciling", comp, "error", f"{name} generation != observedGeneration."
            )
        )
    labels = meta.get("labels") or {}
    rep["labels_ok"] = all(labels.get(k) == v for k, v in REQUIRED_LABELS.items())
    if not rep["labels_ok"]:
        issues.append(
            _issue("service_labels_drift", comp, "error", f"{name} labels missing/mismatched.")
        )
    sa = str(ts.get("serviceAccountName") or "")
    rep["service_account"] = sa
    if sa != exp_sa:
        issues.append(
            _issue("service_account_drift", comp, "error", f"{name} SA {sa!r} != {exp_sa!r}.")
        )
    rep["url"] = str(
        st.get("url")
        or ((st.get("address") or {}).get("url") if isinstance(st.get("address"), dict) else "")
        or ""
    )
    timg = str(c0.get("image") or "")
    rep["template_image"] = timg
    timg_ok = bool(exp_img) and timg == exp_img
    if exp_img and not timg_ok:
        issues.append(
            _issue(
                "service_template_image_mismatch",
                comp,
                "error",
                f"{name} template image != expected '{img_key}' digest.",
            )
        )
    lc, lr = (
        str(st.get("latestCreatedRevisionName") or ""),
        str(st.get("latestReadyRevisionName") or ""),
    )
    rep.update(latest_created_revision=lc, latest_ready_revision=lr)
    if lc and lr and lc != lr:
        issues.append(
            _issue(
                "service_latest_revision_not_ready",
                comp,
                "error",
                f"{name} latestCreated ({lc}) != latestReady ({lr}).",
            )
        )

    pct_sum, all_latest, serving = 0, bool(lr), []
    for tr in st.get("traffic") or ():
        if not isinstance(tr, dict):
            continue
        pct = tr.get("percent") if isinstance(tr.get("percent"), int) else 0
        rn = str(tr.get("revisionName") or (lr if tr.get("latestRevision") is True else ""))
        rep["traffic"].append({"revision": rn, "percent": pct})
        if pct > 0:
            pct_sum += pct
            all_latest = all_latest and rn == lr and bool(rn)
            if rn and rn not in serving:
                serving.append(rn)
    tr_ok = bool(lr) and pct_sum == 100 and all_latest
    rep["traffic_100_latest_ready"] = tr_ok
    if not tr_ok:
        issues.append(
            _issue(
                "service_traffic_drift",
                comp,
                "error",
                f"{name} does not route 100% traffic to latestReadyRevision ({lr or '<none>'}).",
            )
        )

    revs_ok, primary_env = bool(serving), None
    for rn in serving:
        rr, rnf, rerr = revs.get(rn, (None, False, "not fetched"))
        if rerr is not None or rnf or rr is None:
            revs_ok = False
            rep["serving_revisions"][rn] = {
                "ready": None if rerr else False,
                "image_match": False,
                "error": rerr or "not found",
            }
            issues.append(
                _issue(
                    "revision_describe_error" if rerr else "revision_missing",
                    comp,
                    "error",
                    f"revision {rn}: {rerr or 'not found'}.",
                )
            )
            continue
        rs, rst = rr.get("spec") or {}, rr.get("status") or {}
        rc0 = (
            (rs.get("containers") or [{}])[0]
            if isinstance(rs.get("containers"), list) and rs.get("containers")
            else {}
        )
        rready, rdet = _ready_cond(rst)
        rimg, rdig = str(rc0.get("image") or ""), str(rst.get("imageDigest") or "")
        rim = bool(exp_img) and rimg == exp_img
        if rim and rdig and exp_img and "@sha256:" in exp_img:
            ed, gd = exp_img.rsplit("@", 1)[1], rdig.rsplit("@", 1)[-1]
            if gd.startswith("sha256:") and gd != ed:
                rim = False
        rep["serving_revisions"][rn] = {
            "ready": rready,
            "image": rimg,
            "image_digest": rdig,
            "image_match": rim,
        }
        if rready is not True:
            revs_ok = False
            issues.append(
                _issue("revision_not_ready", comp, "error", f"revision {rn} not Ready ({rdet}).")
            )
        if exp_img and not rim:
            revs_ok = False
            issues.append(
                _issue(
                    "revision_image_mismatch",
                    comp,
                    "error",
                    f"revision {rn} image != expected '{img_key}' digest.",
                )
            )
        if rs.get("serviceAccountName") and rs["serviceAccountName"] != exp_sa:
            issues.append(
                _issue(
                    "revision_service_account_drift", comp, "error", f"revision {rn} SA mismatch."
                )
            )
        if rn == lr or primary_env is None:
            primary_env = _env_map(rc0)
    rep["image_match"] = bool(timg_ok and revs_ok and tr_ok)

    if key in _IAP_SERVICES:
        ann = meta.get("annotations") or {}
        iap_val = _as_bool(ann.get("run.googleapis.com/iap-enabled"))
        rep["iap_enabled"] = iap_val
        if exp_iap is not None and iap_val is not None and iap_val != exp_iap:
            issues.append(
                _issue(
                    "service_iap_drift",
                    comp,
                    "error",
                    f"{name} iap_enabled={iap_val} != {exp_iap}.",
                )
            )
        elif exp_iap is True and iap_val is None:
            issues.append(
                _issue(
                    "service_iap_annotation_absent",
                    comp,
                    "warning",
                    f"{name} omits iap-enabled annotation (verified via terraform plan).",
                )
            )
    checks, eissues = _check_service_env(
        key,
        primary_env if primary_env is not None else _env_map(c0),
        t,
        rev=catalog_rev,
        intake=intake,
        queue=queue,
        urls=urls,
        exp_iap=exp_iap if key in _IAP_SERVICES else None,
    )
    rep["env_checks"] = checks
    issues.extend(eissues)
    return rep, issues


def _inspect_guard(
    t: Target,
    exp_img: str,
    res: tuple[dict[str, Any] | None, bool, str | None],
    exec_res: tuple[dict[str, Any] | None, bool, str | None] | None,
    coord_url: str,
) -> tuple[dict[str, Any], list[dict[str, str]]]:
    name = f"{t.name_prefix}-guard-{t.database}"
    exp_sa = f"{t.name_prefix}-guard@{t.project}.iam.gserviceaccount.com"
    issues: list[dict[str, str]] = []
    rep: dict[str, Any] = {
        "name": name,
        "image_key": "controlplane",
        "exists": None,
        "ready": None,
        "labels_ok": None,
        "service_account": "",
        "template_image": "",
        "expected_image": exp_img,
        "image_match": False,
        "latest_execution": None,
        "executed_image": "",
        "executed_image_match": None,
        "issues": issues,
        "error": res[2],
    }
    raw, nf, err = res
    if err is not None:
        issues.append(
            _issue(
                "guard_job_describe_error", "guard_job", "error", f"cannot inspect {name}: {err}"
            )
        )
        return rep, issues
    if nf or raw is None:
        rep["exists"] = False
        issues.append(
            _issue("guard_job_missing", "guard_job", "error", f"guard job {name} not found.")
        )
        return rep, issues
    rep["exists"] = True
    meta, spec, st = raw.get("metadata") or {}, raw.get("spec") or {}, raw.get("status") or {}
    ts = (((spec.get("template") or {}).get("spec") or {}).get("template") or {}).get("spec") or {}
    c0 = (
        (ts.get("containers") or [{}])[0]
        if isinstance(ts.get("containers"), list) and ts.get("containers")
        else {}
    )
    ready, rdet = _ready_cond(st)
    rep["ready"] = ready
    if ready is not True:
        issues.append(
            _issue("guard_job_not_ready", "guard_job", "error", f"{name} not Ready ({rdet}).")
        )
    if (
        isinstance(meta.get("generation"), int)
        and isinstance(st.get("observedGeneration"), int)
        and meta["generation"] != st["observedGeneration"]
    ):
        issues.append(
            _issue(
                "guard_job_reconciling",
                "guard_job",
                "error",
                f"{name} generation != observedGeneration.",
            )
        )
    labels = meta.get("labels") or {}
    rep["labels_ok"] = all(labels.get(k) == v for k, v in REQUIRED_LABELS.items())
    if not rep["labels_ok"]:
        issues.append(
            _issue(
                "guard_job_labels_drift", "guard_job", "error", f"{name} labels missing/mismatched."
            )
        )
    sa = str(ts.get("serviceAccountName") or "")
    rep["service_account"] = sa
    if sa != exp_sa:
        issues.append(
            _issue("guard_job_sa_drift", "guard_job", "error", f"{name} SA {sa!r} != {exp_sa!r}.")
        )
    timg = str(c0.get("image") or "")
    rep.update(template_image=timg, image_match=bool(exp_img) and timg == exp_img)
    if exp_img and not rep["image_match"]:
        issues.append(
            _issue(
                "guard_job_image_mismatch",
                "guard_job",
                "error",
                f"{name} image != expected 'controlplane' digest.",
            )
        )
    em = _env_map(c0)
    for k, ev in (
        ("RETCON_SPANNER_PROJECT", t.project),
        ("RETCON_SPANNER_INSTANCE", t.instance),
        ("RETCON_DATABASE", t.database),
        ("RETCON_DATABASE_ID", t.database),
        ("RETCON_COORDINATOR_AUTH", "oidc"),
        ("RETCON_COORDINATOR_URL", coord_url),
    ):
        if ev and em.get(k) != ev:
            issues.append(
                _issue(
                    "guard_job_env_drift",
                    "guard_job",
                    "error",
                    f"guard env {k}={em.get(k)!r} != {ev!r}.",
                )
            )
    latest = st.get("latestCreatedExecution")
    if isinstance(latest, dict) and latest.get("name"):
        ename = str(latest["name"]).rsplit("/", 1)[-1]
        cs = str(latest.get("completionStatus") or "")
        rep["latest_execution"] = {"name": ename, "completion_status": cs}
        if cs == "EXECUTION_FAILED":
            issues.append(
                _issue(
                    "guard_execution_failed",
                    "guard_job",
                    "warning",
                    f"latest guard execution {ename} failed.",
                )
            )
        if exec_res is not None:
            er, enf, eerr = exec_res
            if eerr:
                issues.append(
                    _issue(
                        "guard_execution_describe_error",
                        "guard_job",
                        "warning",
                        f"guard execution {ename}: {eerr}",
                    )
                )
            elif not enf and isinstance(er, dict):
                ets = ((er.get("spec") or {}).get("template") or {}).get("spec") or {}
                ec0 = (
                    (ets.get("containers") or [{}])[0]
                    if isinstance(ets.get("containers"), list) and ets.get("containers")
                    else {}
                )
                eimg = str(ec0.get("image") or "")
                rep["executed_image"] = eimg
                if exp_img and eimg:
                    rep["executed_image_match"] = eimg == exp_img
                    if not rep["executed_image_match"]:
                        issues.append(
                            _issue(
                                "guard_execution_image_stale",
                                "guard_job",
                                "warning",
                                f"latest guard execution {ename} ran an earlier image.",
                            )
                        )
    return rep, issues


def _read_py_str_const(path: Path, name: str) -> str:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"missing regular file: {path}")
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in tree.body:
        targets = (
            node.targets
            if isinstance(node, ast.Assign)
            else ([node.target] if isinstance(node, ast.AnnAssign) else ())
        )
        if any(isinstance(tgt, ast.Name) and tgt.id == name for tgt in targets):
            if isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
                return node.value.value
            raise ValueError(f"constant {name!r} in {path} is not a string literal")
    raise ValueError(f"constant {name!r} not found in {path}")


def _expected_portal_meta(repo_root: str) -> tuple[dict[str, str] | None, str | None]:
    portal_dir = Path(repo_root) / "demo" / "src" / "retcon_demo" / "portal"
    try:
        return {
            "owner": _read_py_str_const(portal_dir / "bootstrap.py", "OWNER_VALUE"),
            "schema_version": _read_py_str_const(portal_dir / "bootstrap.py", "SCHEMA_VERSION"),
            "seed_version": _read_py_str_const(portal_dir / "catalog.py", "SEED_VERSION"),
        }, None
    except (OSError, SyntaxError, ValueError) as exc:
        return None, f"cannot read expected portal.Meta versions: {exc}"


def _inspect_database(
    t: Target,
    res: tuple[dict[str, Any] | None, bool, str | None],
    meta_res: tuple[dict[str, str] | None, bool, str | None] | None,
    *,
    intake: bool | None,
) -> tuple[dict[str, Any], list[dict[str, str]]]:
    issues: list[dict[str, str]] = []
    rep: dict[str, Any] = {
        "instance": t.instance,
        "name": t.database,
        "exists": None,
        "state": "",
        "meta_checked": meta_res is not None,
        "meta": {"owner": "", "schema_version": "", "seed_version": "", "intake_enabled": ""},
        "expected_meta": None,
        "meta_ok": None,
        "issues": issues,
        "error": res[2],
    }
    raw, nf, err = res
    if err is not None:
        issues.append(
            _issue(
                "database_describe_error",
                "database",
                "error",
                f"cannot inspect DB {t.database}: {err}",
            )
        )
        return rep, issues
    if nf or raw is None:
        rep["exists"] = False
        issues.append(
            _issue(
                "database_missing",
                "database",
                "error",
                f"Spanner DB {t.instance}/{t.database} not found.",
            )
        )
        return rep, issues
    rep.update(exists=True, state=str(raw.get("state") or ""))
    if rep["state"] != "READY":
        issues.append(
            _issue(
                "database_not_ready",
                "database",
                "error",
                f"Spanner DB state={rep['state']!r} != 'READY'.",
            )
        )
    if meta_res is not None:
        expected_meta, exp_err = _expected_portal_meta(t.repo_root)
        rep["expected_meta"] = expected_meta
        md, mnf, merr = meta_res
        if exp_err is not None:
            issues.append(_issue("database_meta_error", "database", "error", exp_err))
        elif merr is not None:
            issues.append(
                _issue(
                    "database_meta_error", "database", "error", f"cannot read portal.Meta: {merr}"
                )
            )
        elif mnf or md is None:
            rep["meta_ok"] = False
            issues.append(
                _issue(
                    "database_not_bootstrapped", "database", "error", "portal.Meta table not found."
                )
            )
        else:
            assert expected_meta is not None
            owner = md.get("owner", "")
            schema_ver = md.get("schema_version", "")
            seed = md.get("seed_version", "")
            db_in = md.get("intake_enabled", "")
            rep["meta"] = {
                "owner": owner,
                "schema_version": schema_ver,
                "seed_version": seed,
                "intake_enabled": db_in,
            }
            ok = True
            if owner != expected_meta["owner"]:
                ok = False
                issues.append(
                    _issue(
                        "database_owner_mismatch",
                        "database",
                        "error",
                        f"portal.Meta owner={owner!r} != {expected_meta['owner']!r}.",
                    )
                )
            if schema_ver != expected_meta["schema_version"]:
                ok = False
                issues.append(
                    _issue(
                        "database_schema_version_mismatch",
                        "database",
                        "error",
                        f"portal.Meta schema_version={schema_ver!r} != {expected_meta['schema_version']!r}.",
                    )
                )
            if not seed:
                ok = False
                issues.append(
                    _issue(
                        "database_not_seeded",
                        "database",
                        "error",
                        f"portal.Meta seed_version is empty (expected {expected_meta['seed_version']!r}).",
                    )
                )
            elif seed != expected_meta["seed_version"]:
                ok = False
                issues.append(
                    _issue(
                        "database_seed_version_mismatch",
                        "database",
                        "error",
                        f"portal.Meta seed_version={seed!r} != {expected_meta['seed_version']!r}.",
                    )
                )
            # portal-teardown.sh --pause flips TF intake_enabled=false without rewriting
            # portal.Meta (controller checks PORTAL_INTAKE_ENABLED first), so allow
            # 'true' or 'false' when paused while requiring 'true' when intake is enabled.
            if intake is True and db_in != "true":
                ok = False
                issues.append(
                    _issue(
                        "database_intake_drift",
                        "database",
                        "error",
                        f"portal.Meta intake_enabled={db_in!r} != 'true'.",
                    )
                )
            elif intake is False and db_in not in ("true", "false"):
                ok = False
                issues.append(
                    _issue(
                        "database_intake_drift",
                        "database",
                        "error",
                        f"portal.Meta intake_enabled={db_in!r} is not 'true' or 'false'.",
                    )
                )
            rep["meta_ok"] = ok
    return rep, issues


def _query_db_meta(
    t: Target, runner: CmdRunner, env: Mapping[str, str]
) -> tuple[dict[str, str] | None, bool, str | None]:
    sql = (
        "SELECT Key, Value FROM portal.Meta "
        "WHERE Key IN ('owner', 'schema_version', 'seed_version', 'intake_enabled')"
    )
    res = runner(
        [
            "gcloud",
            "spanner",
            "databases",
            "execute-sql",
            t.database,
            f"--instance={t.instance}",
            f"--project={t.project}",
            "--quiet",
            f"--sql={sql}",
            "--format=json",
        ],
        env=env,
        timeout=_GCLOUD_TIMEOUT,
    )
    if res.returncode != 0:
        return (None, True, None) if _is_not_found(res) else (None, False, _cmd_err(res))
    try:
        rows = (json.loads(res.stdout) or {}).get("rows") or []
        return (
            {
                r[0]: "" if r[1] is None else str(r[1])
                for r in rows
                if isinstance(r, list) and len(r) >= 2 and isinstance(r[0], str)
            },
            False,
            None,
        )
    except (json.JSONDecodeError, AttributeError) as exc:
        return None, False, f"invalid JSON from execute-sql: {exc}"


def _run_catalog_check(
    t: Target, live_rev: str, runner: CmdRunner, base_env: Mapping[str, str]
) -> tuple[dict[str, Any], list[dict[str, str]]]:
    rep: dict[str, Any] = {
        "checked": True,
        "registry_verified": False,
        "ok": False,
        "changed": None,
        "mcp_catalog_changed": None,
        "mcp_catalog_digest": "",
        "live_catalog_digest": "",
        "ddl_count": None,
        "metadata_change_count": None,
        "error": None,
    }
    manifest = os.path.join(t.repo_root, PORTAL_MANIFEST_REL)
    cp_dir = os.path.join(t.repo_root, "controlplane")
    env = dict(base_env)
    env.update(
        CLOUDSDK_CORE_PROJECT=t.project,
        RETCON_SPANNER_PROJECT=t.project,
        RETCON_SPANNER_INSTANCE=t.instance,
        RETCON_PORTAL_DATABASE=t.database,
    )
    # Validate resolved manifest target offline before running retcon apply (even dry-run).
    reg_res = runner(
        ["go", "run", "./cmd/retcon", "registry", "-f", manifest],
        env=env,
        cwd=cp_dir,
        timeout=_TF_TIMEOUT,
    )
    if reg_res.returncode != 0:
        rep["error"] = f"retcon registry failed: {_cmd_err(reg_res)}"
        return rep, [_issue("catalog_registry_error", "catalog", "error", rep["error"])]
    expected_reg = [
        {"id": PORTAL_STACK, "project": t.project, "instance": t.instance, "database": t.database}
    ]
    try:
        norm_reg = deploy_plan.normalize_ownership_databases(json.loads(reg_res.stdout), t.project)
    except (json.JSONDecodeError, ValueError, TypeError) as exc:
        rep["error"] = f"retcon registry returned invalid payload: {exc}"
        return rep, [_issue("catalog_manifest_target_mismatch", "catalog", "error", rep["error"])]
    if norm_reg != expected_reg:
        rep["error"] = (
            f"manifest registry resolved to {norm_reg!r}, expected {expected_reg!r}; "
            "refusing to run retcon apply --dry-run."
        )
        return rep, [_issue("catalog_manifest_target_mismatch", "catalog", "error", rep["error"])]
    rep["registry_verified"] = True

    res = runner(
        ["go", "run", "./cmd/retcon", "apply", "-f", manifest, "--dry-run", "--json"],
        env=env,
        cwd=cp_dir,
        timeout=_TF_TIMEOUT,
    )
    if res.returncode != 0:
        rep["error"] = f"retcon apply --dry-run failed: {_cmd_err(res)}"
        return rep, [_issue("catalog_check_error", "catalog", "error", rep["error"])]
    try:
        data = json.loads(res.stdout)
    except json.JSONDecodeError as exc:
        rep["error"] = f"retcon apply --dry-run invalid JSON: {exc}"
        return rep, [_issue("catalog_check_error", "catalog", "error", rep["error"])]
    if not (
        isinstance(data, dict)
        and data.get("mode") == "dry-run"
        and data.get("applied") is False
        and isinstance(data.get("changed"), bool)
        and isinstance(data.get("mcp_catalog_changed"), bool)
        and isinstance(data.get("mcp_catalog_digest"), str)
        and portal_plan._CATALOG_DIGEST_RE.fullmatch(data["mcp_catalog_digest"])
    ):
        rep["error"] = "invalid retcon apply --dry-run JSON payload."
        return rep, [_issue("catalog_check_error", "catalog", "error", rep["error"])]
    _, live_dig = portal_plan.parse_catalog_revision(live_rev)
    dig = data["mcp_catalog_digest"]
    rep.update(
        changed=data["changed"],
        mcp_catalog_changed=data["mcp_catalog_changed"],
        mcp_catalog_digest=dig,
        live_catalog_digest=live_dig,
        ddl_count=data.get("ddl_count"),
        metadata_change_count=data.get("metadata_change_count"),
    )
    issues: list[dict[str, str]] = []
    dbs = data.get("databases")
    if not (
        isinstance(dbs, list)
        and len(dbs) == 1
        and isinstance(dbs[0], dict)
        and dbs[0].get("id") == PORTAL_STACK
        and dbs[0].get("database") == t.database
    ):
        issues.append(
            _issue(
                "catalog_apply_target_mismatch",
                "catalog",
                "error",
                f"retcon apply --dry-run targeted unexpected database list: {dbs!r}.",
            )
        )
    if data["changed"]:
        issues.append(
            _issue(
                "catalog_changes_pending",
                "catalog",
                "error",
                f"retcon apply --dry-run reports pending changes (ddl={data.get('ddl_count')}, metadata={data.get('metadata_change_count')}).",
            )
        )
    if data["mcp_catalog_changed"]:
        issues.append(
            _issue(
                "mcp_catalog_changed",
                "catalog",
                "error",
                "MCP-visible catalog differs from manifest.",
            )
        )
    if not live_rev:
        issues.append(
            _issue(
                "mcp_catalog_digest_mismatch",
                "catalog",
                "error",
                f"live mcp_catalog_revision is empty (expected digest {dig!r}).",
            )
        )
    elif not live_dig:
        issues.append(
            _issue(
                "mcp_catalog_revision_invalid",
                "catalog",
                "error",
                f"live mcp_catalog_revision {live_rev!r} is malformed.",
            )
        )
    elif dig != live_dig:
        issues.append(
            _issue(
                "mcp_catalog_digest_mismatch",
                "catalog",
                "error",
                f"live mcp_catalog_revision digest {live_dig!r} != {dig!r}.",
            )
        )
    if isinstance(dbs, list) and len(dbs) == 1 and isinstance(dbs[0], dict):
        for w in dbs[0].get("warnings") or ():
            if isinstance(w, str) and w:
                issues.append(_issue("catalog_warning", "catalog", "warning", w))
    rep["ok"] = not any(i["severity"] == "error" for i in issues)
    return rep, issues


def _summary(rep: Mapping[str, Any]) -> list[str]:
    own = rep["ownership"]
    lines = [
        f"status: {rep['status']} (ok={str(rep['ok']).lower()})",
        f"ownership: {own['state']} (record_status={own['record_status'] or 'none'})",
        f"backend: {rep['backend']['state']}",
    ]
    svcs = rep.get("services") or {}
    if svcs:
        ok_n = sum(1 for s in svcs.values() if s.get("ready") and s.get("image_match"))
        lines.append(f"services: {ok_n}/{len(svcs)} ready with matching serving revision")
    for iss in rep["issues"]:
        lines.append(f"  [{iss['severity']}] {iss['component']}: {iss['message']}")
    return lines


def _make_report(
    cmd: str,
    status: str,
    ok: bool,
    own: dict[str, Any],
    be: dict[str, Any],
    cm: dict[str, Any],
    tf: dict[str, Any],
    issues: list[dict[str, str]],
    started: float,
    **extra: Any,
) -> dict[str, Any]:
    rep: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "command": cmd,
        "ok": ok,
        "status": status,
        "ownership": own,
        "backend": be,
        "catalog_marker": cm,
        "terraform": tf,
        "catalog_drift": extra.get("catalog_drift", {"checked": False, "ok": None, "error": None}),
        "services": extra.get("services", {}),
        "guard_job": extra.get("guard_job"),
        "schedulers": extra.get("schedulers", {}),
        "queue": extra.get("queue"),
        "database": extra.get("database"),
        "urls": extra.get("urls", {"portal_web_url": "", "dashboard_url": ""}),
        "issues": issues,
        "elapsed_seconds": round(time.monotonic() - started, 3),
    }
    rep["summary"] = _summary(rep)
    return rep


def _empty_tf(tf_data: str) -> dict[str, Any]:
    return {
        "checked": False,
        "outputs_ok": False,
        "missing_outputs": [],
        "tf_data_dir": tf_data,
        "images": {},
        "ops": {
            "mcp_catalog_revision": "",
            "intake_enabled": None,
            "schedules_paused": None,
            "queue_name": "",
            "spanner_instance": "",
            "spanner_database": "",
        },
        "state": {
            "checked": False,
            "ok": None,
            "resource_count": 0,
            "missing_addresses": [],
            "errors": [],
        },
        "plan_drift": {"checked": False, "has_drift": None, "exit_code": None, "error": None},
        "error": None,
    }


def verify_target(
    target: Mapping[str, Any],
    *,
    expect_statuses: set[str],
    allow_missing_ownership: bool = False,
    check_backend: bool = False,
    environ: Mapping[str, str] | None = None,
    runner: CmdRunner = default_runner,
) -> dict[str, Any]:
    """Run non-mutating ownership, conflict, catalog-marker, and optional GCS backend checks."""
    expected_set = set(expect_statuses)
    if not expected_set or expected_set - deploy_plan.OWNERSHIP_STATUSES:
        raise ValueError(f"invalid expect_statuses: {sorted(expected_set)!r}")
    started = time.monotonic()
    t, scope_err = _normalize_target(target)
    base_env = dict(os.environ if environ is None else environ)
    issues = _check_tf_var_conflicts(t, base_env)
    own, _ = _verify_ownership(
        t,
        set(expect_statuses),
        queue_name=t.caller_work_queue_name,
        allow_partial_extras=t.caller_work_queue_name is None,
        scope_error=scope_err,
    )
    if not own["ok"] and own["error"]:
        sev = "warning" if (own["state"] == "missing" and allow_missing_ownership) else "error"
        issues.append(_issue(f"ownership_{own['state']}", "ownership", sev, own["error"]))
    cm = _read_catalog_marker(t)
    if cm["blocking"]:
        issues.append(
            _issue(
                "catalog_marker_blocking",
                "catalog_marker",
                "warning",
                f"pending/corrupt catalog marker at {cm['path']}.",
            )
        )
    be: dict[str, Any] = {
        "bucket": t.tfstate_bucket,
        "prefix": t.tfstate_prefix.rstrip("/"),
        "state": "skipped",
        "bucket_exists": None,
        "locked": False,
        "error": None,
    }
    if check_backend and own["state"] != "invalid":
        be = _check_backend(t, runner, {**base_env, "CLOUDSDK_CORE_PROJECT": t.project})
        if be["state"] == "locked":
            issues.append(
                _issue(
                    "backend_locked",
                    "backend",
                    "error",
                    f"state prefix locked: {', '.join(be['lock_objects'])}.",
                )
            )
        elif be["state"] == "extra_objects":
            issues.append(
                _issue(
                    "backend_extra_objects",
                    "backend",
                    "error",
                    f"unexpected backend object(s): {', '.join(be['extra_objects'])}.",
                )
            )
        elif be["state"] == "unverified" and be["error"]:
            issues.append(_issue("backend_error", "backend", "error", be["error"]))

    if any(i["component"] == "target" for i in issues) or own["state"] in (
        "mismatch",
        "corrupt",
        "invalid",
    ):
        status, ok = "ownership_error", False
    elif own["state"] == "missing":
        if not allow_missing_ownership:
            status, ok = "ownership_error", False
        elif be["state"] in ("present", "extra_objects", "locked"):
            issues.append(
                _issue(
                    "unowned_backend_state",
                    "ownership",
                    "error",
                    "existing state object(s) found without an ownership record.",
                )
            )
            status, ok = "ownership_error", False
        else:
            status, ok = (
                ("uninitialized" if be["state"] in ("absent", "empty_initial") else "unverified"),
                False,
            )
    elif be["state"] in ("locked", "unverified"):
        status, ok = "unverified", False
    elif be["state"] == "extra_objects":
        status, ok = "ownership_error", False
    elif own["record_status"] == "reserved" and be["state"] == "present":
        issues.append(
            _issue(
                "reserved_nonempty_state",
                "ownership",
                "error",
                "reserved record but backend has non-empty state.",
            )
        )
        status, ok = "ownership_error", False
    else:
        status, ok = "verified", True
    return _make_report(
        "verify-target", status, ok, own, be, cm, _empty_tf(_tf_data_dir(t)), issues, started
    )


def inspect_live(
    target: Mapping[str, Any],
    *,
    expect_statuses: set[str],
    allow_missing_ownership: bool = False,
    check_catalog_drift: bool = True,
    check_db_meta: bool = True,
    check_plan_drift: bool = True,
    require_running: bool = False,
    environ: Mapping[str, str] | None = None,
    runner: CmdRunner = default_runner,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Run full read-only verification; returns ``(report, raw_tf_outputs)``."""
    started = time.monotonic()
    t, _ = _normalize_target(target)
    base_env = dict(os.environ if environ is None else environ)
    gc_env = {**base_env, "CLOUDSDK_CORE_PROJECT": t.project}
    base = verify_target(
        target,
        expect_statuses=expect_statuses,
        allow_missing_ownership=allow_missing_ownership,
        check_backend=True,
        environ=base_env,
        runner=runner,
    )
    own, be, cm = base["ownership"], base["backend"], base["catalog_marker"]
    tf_data = _tf_data_dir(t)
    tf = _empty_tf(tf_data)
    issues = [i for i in base["issues"] if i["code"] != "catalog_marker_blocking"]
    raw_out: dict[str, Any] = {}

    def done(st: str, ok: bool, **kw: Any) -> tuple[dict[str, Any], dict[str, Any]]:
        return _make_report("inspect-live", st, ok, own, be, cm, tf, issues, started, **kw), raw_out

    if base["status"] == "ownership_error":
        return done("ownership_error", False)
    if own["state"] == "missing":
        if be["state"] in ("absent", "empty_initial"):
            dr, dnf, derr = _describe_json(
                [
                    "gcloud",
                    "spanner",
                    "databases",
                    "describe",
                    t.database,
                    f"--instance={t.instance}",
                ],
                t,
                runner,
                gc_env,
            )
            if derr:
                issues.append(
                    _issue(
                        "database_describe_error",
                        "database",
                        "error",
                        f"cannot verify DB absence: {derr}",
                    )
                )
                return done("unverified", False)
            if not dnf and dr is not None:
                issues.append(
                    _issue(
                        "unowned_database_exists",
                        "ownership",
                        "error",
                        f"Spanner DB {t.instance}/{t.database} exists without an ownership record.",
                    )
                )
                return done("ownership_error", False)
            return done("uninitialized", False)
        return done("unverified", False)
    if be["state"] in ("locked", "unverified"):
        return done("unverified", False)
    if be["state"] == "extra_objects" or (
        own["record_status"] == "reserved" and be["state"] == "present"
    ):
        return done("ownership_error", False)
    if own["record_status"] == "reserved":
        return done("uninitialized", False)
    if own["record_status"] != "active":
        issues.append(
            _issue(
                "ownership_not_active",
                "ownership",
                "error",
                f"ownership status is {own['record_status']!r}; expected 'active'.",
            )
        )
        return done("ownership_error", False)
    if be["state"] in ("absent", "empty_initial"):
        issues.append(
            _issue(
                "active_missing_state",
                "backend",
                "error",
                f"ownership is 'active' but backend state is {be['state']!r}.",
            )
        )
        return done("drift", False)

    tf_env = {**gc_env, "TF_DATA_DIR": tf_data, "TF_IN_AUTOMATION": "1"}
    parsed_out, out_err = _tf_json(t, tf_data, ("output", "-json"), runner, tf_env)
    tf["checked"] = True
    if out_err or parsed_out is None:
        tf["error"] = out_err or "failed to read Terraform outputs"
        issues.append(_issue("terraform_outputs_error", "terraform", "error", tf["error"]))
        return done("unverified", False)
    raw_out = parsed_out

    parsed_st, st_err = _tf_json(t, tf_data, ("show", "-json"), runner, tf_env)
    if st_err or parsed_st is None:
        tf["state"]["errors"].append(st_err or "failed to read Terraform state")
        issues.append(
            _issue(
                "terraform_state_error",
                "terraform",
                "error",
                st_err or "failed to read Terraform state",
            )
        )

    try:
        ops_s, miss_ops = portal_plan.read_portal_ops(raw_out)
        live_imgs, miss_imgs = deploy_plan.inspect_live_images(
            raw_out, PORTAL_IMAGE_SPECS, require_all=False
        )
    except (ValueError, TypeError) as exc:
        tf["error"] = str(exc)
        issues.append(_issue("terraform_outputs_invalid", "terraform", "error", str(exc)))
        return done("drift", False)

    hsi, li = deploy_plan.tf_out_value(raw_out, "spanner_instance")
    hsd, ld = deploy_plan.tf_out_value(raw_out, "spanner_database")
    ops = {
        "mcp_catalog_revision": ops_s.get("CURRENT_REV", ""),
        "intake_enabled": _as_bool(ops_s.get("CURRENT_INTAKE")),
        "schedules_paused": _as_bool(ops_s.get("CURRENT_PAUSED")),
        "queue_name": ops_s.get("EXISTING_QUEUE", ""),
        "spanner_instance": li if hsi and isinstance(li, str) else "",
        "spanner_database": ld if hsd and isinstance(ld, str) else "",
    }
    missing = [*miss_ops, *(["queue_name"] if not ops["queue_name"] else []), *miss_imgs]
    tf.update(
        ops=ops,
        images=live_imgs,
        missing_outputs=missing,
        outputs_ok=not missing and bool(ops["mcp_catalog_revision"]),
    )
    if missing:
        issues.append(
            _issue(
                "terraform_missing_outputs",
                "terraform",
                "error",
                f"missing Terraform output(s): {', '.join(missing)}.",
            )
        )
    if not ops["mcp_catalog_revision"]:
        issues.append(
            _issue(
                "terraform_empty_catalog_revision",
                "terraform",
                "error",
                "mcp_catalog_revision output is empty.",
            )
        )
    elif not portal_plan.parse_catalog_revision(ops["mcp_catalog_revision"])[1]:
        issues.append(
            _issue(
                "terraform_invalid_catalog_revision",
                "terraform",
                "error",
                f"mcp_catalog_revision output {ops['mcp_catalog_revision']!r} is malformed.",
            )
        )
    for img, ref in live_imgs.items():
        if not deploy_plan.is_immutable_image_ref(ref) or (
            t.ar_repo
            and not ref.startswith(f"{t.region}-docker.pkg.dev/{t.project}/{t.ar_repo}/{img}@")
        ):
            issues.append(
                _issue(
                    "terraform_image_invalid",
                    "terraform",
                    "error",
                    f"output image for '{img}' is not an immutable digest in target repo.",
                )
            )

    cm = _read_catalog_marker(t, current_rev=ops["mcp_catalog_revision"])
    if cm["blocking"]:
        issues.append(
            _issue(
                "catalog_marker_blocking",
                "catalog_marker",
                "error",
                f"pending/corrupt catalog marker at {cm['path']}.",
            )
        )

    queue = t.caller_work_queue_name or ops["queue_name"] or f"{t.name_prefix}-work"
    own, record = _verify_ownership(
        t, set(expect_statuses), queue_name=queue, allow_partial_extras=False, outputs=raw_out
    )
    if not own["ok"] or record is None:
        issues.append(
            _issue(
                f"ownership_{own['state']}",
                "ownership",
                "error",
                own["error"] or "ownership mismatch with live outputs.",
            )
        )
        return done("ownership_error", False)

    state_iap: dict[str, bool] = {}
    if parsed_st is not None:
        tf["state"], state_iap = _validate_state(parsed_st, t, record)
        for emsg in tf["state"]["errors"]:
            issues.append(_issue("terraform_state_drift", "terraform", "error", emsg))

    tf_urls = {
        k: str(v)
        for k, ok_ in _URL_OUTPUTS.items()
        for hv, v in (deploy_plan.tf_out_value(raw_out, ok_),)
        if hv and isinstance(v, str) and v
    }
    guard_name = f"{t.name_prefix}-guard-{t.database}"
    sched_specs = (
        (
            "coordinator-resume",
            f"{t.name_prefix}-coordinator-resume",
            f"{tf_urls['coordinator'].rstrip('/')}/v1/resume" if tf_urls.get("coordinator") else "",
        ),
        (
            "guard",
            guard_name,
            f"https://run.googleapis.com/v2/projects/{t.project}/locations/{t.region}/jobs/{guard_name}:run",
        ),
        (
            "reconcile",
            f"{t.name_prefix}-reconcile",
            f"{tf_urls['controller'].rstrip('/')}/internal/reconcile"
            if tf_urls.get("controller")
            else "",
        ),
    )
    plan_env, plan_prep_err = (
        _build_plan_env(t, base_env, tf_data, live_imgs, ops, queue)
        if check_plan_drift
        else (None, None)
    )
    if plan_prep_err:
        tf["plan_drift"] = {
            "checked": True,
            "has_drift": None,
            "exit_code": None,
            "error": plan_prep_err,
        }
        issues.append(_issue("terraform_plan_drift_error", "terraform", "error", plan_prep_err))

    with ThreadPoolExecutor(max_workers=_MAX_WORKERS) as pool:
        sfuts = {
            k: pool.submit(
                _describe_json,
                [
                    "gcloud",
                    "run",
                    "services",
                    "describe",
                    f"{t.name_prefix}-{sf}",
                    f"--region={t.region}",
                ],
                t,
                runner,
                gc_env,
            )
            for k, sf, _, _, _ in PORTAL_SERVICES
        }
        gfut = pool.submit(
            _describe_json,
            ["gcloud", "run", "jobs", "describe", guard_name, f"--region={t.region}"],
            t,
            runner,
            gc_env,
        )
        scfuts = {
            k: pool.submit(
                _describe_json,
                ["gcloud", "scheduler", "jobs", "describe", n, f"--location={t.region}"],
                t,
                runner,
                gc_env,
            )
            for k, n, _ in sched_specs
        }
        qfut = pool.submit(
            _describe_json,
            ["gcloud", "tasks", "queues", "describe", queue, f"--location={t.region}"],
            t,
            runner,
            gc_env,
        )
        dfut = pool.submit(
            _describe_json,
            ["gcloud", "spanner", "databases", "describe", t.database, f"--instance={t.instance}"],
            t,
            runner,
            gc_env,
        )
        mfut = pool.submit(_query_db_meta, t, runner, gc_env) if check_db_meta else None
        cfut = (
            pool.submit(_run_catalog_check, t, ops["mcp_catalog_revision"], runner, base_env)
            if check_catalog_drift
            else None
        )
        pfut = pool.submit(_run_plan_drift, t, plan_env, runner) if plan_env is not None else None

        sres = {k: f.result() for k, f in sfuts.items()}
        gres = gfut.result()
        rnames = {
            str(
                tr.get("revisionName")
                or (
                    (raw.get("status") or {}).get("latestReadyRevisionName")
                    if tr.get("latestRevision") is True
                    else ""
                )
            )
            for raw, nf, err in sres.values()
            if not err and not nf and isinstance(raw, dict)
            for tr in ((raw.get("status") or {}).get("traffic") or ())
            if isinstance(tr, dict) and isinstance(tr.get("percent"), int) and tr["percent"] > 0
        } - {""}
        rfuts = {
            rn: pool.submit(
                _describe_json,
                ["gcloud", "run", "revisions", "describe", rn, f"--region={t.region}"],
                t,
                runner,
                gc_env,
            )
            for rn in sorted(rnames)
        }
        efut = None
        if not gres[2] and not gres[1] and isinstance(gres[0], dict):
            ename = str(
                (((gres[0].get("status") or {}).get("latestCreatedExecution") or {}).get("name"))
                or ""
            ).rsplit("/", 1)[-1]
            if ename:
                efut = pool.submit(
                    _describe_json,
                    [
                        "gcloud",
                        "run",
                        "jobs",
                        "executions",
                        "describe",
                        ename,
                        f"--region={t.region}",
                    ],
                    t,
                    runner,
                    gc_env,
                )
        rres = {rn: f.result() for rn, f in rfuts.items()}
        eres = efut.result() if efut else None
        scres = {k: f.result() for k, f in scfuts.items()}
        qres, dres = qfut.result(), dfut.result()
        mres = mfut.result() if mfut else None
        cres = cfut.result() if cfut else None
        pres = pfut.result() if pfut else None

    services: dict[str, Any] = {}
    for k, sf, ik, sa_sf, _ in PORTAL_SERVICES:
        eiap = t.enable_iap if t.enable_iap is not None else state_iap.get(k)
        srep, siss = _inspect_service(
            k,
            f"{t.name_prefix}-{sf}",
            ik,
            f"{t.name_prefix}-{sa_sf}@{t.project}.iam.gserviceaccount.com",
            live_imgs.get(ik, ""),
            sres[k],
            rres,
            t,
            catalog_rev=ops["mcp_catalog_revision"],
            intake=ops["intake_enabled"],
            queue=queue,
            urls=tf_urls,
            exp_iap=eiap if k in _IAP_SERVICES else None,
        )
        services[k] = srep
        issues.extend(siss)
    guard_out, giss = _inspect_guard(
        t, live_imgs.get("controlplane", ""), gres, eres, tf_urls.get("coordinator", "")
    )
    issues.extend(giss)

    exp_sched = (
        "PAUSED"
        if ops["schedules_paused"] is True
        else ("ENABLED" if ops["schedules_paused"] is False else "")
    )
    exp_q = (
        "PAUSED"
        if ops["schedules_paused"] is True
        else ("RUNNING" if ops["schedules_paused"] is False else "")
    )
    schedulers: dict[str, Any] = {}
    for k, n, euri in sched_specs:
        raw, nf, err = scres[k]
        siss = []
        rep = {
            "name": n,
            "exists": None if err else not nf,
            "state": "",
            "expected_state": exp_sched,
            "state_match": None,
            "target_uri": "",
            "uri_match": None,
            "error": err,
        }
        if err:
            siss.append(
                _issue(
                    "scheduler_describe_error",
                    f"scheduler:{k}",
                    "error",
                    f"cannot inspect {n}: {err}",
                )
            )
        elif nf or raw is None:
            siss.append(
                _issue("scheduler_missing", f"scheduler:{k}", "error", f"scheduler {n} not found.")
            )
        else:
            st_s = str(raw.get("state") or "")
            uri = str(((raw.get("httpTarget") or {}).get("uri")) or "")
            rep.update(
                state=st_s,
                state_match=(st_s == exp_sched) if exp_sched else None,
                target_uri=uri,
                uri_match=(uri == euri) if euri else None,
            )
            if exp_sched and st_s != exp_sched:
                siss.append(
                    _issue(
                        "scheduler_state_drift",
                        f"scheduler:{k}",
                        "error",
                        f"scheduler {n} state={st_s!r} != {exp_sched!r}.",
                    )
                )
            if euri and uri != euri:
                siss.append(
                    _issue(
                        "scheduler_uri_drift",
                        f"scheduler:{k}",
                        "error",
                        f"scheduler {n} target URI mismatch.",
                    )
                )
        schedulers[k] = rep
        issues.extend(siss)

    qraw, qnf, qerr = qres
    queue_out = {
        "name": queue,
        "exists": None if qerr else not qnf,
        "state": "",
        "expected_state": exp_q,
        "state_match": None,
        "error": qerr,
    }
    if qerr:
        issues.append(
            _issue(
                "queue_describe_error", "queue", "error", f"cannot inspect queue {queue}: {qerr}"
            )
        )
    elif qnf or qraw is None:
        issues.append(_issue("queue_missing", "queue", "error", f"queue {queue} not found."))
    else:
        qs = str(qraw.get("state") or "")
        queue_out.update(state=qs, state_match=(qs == exp_q) if exp_q else None)
        if exp_q and qs != exp_q:
            issues.append(
                _issue(
                    "queue_state_drift",
                    "queue",
                    "error",
                    f"queue {queue} state={qs!r} != {exp_q!r}.",
                )
            )

    db_out, diss = _inspect_database(
        t,
        dres,
        mres if (not dres[2] and not dres[1]) else None,
        intake=ops["intake_enabled"],
    )
    issues.extend(diss)

    cat_drift: dict[str, Any] = {"checked": False, "ok": None, "error": None}
    if cres is not None:
        cat_drift, ciss = cres
        issues.extend(ciss)
    if pres is not None:
        tf["plan_drift"] = pres
        if pres["error"]:
            issues.append(
                _issue(
                    "terraform_plan_drift_error",
                    "terraform",
                    "error",
                    f"terraform plan failed: {pres['error']}",
                )
            )
        elif pres["has_drift"]:
            issues.append(
                _issue(
                    "terraform_plan_drift",
                    "terraform",
                    "error",
                    "terraform plan detected intended-vs-actual configuration drift.",
                )
            )

    if require_running:
        if ops["intake_enabled"] is not True:
            issues.append(
                _issue(
                    "intake_not_enabled",
                    "runtime",
                    "error",
                    f"intake_enabled is {ops['intake_enabled']} (required: true).",
                )
            )
        if ops["schedules_paused"] is not False:
            issues.append(
                _issue(
                    "schedules_paused",
                    "runtime",
                    "error",
                    f"schedules_paused is {ops['schedules_paused']} (required: false).",
                )
            )

    urls = {
        "portal_web_url": tf_urls.get("web") or services.get("web", {}).get("url", ""),
        "dashboard_url": tf_urls.get("dashboard") or services.get("dashboard", {}).get("url", ""),
    }
    extra = {
        "catalog_drift": cat_drift,
        "services": services,
        "guard_job": guard_out,
        "schedulers": schedulers,
        "queue": queue_out,
        "database": db_out,
        "urls": urls,
    }
    errs = [i for i in issues if i["severity"] == "error"]
    if errs:
        return done(
            "drift" if any(i["code"] not in _UNVERIFIED_CODES for i in errs) else "unverified",
            False,
            **extra,
        )
    if ops["schedules_paused"] is True or ops["intake_enabled"] is False:
        return done("paused", True, **extra)
    return done("match", True, **extra)
