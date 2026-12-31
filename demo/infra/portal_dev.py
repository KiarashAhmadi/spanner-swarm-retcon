#!/usr/bin/env python3
"""Fast development-loop CLI for the persistent Cloud Support Portal stack (M15.2, D43).

Reads strictly ``<repo>/.env`` and ``<repo>/.retcon/dev-stack.env`` (no shell execution,
no default portal/runtime targets, no ambient ``gcloud`` project fallback), coordinates
updates with non-overridable ``fcntl.flock`` locks across backend, stack, and database
identities, calls ``portal_verify.py`` and ``portal_dev_inputs.py`` directly in-process,
and delegates rollouts to ``portal-deploy.sh`` without silent escalation to full deploys.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import errno
import fcntl
import hashlib
import importlib.util
import json
import os
import re
import socket
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
PORTAL_DEPLOY_SH = SCRIPT_DIR / "portal-deploy.sh"
PORTAL_STACK = "support-portal"
PORTAL_IMAGES = ("controlplane", "dashboard", "mcp", "portal-backend", "portal-web")
FORBIDDEN_PREFIXES = ("retcon/build", "retcon/runtime", "retcon/support-portal")
BASE_KEYS = frozenset(
    {
        "RETCON_SPANNER_PROJECT",
        "RETCON_SPANNER_INSTANCE",
        "RETCON_REGION",
        "RETCON_TFSTATE_BUCKET",
        "RETCON_AR_REPO",
        "RETCON_BUILD_BUCKET",
        "RETCON_BUILD_SA",
        "RETCON_INVOKER_EMAIL",
    }
)
PINNED_CALLER_KEYS = frozenset(
    {
        "RETCON_INVOKER_EMAIL",
        "RETCON_ALLOW_DELETIONS",
        "PORTAL_ENABLE_IAP",
        "PORTAL_ALLOW_WEB_IMPERSONATION",
        "PORTAL_STAFF_USERS",
        "PORTAL_OPERATOR_USERS",
        "PORTAL_SUPERVISOR_EMAILS",
        "PORTAL_SEED_INVOKERS",
        "PORTAL_SEED_IMPERSONATE_SA",
        "PORTAL_MAX_SLOTS",
    }
)
EXIT_OK, EXIT_ERR, EXIT_USAGE, EXIT_REVIEW, EXIT_OWNERSHIP, EXIT_LOCK = 0, 1, 2, 3, 4, 5

_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_EXPORT_RE = re.compile(r"^export[ \t]+")
_TOKEN_RE = re.compile(r"^[A-Za-z0-9._:@/-]+$")
_PREFIX_RE = re.compile(r"^[a-z][a-z0-9-]{1,14}$")
_DB_RE = re.compile(r"^[a-z][a-z0-9-]{0,28}[a-z0-9]$")
_STATE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9/_-]{0,254}$")
_SHA40_RE = re.compile(r"^[0-9a-f]{40}$")
_GH_HTTPS_RE = re.compile(r"^https://github\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+?)(?:\.git)?/?$")
_SUBMIT_RE = re.compile(r"^Submitting '([a-z0-9-]+)'\.\.\.$", re.MULTILINE)
_APPLY_RE = re.compile(r"^Apply complete!", re.MULTILINE)
_UPDATED_RE = re.compile(
    r"^Incremental support-portal deployment complete \(updated images: ([^);]+)", re.MULTILINE
)
_OWNERSHIP_REFUSALS = (
    "failed ownership verification",
    "ownership verification failed",
    "ownership collision",
    "ownership mismatch",
    "ownership record not found",
    "refusing to adopt",
    "refusing to claim unowned",
    "ownership record does not match",
    "missing required ownership record",
)
_REFUSALS = (
    "--incremental rollout is not eligible",
    "incremental rollout aborted",
    "incremental rollout blocked",
    "cannot change schedules_paused",
    "cannot change TF_VAR_intake_enabled",
    "cannot change TF_VAR_mcp_catalog_revision",
    "cannot change TF_VAR_work_queue_name",
    "includes resource deletion(s) or replacement(s)",
)
_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
_ESCAPES = {"n": "\n", "r": "\r", "t": "\t", '"': '"', "\\": "\\", "$": "$", "`": "`"}


class ConfigError(RuntimeError):
    code = EXIT_USAGE


class OpError(RuntimeError):
    code = EXIT_ERR


class LockBusyError(RuntimeError):
    code = EXIT_LOCK

    def __init__(self, path: Path, holder: dict[str, Any] | None) -> None:
        self.path, self.holder = path, holder
        info = ", ".join(
            f"{k}={holder[k]}" for k in ("pid", "command", "started_at") if holder and k in holder
        )
        super().__init__(f"dev stack lock held ({info or 'busy'}): {path}")


def _load_sibling(name: str) -> Any:
    target = (SCRIPT_DIR / name).resolve()
    if not target.is_file() or (SCRIPT_DIR / name).is_symlink():
        raise OpError(f"required helper missing or invalid: {target}")
    for mod in list(sys.modules.values()):
        mf = getattr(mod, "__file__", None)
        if mf and Path(mf).resolve() == target:
            return mod
    mod_name = f"_retcon_demo_{hashlib.sha256(str(target).encode()).hexdigest()[:16]}"
    spec = importlib.util.spec_from_file_location(mod_name, target)
    if spec is None or spec.loader is None:
        raise OpError(f"cannot load helper: {target}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    try:
        spec.loader.exec_module(mod)
    except BaseException:
        sys.modules.pop(mod_name, None)
        raise
    return mod


def _abs(base: Path, raw: str) -> Path:
    p = Path(raw)
    return Path(os.path.abspath(str(p if p.is_absolute() else base / p)))


def _parse_env(path: Path, label: str) -> tuple[dict[str, str], str]:
    if path.is_symlink():
        raise ConfigError(f"{label} must not be a symlink: {path}")
    if not path.exists():
        raise ConfigError(f"missing required {label}: {path}")
    if not stat.S_ISREG(os.lstat(path).st_mode):
        raise ConfigError(f"{label} must be a regular file: {path}")
    try:
        fd = os.open(str(path), os.O_RDONLY | _NOFOLLOW)
        with os.fdopen(fd, "rb") as fh:
            raw = fh.read()
        text = raw.decode("utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise ConfigError(f"cannot read {label}: {exc}") from exc
    if "\x00" in text:
        raise ConfigError(f"{label} contains NUL byte(s).")
    out: dict[str, str] = {}
    for lineno, line in enumerate(text.splitlines(), 1):
        s = line.strip(" \t")
        if not s or s.startswith("#"):
            continue
        s = _EXPORT_RE.sub("", s, count=1)
        if "=" not in s:
            raise ConfigError(f"{label}:{lineno}: expected KEY=VALUE.")
        k, vraw = (part for part in s.split("=", 1))
        k = k.strip(" \t")
        if not _KEY_RE.fullmatch(k) or k in out:
            raise ConfigError(f"{label}:{lineno}: invalid or duplicate key {k!r}.")
        v = vraw.lstrip(" \t")
        if not v:
            val = ""
        elif v[0] == "'":
            vt = v.rstrip(" \t")
            if len(vt) < 2 or not vt.endswith("'") or "'" in vt[1:-1]:
                raise ConfigError(f"{label}:{lineno}: invalid single-quoted value for {k}.")
            val = vt[1:-1]
        elif v[0] == '"':
            vt = v.rstrip(" \t")
            if len(vt) < 2 or not vt.endswith('"'):
                raise ConfigError(f"{label}:{lineno}: unterminated double-quoted value for {k}.")
            chars, i, inner = [], 0, vt[1:-1]
            while i < len(inner):
                ch = inner[i]
                if ch in ("$", "`"):
                    raise ConfigError(f"{label}:{lineno}: shell syntax {ch!r} forbidden in {k}.")
                if ch == "\\":
                    if i + 1 >= len(inner) or inner[i + 1] not in _ESCAPES:
                        raise ConfigError(f"{label}:{lineno}: unsupported escape in {k}.")
                    chars.append(_ESCAPES[inner[i + 1]])
                    i += 2
                else:
                    chars.append(ch)
                    i += 1
            val = "".join(chars)
        else:
            val = re.split(r"[ \t]#", v, maxsplit=1)[0].rstrip(" \t")
            if any(tok in val for tok in ("$(", "${", "`", ";", "|", "&")):
                raise ConfigError(f"{label}:{lineno}: shell syntax forbidden in {k}.")
        out[k] = val
    return out, hashlib.sha256(raw).hexdigest()


def _bool(val: str, label: str) -> bool:
    if val in ("true", "false"):
        return val == "true"
    raise ConfigError(f"{label} must be 'true' or 'false', got {val!r}.")


def _tok(val: str, label: str) -> str:
    if not val or not _TOKEN_RE.fullmatch(val):
        raise ConfigError(f"{label} is empty or invalid.")
    return val


def _resolve_invoker(env: Mapping[str, str]) -> str:
    if env.get("RETCON_INVOKER_EMAIL", "").strip():
        return env["RETCON_INVOKER_EMAIL"].strip()
    try:
        proc = subprocess.run(
            ["gcloud", "config", "get-value", "account"],
            env=dict(env),
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError as exc:
        raise OpError(f"failed to run gcloud to resolve active account: {exc}") from exc
    acct = proc.stdout.strip() if proc.returncode == 0 else ""
    if acct in ("", "(unset)"):
        raise OpError(
            "set RETCON_INVOKER_EMAIL in .env/.retcon/dev-stack.env or authenticate gcloud."
        )
    return acct


def load_config(
    caller_pwd: Path, caller_env: Mapping[str, str], *, need_invoker: bool = True
) -> tuple[dict[str, Any], dict[str, str], dict[str, Any], str]:
    """Load and cross-check ``.env`` and ``.retcon/dev-stack.env`` against ``caller_env``."""
    dot_env, dot_sha = _parse_env(REPO_ROOT / ".env", ".env")
    if (REPO_ROOT / ".retcon").is_symlink():
        raise ConfigError(".retcon directory must not be a symlink.")
    dev_env, dev_sha = _parse_env(REPO_ROOT / ".retcon" / "dev-stack.env", ".retcon/dev-stack.env")
    for k in sorted(dev_env):
        if not k.startswith(("RETCON_", "PORTAL_", "TF_VAR_")):
            raise ConfigError(f".retcon/dev-stack.env: disallowed variable {k!r}.")
    if not dot_env.get("RETCON_SPANNER_PROJECT", "").strip():
        raise ConfigError(".env must set RETCON_SPANNER_PROJECT.")
    if not dot_env.get("RETCON_SPANNER_INSTANCE", "").strip():
        raise ConfigError(".env must set RETCON_SPANNER_INSTANCE.")
    for k in sorted(BASE_KEYS):
        if k in dot_env and k in dev_env and dot_env[k] != dev_env[k]:
            raise ConfigError(f"mismatch for {k} between .env and .retcon/dev-stack.env.")
    for req in ("RETCON_TFSTATE_PREFIX", "RETCON_PORTAL_PREFIX", "RETCON_PORTAL_DATABASE"):
        if not dev_env.get(req, "").strip():
            raise ConfigError(f".retcon/dev-stack.env must explicitly set {req}.")

    file_env = {k: dot_env[k] for k in BASE_KEYS if k in dot_env}
    file_env.update(dev_env)
    file_paths = {
        k: str(_abs(REPO_ROOT, file_env[k]))
        for k in ("RETCON_DEPLOY_STATE_DIR", "RETCON_OWNERSHIP_FILE")
        if file_env.get(k)
    }
    for k, fval in sorted(file_env.items()):
        if k not in caller_env:
            continue
        if k in file_paths:
            cval = str(_abs(caller_pwd, caller_env[k])) if caller_env[k] else ""
            if cval != file_paths[k]:
                raise ConfigError(
                    f"conflicting environment variable {k} differs from private config."
                )
        elif caller_env[k] != fval:
            raise ConfigError(f"conflicting environment variable {k} differs from private config.")

    env = dict(caller_env)
    env.update(file_env)
    env.update(file_paths)
    if "PORTAL_WORKER_INSTANCES" in env:
        raise ConfigError("PORTAL_WORKER_INSTANCES was removed in M12 (D36); unset it.")

    project = _tok(file_env["RETCON_SPANNER_PROJECT"].strip(), "RETCON_SPANNER_PROJECT")
    instance = _tok(file_env["RETCON_SPANNER_INSTANCE"].strip(), "RETCON_SPANNER_INSTANCE")
    region = _tok((file_env.get("RETCON_REGION") or "europe-west1").strip(), "RETCON_REGION")
    ar_repo = _tok((file_env.get("RETCON_AR_REPO") or "retcon").strip(), "RETCON_AR_REPO")
    bucket = _tok(
        (file_env.get("RETCON_TFSTATE_BUCKET") or f"{project}-retcon-tfstate").strip(),
        "RETCON_TFSTATE_BUCKET",
    )
    build_bucket = _tok(
        (file_env.get("RETCON_BUILD_BUCKET") or f"{project}-retcon-build-sources").strip(),
        "RETCON_BUILD_BUCKET",
    )
    build_sa = _tok(
        (
            file_env.get("RETCON_BUILD_SA") or f"retcon-build@{project}.iam.gserviceaccount.com"
        ).strip(),
        "RETCON_BUILD_SA",
    )
    for k, expected in (
        ("RETCON_REGION", region),
        ("RETCON_AR_REPO", ar_repo),
        ("RETCON_TFSTATE_BUCKET", bucket),
        ("RETCON_BUILD_BUCKET", build_bucket),
        ("RETCON_BUILD_SA", build_sa),
    ):
        if k in caller_env and caller_env[k].strip() not in ("", expected):
            raise ConfigError(
                f"conflicting environment variable {k} differs from private config/default "
                "(set it in .env or .retcon/dev-stack.env)."
            )
    spfx = env["RETCON_TFSTATE_PREFIX"].strip()
    if (
        not _STATE_RE.fullmatch(spfx)
        or spfx.endswith("/")
        or "//" in spfx
        or ".." in spfx.split("/")
    ):
        raise ConfigError(f"invalid RETCON_TFSTATE_PREFIX: {spfx!r}.")
    if any(
        spfx == f or spfx.startswith(f"{f}/") or f.startswith(f"{spfx}/")
        for f in FORBIDDEN_PREFIXES
    ):
        raise ConfigError(
            f"RETCON_TFSTATE_PREFIX ({spfx!r}) must not use or overlap default/shared prefixes."
        )
    npfx = env["RETCON_PORTAL_PREFIX"].strip()
    if not _PREFIX_RE.fullmatch(npfx) or npfx == "portal":
        raise ConfigError(
            f"RETCON_PORTAL_PREFIX must be isolated non-default (2-15 chars, got {npfx!r})."
        )
    db = env["RETCON_PORTAL_DATABASE"].strip()
    if not _DB_RE.fullmatch(db) or db == "support-portal":
        raise ConfigError(f"RETCON_PORTAL_DATABASE must be isolated non-default (got {db!r}).")

    if dot_env.get("GOOGLE_CLOUD_PROJECT", "").strip() not in ("", project):
        raise ConfigError(".env GOOGLE_CLOUD_PROJECT differs from RETCON_SPANNER_PROJECT.")
    for proj_key in (
        "CLOUDSDK_CORE_PROJECT",
        "GOOGLE_CLOUD_PROJECT",
        "GOOGLE_CLOUD_QUOTA_PROJECT",
        "CLOUDSDK_BILLING_QUOTA_PROJECT",
    ):
        if caller_env.get(proj_key, "").strip() not in ("", project):
            raise ConfigError(f"conflicting {proj_key} differs from .env RETCON_SPANNER_PROJECT.")
    for k in sorted(PINNED_CALLER_KEYS):
        if k in caller_env and k not in file_env:
            raise ConfigError(
                f"{k} must be set in .env or .retcon/dev-stack.env, not caller environment."
            )
    for k in sorted(caller_env):
        if k.startswith("TF_VAR_") and k not in file_env:
            raise ConfigError(f"{k} must be set in .retcon/dev-stack.env, not caller environment.")
    default_state_dir = (REPO_ROOT / ".retcon" / "deploy-state").resolve()
    for path_key, default_val in (
        ("RETCON_DEPLOY_STATE_DIR", str(default_state_dir)),
        ("RETCON_OWNERSHIP_FILE", ""),
    ):
        if (
            path_key in caller_env
            and path_key not in file_env
            and caller_env[path_key].strip()
            and str(_abs(caller_pwd, caller_env[path_key].strip())) != default_val
        ):
            raise ConfigError(
                f"{path_key} must be set in .retcon/dev-stack.env, not caller environment."
            )
    for k, val in (
        ("project_id", project),
        ("region", region),
        ("name_prefix", npfx),
        ("spanner_instance", instance),
        ("spanner_database", db),
    ):
        if f"TF_VAR_{k}" in env and env[f"TF_VAR_{k}"] != val:
            raise ConfigError(f"conflicting TF_VAR_{k} differs from resolved dev target.")

    state_dir = (
        Path(file_paths["RETCON_DEPLOY_STATE_DIR"])
        if "RETCON_DEPLOY_STATE_DIR" in file_paths
        else default_state_dir
    )
    ownership_file = file_paths.get("RETCON_OWNERSHIP_FILE", "")
    if state_dir.is_symlink() or (ownership_file and Path(ownership_file).is_symlink()):
        raise ConfigError("state_dir and ownership_file must not be symlinks.")

    enable_iap = _bool(env.get("PORTAL_ENABLE_IAP", "true"), "PORTAL_ENABLE_IAP")
    _bool(env.get("PORTAL_ALLOW_WEB_IMPERSONATION", "false"), "PORTAL_ALLOW_WEB_IMPERSONATION")
    sched = (
        _bool(env["PORTAL_SCHEDULES_PAUSED"], "PORTAL_SCHEDULES_PAUSED")
        if "PORTAL_SCHEDULES_PAUSED" in env
        else None
    )
    if "TF_VAR_schedules_paused" in env:
        tf_sched = _bool(env["TF_VAR_schedules_paused"], "TF_VAR_schedules_paused")
        if sched is not None and tf_sched != sched:
            raise ConfigError("conflicting PORTAL_SCHEDULES_PAUSED and TF_VAR_schedules_paused.")
        sched = tf_sched
    intake = (
        _bool(env["TF_VAR_intake_enabled"], "TF_VAR_intake_enabled")
        if "TF_VAR_intake_enabled" in env
        else None
    )
    cat_rev = (
        env.get("TF_VAR_mcp_catalog_revision") if "TF_VAR_mcp_catalog_revision" in env else None
    )
    queue = (
        (env["TF_VAR_work_queue_name"] or f"{npfx}-work")
        if "TF_VAR_work_queue_name" in env
        else None
    )

    env.update(
        {
            "RETCON_SPANNER_PROJECT": project,
            "RETCON_SPANNER_INSTANCE": instance,
            "RETCON_REGION": region,
            "RETCON_AR_REPO": ar_repo,
            "RETCON_TFSTATE_BUCKET": bucket,
            "RETCON_BUILD_BUCKET": build_bucket,
            "RETCON_BUILD_SA": build_sa,
            "RETCON_TFSTATE_PREFIX": spfx,
            "RETCON_PORTAL_PREFIX": npfx,
            "RETCON_PORTAL_DATABASE": db,
            "RETCON_DEPLOY_STATE_DIR": str(state_dir),
            "CLOUDSDK_CORE_PROJECT": project,
            "GOOGLE_CLOUD_PROJECT": project,
        }
    )
    if ownership_file:
        env["RETCON_OWNERSHIP_FILE"] = ownership_file
    invoker = _resolve_invoker(env) if need_invoker else env.get("RETCON_INVOKER_EMAIL", "").strip()
    if invoker:
        env["RETCON_INVOKER_EMAIL"] = invoker

    target = {
        "stack": PORTAL_STACK,
        "project": project,
        "instance": instance,
        "database": db,
        "region": region,
        "name_prefix": npfx,
        "tfstate_bucket": bucket,
        "tfstate_prefix": spfx,
        "backend": f"gs://{bucket}/{spfx}",
        "ar_repo": ar_repo,
        "build_bucket": build_bucket,
        "build_sa": build_sa,
        "state_dir": str(state_dir),
        "ownership_file": ownership_file,
        "repo_root": str(REPO_ROOT),
        "invoker_email": invoker,
        "enable_iap": enable_iap,
        "caller_work_queue_name": queue,
        "caller_schedules_paused": sched,
    }
    req_ops = {
        "schedules_paused": sched,
        "intake_enabled": intake,
        "catalog_revision": cat_rev,
        "queue_name": queue,
    }
    sig = hashlib.sha256(
        json.dumps({"dot": dot_sha, "dev": dev_sha, "target": target}, sort_keys=True).encode()
    ).hexdigest()
    return target, env, req_ops, sig


def _lock_paths(target: Mapping[str, Any]) -> list[Path]:
    # Anchored inside fixed <repo>/.retcon/locks so alternate private state paths cannot bypass locking.
    base = REPO_ROOT / ".retcon" / "locks"
    keys = [
        f"backend:{target['tfstate_bucket']}\x00{target['tfstate_prefix']}",
        f"stack:{target['project']}\x00{target['region']}\x00{target['name_prefix']}",
        f"db:{target['project']}\x00{target['instance']}\x00{target['database']}",
    ]
    return sorted(
        base / f"{k.split(':', 1)[0]}-{hashlib.sha256(k.encode()).hexdigest()[:16]}.lock"
        for k in keys
    )


def _read_holder(path: Path) -> dict[str, Any] | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return {
            k: data[k]
            for k in ("pid", "command", "started_at")
            if isinstance(data.get(k), (int, str))
        }
    except (OSError, json.JSONDecodeError, AttributeError):
        return None


@contextlib.contextmanager
def acquire_locks(
    target: Mapping[str, Any], command: str, *, shared: bool = False
) -> Iterator[None]:
    """Acquire sorted ``flock`` locks (``LOCK_SH`` or ``LOCK_EX``) across backend, stack, and DB."""
    retcon_dir = REPO_ROOT / ".retcon"
    lock_dir = retcon_dir / "locks"
    if retcon_dir.is_symlink() or lock_dir.is_symlink():
        raise ConfigError(f"refusing to use symlink lock directory: {lock_dir}")
    lock_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    with contextlib.suppress(OSError):
        os.chmod(lock_dir, 0o700)
    meta = (
        json.dumps(
            {
                "pid": os.getpid(),
                "command": command,
                "started_at": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "hostname": socket.gethostname(),
            },
            sort_keys=True,
        )
        + "\n"
    ).encode()
    mode = (fcntl.LOCK_SH if shared else fcntl.LOCK_EX) | fcntl.LOCK_NB
    fds: list[int] = []
    try:
        for p in _lock_paths(target):
            if p.is_symlink():
                raise ConfigError(f"refusing to use symlink lock file: {p}")
            fd = os.open(str(p), os.O_RDWR | os.O_CREAT | _NOFOLLOW, 0o600)
            try:
                os.fchmod(fd, 0o600)
                fcntl.flock(fd, mode)
            except OSError as exc:
                os.close(fd)
                if exc.errno in (errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK):
                    raise LockBusyError(p, _read_holder(p)) from exc
                raise OpError(f"lock failed on {p}: {exc}") from exc
            if not shared:
                os.ftruncate(fd, 0)
                os.lseek(fd, 0, os.SEEK_SET)
                os.write(fd, meta)
            fds.append(fd)
        yield
    finally:
        for fd in reversed(fds):
            with contextlib.suppress(OSError):
                if not shared:
                    os.ftruncate(fd, 0)
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)


def _marker_state(marker: Mapping[str, Any] | None) -> str:
    if not marker or not marker.get("exists"):
        return "none"
    if marker.get("corrupt"):
        return "corrupt"
    if marker.get("converged"):
        return "converged"
    st = str(marker.get("status") or "")
    return st if st in ("pending", "applying") else "corrupt"


def _issues(verify: Mapping[str, Any] | None, *, severity: str | None = "error") -> list[str]:
    out: list[str] = []
    for item in (verify or {}).get("issues") or []:
        if isinstance(item, dict):
            if severity and item.get("severity") != severity:
                continue
            comp, msg = str(item.get("component") or ""), str(item.get("message") or "").strip()
            if msg:
                out.append(f"{comp}: {msg}" if comp else msg)
    return out


def _op_conflicts(req: Mapping[str, Any], ops: Mapping[str, Any] | None) -> list[str]:
    if not ops:
        return []
    out: list[str] = []
    for rk, ok, label in (
        ("schedules_paused", "schedules_paused", "schedules_paused"),
        ("intake_enabled", "intake_enabled", "TF_VAR_intake_enabled"),
        ("catalog_revision", "mcp_catalog_revision", "TF_VAR_mcp_catalog_revision"),
        ("queue_name", "queue_name", "TF_VAR_work_queue_name"),
    ):
        rv, ov = req.get(rk), ops.get(ok)
        if rv is not None and ov is not None and ov != "" and rv != ov:
            out.append(f"{label} override differs from live stack ({ov} -> {rv})")
    return out


def _inspect(
    target: Mapping[str, Any],
    env: Mapping[str, str],
    req_ops: Mapping[str, Any],
    *,
    expect_statuses: set[str],
    check_plan_drift: bool,
    require_running: bool = False,
    run_compare: bool = True,
) -> tuple[dict[str, Any], dict[str, Any] | None, dict[str, Any]]:
    pv = _load_sibling("portal_verify.py")
    pi = _load_sibling("portal_dev_inputs.py")
    verify, raw_outputs = pv.inspect_live(
        target,
        expect_statuses=expect_statuses,
        allow_missing_ownership=True,
        check_catalog_drift=True,
        check_db_meta=True,
        check_plan_drift=check_plan_drift,
        require_running=require_running,
        environ=env,
    )
    inputs: dict[str, Any] | None = None
    own_state = str((verify.get("ownership") or {}).get("state") or "")
    if run_compare and own_state not in ("mismatch", "corrupt", "invalid"):
        with tempfile.TemporaryDirectory(prefix="portal-dev-") as td:
            os.chmod(td, 0o700)
            sf = Path(td) / "settings.json"
            try:
                pi.write_portal_settings(target, sf, env)
                inputs = pi.compare_inputs(
                    target,
                    raw_outputs,
                    settings_file=sf,
                    catalog_marker_state=_marker_state(verify.get("catalog_marker")),
                    requested_ops=req_ops,
                )
            except pi.UsageError as exc:
                raise ConfigError(str(exc)) from exc
            except (pi.InputError, ValueError) as exc:
                raise OpError(str(exc)) from exc
    return verify, inputs, raw_outputs


def classify(
    verify: Mapping[str, Any], inputs: Mapping[str, Any] | None, conflicts: list[str]
) -> tuple[str, str, int, list[str], str, list[str]]:
    """Return ``(state, action, update_exit, reasons, next_step, build_images)``."""
    own = verify.get("ownership") or {}
    os_, rs = str(own.get("state") or "invalid"), own.get("record_status")
    bs = str((verify.get("backend") or {}).get("state") or "unverified")
    vs = str(verify.get("status") or "error")
    tf = verify.get("terraform") or {}
    marker = verify.get("catalog_marker") or {}
    reasons = list(
        dict.fromkeys(
            ([str(own["error"])] if own.get("error") else [])
            + _issues(verify)
            + [str(r) for r in ((inputs or {}).get("reasons") or []) if r]
            + conflicts
        )
    )
    reset = bool(inputs and inputs.get("reset_recommended"))
    full_hint = (
        "Schema changed (bootstrap --seed-only skips DDL). Review './demo/infra/portal-dev.sh update --plan-only' "
        "and reset/recreate this dev stack or apply reviewed DDL before 'update --full'."
        if reset
        else "Review './demo/infra/portal-dev.sh update --plan-only', then run './demo/infra/portal-dev.sh update --full'."
    )
    if os_ in ("mismatch", "corrupt", "invalid") or vs == "ownership_error":
        return (
            "ownership_error",
            "stop",
            EXIT_OWNERSHIP,
            reasons,
            "Fix ownership mismatch or unowned state/DB; never re-reserve.",
            [],
        )
    if rs == "destroying":
        return (
            "ownership_error",
            "stop",
            EXIT_OWNERSHIP,
            reasons,
            "Finish portal-teardown.sh and release ownership first.",
            [],
        )
    if os_ == "missing":
        if bs in ("present", "extra_objects"):
            return (
                "ownership_error",
                "stop",
                EXIT_OWNERSHIP,
                reasons,
                "Existing unowned state; refusing to adopt.",
                [],
            )
        if bs in ("locked", "unverified"):
            return (
                "unverified",
                "inspect",
                EXIT_ERR,
                reasons,
                "Resolve backend lock/access before reserving.",
                [],
            )
        return (
            "bootstrap_required",
            "bootstrap",
            EXIT_REVIEW,
            reasons,
            "Run 'update --plan-only', then 'update --full --reserve-ownership'.",
            [],
        )
    if rs == "reserved":
        return (
            "bootstrap_required",
            "bootstrap",
            EXIT_REVIEW,
            reasons,
            "Run 'update --plan-only', then 'update --full'.",
            [],
        )
    if vs in ("error", "unverified"):
        return (
            "unverified",
            "inspect",
            EXIT_ERR,
            reasons,
            "Fix verification error above before mutating.",
            [],
        )
    if vs == "uninitialized" or not tf.get("outputs_ok"):
        return "full_rollout_required", "full", EXIT_REVIEW, reasons, full_hint, []
    if vs == "drift":
        return "drift", "reset_or_full" if reset else "full", EXIT_REVIEW, reasons, full_hint, []
    if marker.get("blocking") or marker.get("corrupt") or conflicts:
        return "full_rollout_required", "full", EXIT_REVIEW, reasons, full_hint, []
    if not inputs or inputs.get("state") == "unverified":
        return "unverified", "inspect", EXIT_ERR, reasons, "Resolve unverified inputs above.", []
    ins = str(inputs["state"])
    imgs = [str(x) for x in (inputs.get("build_images") or [])]
    if ins == "drift":
        return "drift", "reset_or_full" if reset else "full", EXIT_REVIEW, reasons, full_hint, []
    if ins in ("uninitialized", "non_image_changed"):
        return (
            "full_rollout_required",
            "reset_or_full" if reset else "full",
            EXIT_REVIEW,
            reasons,
            full_hint,
            [],
        )
    if ins == "image_only_changed" and inputs.get("eligible_incremental") is True:
        return (
            "incremental_ready",
            "incremental",
            EXIT_OK,
            reasons,
            f"Run 'make dev-update' to build: {', '.join(imgs)}.",
            imgs,
        )
    if ins == "match" and vs == "paused":
        return (
            "paused",
            "none",
            EXIT_OK,
            reasons,
            "Paused and up to date. Resume with 'PORTAL_SCHEDULES_PAUSED=false ./demo/infra/portal-dev.sh update --full'.",
            [],
        )
    if ins == "match" and vs == "match":
        return "current", "none", EXIT_OK, reasons, "Stack is current.", []
    return (
        "full_rollout_required",
        "reset_or_full" if reset else "full",
        EXIT_REVIEW,
        reasons,
        full_hint,
        [],
    )


def _run_deploy(
    args: list[str], env: Mapping[str, str], cwd: Path, *, stream: bool
) -> tuple[int, str, dict[str, Any]]:
    if not PORTAL_DEPLOY_SH.is_file() or PORTAL_DEPLOY_SH.is_symlink():
        raise OpError(f"missing {PORTAL_DEPLOY_SH}")
    cmd = [str(PORTAL_DEPLOY_SH), *args]
    if stream:
        proc = subprocess.Popen(
            cmd,
            cwd=str(cwd),
            env=dict(env),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        assert proc.stdout is not None
        lines = []
        for line in proc.stdout:
            sys.stdout.write(line)
            sys.stdout.flush()
            lines.append(line)
        rc, text = proc.wait(), "".join(lines)
    else:
        done = subprocess.run(
            cmd,
            cwd=str(cwd),
            env=dict(env),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
        )
        rc, text = done.returncode, done.stdout
    built = _SUBMIT_RE.findall(text)
    applies = len(_APPLY_RE.findall(text))
    mu = _UPDATED_RE.search(text)
    updated = [x.strip() for x in mu.group(1).split(",") if x.strip()] if mu else []
    ownership_refused = rc != 0 and applies == 0 and any(m in text for m in _OWNERSHIP_REFUSALS)
    refused = (
        not ownership_refused and rc != 0 and applies == 0 and any(m in text for m in _REFUSALS)
    )
    return (
        rc,
        text,
        {
            "builds": len(built),
            "applies": applies,
            "built_images": built,
            "updated_images": updated,
            "refused": refused,
            "ownership_refused": ownership_refused,
        },
    )


def _schema_changed_against_baseline(target: Mapping[str, Any], env: Mapping[str, str]) -> bool:
    pi = _load_sibling("portal_dev_inputs.py")
    with tempfile.TemporaryDirectory(prefix="portal-dev-") as td:
        os.chmod(td, 0o700)
        sf = Path(td) / "settings.json"
        try:
            pi.write_portal_settings(target, sf, env)
            res = pi.compare_inputs(target, None, settings_file=sf, catalog_marker_state="none")
        except pi.UsageError as exc:
            raise ConfigError(str(exc)) from exc
        except (pi.InputError, ValueError) as exc:
            raise OpError(str(exc)) from exc
    return "schema" in (res.get("changed_non_image") or ())


def _spanner_db_status(target: Mapping[str, Any], env: Mapping[str, str]) -> tuple[str, str]:
    """Return ``('exists'|'absent'|'error', detail)`` for the target Spanner database."""
    try:
        proc = subprocess.run(
            [
                "gcloud",
                "spanner",
                "databases",
                "describe",
                str(target["database"]),
                f"--instance={target['instance']}",
                f"--project={target['project']}",
                "--quiet",
                "--format=value(state)",
            ],
            env=dict(env),
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError as exc:
        return "error", f"gcloud unavailable: {exc}"
    if proc.returncode == 0:
        return "exists", proc.stdout.strip() or "READY"
    if not proc.stdout.strip() and re.search(r"not[_ ]found", proc.stderr, re.IGNORECASE):
        return "absent", ""
    return "error", (proc.stderr.strip() or f"gcloud exit {proc.returncode}")


def _recheck_config(
    caller_pwd: Path, caller_env: Mapping[str, str], expected_sig: str, *, need_invoker: bool = True
) -> None:
    _, _, _, now_sig = load_config(caller_pwd, caller_env, need_invoker=need_invoker)
    if now_sig != expected_sig:
        raise ConfigError("private configuration changed during operation; aborting.")


def _check_github_main(ref_sha: str | None) -> dict[str, Any]:
    url_p = subprocess.run(
        ["git", "-C", str(REPO_ROOT), "remote", "get-url", "origin"],
        capture_output=True,
        text=True,
        check=False,
    )
    m = _GH_HTTPS_RE.fullmatch(url_p.stdout.strip()) if url_p.returncode == 0 else None
    if not m:
        return {
            "ok": False,
            "remote_sha": None,
            "error": "origin must be an HTTPS GitHub URL (https://github.com/<owner>/<repo>.git).",
        }
    ep = f"repos/{m.group(1)}/{m.group(2)}/git/ref/heads/main"
    try:
        gh = subprocess.run(
            ["gh", "api", ep, "--jq", ".object.sha"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError as exc:
        return {"ok": False, "remote_sha": None, "error": f"gh CLI unavailable: {exc}"}
    sha = gh.stdout.strip() if gh.returncode == 0 else ""
    if not _SHA40_RE.fullmatch(sha):
        return {
            "ok": False,
            "remote_sha": None,
            "error": f"gh api {ep} failed: {(gh.stderr or gh.stdout).strip() or f'exit {gh.returncode}'}",
        }
    if not ref_sha or sha != ref_sha:
        return {
            "ok": False,
            "remote_sha": sha,
            "error": f"local origin/main ({(ref_sha or '?')[:12]}) != GitHub main ({sha[:12]}); run 'git fetch origin' and push if ahead.",
        }
    return {"ok": True, "remote_sha": sha, "error": None}


def _short(ref: Any) -> str:
    if isinstance(ref, str) and "@sha256:" in ref:
        return ref.rsplit("@", 1)[1][:19]
    return str(ref or "<unset>")


def _pub_target(t: Mapping[str, Any]) -> dict[str, str]:
    return {k: str(t[k]) for k in ("name_prefix", "database", "region", "tfstate_prefix")}


def _print_urls(v: Mapping[str, Any] | None) -> None:
    urls = (v or {}).get("urls") or {}
    for k in ("portal_web_url", "dashboard_url"):
        if urls.get(k):
            print(f"  {k}: {urls[k]}")


def cmd_status(args: argparse.Namespace, cwd: Path, t0: float) -> int:
    target, env, req_ops, sig = load_config(cwd, os.environ)
    with acquire_locks(target, "status", shared=True):
        _recheck_config(cwd, os.environ, sig)
        verify, inputs, _ = _inspect(
            target,
            env,
            req_ops,
            expect_statuses={"active", "reserved", "destroying"},
            check_plan_drift=True,
        )
    lock = {"held": False, "path": None, "holder": None, "mode": "shared"}
    state, action, _, reasons, next_step, imgs = classify(
        verify, inputs, _op_conflicts(req_ops, (verify.get("terraform") or {}).get("ops"))
    )
    rep = {
        "command": "status",
        "target": _pub_target(target),
        "state": state,
        "recommended_action": action,
        "build_images": imgs,
        "reasons": reasons,
        "next_step": next_step,
        "lock": lock,
        "verify": verify,
        "inputs": inputs,
        "elapsed_s": round(time.monotonic() - t0, 3),
    }
    if args.json:
        print(json.dumps(rep, indent=2, sort_keys=True))
    else:
        own = verify.get("ownership") or {}
        tf = verify.get("terraform") or {}
        ops = tf.get("ops") or {}
        print(f"Dev stack status: {state} (action={action})")
        print(
            f"  target:    prefix={target['name_prefix']} db={target['database']} region={target['region']} state={target['tfstate_prefix']}"
        )
        print(
            f"  ownership: {own.get('state', '?')}"
            + (f" ({own['record_status']})" if own.get("record_status") else "")
        )
        print(f"  lock:      {'HELD ' + str(lock.get('holder') or '') if lock['held'] else 'free'}")
        if inputs:
            print(
                f"  baseline:  {inputs.get('baseline_status', '?')} (inputs={inputs.get('state', '?')})"
            )
            print(f"  images:    build={','.join(imgs) if imgs else '(none)'}")
            if inputs.get("changed_non_image"):
                print(f"  non-image: changed={','.join(inputs['changed_non_image'])}")
            st = inputs.get("settings") or {}
            changed_s = sorted(
                {*(st.get("added") or ()), *(st.get("removed") or ()), *(st.get("changed") or ())}
            )
            if changed_s:
                print(f"  settings:  changed={','.join(changed_s)}")
        print(f"  live:      {verify.get('status', '?')}")
        if tf.get("images"):
            print(
                "  digests:   "
                + " ".join(f"{k}={_short(tf['images'].get(k))}" for k in PORTAL_IMAGES)
            )
        if ops:
            print(
                f"  ops:       intake={ops.get('intake_enabled')} paused={ops.get('schedules_paused')} queue={ops.get('queue_name') or '<unset>'} catalog_rev={ops.get('mcp_catalog_revision') or '<unset>'}"
            )
        _print_urls(verify)
        for r in reasons:
            print(f"  reason:    {r}")
        for w in _issues(verify, severity="warning"):
            print(f"  warning:   {w}")
        print(f"  next:      {next_step}\n  elapsed:   {rep['elapsed_s']:.2f}s")
    return EXIT_OWNERSHIP if state == "ownership_error" else EXIT_OK


def _emit_update(as_json: bool, rep: Mapping[str, Any]) -> None:
    if as_json:
        print(json.dumps(rep, indent=2, sort_keys=True))
        return
    print(
        f"Dev stack update: {rep['outcome']} (mode={rep['mode']}, builds={rep['builds']}, applies={rep['applies']}, elapsed={rep['elapsed_s']:.2f}s)"
    )
    if rep.get("built_images"):
        print(f"  built:   {', '.join(rep['built_images'])}")
    if rep.get("updated_images"):
        print(f"  updated: {', '.join(rep['updated_images'])}")
    _print_urls(rep.get("post_verify") or rep.get("pre_verify"))
    for r in rep.get("reasons") or []:
        print(f"  reason:  {r}")
    if rep.get("next_step"):
        print(f"  next:    {rep['next_step']}")


def cmd_update(args: argparse.Namespace, cwd: Path, t0: float) -> int:
    if args.concurrency is not None and args.concurrency < 1:
        raise ConfigError("--concurrency must be >= 1.")
    if args.plan_only and (args.full or args.reserve_ownership or args.allow_deletions):
        raise ConfigError(
            "--plan-only cannot combine with --full, --reserve-ownership, or --allow-deletions."
        )
    if not args.full and (args.reserve_ownership or args.allow_deletions):
        raise ConfigError("--reserve-ownership and --allow-deletions require --full.")

    target, env, req_ops, sig = load_config(cwd, os.environ, need_invoker=not args.plan_only)
    if args.plan_only:
        with acquire_locks(target, "update --plan-only"):
            _recheck_config(cwd, os.environ, sig, need_invoker=False)
            rc, text, stats = _run_deploy(["--plan-only"], env, cwd, stream=not args.json)
        if stats["ownership_refused"]:
            outcome, code = "ownership_blocked", EXIT_OWNERSHIP
            next_step = "Ownership verification failed; resolve mismatch before proceeding."
        elif rc == 0:
            outcome, code = "planned", EXIT_OK
            next_step = "Review plan before running 'update --full'."
        else:
            outcome, code = "failed", EXIT_ERR
            next_step = "Fix preview error."
        rep = {
            "command": "update",
            "mode": "plan-only",
            "outcome": outcome,
            "target": _pub_target(target),
            **stats,
            "reasons": [] if rc == 0 else text.splitlines()[-10:],
            "next_step": next_step,
            "elapsed_s": round(time.monotonic() - t0, 3),
        }
        _emit_update(args.json, rep)
        return code

    with acquire_locks(target, "update --full" if args.full else "update"):
        _recheck_config(cwd, os.environ, sig)
        if args.full:
            pv = _load_sibling("portal_verify.py")
            pre = pv.verify_target(
                target,
                expect_statuses={"reserved", "active"},
                allow_missing_ownership=args.reserve_ownership,
                check_backend=True,
                environ=env,
            )
            own = pre.get("ownership") or {}
            os_ = str(own.get("state") or "invalid")
            bs = str((pre.get("backend") or {}).get("state") or "unverified")
            ps = str(pre.get("status") or "error")
            if args.reserve_ownership:
                if (
                    os_ != "missing"
                    or ps == "ownership_error"
                    or bs in ("present", "extra_objects")
                ):
                    rep = {
                        "command": "update",
                        "mode": "full",
                        "outcome": "ownership_blocked",
                        "target": _pub_target(target),
                        "builds": 0,
                        "applies": 0,
                        "reasons": _issues(pre)
                        or [f"--reserve-ownership blocked (ownership={os_}, backend={bs})."],
                        "next_step": "Do not re-reserve over an existing record, state, or database.",
                        "elapsed_s": round(time.monotonic() - t0, 3),
                    }
                    _emit_update(args.json, rep)
                    return EXIT_OWNERSHIP
                if bs not in ("absent", "empty_initial"):
                    rep = {
                        "command": "update",
                        "mode": "full",
                        "outcome": "unverified",
                        "target": _pub_target(target),
                        "builds": 0,
                        "applies": 0,
                        "reasons": _issues(pre)
                        or [f"--reserve-ownership blocked: backend state is {bs}."],
                        "next_step": "Resolve backend lock or access issue before reserving.",
                        "elapsed_s": round(time.monotonic() - t0, 3),
                    }
                    _emit_update(args.json, rep)
                    return EXIT_ERR
                db_st, db_detail = _spanner_db_status(target, env)
                if db_st == "exists":
                    rep = {
                        "command": "update",
                        "mode": "full",
                        "outcome": "ownership_blocked",
                        "target": _pub_target(target),
                        "builds": 0,
                        "applies": 0,
                        "reasons": [
                            "target Spanner database already exists without an ownership record; refusing to adopt."
                        ],
                        "next_step": "Choose an unused isolated database name; never adopt an unowned database.",
                        "elapsed_s": round(time.monotonic() - t0, 3),
                    }
                    _emit_update(args.json, rep)
                    return EXIT_OWNERSHIP
                if db_st != "absent":
                    rep = {
                        "command": "update",
                        "mode": "full",
                        "outcome": "unverified",
                        "target": _pub_target(target),
                        "builds": 0,
                        "applies": 0,
                        "reasons": [f"unable to verify target database absence: {db_detail}"],
                        "next_step": "Resolve Spanner access error before reserving.",
                        "elapsed_s": round(time.monotonic() - t0, 3),
                    }
                    _emit_update(args.json, rep)
                    return EXIT_ERR
            else:
                if not own.get("ok") or ps == "ownership_error":
                    rep = {
                        "command": "update",
                        "mode": "full",
                        "outcome": "ownership_blocked",
                        "target": _pub_target(target),
                        "builds": 0,
                        "applies": 0,
                        "reasons": _issues(pre)
                        or [str(own.get("error") or "ownership check failed")],
                        "next_step": "Pass --reserve-ownership for a new isolated stack, or fix mismatch.",
                        "elapsed_s": round(time.monotonic() - t0, 3),
                    }
                    _emit_update(args.json, rep)
                    return EXIT_OWNERSHIP
                if pre.get("ok") is not True:
                    rep = {
                        "command": "update",
                        "mode": "full",
                        "outcome": ps,
                        "target": _pub_target(target),
                        "builds": 0,
                        "applies": 0,
                        "reasons": _issues(pre)
                        or [f"target/backend verification failed (status={ps}, backend={bs})."],
                        "next_step": "Resolve backend lock or verifier error above before running 'update --full'.",
                        "elapsed_s": round(time.monotonic() - t0, 3),
                    }
                    _emit_update(args.json, rep)
                    return EXIT_ERR
                if _schema_changed_against_baseline(target, env):
                    db_st, db_detail = _spanner_db_status(target, env)
                    if db_st == "exists":
                        rep = {
                            "command": "update",
                            "mode": "full",
                            "outcome": "schema_reset_required",
                            "target": _pub_target(target),
                            "builds": 0,
                            "applies": 0,
                            "reasons": [
                                (
                                    "schema inputs changed while the dedicated dev database still exists; "
                                    "portal-deploy.sh runs 'retcon-portal-bootstrap --seed-only' on existing "
                                    "databases without applying DDL and would falsely record the new schema as verified."
                                )
                            ],
                            "next_step": "Reset this isolated dev stack ('./demo/infra/portal-teardown.sh --destroy --drop-database'), "
                            "release ownership, then run './demo/infra/portal-dev.sh update --full --reserve-ownership'.",
                            "elapsed_s": round(time.monotonic() - t0, 3),
                        }
                        _emit_update(args.json, rep)
                        return EXIT_REVIEW
                    if db_st != "absent":
                        rep = {
                            "command": "update",
                            "mode": "full",
                            "outcome": "unverified",
                            "target": _pub_target(target),
                            "builds": 0,
                            "applies": 0,
                            "reasons": [
                                f"schema inputs changed and database existence could not be verified: {db_detail}"
                            ],
                            "next_step": "Verify Spanner access and reset the dev stack if DDL changed.",
                            "elapsed_s": round(time.monotonic() - t0, 3),
                        }
                        _emit_update(args.json, rep)
                        return EXIT_ERR
            dargs = []
            if args.reserve_ownership:
                dargs.append("--reserve-ownership")
            if args.allow_deletions:
                dargs.append("--allow-deletions")
            if args.concurrency is not None:
                dargs += ["--concurrency", str(args.concurrency)]
            _recheck_config(cwd, os.environ, sig)
            rc, text, stats = _run_deploy(dargs, env, cwd, stream=not args.json)
            mode = "full"
        else:
            pre_v, pre_i, _ = _inspect(
                target,
                env,
                req_ops,
                expect_statuses={"active", "reserved", "destroying"},
                check_plan_drift=True,
            )
            state, _, uexit, reasons, next_step, _ = classify(
                pre_v, pre_i, _op_conflicts(req_ops, (pre_v.get("terraform") or {}).get("ops"))
            )
            if state in ("current", "paused"):
                rep = {
                    "command": "update",
                    "mode": "incremental",
                    "outcome": "no_op_paused" if state == "paused" else "no_op",
                    "target": _pub_target(target),
                    "builds": 0,
                    "applies": 0,
                    "built_images": [],
                    "updated_images": [],
                    "pre_verify": pre_v,
                    "reasons": reasons,
                    "next_step": next_step,
                    "elapsed_s": round(time.monotonic() - t0, 3),
                }
                _emit_update(args.json, rep)
                return EXIT_OK
            if state != "incremental_ready":
                rep = {
                    "command": "update",
                    "mode": "incremental",
                    "outcome": state,
                    "target": _pub_target(target),
                    "builds": 0,
                    "applies": 0,
                    "built_images": [],
                    "updated_images": [],
                    "pre_verify": pre_v,
                    "reasons": reasons,
                    "next_step": next_step,
                    "elapsed_s": round(time.monotonic() - t0, 3),
                }
                _emit_update(args.json, rep)
                return uexit
            dargs = ["--incremental"] + (
                ["--concurrency", str(args.concurrency)] if args.concurrency is not None else []
            )
            _recheck_config(cwd, os.environ, sig)
            rc, text, stats = _run_deploy(dargs, env, cwd, stream=not args.json)
            mode = "incremental"

        if rc != 0:
            if stats["ownership_refused"]:
                outcome, code = "ownership_blocked", EXIT_OWNERSHIP
                next_step = (
                    "Ownership verification failed; do NOT re-run with --full or "
                    "--reserve-ownership until the ownership mismatch is resolved."
                )
            elif stats["refused"]:
                outcome, code = "refused", EXIT_REVIEW
                next_step = (
                    "Full rollout refused (e.g. deletion/replacement guard). Review the plan above."
                    if mode == "full"
                    else "Incremental refused without escalating. Review 'update --plan-only', then 'update --full'."
                )
            else:
                outcome, code = "failed", EXIT_ERR
                next_step = "Inspect output above and run 'make dev-status'."
            rep = {
                "command": "update",
                "mode": mode,
                "outcome": outcome,
                "target": _pub_target(target),
                **stats,
                "reasons": text.splitlines()[-15:],
                "next_step": next_step,
                "elapsed_s": round(time.monotonic() - t0, 3),
            }
            _emit_update(args.json, rep)
            return code

        post_v, post_i, _ = _inspect(
            target, env, req_ops, expect_statuses={"active"}, check_plan_drift=True
        )
        pstate, _, _, preasons, pnext, _ = classify(
            post_v, post_i, _op_conflicts(req_ops, (post_v.get("terraform") or {}).get("ops"))
        )
        ok = pstate in ("current", "paused")
        rep = {
            "command": "update",
            "mode": mode,
            "outcome": ("no_op_same_digest" if stats["applies"] == 0 else "updated")
            if ok
            else "post_verify_failed",
            "target": _pub_target(target),
            **stats,
            "post_verify": post_v,
            "reasons": [] if ok else preasons,
            "next_step": "Demonstrate live, push to main, then run 'make dev-verify-main'."
            if ok
            else pnext,
            "elapsed_s": round(time.monotonic() - t0, 3),
        }
        _emit_update(args.json, rep)
        return EXIT_OK if ok else EXIT_ERR


def cmd_verify_main(args: argparse.Namespace, cwd: Path, t0: float) -> int:
    target, env, req_ops, sig = load_config(cwd, os.environ)
    with acquire_locks(target, "verify-main", shared=True):
        _recheck_config(cwd, os.environ, sig)
        verify, _, raw_outputs = _inspect(
            target,
            env,
            req_ops,
            expect_statuses={"active"},
            check_plan_drift=True,
            require_running=True,
            run_compare=False,
        )
        pi = _load_sibling("portal_dev_inputs.py")
        with tempfile.TemporaryDirectory(prefix="portal-dev-") as td:
            os.chmod(td, 0o700)
            sf = Path(td) / "settings.json"
            try:
                pi.write_portal_settings(target, sf, env)
                vm = pi.verify_main_inputs(
                    target,
                    raw_outputs,
                    settings_file=sf,
                    catalog_marker_state=_marker_state(verify.get("catalog_marker")),
                )
            except pi.UsageError as exc:
                raise ConfigError(str(exc)) from exc
            except (pi.InputError, ValueError) as exc:
                raise OpError(str(exc)) from exc
        ref_sha = vm.get("ref_sha")
        gh = _check_github_main(str(ref_sha) if ref_sha else None)
    lock = {"held": False, "path": None, "holder": None, "mode": "shared"}
    own = verify.get("ownership") or {}
    tf = verify.get("terraform") or {}
    exp, live_imgs = vm.get("expected_images"), tf.get("images") or {}
    imgs_ok = isinstance(exp, dict) and all(
        isinstance(exp.get(k), str) and exp[k] == live_imgs.get(k) for k in PORTAL_IMAGES
    )
    conflicts = _op_conflicts(req_ops, tf.get("ops"))
    marker = verify.get("catalog_marker") or {}
    reasons = list(
        dict.fromkeys(
            ([str(own["error"])] if own.get("error") else [])
            + (
                []
                if own.get("ok")
                else [
                    f"ownership not active (state={own.get('state')}, record={own.get('record_status')})"
                ]
            )
            + (["dev stack lock is held; wait for in-flight update"] if lock["held"] else [])
            + (
                [f"pending/corrupt catalog marker ({_marker_state(marker)})"]
                if marker.get("blocking") or marker.get("corrupt")
                else []
            )
            + _issues(verify)
            + [str(r) for r in (vm.get("reasons") or []) if r]
            + (
                ["live image digests do not match expected origin/main baseline"]
                if exp is not None and not imgs_ok
                else []
            )
            + conflicts
            + ([str(gh["error"])] if gh.get("error") else [])
        )
    )
    ok = (
        own.get("ok") is True
        and own.get("record_status") == "active"
        and verify.get("status") == "match"
        and vm.get("ok") is True
        and imgs_ok
        and not marker.get("blocking")
        and not marker.get("corrupt")
        and not lock["held"]
        and not conflicts
        and gh["ok"] is True
    )
    rep = {
        "command": "verify-main",
        "ok": ok,
        "ref": "origin/main",
        "ref_sha": ref_sha,
        "github": gh,
        "target": _pub_target(target),
        "lock": lock,
        "verify": verify,
        "inputs": vm,
        "images_match": imgs_ok,
        "reasons": reasons,
        "elapsed_s": round(time.monotonic() - t0, 3),
    }
    if args.json:
        print(json.dumps(rep, indent=2, sort_keys=True))
    else:
        print(
            f"Dev stack verify-main: {'OK' if ok else 'FAILED'} (origin/main verified against GitHub)"
        )
        if ref_sha:
            print(f"  origin/main: {str(ref_sha)[:12]}")
        if gh.get("remote_sha"):
            print(
                f"  github/main: {str(gh['remote_sha'])[:12]} ({'match' if gh['ok'] else 'MISMATCH'})"
            )
        print(f"  live:        {verify.get('status', '?')} (catalog+seed+plan+running checked)")
        print(f"  inputs:      {'ok' if vm.get('ok') else 'mismatch'}")
        _print_urls(verify)
        for r in reasons:
            print(f"  reason:      {r}")
        print(f"  elapsed:     {rep['elapsed_s']:.2f}s")
    if ok:
        return EXIT_OK
    return (
        EXIT_OWNERSHIP
        if own.get("state") in ("missing", "mismatch", "corrupt", "invalid")
        or verify.get("status") == "ownership_error"
        else EXIT_ERR
    )


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="portal-dev.sh",
        description="Persistent dev stack workflow (status, update, verify-main).",
    )
    sub = p.add_subparsers(dest="command", required=True)
    for name, fn, help_ in (
        (
            "status",
            cmd_status,
            "Inspect ownership, inputs, config, catalog, and live state (read-only).",
        ),
        (
            "verify-main",
            cmd_verify_main,
            "Verify live stack matches pushed GitHub main (catalog, seed, plan, running).",
        ),
    ):
        sp = sub.add_parser(name, help=help_)
        sp.add_argument("--json", action="store_true", help="Emit JSON on stdout.")
        sp.set_defaults(func=fn)
    up = sub.add_parser(
        "update", help="Update changed images (no-op if current; never silently escalates)."
    )
    up.add_argument(
        "--plan-only",
        action="store_true",
        help="Run read-only portal-deploy.sh --plan-only preview.",
    )
    up.add_argument(
        "--full", action="store_true", help="Explicit opt-in full rollout under the target lock."
    )
    up.add_argument(
        "--reserve-ownership",
        action="store_true",
        help="With --full: reserve a new isolated stack.",
    )
    up.add_argument(
        "--allow-deletions", action="store_true", help="With --full: allow deletions/replacements."
    )
    up.add_argument("--concurrency", type=int, default=None, help="Max parallel Cloud Build jobs.")
    up.add_argument("--json", action="store_true", help="Emit JSON on stdout.")
    up.set_defaults(func=cmd_update)
    return p


def main(argv: list[str] | None = None) -> int:
    t0, cwd = time.monotonic(), Path.cwd()
    args = build_parser().parse_args(argv)
    try:
        return int(args.func(args, cwd, t0))
    except (ConfigError, OpError, LockBusyError) as exc:
        if args.json:
            payload: dict[str, Any] = {"ok": False, "error": str(exc), "exit_code": exc.code}
            if isinstance(exc, LockBusyError):
                payload["lock"] = {"held": True, "path": str(exc.path), "holder": exc.holder}
            print(json.dumps(payload, indent=2))
        else:
            print(f"Error: {exc}", file=sys.stderr)
        return exc.code


if __name__ == "__main__":
    raise SystemExit(main())
