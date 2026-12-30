#!/usr/bin/env python3
"""Cloud Support Portal deployment plan, catalog marker, and seed helpers (M14.2).

Demo-owned rollout policy composing ``infra/deploy_plan.py`` primitives (one-way
``demo -> infra`` dependency) with portal image specs, ``controller``/``worker``
and ``web`` incremental targets, operational output inspection, atomic MCP
catalog-refresh markers, ``retcon apply --json`` decisions, and ``POST /internal/seed``.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any


def _load_deploy_plan() -> Any:
    """Load sibling ``infra/deploy_plan.py`` without clobbering ``sys.modules``."""
    target = (Path(__file__).resolve().parents[2] / "infra" / "deploy_plan.py").resolve()
    if not target.is_file():
        raise RuntimeError(f"Required platform helper missing: {target}")
    for mod in list(sys.modules.values()):
        mod_file = getattr(mod, "__file__", None)
        if mod_file is None:
            continue
        try:
            if Path(mod_file).resolve() == target:
                return mod
        except OSError:
            continue
    digest = hashlib.sha256(str(target).encode("utf-8")).hexdigest()[:16]
    mod_name = f"_retcon_infra_deploy_plan_{digest}"
    spec = importlib.util.spec_from_file_location(mod_name, target)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load platform helper: {target}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    try:
        spec.loader.exec_module(mod)
    except BaseException:
        sys.modules.pop(mod_name, None)
        raise
    return mod


deploy_plan = _load_deploy_plan()

PORTAL_STACK = "support-portal"
PORTAL_BUILD_HINT = "./demo/infra/build-images.sh --with-portal --env"
PORTAL_DEPLOY_CMD = "./demo/infra/portal-deploy.sh"
PORTAL_BOOTSTRAP_GROUPS = frozenset({"bootstrap_seed", "schema"})

_CATALOG_REV_RE = re.compile(r"^r([1-9][0-9]*)-([0-9a-f]{16})$")
_CATALOG_DIGEST_RE = re.compile(r"^[0-9a-f]{16}$")

# (logical_name, env_var, tf_output_and_var_key)
PORTAL_IMAGE_SPECS: tuple[tuple[str, str, str], ...] = (
    *deploy_plan.CORE_IMAGE_SPECS,
    ("portal-backend", "PORTAL_BACKEND_IMAGE", "portal_backend_image"),
    ("portal-web", "PORTAL_WEB_IMAGE", "portal_web_image"),
)
PORTAL_IMAGES: tuple[str, ...] = tuple(name for name, _, _ in PORTAL_IMAGE_SPECS)
PORTAL_IMAGE_TO_KEY: dict[str, str] = {name: key for name, _, key in PORTAL_IMAGE_SPECS}

# address -> (image_name, kind, module_address, type, name)
PORTAL_TARGETS: dict[str, tuple[str, str, str, str, str]] = {
    **deploy_plan.CORE_TARGETS,
    "google_cloud_run_v2_service.controller": (
        "portal-backend",
        "service",
        "",
        "google_cloud_run_v2_service",
        "controller",
    ),
    "google_cloud_run_v2_service.worker": (
        "portal-backend",
        "service",
        "",
        "google_cloud_run_v2_service",
        "worker",
    ),
    "google_cloud_run_v2_service.web": (
        "portal-web",
        "service",
        "",
        "google_cloud_run_v2_service",
        "web",
    ),
}

PORTAL_ALLOWED_OUTPUT_KEYS: frozenset[str] = deploy_plan.CORE_ALLOWED_OUTPUT_KEYS | frozenset(
    {
        "CURRENT_REV",
        "CURRENT_INTAKE",
        "CURRENT_PAUSED",
        "LEGACY_MISSING_CSV",
        "EXISTING_QUEUE",
        "LIVE_INSTANCE",
        "LIVE_DATABASE",
        "EVAL_SKIP_BOOTSTRAP_OK",
        "MARKER_EXISTS",
        "MARKER_CORRUPT",
        "MARKER_STATUS",
        "MARKER_BASE",
        "MARKER_TARGET",
        "MARKER_PATH",
        "REFRESH_NEEDED",
        "TARGET_REV",
        "OUT_QUEUE_NAME",
        "OUT_MCP_CATALOG_REVISION",
        "OUT_CONTROLLER_URL",
        "OUT_PORTAL_WEB_URL",
        "OUT_DASHBOARD_URL",
        "TF_VAR_portal_backend_image",
        "TF_VAR_portal_web_image",
    }
)


def parse_catalog_revision(rev: str) -> tuple[int, str]:
    m = _CATALOG_REV_RE.fullmatch(rev.strip())
    return (int(m.group(1)), m.group(2)) if m else (0, "")


def catalog_marker_path(
    state_dir: Path,
    backend_bucket: str,
    backend_prefix: str,
    project: str,
    region: str,
    name_prefix: str,
    spanner_instance: str,
    spanner_database: str,
) -> Path:
    scope = {
        "backend_bucket": backend_bucket,
        "backend_prefix": backend_prefix,
        "project": project,
        "region": region,
        "name_prefix": name_prefix,
        "spanner_instance": spanner_instance,
        "spanner_database": spanner_database,
    }
    digest = hashlib.sha256(
        json.dumps(scope, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()[:16]
    return state_dir / f"catalog-refresh-{digest}.json"


def read_portal_ops(outputs: dict[str, Any]) -> tuple[dict[str, str], list[str]]:
    res: dict[str, str] = {}
    missing: list[str] = []
    has_r, rev = deploy_plan.tf_out_value(outputs, "mcp_catalog_revision")
    if has_r:
        if not isinstance(rev, str):
            raise TypeError("Terraform output 'mcp_catalog_revision' must be a string.")
        res["CURRENT_REV"] = rev
    else:
        res["CURRENT_REV"] = ""
        missing.append("mcp_catalog_revision")
    for key, var in (("intake_enabled", "CURRENT_INTAKE"), ("schedules_paused", "CURRENT_PAUSED")):
        has_v, val = deploy_plan.tf_out_value(outputs, key)
        if has_v:
            if not isinstance(val, bool):
                raise TypeError(f"Terraform output '{key}' must be a boolean.")
            res[var] = "true" if val else "false"
        else:
            res[var] = "unknown"
            missing.append(key)
    has_q, q = deploy_plan.tf_out_value(outputs, "queue_name")
    if has_q and not isinstance(q, str):
        raise TypeError("Terraform output 'queue_name' must be a string.")
    res["EXISTING_QUEUE"] = q if has_q else ""
    return res, missing


def validate_incremental_plan(
    plan: Any,
    stack: str,
    current_images: dict[str, str],
    expected_images: dict[str, str],
    changed_images: set[str],
) -> tuple[bool, list[str], list[str], list[str]]:
    """Validate a saved Terraform plan JSON for incremental ``support-portal`` rollout."""
    if stack != PORTAL_STACK:
        return False, [f"unsupported stack '{stack}'"], [], []
    return tuple(  # type: ignore[return-value]
        deploy_plan.validate_incremental_plan(
            plan,
            stack,
            current_images,
            expected_images,
            changed_images,
            image_specs=PORTAL_IMAGE_SPECS,
            targets=PORTAL_TARGETS,
            optional_targets={},
            allow_guard_jobs=True,
        )
    )


def _emit(values: dict[str, str]) -> None:
    deploy_plan.emit_kv(values, allowed_keys=PORTAL_ALLOWED_OUTPUT_KEYS)


def _cmd_check_incremental(args: argparse.Namespace) -> int:
    return int(
        deploy_plan.run_check_incremental(
            args.plan_json,
            args.stack,
            args.current_images_json,
            args.expected_images_json,
            args.changed_images_json,
            as_json=args.json,
            image_specs=PORTAL_IMAGE_SPECS,
            targets=PORTAL_TARGETS,
            optional_targets={},
            allow_guard_jobs=True,
        )
    )


def _cmd_validate_images(_args: argparse.Namespace) -> int:
    try:
        out = deploy_plan.validate_images_from_env(PORTAL_IMAGE_SPECS)
    except ValueError as exc:
        return int(deploy_plan.die(str(exc)))
    _emit(out)
    return 0


def _cmd_extract_built(args: argparse.Namespace) -> int:
    try:
        out = deploy_plan.extract_built_images(args.digests_file, PORTAL_IMAGE_SPECS)
    except ValueError as exc:
        return int(deploy_plan.die(str(exc), 2))
    except TypeError as exc:
        return int(deploy_plan.die(str(exc), 1))
    _emit(out)
    return 0


def _cmd_resolve_preview(args: argparse.Namespace) -> int:
    try:
        outputs = deploy_plan.read_outputs_dict(args.outputs_file)
        out, missing = deploy_plan.resolve_preview_images(outputs, PORTAL_IMAGE_SPECS)
        ops, leg_missing = read_portal_ops(outputs) if not missing else ({}, [])
    except TypeError as exc:
        return int(deploy_plan.die(str(exc), 2))
    except ValueError as exc:
        msg = str(exc)
        return int(deploy_plan.die(msg, 2 if msg.startswith("cannot load JSON") else 1))
    if missing:
        deploy_plan.format_missing_preview_error(
            missing, build_hint=PORTAL_BUILD_HINT, deploy_cmd=PORTAL_DEPLOY_CMD
        )
        return 1
    out.update(ops)
    out["LEGACY_MISSING_CSV"] = ",".join(leg_missing)
    _emit(out)
    return 0


def _cmd_inspect_live(args: argparse.Namespace) -> int:
    try:
        outputs = deploy_plan.read_outputs_dict(args.outputs_file)
        out, missing = read_portal_ops(outputs)
        if not out["EXISTING_QUEUE"]:
            missing.append("queue_name")
        for key, var in (
            ("spanner_instance", "LIVE_INSTANCE"),
            ("spanner_database", "LIVE_DATABASE"),
        ):
            hv, val = deploy_plan.tf_out_value(outputs, key)
            if hv and not isinstance(val, str):
                raise TypeError(f"Terraform output '{key}' must be a string.")
            out[var] = val if hv else ""
        cur_imgs, img_missing = deploy_plan.inspect_live_images(
            outputs, PORTAL_IMAGE_SPECS, require_all=args.require_all
        )
    except TypeError as exc:
        return int(deploy_plan.die(str(exc), 2))
    except ValueError as exc:
        msg = str(exc)
        return int(deploy_plan.die(msg, 2 if msg.startswith("cannot load JSON") else 1))
    missing.extend(img_missing)
    if args.require_all and missing:
        return int(
            deploy_plan.die(
                "incremental rollout requires existing Terraform outputs "
                f"(missing: {','.join(missing)})."
            )
        )
    out["CURRENT_IMAGES_JSON"] = json.dumps(cur_imgs, sort_keys=True, separators=(",", ":"))
    _emit(out)
    return 0


def _cmd_inspect_eval(args: argparse.Namespace) -> int:
    try:
        ev = deploy_plan.load_json(args.eval_file)
    except ValueError as exc:
        return int(deploy_plan.die(str(exc), 2))
    if not isinstance(ev, dict):
        return int(deploy_plan.die("evaluate output must be a JSON object.", 2))
    out = dict(deploy_plan.inspect_eval_dict(ev))
    status = out.get("EVAL_STATUS", "unknown")
    changed_ni = set(ev.get("changed_non_image") or [])
    skip_ok = status in ("valid", "non_image_changed") and not (
        changed_ni & PORTAL_BOOTSTRAP_GROUPS
    )
    out["EVAL_SKIP_BOOTSTRAP_OK"] = "true" if skip_ok else "false"
    _emit(out)
    return 0


def _cmd_merge_images(args: argparse.Namespace) -> int:
    try:
        out = deploy_plan.merge_images(args.current_json, args.built_file, PORTAL_IMAGE_TO_KEY)
    except (ValueError, TypeError, json.JSONDecodeError) as exc:
        return int(deploy_plan.die(str(exc), 2))
    _emit(out)
    return 0


def _marker_kv(
    path: Path,
    exists: bool,
    corrupt: bool = False,
    status: str = "",
    base: str = "",
    target: str = "",
) -> dict[str, str]:
    return {
        "MARKER_EXISTS": "true" if exists else "false",
        "MARKER_CORRUPT": "true" if corrupt else "false",
        "MARKER_STATUS": status,
        "MARKER_BASE": base,
        "MARKER_TARGET": target,
        "MARKER_PATH": str(path),
    }


def _cmd_catalog_marker(args: argparse.Namespace) -> int:
    path = catalog_marker_path(
        Path(args.state_dir),
        args.backend_bucket,
        args.backend_prefix,
        args.project,
        args.region,
        args.name_prefix,
        args.spanner_instance,
        args.spanner_database,
    )
    if args.action == "clear":
        path.unlink(missing_ok=True)
        return 0
    if args.action == "write":
        deploy_plan.atomic_write_json(
            path,
            {
                "status": args.status,
                "base_revision": args.base_revision,
                "target_revision": args.target_revision,
            },
            mode=0o600,
        )
        return 0
    # Check symlink BEFORE exists() so broken symlinks fail closed as corrupt.
    if path.is_symlink():
        _emit(_marker_kv(path, exists=True, corrupt=True))
        return 0
    if not path.exists():
        _emit(_marker_kv(path, exists=False))
        return 0
    if not path.is_file():
        _emit(_marker_kv(path, exists=True, corrupt=True))
        return 0
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise TypeError("marker root is not an object")
        st, br, tr = data.get("status"), data.get("base_revision"), data.get("target_revision")
        if st not in ("applying", "pending") or not isinstance(br, str) or not isinstance(tr, str):
            raise ValueError("invalid marker fields")
        _emit(_marker_kv(path, exists=True, status=st, base=br, target=tr))
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        _emit(_marker_kv(path, exists=True, corrupt=True))
    return 0


def _cmd_catalog_decide(args: argparse.Namespace) -> int:
    try:
        data = deploy_plan.load_json(args.apply_json_file)
    except ValueError as exc:
        return int(deploy_plan.die(str(exc)))
    if not isinstance(data, dict) or not isinstance(data.get("mcp_catalog_changed"), bool):
        return int(
            deploy_plan.die(
                "retcon apply --json must be an object with boolean 'mcp_catalog_changed'."
            )
        )
    digest = data.get("mcp_catalog_digest")
    if not isinstance(digest, str) or not _CATALOG_DIGEST_RE.fullmatch(digest):
        return int(
            deploy_plan.die(
                f"retcon apply --json 'mcp_catalog_digest' must be 16 lowercase hex chars, got {digest!r}."
            )
        )
    cur_seq, cur_dig = parse_catalog_revision(args.current_revision)
    p_seq, p_dig = parse_catalog_revision(args.prior_marker_target)
    if (
        not args.prior_marker_status
        and not data["mcp_catalog_changed"]
        and cur_seq >= 1
        and cur_dig == digest
    ):
        _emit({"REFRESH_NEEDED": "false", "TARGET_REV": f"r{cur_seq}-{cur_dig}"})
        return 0
    if args.prior_marker_status == "pending" and p_dig == digest and p_seq > cur_seq:
        target = f"r{p_seq}-{p_dig}"
    else:
        target = f"r{max(cur_seq, p_seq) + 1}-{digest}"
    _emit({"REFRESH_NEEDED": "true", "TARGET_REV": target})
    return 0


def _cmd_invoke_seed(args: argparse.Namespace) -> int:
    parsed = urllib.parse.urlparse(args.url)
    host = (parsed.hostname or "").lower()
    is_loopback = parsed.scheme == "http" and host in {"127.0.0.1", "localhost", "::1"}
    if not parsed.netloc or (parsed.scheme != "https" and not is_loopback):
        return int(deploy_plan.die("seed URL must use https (or http for loopback)."))
    if args.timeout <= 0:
        return int(deploy_plan.die("--timeout must be positive.", 2))

    token = sys.stdin.read().strip() if args.token_stdin else ""
    if not token:
        return int(deploy_plan.die("empty seed identity token."))
    if "\r" in token or "\n" in token:
        return int(deploy_plan.die("seed identity token contains invalid whitespace."))

    def _scrub(text: str) -> str:
        return text.replace(token, "<redacted>")

    payload = json.dumps({"enable_intake": bool(args.enable_intake)}).encode("utf-8")
    req = urllib.request.Request(
        args.url,
        data=payload,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=args.timeout) as resp:
            status = int(resp.status)
            raw = _scrub(resp.read().decode("utf-8", errors="replace"))
    except urllib.error.HTTPError as exc:
        try:
            err_body = _scrub(exc.read().decode("utf-8", errors="replace").strip())
        except OSError:
            err_body = ""
        if len(err_body) > 400:
            err_body = err_body[:400] + "..."
        detail = f": {err_body}" if err_body else ""
        return int(deploy_plan.die(f"controller seed request failed with HTTP {exc.code}{detail}"))
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return int(
            deploy_plan.die(
                f"controller seed request failed ({type(exc).__name__}): {_scrub(str(exc))}"
            )
        )

    if status != 200:
        return int(deploy_plan.die(f"controller seed request returned unexpected HTTP {status}."))
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        return int(deploy_plan.die(f"controller seed response is not valid JSON: {exc}"))
    if not isinstance(data, dict) or data.get("seeded") is not True:
        return int(deploy_plan.die(f"controller seed did not confirm seeded=true: {raw[:400]}"))
    if args.enable_intake and data.get("intake_enabled") is not True:
        return int(
            deploy_plan.die(f"controller seed did not confirm intake_enabled=true: {raw[:400]}")
        )
    print(
        "Controller seed succeeded "
        f"(already_seeded={data.get('already_seeded')}, "
        f"seed_version={data.get('seed_version')}, "
        f"intake_enabled={data.get('intake_enabled')})."
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="portal_plan.py")
    sub = p.add_subparsers(dest="cmd", required=True)

    sp = sub.add_parser("check-incremental")
    sp.add_argument("plan_json")
    sp.add_argument("--stack", required=True, choices=(PORTAL_STACK,))
    sp.add_argument("--current-images-json", required=True)
    sp.add_argument("--expected-images-json", required=True)
    sp.add_argument("--changed-images-json", required=True)
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=_cmd_check_incremental)

    for name, fn in (
        ("validate-images", _cmd_validate_images),
        ("extract-built", _cmd_extract_built),
        ("resolve-preview", _cmd_resolve_preview),
        ("inspect-live", _cmd_inspect_live),
    ):
        sp = sub.add_parser(name)
        sp.add_argument("--stack", required=True, choices=(PORTAL_STACK,))
        if name == "extract-built":
            sp.add_argument("--digests-file", required=True)
        if name in ("resolve-preview", "inspect-live"):
            sp.add_argument("--outputs-file", required=True)
        if name == "inspect-live":
            sp.add_argument("--require-all", action="store_true")
        sp.set_defaults(func=fn)

    sp = sub.add_parser("inspect-eval")
    sp.add_argument("eval_file")
    sp.set_defaults(func=_cmd_inspect_eval)

    sp = sub.add_parser("merge-images")
    sp.add_argument("--current-json", required=True)
    sp.add_argument("--built-file", default="")
    sp.set_defaults(func=_cmd_merge_images)

    sp = sub.add_parser("catalog-marker")
    sp.add_argument("action", choices=("read", "write", "clear"))
    for flag in (
        "--state-dir",
        "--backend-bucket",
        "--backend-prefix",
        "--project",
        "--region",
        "--name-prefix",
        "--spanner-instance",
        "--spanner-database",
    ):
        sp.add_argument(flag, required=True)
    sp.add_argument("--status", choices=("applying", "pending"), default="applying")
    sp.add_argument("--base-revision", default="")
    sp.add_argument("--target-revision", default="")
    sp.set_defaults(func=_cmd_catalog_marker)

    sp = sub.add_parser("catalog-decide")
    sp.add_argument("--apply-json-file", required=True)
    sp.add_argument("--current-revision", required=True)
    sp.add_argument("--prior-marker-status", default="")
    sp.add_argument("--prior-marker-target", default="")
    sp.set_defaults(func=_cmd_catalog_decide)

    sp = sub.add_parser("invoke-seed")
    sp.add_argument("--url", required=True)
    sp.add_argument("--token-stdin", action="store_true")
    sp.add_argument("--enable-intake", action="store_true")
    sp.add_argument("--timeout", type=float, default=300.0)
    sp.set_defaults(func=_cmd_invoke_seed)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
