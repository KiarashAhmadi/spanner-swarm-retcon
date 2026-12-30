#!/usr/bin/env python3
"""Standard-library helpers for Retcon deployment wrappers.

Provides CSV principal normalization, immutable image checks, Terraform output
and evaluation helpers, atomic MCP catalog-refresh marker management,
`retcon apply --json` decision logic, and fail-closed structural validation of
saved Terraform plan JSON (`show -json`).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

_IMMUTABLE_IMAGE_RE = re.compile(
    r"^[a-z0-9._-]+(?::[0-9]+)?(?:/[a-z0-9._-]+)+(?::[A-Za-z0-9_.-]+)?@sha256:[0-9a-f]{64}$"
)
_CATALOG_REV_RE = re.compile(r"^r([1-9][0-9]*)-([0-9a-f]{16})$")
_CATALOG_DIGEST_RE = re.compile(r"^[0-9a-f]{16}$")
_GUARD_ADDRESS_RE = re.compile(r'^module\.retcon\.google_cloud_run_v2_job\.guard\["([^"\\]+)"\]$')
_PRINCIPAL_PREFIXES = ("user:", "group:", "serviceAccount:", "domain:")
_ALLOWED_OUTPUT_KEYS = frozenset(
    {
        "PREVIEW_SUPPLIED_CSV",
        "PREVIEW_LINES",
        "CURRENT_REV",
        "CURRENT_INTAKE",
        "CURRENT_PAUSED",
        "LEGACY_MISSING_CSV",
        "EXISTING_QUEUE",
        "LIVE_INSTANCE",
        "LIVE_DATABASE",
        "CURRENT_IMAGES_JSON",
        "EXPECTED_IMAGES_JSON",
        "CHANGED_IMAGES_JSON",
        "CHANGED_CSV",
        "EVAL_ELIGIBLE",
        "EVAL_STATUS",
        "EVAL_BUILD_CSV",
        "EVAL_REASONS",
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
        "TF_VAR_controlplane_image",
        "TF_VAR_dashboard_image",
        "TF_VAR_mcp_image",
        "TF_VAR_portal_backend_image",
        "TF_VAR_portal_web_image",
    }
)

# (logical_name, env_var, tf_output_and_var_key)
_IMAGE_SPECS: dict[str, tuple[tuple[str, str, str], ...]] = {
    "runtime": (
        ("controlplane", "RETCON_CONTROLPLANE_IMAGE", "controlplane_image"),
        ("dashboard", "RETCON_DASHBOARD_IMAGE", "dashboard_image"),
        ("mcp", "RETCON_MCP_IMAGE", "mcp_image"),
    ),
    "support-portal": (
        ("controlplane", "RETCON_CONTROLPLANE_IMAGE", "controlplane_image"),
        ("dashboard", "RETCON_DASHBOARD_IMAGE", "dashboard_image"),
        ("mcp", "RETCON_MCP_IMAGE", "mcp_image"),
        ("portal-backend", "PORTAL_BACKEND_IMAGE", "portal_backend_image"),
        ("portal-web", "PORTAL_WEB_IMAGE", "portal_web_image"),
    ),
}
_STACK_IMAGES = {s: tuple(n for n, _, _ in specs) for s, specs in _IMAGE_SPECS.items()}
_IMAGE_TO_KEY = {n: k for specs in _IMAGE_SPECS.values() for n, _, k in specs}

# address -> (image_name, kind, module_address, type, name)
_RUNTIME_TARGETS: dict[str, tuple[str, str, str, str, str]] = {
    "module.retcon.google_cloud_run_v2_service.coordinator": (
        "controlplane",
        "service",
        "module.retcon",
        "google_cloud_run_v2_service",
        "coordinator",
    ),
    "module.retcon.google_cloud_run_v2_service.dashboard": (
        "dashboard",
        "service",
        "module.retcon",
        "google_cloud_run_v2_service",
        "dashboard",
    ),
    "module.retcon.google_cloud_run_v2_service.mcp": (
        "mcp",
        "service",
        "module.retcon",
        "google_cloud_run_v2_service",
        "mcp",
    ),
}
_RUNTIME_OPTIONAL_TARGETS: dict[str, tuple[str, str, str, str, str, int]] = {
    "google_cloud_run_v2_service.mcp_b[0]": (
        "mcp",
        "service",
        "",
        "google_cloud_run_v2_service",
        "mcp_b",
        0,
    ),
}
_STACK_TARGETS: dict[str, dict[str, tuple[str, str, str, str, str]]] = {
    "runtime": _RUNTIME_TARGETS,
    "support-portal": {
        **_RUNTIME_TARGETS,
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
    },
}
_REQUIRED_TARGETS = {
    stack: {
        img: tuple(addr for addr, meta in targets.items() if meta[0] == img)
        for img in _STACK_IMAGES[stack]
    }
    for stack, targets in _STACK_TARGETS.items()
}
_IMAGE_PATHS: dict[str, tuple[str | int, ...]] = {
    "service": ("template", 0, "containers", 0, "image"),
    "job": ("template", 0, "template", 0, "containers", 0, "image"),
}
_COMMON_UNKNOWN = frozenset(
    {
        "conditions",
        "etag",
        "generation",
        "last_modifier",
        "observed_generation",
        "reconciling",
        "terminal_condition",
        "update_time",
    }
)
_ALLOWED_UNKNOWN = {
    "service": _COMMON_UNKNOWN
    | {"latest_created_revision", "latest_ready_revision", "traffic_statuses"},
    "job": _COMMON_UNKNOWN | {"execution_count", "latest_created_execution"},
}


def _die(msg: str, code: int = 1) -> int:
    print(f"Error: {msg}", file=sys.stderr)
    return code


def _emit_kv(values: dict[str, str]) -> None:
    """Write allowlisted KEY\\0VALUE\\0 records to stdout (never evaluated by a shell)."""
    chunks: list[bytes] = []
    for key, val in values.items():
        if key not in _ALLOWED_OUTPUT_KEYS or "\x00" in key:
            raise ValueError(f"disallowed output key: {key!r}")
        if "\x00" in val:
            raise ValueError(f"NUL byte disallowed in value for {key!r}")
        chunks.extend((key.encode("utf-8"), b"\x00", val.encode("utf-8"), b"\x00"))
    sys.stdout.buffer.write(b"".join(chunks))
    sys.stdout.buffer.flush()


def _load_json(path: str) -> Any:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"cannot load JSON from {path}: {exc}") from exc


def _atomic_write_json(path: Path, payload: Any, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    data = (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        try:
            os.fchmod(fd, mode)
            view = memoryview(data)
            while view:
                view = view[os.write(fd, view) :]
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp_name, path)
    except BaseException:
        Path(tmp_name).unlink(missing_ok=True)
        raise


def _fmt_path(path: tuple[str | int, ...]) -> str:
    out = "".join(
        f"[{s}]" if isinstance(s, int) else (f".{s}" if i else s) for i, s in enumerate(path)
    )
    return out or "<root>"


def _tf_out_value(outputs: dict[str, Any], key: str) -> tuple[bool, Any]:
    if key not in outputs:
        return False, None
    entry = outputs[key]
    if not isinstance(entry, dict) or "value" not in entry:
        raise TypeError(f"Terraform output '{key}' must be an object containing 'value'.")
    if entry["value"] is None:
        return False, None
    return True, entry["value"]


def normalize_principals_csv(raw: str) -> list[str]:
    out: list[str] = []
    for item in raw.split(","):
        s = item.strip()
        if not s:
            continue
        if s.startswith(_PRINCIPAL_PREFIXES):
            out.append(s)
        elif s.endswith(".gserviceaccount.com"):
            out.append(f"serviceAccount:{s}")
        else:
            out.append(f"user:{s}")
    return out


def normalize_emails_csv(raw: str) -> list[str]:
    out: list[str] = []
    for item in raw.split(","):
        s = item.strip()
        if not s:
            continue
        for prefix in ("user:", "serviceAccount:"):
            s = s.removeprefix(prefix)
        out.append(s.lower())
    return out


def is_immutable_image_ref(ref: str) -> bool:
    return bool(
        ref and ref == ref.strip() and ref != "placeholder" and _IMMUTABLE_IMAGE_RE.fullmatch(ref)
    )


def parse_catalog_revision(rev: str) -> tuple[int, str]:
    m = _CATALOG_REV_RE.fullmatch(rev.strip())
    return (int(m.group(1)), m.group(2)) if m else (0, "")


def find_deletions(plan: Any) -> list[str]:
    if not isinstance(plan, dict):
        raise TypeError("Terraform plan JSON root must be an object.")
    if plan.get("errored"):
        raise ValueError("Terraform plan JSON reports errored=true.")
    rcs = plan.get("resource_changes")
    if rcs is None:
        return []
    if not isinstance(rcs, list):
        raise TypeError("Terraform plan JSON resource_changes must be a list.")
    deletions: list[str] = []
    for idx, rc in enumerate(rcs):
        if not isinstance(rc, dict) or not isinstance(rc.get("change"), dict):
            raise TypeError(f"resource_changes[{idx}] must be an object with a change object.")
        change = rc["change"]
        actions = change.get("actions")
        replace_paths = change.get("replace_paths") or []
        if not isinstance(actions, list) or not isinstance(replace_paths, list):
            raise TypeError(f"resource_changes[{idx}].change actions/replace_paths must be lists.")
        if "delete" in actions or replace_paths:
            deletions.append(str(rc.get("address") or f"<unnamed resource_changes[{idx}]>"))
    return deletions


def _match_target(stack: str, rc: dict[str, Any]) -> tuple[str, str] | None:
    addr = rc.get("address")
    if not isinstance(addr, str) or not addr or rc.get("mode") != "managed":
        return None
    mod = rc.get("module_address")
    exact = _STACK_TARGETS[stack].get(addr)
    if exact is not None:
        img, kind, exp_mod, exp_type, exp_name = exact
        if (
            rc.get("type") == exp_type
            and rc.get("name") == exp_name
            and rc.get("index") is None
            and (exp_mod if mod is None else str(mod)) == exp_mod
        ):
            return img, kind
        return None
    if stack == "runtime":
        opt = _RUNTIME_OPTIONAL_TARGETS.get(addr)
        if opt is not None:
            img, kind, exp_mod, exp_type, exp_name, exp_idx = opt
            idx = rc.get("index")
            idx_ok = idx is None or (type(idx) is int and idx == exp_idx)
            if (
                rc.get("type") == exp_type
                and rc.get("name") == exp_name
                and idx_ok
                and (exp_mod if mod is None else str(mod)) == exp_mod
            ):
                return img, kind
            return None
    gm = _GUARD_ADDRESS_RE.fullmatch(addr)
    if gm and rc.get("type") == "google_cloud_run_v2_job" and rc.get("name") == "guard":
        if ("module.retcon" if mod is None else str(mod)) != "module.retcon":
            return None
        idx = rc.get("index")
        if idx is not None and (not isinstance(idx, str) or idx != gm.group(1)):
            return None
        return "controlplane", "job"
    return None


def _collect_unknowns(
    node: Any, path: tuple[str | int, ...], out: set[tuple[str | int, ...]]
) -> str | None:
    if node in (None, False):
        return None
    if node is True:
        out.add(path)
        return None
    if isinstance(node, dict):
        for k, v in node.items():
            if not isinstance(k, str):
                return f"non-string key in after_unknown at {_fmt_path(path)}"
            if err := _collect_unknowns(v, path + (k,), out):
                return err
        return None
    if isinstance(node, list):
        for i, v in enumerate(node):
            if err := _collect_unknowns(v, path + (i,), out):
                return err
        return None
    return f"unexpected after_unknown type {type(node).__name__} at {_fmt_path(path)}"


def _is_sensitive_at(node: Any, path: tuple[str | int, ...]) -> bool:
    cur = node
    for seg in path:
        if cur is True:
            return True
        if (isinstance(seg, str) and isinstance(cur, dict) and seg in cur) or (
            isinstance(seg, int) and isinstance(cur, list) and 0 <= seg < len(cur)
        ):
            cur = cur[seg]
        else:
            return False
    return cur is True


def _extract_image(obj: dict[str, Any], kind: str) -> tuple[str | None, str | None]:
    cur: Any = obj
    blocks = ("template", "template", "containers") if kind == "job" else ("template", "containers")
    for blk in blocks:
        lst = cur.get(blk) if isinstance(cur, dict) else None
        if not isinstance(lst, list) or len(lst) != 1 or not isinstance(lst[0], dict):
            return None, f"{blk} must be a single-element block"
        cur = lst[0]
    img = cur.get("image")
    if not isinstance(img, str) or not img:
        return None, "containers[0].image must be a non-empty string"
    return img, None


def _diff_objects(
    before: Any,
    after: Any,
    path: tuple[str | int, ...],
    img_path: tuple[str | int, ...],
    unknowns: set[tuple[str | int, ...]],
    diffs: list[str],
) -> None:
    if path == img_path or path in unknowns:
        return
    if type(before) is not type(after):
        diffs.append(_fmt_path(path))
    elif isinstance(before, dict):
        for k in sorted(set(before) | set(after)):
            cp = path + (k,)
            if cp in unknowns:
                continue
            if k not in before or k not in after:
                diffs.append(_fmt_path(cp))
            else:
                _diff_objects(before[k], after[k], cp, img_path, unknowns, diffs)
    elif isinstance(before, list):
        if len(before) != len(after):
            diffs.append(_fmt_path(path))
        else:
            for i, (bi, ai) in enumerate(zip(before, after, strict=True)):
                _diff_objects(bi, ai, path + (i,), img_path, unknowns, diffs)
    elif before != after:
        diffs.append(_fmt_path(path))


def _check_update_resource(
    addr: str,
    image_name: str,
    kind: str,
    change: dict[str, Any],
    current_images: dict[str, str],
    expected_images: dict[str, str],
    changed_images: set[str],
) -> list[str]:
    if image_name not in changed_images:
        return [f"{addr}: unexpected update because image '{image_name}' digest did not change."]
    before, after = change.get("before"), change.get("after")
    if not isinstance(before, dict) or not isinstance(after, dict):
        return [f"{addr}: update change before/after must both be objects."]
    b_img, b_err = _extract_image(before, kind)
    a_img, a_err = _extract_image(after, kind)
    if b_err or not b_img:
        return [f"{addr}: invalid before state ({b_err})."]
    if a_err or not a_img:
        return [f"{addr}: invalid after state ({a_err})."]
    if b_img != current_images[image_name]:
        return [
            f"{addr}: prior image '{b_img}' does not match expected live output '{current_images[image_name]}'."
        ]
    if a_img != expected_images[image_name]:
        return [
            f"{addr}: planned image '{a_img}' does not match expected '{expected_images[image_name]}'."
        ]
    if b_img == a_img:
        return [f"{addr}: planned update does not change container image (ambiguous update)."]
    img_path = _IMAGE_PATHS[kind]
    if _is_sensitive_at(change.get("before_sensitive"), img_path) or _is_sensitive_at(
        change.get("after_sensitive"), img_path
    ):
        return [f"{addr}: container image attribute is marked sensitive."]
    unknowns: set[tuple[str | int, ...]] = set()
    if "after_unknown" in change and (
        err := _collect_unknowns(change["after_unknown"], (), unknowns)
    ):
        return [f"{addr}: {err}."]
    errs: list[str] = []
    allowed_u = _ALLOWED_UNKNOWN[kind]
    for up in sorted(unknowns):
        if len(up) != 1 or not isinstance(up[0], str) or up[0] not in allowed_u:
            errs.append(f"{addr}: disallowed unknown attribute '{_fmt_path(up)}'.")
        elif after.get(up[0]) is not None:
            errs.append(f"{addr}: unknown attribute '{up[0]}' has non-null after value.")
    if errs:
        return errs
    diffs: list[str] = []
    _diff_objects(before, after, (), img_path, unknowns, diffs)
    if diffs:
        return [f"{addr}: disallowed attribute change(s): {', '.join(diffs)}."]
    return []


def validate_incremental_plan(
    plan: Any,
    stack: str,
    current_images: dict[str, str],
    expected_images: dict[str, str],
    changed_images: set[str],
) -> tuple[bool, list[str], list[str], list[str]]:
    """Validate saved Terraform plan JSON for incremental image-only rollout."""
    if stack not in _STACK_IMAGES:
        return False, [f"unsupported stack '{stack}'"], [], []
    if not isinstance(plan, dict):
        return False, ["Terraform plan JSON root must be an object."], [], []
    reasons: list[str] = []
    if plan.get("format_version") is not None and not isinstance(plan["format_version"], str):
        reasons.append("Terraform plan format_version must be a string.")
    if plan.get("errored"):
        reasons.append("Terraform plan reports errored=true.")
    if plan.get("deferred_changes"):
        reasons.append("Terraform plan contains deferred_changes (ambiguous).")
    rcs = plan.get("resource_changes")
    if not isinstance(rcs, list):
        return False, [*reasons, "Terraform plan JSON is missing resource_changes list."], [], []
    stack_imgs = set(_STACK_IMAGES[stack])
    if set(current_images) != stack_imgs or set(expected_images) != stack_imgs:
        reasons.append(f"image map keys do not match stack '{stack}' ({sorted(stack_imgs)}).")
    elif not all(
        is_immutable_image_ref(current_images[k]) and is_immutable_image_ref(expected_images[k])
        for k in stack_imgs
    ):
        reasons.append("current_images and expected_images must be immutable digest references.")
    if changed_images - stack_imgs:
        reasons.append(f"unknown changed image name(s): {sorted(changed_images - stack_imgs)}.")
    if reasons:
        return False, reasons, [], []

    seen: set[str] = set()
    updated_resources: list[str] = []
    updated_by_image: dict[str, set[str]] = {k: set() for k in stack_imgs}
    present_guards: set[str] = set()
    present_optional: dict[str, set[str]] = {k: set() for k in stack_imgs}

    for idx, rc in enumerate(rcs):
        if not isinstance(rc, dict) or not isinstance(rc.get("address"), str) or not rc["address"]:
            reasons.append(f"resource_changes[{idx}] must be an object with a valid address.")
            continue
        addr = rc["address"]
        if (
            rc.get("deposed")
            or addr in seen
            or (rc.get("previous_address") and rc["previous_address"] != addr)
        ):
            reasons.append(f"{addr}: deposed, duplicate, or moved resource is not allowed.")
            continue
        seen.add(addr)
        mode, change = rc.get("mode"), rc.get("change")
        actions = change.get("actions") if isinstance(change, dict) else None
        if (
            mode not in ("managed", "data")
            or not isinstance(change, dict)
            or not isinstance(actions, list)
            or not all(isinstance(a, str) for a in actions)
        ):
            reasons.append(f"{addr}: invalid mode, change, or actions.")
            continue
        rp = change.get("replace_paths") or []
        if change.get("importing") or not isinstance(rp, list) or rp or rc.get("action_reason"):
            reasons.append(f"{addr}: import, replace_paths, or action_reason is not allowed.")
            continue
        if mode == "data":
            if actions not in (["no-op"], ["read"]):
                reasons.append(f"{addr}: data source has disallowed action(s) {actions}.")
            continue
        matched = _match_target(stack, rc)
        if matched and matched[1] == "job":
            present_guards.add(addr)
        elif matched and stack == "runtime" and addr in _RUNTIME_OPTIONAL_TARGETS:
            present_optional[matched[0]].add(addr)
        if actions == ["no-op"]:
            if matched and matched[0] in changed_images:
                b_obj, a_obj = change.get("before"), change.get("after")
                exp = expected_images[matched[0]]
                ok_same = (
                    isinstance(b_obj, dict)
                    and isinstance(a_obj, dict)
                    and _extract_image(b_obj, matched[1])[0] == exp
                    and _extract_image(a_obj, matched[1])[0] == exp
                )
                if not ok_same:
                    reasons.append(
                        f"{addr}: remained no-op even though image '{matched[0]}' digest changed."
                    )
            continue
        if actions != ["update"]:
            reasons.append(
                f"{addr}: disallowed action(s) {actions} (only in-place ['update'] allowed)."
            )
            continue
        if not matched:
            reasons.append(
                f"{addr}: resource is not in the incremental image-only update allowlist."
            )
            continue
        errs = _check_update_resource(
            addr, matched[0], matched[1], change, current_images, expected_images, changed_images
        )
        if errs:
            reasons.extend(errs)
        else:
            updated_resources.append(addr)
            updated_by_image[matched[0]].add(addr)

    updated_outputs: list[str] = []
    out_changes = plan.get("output_changes")
    if out_changes is not None:
        if not isinstance(out_changes, dict):
            reasons.append("Terraform plan output_changes must be an object.")
        else:
            key_to_img = {_IMAGE_TO_KEY[k]: k for k in stack_imgs}
            for name, oc in sorted(out_changes.items()):
                oa = oc.get("actions") if isinstance(oc, dict) else None
                img = key_to_img.get(name)
                if not isinstance(oc, dict) or not isinstance(oa, list):
                    reasons.append(f"output '{name}': invalid change entry.")
                elif oa == ["no-op"]:
                    if img in changed_images and oc.get("after") != expected_images[img]:
                        reasons.append(
                            f"output '{name}': remained no-op even though image '{img}' digest changed."
                        )
                elif oa != ["update"] or img not in changed_images:
                    reasons.append(f"output '{name}': disallowed or unexpected output change {oa}.")
                elif (
                    oc.get("after_unknown")
                    or oc.get("before_sensitive")
                    or oc.get("after_sensitive")
                ):
                    reasons.append(f"output '{name}': unknown or sensitive output update.")
                elif oc.get("before") != current_images[img]:
                    reasons.append(
                        f"output '{name}': prior value does not match expected live image digest."
                    )
                elif oc.get("after") != expected_images[img]:
                    reasons.append(
                        f"output '{name}': planned value does not match expected image digest."
                    )
                else:
                    updated_outputs.append(name)

    if not reasons:
        if not changed_images:
            reasons.append("plan reported changes even though no image digest changed.")
        elif not updated_resources:
            reasons.append("plan reported changes but contains no allowed resource updates.")
        else:
            for img in sorted(changed_images):
                req = (
                    set(_REQUIRED_TARGETS[stack][img])
                    | (present_guards if img == "controlplane" else set())
                    | present_optional[img]
                )
                if missing := sorted(req - updated_by_image[img]):
                    reasons.append(
                        f"image '{img}' changed but expected resource(s) were not updated: {', '.join(missing)}."
                    )

    return not reasons, reasons, sorted(updated_resources), sorted(updated_outputs)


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


def _cmd_csv(args: argparse.Namespace) -> int:
    fn = normalize_principals_csv if args.kind == "principals" else normalize_emails_csv
    print(json.dumps(fn(args.csv)))
    return 0


def _cmd_check_deletions(args: argparse.Namespace) -> int:
    try:
        for addr in find_deletions(_load_json(args.plan_json)):
            print(addr)
        return 0
    except (ValueError, TypeError) as exc:
        return _die(str(exc), 2)


def _cmd_check_incremental(args: argparse.Namespace) -> int:
    try:
        plan = _load_json(args.plan_json)
        cur = json.loads(args.current_images_json)
        exp = json.loads(args.expected_images_json)
        chg = json.loads(args.changed_images_json)
    except (ValueError, json.JSONDecodeError) as exc:
        return _die(str(exc), 2)
    if not (isinstance(cur, dict) and isinstance(exp, dict) and isinstance(chg, list)):
        return _die("image arguments must be two JSON objects and a JSON list.", 2)
    ok, reasons, ur, uo = validate_incremental_plan(plan, args.stack, cur, exp, set(chg))
    if args.json:
        print(
            json.dumps(
                {"ok": ok, "reasons": reasons, "updated_resources": ur, "updated_outputs": uo},
                sort_keys=True,
            )
        )
    elif not ok:
        for r in reasons:
            print(f"  - {r}", file=sys.stderr)
    return 0 if ok else 1


def _cmd_validate_images(args: argparse.Namespace) -> int:
    out: dict[str, str] = {}
    for name, env_name, key in _IMAGE_SPECS[args.stack]:
        val = os.environ.get(env_name, "")
        if not val:
            return _die(f"Set {env_name} when using --skip-build.")
        if not is_immutable_image_ref(val):
            return _die(
                f"{env_name} must be an immutable digest (<registry>/<repo>/<name>@sha256:<64-hex>), got {val!r}."
            )
        out[f"TF_VAR_{key}"] = val
    _emit_kv(out)
    return 0


def _cmd_extract_built(args: argparse.Namespace) -> int:
    try:
        data = _load_json(args.digests_file)
    except ValueError as exc:
        return _die(str(exc), 2)
    if not isinstance(data, dict):
        return _die("built digests file must be a JSON object.")
    out: dict[str, str] = {}
    for name, _, key in _IMAGE_SPECS[args.stack]:
        val = data.get(name, "")
        if not isinstance(val, str) or not is_immutable_image_ref(val):
            return _die(f"built {name} image is missing or not an immutable digest: {val!r}.")
        out[f"TF_VAR_{key}"] = val
    _emit_kv(out)
    return 0


def _read_outputs_dict(path: str) -> dict[str, Any]:
    data = _load_json(path)
    if not isinstance(data, dict):
        raise TypeError("terraform output JSON must be an object.")
    return data


def _read_portal_ops(outputs: dict[str, Any]) -> tuple[dict[str, str], list[str]]:
    res: dict[str, str] = {}
    missing: list[str] = []
    has_r, rev = _tf_out_value(outputs, "mcp_catalog_revision")
    if has_r:
        if not isinstance(rev, str):
            raise TypeError("Terraform output 'mcp_catalog_revision' must be a string.")
        res["CURRENT_REV"] = rev
    else:
        res["CURRENT_REV"] = ""
        missing.append("mcp_catalog_revision")
    for key, var in (("intake_enabled", "CURRENT_INTAKE"), ("schedules_paused", "CURRENT_PAUSED")):
        has_v, val = _tf_out_value(outputs, key)
        if has_v:
            if not isinstance(val, bool):
                raise TypeError(f"Terraform output '{key}' must be a boolean.")
            res[var] = "true" if val else "false"
        else:
            res[var] = "unknown"
            missing.append(key)
    has_q, q = _tf_out_value(outputs, "queue_name")
    if has_q and not isinstance(q, str):
        raise TypeError("Terraform output 'queue_name' must be a string.")
    res["EXISTING_QUEUE"] = q if has_q else ""
    return res, missing


def _cmd_resolve_preview(args: argparse.Namespace) -> int:
    try:
        outputs = _read_outputs_dict(args.outputs_file)
        out: dict[str, str] = {}
        supplied, missing, lines = [], [], []
        for name, env_name, key in _IMAGE_SPECS[args.stack]:
            ev = os.environ.get(env_name, "")
            if ev:
                if not is_immutable_image_ref(ev):
                    return _die(
                        f"{env_name} must be an immutable digest (no placeholder/tags), got {ev!r}."
                    )
                supplied.append(name)
                src, ref = "supplied", ev
            else:
                has_v, ov = _tf_out_value(outputs, key)
                if has_v and not isinstance(ov, str):
                    raise TypeError(f"Terraform output '{key}' must be a string.")
                if has_v and ov:
                    if not is_immutable_image_ref(ov):
                        return _die(
                            f"Terraform output {key} must be an immutable digest, got {ov!r}."
                        )
                    src, ref = "current", ov
                else:
                    missing.append(f"{name} (env {env_name} / output {key})")
                    continue
            out[f"TF_VAR_{key}"] = ref
            lines.append(f"  {name + ':':<15} {src} ({ref})")
        if missing:
            print(
                "Error: cannot run --plan-only without real immutable image digests (placeholder refs are forbidden):",
                file=sys.stderr,
            )
            for m in missing:
                print(f"  - missing {m}", file=sys.stderr)
            build_flag = " --with-portal" if args.stack == "support-portal" else ""
            cmd = (
                "./demo/infra/portal-deploy.sh"
                if args.stack == "support-portal"
                else "./infra/deploy.sh"
            )
            print(
                f"Build images explicitly with './infra/build-images.sh{build_flag} --env' or run '{cmd}' first.",
                file=sys.stderr,
            )
            return 1
        out["PREVIEW_SUPPLIED_CSV"] = ",".join(supplied)
        out["PREVIEW_LINES"] = "\n".join(lines)
        if args.stack == "support-portal":
            ops, leg_missing = _read_portal_ops(outputs)
            out.update(ops)
            out["LEGACY_MISSING_CSV"] = ",".join(leg_missing)
        _emit_kv(out)
        return 0
    except (ValueError, TypeError) as exc:
        return _die(str(exc), 2)


def _cmd_inspect_live(args: argparse.Namespace) -> int:
    try:
        outputs = _read_outputs_dict(args.outputs_file)
        out: dict[str, str] = {}
        cur_imgs: dict[str, str] = {}
        missing: list[str] = []
        if args.stack == "support-portal":
            ops, leg_missing = _read_portal_ops(outputs)
            out.update(ops)
            missing.extend(leg_missing)
            if not ops["EXISTING_QUEUE"]:
                missing.append("queue_name")
            for k, v in (
                ("spanner_instance", "LIVE_INSTANCE"),
                ("spanner_database", "LIVE_DATABASE"),
            ):
                hv, val = _tf_out_value(outputs, k)
                if hv and not isinstance(val, str):
                    raise TypeError(f"Terraform output '{k}' must be a string.")
                out[v] = val if hv else ""
        for name, _, key in _IMAGE_SPECS[args.stack]:
            hv, val = _tf_out_value(outputs, key)
            if hv and not isinstance(val, str):
                raise TypeError(f"Terraform output '{key}' must be a string.")
            if not hv or not val:
                missing.append(key)
            else:
                if args.require_all and not is_immutable_image_ref(val):
                    return _die(f"Terraform output {key} must be an immutable digest, got {val!r}.")
                cur_imgs[name] = val
        if args.require_all and missing:
            return _die(
                f"incremental rollout requires existing Terraform outputs (missing: {','.join(missing)})."
            )
        out["CURRENT_IMAGES_JSON"] = json.dumps(cur_imgs, sort_keys=True, separators=(",", ":"))
        _emit_kv(out)
        return 0
    except (ValueError, TypeError) as exc:
        return _die(str(exc), 2)


def _cmd_read_outputs(args: argparse.Namespace) -> int:
    try:
        outputs = _read_outputs_dict(args.file)
        res: dict[str, str] = {}
        for key in args.keys.split(","):
            if not key:
                continue
            hv, val = _tf_out_value(outputs, key)
            if not hv:
                s = ""
            elif isinstance(val, bool):
                s = "true" if val else "false"
            elif isinstance(val, str):
                s = val
            else:
                raise TypeError(
                    f"Terraform output '{key}' must be a string or boolean, got {type(val).__name__}."
                )
            res[f"OUT_{key.upper()}"] = s
        _emit_kv(res)
        return 0
    except (ValueError, TypeError) as exc:
        return _die(str(exc), 2)


def _cmd_inspect_eval(args: argparse.Namespace) -> int:
    try:
        ev = _load_json(args.eval_file)
    except ValueError as exc:
        return _die(str(exc), 2)
    if not isinstance(ev, dict):
        return _die("evaluate output must be a JSON object.", 2)
    for w in ev.get("input_warnings") or []:
        print(f"Warning: {w}", file=sys.stderr)
    status = str(ev.get("baseline_status") or "unknown")
    changed_ni = set(ev.get("changed_non_image") or [])
    skip_ok = status in ("valid", "non_image_changed") and not (
        changed_ni & {"bootstrap_seed", "schema"}
    )
    _emit_kv(
        {
            "EVAL_ELIGIBLE": "true" if ev.get("eligible") is True else "false",
            "EVAL_STATUS": status,
            "EVAL_BUILD_CSV": ",".join(str(x) for x in (ev.get("build") or [])),
            "EVAL_REASONS": "\n".join(str(x) for x in (ev.get("reasons") or [])),
            "EVAL_SKIP_BOOTSTRAP_OK": "true" if skip_ok else "false",
        }
    )
    return 0


def _cmd_merge_images(args: argparse.Namespace) -> int:
    try:
        cur = json.loads(args.current_json)
        built = _load_json(args.built_file) if args.built_file else {}
    except (ValueError, json.JSONDecodeError) as exc:
        return _die(str(exc), 2)
    merged = {**cur, **built}
    changed = sorted(k for k in merged if cur.get(k) != merged[k])
    out = {
        "EXPECTED_IMAGES_JSON": json.dumps(merged, sort_keys=True, separators=(",", ":")),
        "CHANGED_IMAGES_JSON": json.dumps(changed, sort_keys=True, separators=(",", ":")),
        "CHANGED_CSV": ",".join(changed),
    }
    for name, ref in merged.items():
        out[f"TF_VAR_{_IMAGE_TO_KEY[name]}"] = ref
    _emit_kv(out)
    return 0


def _cmd_write_settings(args: argparse.Namespace) -> int:
    settings: dict[str, str] = {}
    for item in args.kv:
        k, v = item.split("=", 1)
        settings[k] = v
    excluded = set(args.exclude_tf_var)
    for env_k in sorted(os.environ):
        if env_k.startswith("TF_VAR_"):
            tf_name = env_k.removeprefix("TF_VAR_")
            if tf_name not in excluded:
                settings[f"tf_var:{tf_name}"] = os.environ[env_k]
    _atomic_write_json(Path(args.out), settings, mode=0o600)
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
        _atomic_write_json(
            path,
            {
                "status": args.status,
                "base_revision": args.base_revision,
                "target_revision": args.target_revision,
            },
            mode=0o600,
        )
        return 0
    # read: check symlink BEFORE exists() so broken symlinks fail closed as corrupt.
    if path.is_symlink():
        _emit_kv(_marker_kv(path, exists=True, corrupt=True))
        return 0
    if not path.exists():
        _emit_kv(_marker_kv(path, exists=False))
        return 0
    if not path.is_file():
        _emit_kv(_marker_kv(path, exists=True, corrupt=True))
        return 0
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise TypeError("marker root is not an object")
        st, br, tr = data.get("status"), data.get("base_revision"), data.get("target_revision")
        if st not in ("applying", "pending") or not isinstance(br, str) or not isinstance(tr, str):
            raise ValueError("invalid marker fields")
        _emit_kv(_marker_kv(path, exists=True, status=st, base=br, target=tr))
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        _emit_kv(_marker_kv(path, exists=True, corrupt=True))
    return 0


def _cmd_catalog_decide(args: argparse.Namespace) -> int:
    try:
        data = _load_json(args.apply_json_file)
    except ValueError as exc:
        return _die(str(exc))
    if not isinstance(data, dict) or not isinstance(data.get("mcp_catalog_changed"), bool):
        return _die("retcon apply --json must be an object with boolean 'mcp_catalog_changed'.")
    digest = data.get("mcp_catalog_digest")
    if not isinstance(digest, str) or not _CATALOG_DIGEST_RE.fullmatch(digest):
        return _die(
            f"retcon apply --json 'mcp_catalog_digest' must be 16 lowercase hex chars, got {digest!r}."
        )
    cur_seq, cur_dig = parse_catalog_revision(args.current_revision)
    p_seq, p_dig = parse_catalog_revision(args.prior_marker_target)
    if (
        not args.prior_marker_status
        and not data["mcp_catalog_changed"]
        and cur_seq >= 1
        and cur_dig == digest
    ):
        _emit_kv({"REFRESH_NEEDED": "false", "TARGET_REV": f"r{cur_seq}-{cur_dig}"})
        return 0
    if args.prior_marker_status == "pending" and p_dig == digest and p_seq > cur_seq:
        target = f"r{p_seq}-{p_dig}"
    else:
        target = f"r{max(cur_seq, p_seq) + 1}-{digest}"
    _emit_kv({"REFRESH_NEEDED": "true", "TARGET_REV": target})
    return 0


def _cmd_invoke_seed(args: argparse.Namespace) -> int:
    parsed = urllib.parse.urlparse(args.url)
    host = (parsed.hostname or "").lower()
    is_loopback = parsed.scheme == "http" and host in {"127.0.0.1", "localhost", "::1"}
    if not parsed.netloc or (parsed.scheme != "https" and not is_loopback):
        return _die("seed URL must use https (or http for loopback).")
    if args.timeout <= 0:
        return _die("--timeout must be positive.", 2)

    token = sys.stdin.read().strip() if args.token_stdin else ""
    if not token:
        return _die("empty seed identity token.")
    if "\r" in token or "\n" in token:
        return _die("seed identity token contains invalid whitespace.")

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
        return _die(f"controller seed request failed with HTTP {exc.code}{detail}")
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return _die(f"controller seed request failed ({type(exc).__name__}): {_scrub(str(exc))}")

    if status != 200:
        return _die(f"controller seed request returned unexpected HTTP {status}.")
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        return _die(f"controller seed response is not valid JSON: {exc}")
    if not isinstance(data, dict) or data.get("seeded") is not True:
        return _die(f"controller seed did not confirm seeded=true: {raw[:400]}")
    if args.enable_intake and data.get("intake_enabled") is not True:
        return _die(f"controller seed did not confirm intake_enabled=true: {raw[:400]}")
    print(
        "Controller seed succeeded "
        f"(already_seeded={data.get('already_seeded')}, "
        f"seed_version={data.get('seed_version')}, "
        f"intake_enabled={data.get('intake_enabled')})."
    )
    return 0


def _cmd_validate_json(args: argparse.Namespace) -> int:
    try:
        parsed = json.loads(args.raw)
    except json.JSONDecodeError as exc:
        return _die(f"{args.name} is not valid JSON: {exc}")
    if args.kind == "object" and not isinstance(parsed, dict):
        return _die(f"{args.name} must be a JSON object.")
    if args.kind == "array" and (not isinstance(parsed, list) or not parsed):
        return _die(f"{args.name} must be a non-empty JSON array.")
    print(json.dumps(parsed, sort_keys=True, separators=(",", ":")))
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="deploy_plan.py")
    sub = p.add_subparsers(dest="cmd", required=True)
    for name, kind in (("principals-from-csv", "principals"), ("emails-from-csv", "emails")):
        sp = sub.add_parser(name)
        sp.add_argument("csv")
        sp.set_defaults(func=_cmd_csv, kind=kind)
    sp = sub.add_parser("validate-json")
    sp.add_argument("kind", choices=("object", "array"))
    sp.add_argument("name")
    sp.add_argument("raw")
    sp.set_defaults(func=_cmd_validate_json)
    sp = sub.add_parser("check-deletions")
    sp.add_argument("plan_json")
    sp.set_defaults(func=_cmd_check_deletions)
    sp = sub.add_parser("check-incremental")
    sp.add_argument("plan_json")
    sp.add_argument("--stack", required=True, choices=tuple(_STACK_IMAGES))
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
        sp.add_argument("--stack", required=True, choices=tuple(_STACK_IMAGES))
        if name == "extract-built":
            sp.add_argument("--digests-file", required=True)
        if name in ("resolve-preview", "inspect-live"):
            sp.add_argument("--outputs-file", required=True)
        if name == "inspect-live":
            sp.add_argument("--require-all", action="store_true")
        sp.set_defaults(func=fn)
    sp = sub.add_parser("read-outputs")
    sp.add_argument("file")
    sp.add_argument("keys")
    sp.set_defaults(func=_cmd_read_outputs)
    sp = sub.add_parser("inspect-eval")
    sp.add_argument("eval_file")
    sp.set_defaults(func=_cmd_inspect_eval)
    sp = sub.add_parser("merge-images")
    sp.add_argument("--current-json", required=True)
    sp.add_argument("--built-file", default="")
    sp.set_defaults(func=_cmd_merge_images)
    sp = sub.add_parser("write-settings")
    sp.add_argument("--out", required=True)
    sp.add_argument("--kv", action="append", default=[])
    sp.add_argument("--exclude-tf-var", action="append", default=[])
    sp.set_defaults(func=_cmd_write_settings)
    sp = sub.add_parser("catalog-marker")
    sp.add_argument("action", choices=("read", "write", "clear"))
    for f in (
        "--state-dir",
        "--backend-bucket",
        "--backend-prefix",
        "--project",
        "--region",
        "--name-prefix",
        "--spanner-instance",
        "--spanner-database",
    ):
        sp.add_argument(f, required=True)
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
