#!/usr/bin/env python3
"""Standard-library helpers for Retcon deployment wrappers.

Provides CSV principal normalization, immutable image checks, Terraform output
and evaluation helpers, atomic JSON writes, and fail-closed structural
validation of saved Terraform plan JSON (``show -json``). Platform CLI commands
handle the ``runtime`` stack only; workload wrappers import these reusable
primitives with explicit validated specs.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import sys
import tempfile
from collections.abc import Collection, Mapping, Sequence
from pathlib import Path
from typing import Any

_IMMUTABLE_IMAGE_RE = re.compile(
    r"^[a-z0-9._-]+(?::[0-9]+)?(?:/[a-z0-9._-]+)+(?::[A-Za-z0-9_.-]+)?@sha256:[0-9a-f]{64}$"
)
_GUARD_ADDRESS_RE = re.compile(r'^module\.retcon\.google_cloud_run_v2_job\.guard\["([^"\\]+)"\]$')
_OUTPUT_KEY_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_PRINCIPAL_PREFIXES = ("user:", "group:", "serviceAccount:", "domain:")

CORE_ALLOWED_OUTPUT_KEYS = frozenset(
    {
        "PREVIEW_SUPPLIED_CSV",
        "PREVIEW_LINES",
        "CURRENT_IMAGES_JSON",
        "EXPECTED_IMAGES_JSON",
        "CHANGED_IMAGES_JSON",
        "CHANGED_CSV",
        "EVAL_ELIGIBLE",
        "EVAL_STATUS",
        "EVAL_BUILD_CSV",
        "EVAL_REASONS",
        "OUT_DASHBOARD_URL",
        "OWNERSHIP_EXISTS",
        "OWNERSHIP_PATH",
        "OWNERSHIP_STATUS",
        "TF_VAR_controlplane_image",
        "TF_VAR_dashboard_image",
        "TF_VAR_mcp_image",
    }
)

# (logical_name, env_var, tf_output_and_var_key)
CORE_IMAGE_SPECS: tuple[tuple[str, str, str], ...] = (
    ("controlplane", "RETCON_CONTROLPLANE_IMAGE", "controlplane_image"),
    ("dashboard", "RETCON_DASHBOARD_IMAGE", "dashboard_image"),
    ("mcp", "RETCON_MCP_IMAGE", "mcp_image"),
)
_CORE_IMAGE_TO_KEY: dict[str, str] = {n: k for n, _, k in CORE_IMAGE_SPECS}

# address -> (image_name, kind, module_address, type, name)
CORE_TARGETS: dict[str, tuple[str, str, str, str, str]] = {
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
RUNTIME_OPTIONAL_TARGETS: dict[str, tuple[str, str, str, str, str, int]] = {
    "google_cloud_run_v2_service.mcp_b[0]": (
        "mcp",
        "service",
        "",
        "google_cloud_run_v2_service",
        "mcp_b",
        0,
    ),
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


def die(msg: str, code: int = 1) -> int:
    """Print an error message to stderr and return ``code``."""
    print(f"Error: {msg}", file=sys.stderr)
    return code


def emit_kv(
    values: Mapping[str, str], *, allowed_keys: Collection[str] = CORE_ALLOWED_OUTPUT_KEYS
) -> None:
    """Write allowlisted ``KEY\\0VALUE\\0`` records to stdout (never evaluated by a shell)."""
    chunks: list[bytes] = []
    for key, val in values.items():
        if key not in allowed_keys or "\x00" in key:
            raise ValueError(f"disallowed output key: {key!r}")
        if "\x00" in val:
            raise ValueError(f"NUL byte disallowed in value for {key!r}")
        chunks.extend((key.encode("utf-8"), b"\x00", val.encode("utf-8"), b"\x00"))
    sys.stdout.buffer.write(b"".join(chunks))
    sys.stdout.buffer.flush()


def load_json(path: str) -> Any:
    """Read and parse JSON from ``path``, raising ``ValueError`` on I/O or decode failure."""
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"cannot load JSON from {path}: {exc}") from exc


def atomic_write_json(
    path: Path, payload: Any, mode: int = 0o600, *, dir_mode: int | None = None
) -> None:
    """Atomically write compact JSON to ``path`` with ``fsync`` and ``mode``."""
    if path.is_symlink():
        raise ValueError(f"refusing to write through symlink: {path}")
    if path.parent.is_symlink():
        raise ValueError(f"refusing to write inside symlink directory: {path.parent}")
    if path.parent.exists() and not path.parent.is_dir():
        raise ValueError(f"parent path is not a directory: {path.parent}")
    path.parent.mkdir(parents=True, exist_ok=True)
    if dir_mode is not None:
        os.chmod(path.parent, dir_mode)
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


def tf_out_value(outputs: Mapping[str, Any], key: str) -> tuple[bool, Any]:
    """Return ``(present_non_null, value)`` for a key in ``terraform output -json``."""
    if key not in outputs:
        return False, None
    entry = outputs[key]
    if not isinstance(entry, dict) or "value" not in entry:
        raise TypeError(f"Terraform output '{key}' must be an object containing 'value'.")
    if entry["value"] is None:
        return False, None
    return True, entry["value"]


def read_outputs_dict(path: str) -> dict[str, Any]:
    """Load ``terraform output -json`` and verify its root is a JSON object."""
    data = load_json(path)
    if not isinstance(data, dict):
        raise TypeError("terraform output JSON must be an object.")
    return data


def read_string_bool_outputs(outputs: Mapping[str, Any], keys_csv: str) -> dict[str, str]:
    """Extract validated ``OUT_<UPPER>`` string/bool values from ``outputs``."""
    res: dict[str, str] = {}
    for key in keys_csv.split(","):
        if not key:
            continue
        if not _OUTPUT_KEY_RE.fullmatch(key):
            raise ValueError(f"invalid Terraform output key: {key!r}")
        hv, val = tf_out_value(outputs, key)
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
    return res


def normalize_principals_csv(raw: str) -> list[str]:
    """Normalize a comma-separated list of IAM principals."""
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
    """Normalize a comma-separated list of user/service-account emails."""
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
    """Return True iff ``ref`` is a valid immutable ``@sha256:<64-hex>`` container reference."""
    return bool(
        ref and ref == ref.strip() and ref != "placeholder" and _IMMUTABLE_IMAGE_RE.fullmatch(ref)
    )


def find_deletions(plan: Any) -> list[str]:
    """Return addresses of resources scheduled for deletion or replacement in ``plan``."""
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


def _match_target(
    rc: Mapping[str, Any],
    req_targets: Mapping[str, tuple[str, str, str, str, str]],
    opt_targets: Mapping[str, tuple[str, str, str, str, str, int]],
    *,
    allow_guard_jobs: bool,
) -> tuple[str, str] | None:
    addr = rc.get("address")
    if not isinstance(addr, str) or not addr or rc.get("mode") != "managed":
        return None
    mod = rc.get("module_address")
    exact = req_targets.get(addr)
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
    opt = opt_targets.get(addr)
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
    if allow_guard_jobs:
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
    current_images: Mapping[str, str],
    expected_images: Mapping[str, str],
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
    current_images: Mapping[str, str],
    expected_images: Mapping[str, str],
    changed_images: set[str],
    *,
    image_specs: Sequence[tuple[str, str, str]] | None = None,
    targets: Mapping[str, tuple[str, str, str, str, str]] | None = None,
    optional_targets: Mapping[str, tuple[str, str, str, str, str, int]] | None = None,
    allow_guard_jobs: bool = True,
) -> tuple[bool, list[str], list[str], list[str]]:
    """Validate saved Terraform plan JSON for incremental image-only rollout."""
    if image_specs is None and targets is None:
        if stack != "runtime":
            return False, [f"unsupported stack '{stack}'"], [], []
        specs = CORE_IMAGE_SPECS
        req_targets: Mapping[str, tuple[str, str, str, str, str]] = CORE_TARGETS
        opt_targets: Mapping[str, tuple[str, str, str, str, str, int]] = (
            RUNTIME_OPTIONAL_TARGETS if optional_targets is None else optional_targets
        )
    else:
        if image_specs is None or targets is None:
            return False, ["image_specs and targets must both be provided."], [], []
        if not isinstance(stack, str) or not stack.strip():
            return False, ["stack must be a non-empty string."], [], []
        specs = tuple(image_specs)
        req_targets = targets
        opt_targets = {} if optional_targets is None else optional_targets

    stack_imgs = {n for n, _, _ in specs}
    image_to_key = {n: k for n, _, k in specs}
    if not stack_imgs:
        return False, ["image_specs must not be empty."], [], []
    for addr, meta in req_targets.items():
        if meta[0] not in stack_imgs or meta[1] not in _IMAGE_PATHS:
            return False, [f"invalid required target spec for '{addr}'."], [], []
    for addr, meta in opt_targets.items():
        if meta[0] not in stack_imgs or meta[1] not in _IMAGE_PATHS:
            return False, [f"invalid optional target spec for '{addr}'."], [], []
    if allow_guard_jobs and "controlplane" not in stack_imgs:
        return False, ["allow_guard_jobs requires 'controlplane' in image_specs."], [], []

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

    required_by_img = {
        img: tuple(addr for addr, meta in req_targets.items() if meta[0] == img)
        for img in stack_imgs
    }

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
        matched = _match_target(rc, req_targets, opt_targets, allow_guard_jobs=allow_guard_jobs)
        if matched and matched[1] == "job":
            present_guards.add(addr)
        elif matched and addr in opt_targets:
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
            key_to_img = {image_to_key[k]: k for k in stack_imgs}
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
                    set(required_by_img[img])
                    | (present_guards if allow_guard_jobs and img == "controlplane" else set())
                    | present_optional[img]
                )
                if missing := sorted(req - updated_by_image[img]):
                    reasons.append(
                        f"image '{img}' changed but expected resource(s) were not updated: {', '.join(missing)}."
                    )

    return not reasons, reasons, sorted(updated_resources), sorted(updated_outputs)


def validate_images_from_env(image_specs: Sequence[tuple[str, str, str]]) -> dict[str, str]:
    """Read and validate immutable ``--skip-build`` image env vars for ``image_specs``."""
    out: dict[str, str] = {}
    for _, env_name, key in image_specs:
        val = os.environ.get(env_name, "")
        if not val:
            raise ValueError(f"Set {env_name} when using --skip-build.")
        if not is_immutable_image_ref(val):
            raise ValueError(
                f"{env_name} must be an immutable digest (<registry>/<repo>/<name>@sha256:<64-hex>), got {val!r}."
            )
        out[f"TF_VAR_{key}"] = val
    return out


def extract_built_images(
    digests_file: str, image_specs: Sequence[tuple[str, str, str]]
) -> dict[str, str]:
    """Load built digest JSON and return validated ``TF_VAR_*`` mappings."""
    data = load_json(digests_file)
    if not isinstance(data, dict):
        raise TypeError("built digests file must be a JSON object.")
    out: dict[str, str] = {}
    for name, _, key in image_specs:
        val = data.get(name, "")
        if not isinstance(val, str) or not is_immutable_image_ref(val):
            raise TypeError(f"built {name} image is missing or not an immutable digest: {val!r}.")
        out[f"TF_VAR_{key}"] = val
    return out


def resolve_preview_images(
    outputs: Mapping[str, Any], image_specs: Sequence[tuple[str, str, str]]
) -> tuple[dict[str, str], list[str]]:
    """Resolve ``--plan-only`` image digests from env overrides or Terraform ``outputs``."""
    out: dict[str, str] = {}
    supplied: list[str] = []
    missing: list[str] = []
    lines: list[str] = []
    for name, env_name, key in image_specs:
        ev = os.environ.get(env_name, "")
        if ev:
            if not is_immutable_image_ref(ev):
                raise ValueError(
                    f"{env_name} must be an immutable digest (no placeholder/tags), got {ev!r}."
                )
            supplied.append(name)
            src, ref = "supplied", ev
        else:
            has_v, ov = tf_out_value(outputs, key)
            if has_v and not isinstance(ov, str):
                raise TypeError(f"Terraform output '{key}' must be a string.")
            if has_v and ov:
                if not is_immutable_image_ref(ov):
                    raise ValueError(
                        f"Terraform output {key} must be an immutable digest, got {ov!r}."
                    )
                src, ref = "current", ov
            else:
                missing.append(f"{name} (env {env_name} / output {key})")
                continue
        out[f"TF_VAR_{key}"] = ref
        lines.append(f"  {name + ':':<15} {src} ({ref})")
    out["PREVIEW_SUPPLIED_CSV"] = ",".join(supplied)
    out["PREVIEW_LINES"] = "\n".join(lines)
    return out, missing


def format_missing_preview_error(
    missing: Sequence[str], *, build_hint: str, deploy_cmd: str
) -> None:
    """Print the standard missing-digest error for ``--plan-only`` previews to stderr."""
    print(
        "Error: cannot run --plan-only without real immutable image digests (placeholder refs are forbidden):",
        file=sys.stderr,
    )
    for item in missing:
        print(f"  - missing {item}", file=sys.stderr)
    print(
        f"Build images explicitly with '{build_hint}' or run '{deploy_cmd}' first.",
        file=sys.stderr,
    )


def inspect_live_images(
    outputs: Mapping[str, Any],
    image_specs: Sequence[tuple[str, str, str]],
    *,
    require_all: bool = False,
) -> tuple[dict[str, str], list[str]]:
    """Extract live image digests and list any missing output keys from ``outputs``."""
    cur_imgs: dict[str, str] = {}
    missing: list[str] = []
    for name, _, key in image_specs:
        hv, val = tf_out_value(outputs, key)
        if hv and not isinstance(val, str):
            raise TypeError(f"Terraform output '{key}' must be a string.")
        if not hv or not val:
            missing.append(key)
        else:
            if require_all and not is_immutable_image_ref(val):
                raise ValueError(
                    f"Terraform output {key} must be an immutable digest, got {val!r}."
                )
            cur_imgs[name] = val
    return cur_imgs, missing


def inspect_eval_dict(ev: Any) -> dict[str, str]:
    """Emit any ``input_warnings`` to stderr and return core ``EVAL_*`` KV pairs."""
    if not isinstance(ev, dict):
        raise TypeError("evaluate output must be a JSON object.")
    for w in ev.get("input_warnings") or []:
        print(f"Warning: {w}", file=sys.stderr)
    status = str(ev.get("baseline_status") or "unknown")
    return {
        "EVAL_ELIGIBLE": "true" if ev.get("eligible") is True else "false",
        "EVAL_STATUS": status,
        "EVAL_BUILD_CSV": ",".join(str(x) for x in (ev.get("build") or [])),
        "EVAL_REASONS": "\n".join(str(x) for x in (ev.get("reasons") or [])),
    }


def merge_images(
    current_json: str, built_file: str, image_to_key: Mapping[str, str]
) -> dict[str, str]:
    """Merge ``built_file`` digests into ``current_json`` and emit ``TF_VAR_*`` and diff keys."""
    try:
        cur = json.loads(current_json)
        built = load_json(built_file) if built_file else {}
    except (ValueError, json.JSONDecodeError) as exc:
        raise ValueError(str(exc)) from exc
    if not isinstance(cur, dict) or not isinstance(built, dict):
        raise TypeError("current_json and built_file must decode to JSON objects.")
    merged = {**cur, **built}
    changed = sorted(k for k in merged if cur.get(k) != merged[k])
    out = {
        "EXPECTED_IMAGES_JSON": json.dumps(merged, sort_keys=True, separators=(",", ":")),
        "CHANGED_IMAGES_JSON": json.dumps(changed, sort_keys=True, separators=(",", ":")),
        "CHANGED_CSV": ",".join(changed),
    }
    for name, ref in merged.items():
        if name not in image_to_key:
            raise ValueError(f"unknown image name in merge-images: {name!r}")
        out[f"TF_VAR_{image_to_key[name]}"] = ref
    return out


def write_settings_file(out: str, kv: Sequence[str], exclude_tf_var: Sequence[str]) -> None:
    """Atomically write explicit ``key=val`` entries plus non-excluded ``TF_VAR_*`` env vars."""
    settings: dict[str, str] = {}
    for item in kv:
        k, v = item.split("=", 1)
        settings[k] = v
    excluded = set(exclude_tf_var)
    for env_k in sorted(os.environ):
        if env_k.startswith("TF_VAR_"):
            tf_name = env_k.removeprefix("TF_VAR_")
            if tf_name not in excluded:
                settings[f"tf_var:{tf_name}"] = os.environ[env_k]
    atomic_write_json(Path(out), settings, mode=0o600)


def run_check_incremental(
    plan_json: str,
    stack: str,
    current_images_json: str,
    expected_images_json: str,
    changed_images_json: str,
    *,
    as_json: bool = False,
    image_specs: Sequence[tuple[str, str, str]] | None = None,
    targets: Mapping[str, tuple[str, str, str, str, str]] | None = None,
    optional_targets: Mapping[str, tuple[str, str, str, str, str, int]] | None = None,
    allow_guard_jobs: bool = True,
) -> int:
    """CLI runner for ``check-incremental`` supporting custom stack specs."""
    try:
        plan = load_json(plan_json)
        cur = json.loads(current_images_json)
        exp = json.loads(expected_images_json)
        chg = json.loads(changed_images_json)
    except (ValueError, json.JSONDecodeError) as exc:
        return die(str(exc), 2)
    if not (isinstance(cur, dict) and isinstance(exp, dict) and isinstance(chg, list)):
        return die("image arguments must be two JSON objects and a JSON list.", 2)
    ok, reasons, ur, uo = validate_incremental_plan(
        plan,
        stack,
        cur,
        exp,
        set(chg),
        image_specs=image_specs,
        targets=targets,
        optional_targets=optional_targets,
        allow_guard_jobs=allow_guard_jobs,
    )
    if as_json:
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


OWNERSHIP_SCHEMA_VERSION = 1
OWNERSHIP_STATUSES = frozenset({"reserved", "active", "destroying"})
_OWNERSHIP_TOP_KEYS = frozenset(
    {
        "schema_version",
        "stack",
        "project",
        "instance",
        "region",
        "root",
        "bucket",
        "state_prefix",
        "name_prefix",
        "databases",
        "extras",
        "status",
        "timestamps",
    }
)
_OWNERSHIP_DB_KEYS = frozenset({"id", "project", "instance", "database"})
_OWNERSHIP_TS_KEYS = frozenset({"created_at", "updated_at", "activated_at", "destroying_at"})
_STACK_RE = re.compile(r"^[a-z][a-z0-9-]{0,62}$")
_STATE_PREFIX_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9/_-]{0,254}$")
_NAME_PREFIX_RE = re.compile(r"^[a-z][a-z0-9-]{0,14}$")
_TOKEN_RE = re.compile(r"^[^\s\x00-\x1f\x7f]+$")
_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]")
_ISO_UTC_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
_SA_PATH_RE = re.compile(
    r"^projects/([^/]+)/serviceAccounts/([^/@]+)@([^/]+)\.iam\.gserviceaccount\.com$"
)
_SA_EMAIL_RE = re.compile(r"^([^/@]+)@([^/]+)\.iam\.gserviceaccount\.com$")
_LOC_PATH_RE = re.compile(r"^projects/([^/]+)/locations/([^/]+)/(services|jobs|queues)/([^/]+)$")
_IAP_RUN_PATH_RE = re.compile(r"^projects/([^/]+)/iap_web/cloud_run-([^/]+)/services/([^/]+)$")
_FORBIDDEN_ISOLATED_RESOURCE_TYPES = frozenset(
    {
        "google_spanner_database",
        "google_spanner_instance",
        "google_storage_bucket",
        "google_artifact_registry_repository",
    }
)
_REGIONAL_RESOURCE_TYPES = frozenset(
    {
        "google_cloud_run_v2_service",
        "google_cloud_run_v2_job",
        "google_cloud_run_v2_service_iam_member",
        "google_cloud_run_v2_service_iam_binding",
        "google_cloud_run_v2_job_iam_member",
        "google_cloud_run_v2_job_iam_binding",
        "google_iap_web_cloud_run_service_iam_member",
        "google_iap_web_cloud_run_service_iam_binding",
        "google_iap_web_cloud_run_service_iam_policy",
        "google_cloud_tasks_queue",
        "google_cloud_tasks_queue_iam_member",
        "google_cloud_tasks_queue_iam_binding",
        "google_cloud_scheduler_job",
    }
)
_PREFIXED_NAME_RESOURCE_TYPES = frozenset(
    {
        "google_cloud_run_v2_service",
        "google_cloud_run_v2_job",
        "google_cloud_run_v2_service_iam_member",
        "google_cloud_run_v2_service_iam_binding",
        "google_cloud_run_v2_job_iam_member",
        "google_cloud_run_v2_job_iam_binding",
        "google_cloud_scheduler_job",
    }
)
_QUEUE_RESOURCE_TYPES = frozenset(
    {
        "google_cloud_tasks_queue",
        "google_cloud_tasks_queue_iam_member",
        "google_cloud_tasks_queue_iam_binding",
    }
)
_PROJECT_ONLY_RESOURCE_TYPES = frozenset(
    {
        "google_monitoring_alert_policy",
        "google_project_service",
        "google_project_iam_member",
        "google_project_iam_binding",
    }
)
_PLAN_ALLOWED_STATUSES = {
    "deploy": frozenset({"reserved", "active"}),
    "pause": frozenset({"active"}),
    "destroy": frozenset({"active", "destroying"}),
}


def _utc_now() -> str:
    return dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _validate_token(raw: Any, label: str, *, allow_slash: bool = False) -> str:
    if not isinstance(raw, str) or not _TOKEN_RE.fullmatch(raw):
        raise ValueError(f"{label} must be a non-empty string without whitespace/control chars.")
    if not allow_slash and "/" in raw:
        raise ValueError(f"{label} must not contain '/': {raw!r}.")
    return raw


def _validate_rel_posix_root(raw: Any) -> str:
    if (
        not isinstance(raw, str)
        or not raw
        or _CTRL_RE.search(raw)
        or "\\" in raw
        or raw.startswith("/")
        or raw.endswith("/")
        or "//" in raw
        or any(seg in ("", ".", "..") for seg in raw.split("/"))
    ):
        raise ValueError(f"root must be a normalized repo-relative POSIX path, got {raw!r}.")
    return raw


def _prefixes_overlap(a: str, b: str) -> bool:
    return a == b or a.startswith(f"{b}/") or b.startswith(f"{a}/")


def _validate_state_prefix(raw: Any, label: str = "state_prefix") -> str:
    if (
        not isinstance(raw, str)
        or not _STATE_PREFIX_RE.fullmatch(raw)
        or raw.endswith("/")
        or "//" in raw
        or ".." in raw.split("/")
    ):
        raise ValueError(f"{label} is invalid: {raw!r}.")
    if _prefixes_overlap(raw, "retcon/build"):
        raise ValueError(
            f"{label} must not target or overlap the shared 'retcon/build' state prefix."
        )
    return raw


def normalize_ownership_databases(
    raw: Any, default_project: str, *, strict_keys: bool = False
) -> list[dict[str, str]]:
    """Normalize and validate registry database entries sorted by logical ``id``."""
    if not isinstance(raw, list) or not raw:
        raise ValueError("databases must be a non-empty JSON array.")
    seen_ids: set[str] = set()
    seen_phys: set[tuple[str, str, str]] = set()
    out: list[dict[str, str]] = []
    for idx, entry in enumerate(raw):
        if not isinstance(entry, dict):
            raise TypeError(f"databases[{idx}] must be an object.")
        if strict_keys:
            if set(entry) != _OWNERSHIP_DB_KEYS:
                raise ValueError(
                    f"databases[{idx}] keys must be {sorted(_OWNERSHIP_DB_KEYS)}, "
                    f"got {sorted(entry)}."
                )
            proj_raw = entry["project"]
        else:
            proj_raw = entry.get("project")
            if proj_raw is None or proj_raw == "":
                proj_raw = default_project
        db_id = _validate_token(entry.get("id"), f"databases[{idx}].id")
        proj = _validate_token(proj_raw, f"databases[{idx}].project")
        inst = _validate_token(entry.get("instance"), f"databases[{idx}].instance")
        db_name = _validate_token(entry.get("database"), f"databases[{idx}].database")
        if db_id in seen_ids:
            raise ValueError(f"duplicate logical database id {db_id!r} in databases.")
        phys = (proj, inst, db_name)
        if phys in seen_phys:
            raise ValueError(
                f"duplicate physical database {proj}/{inst}/{db_name} in databases "
                "(ambiguous logical alias)."
            )
        seen_ids.add(db_id)
        seen_phys.add(phys)
        out.append({"id": db_id, "project": proj, "instance": inst, "database": db_name})
    out.sort(key=lambda d: d["id"])
    return out


def _normalize_extras(raw: Any, label: str = "extras") -> dict[str, str | int | bool | None]:
    if not isinstance(raw, dict):
        raise TypeError(f"{label} must be a JSON object.")
    out: dict[str, str | int | bool | None] = {}
    for k, v in raw.items():
        if not isinstance(k, str) or not k or _CTRL_RE.search(k):
            raise ValueError(f"{label} key must be a non-empty string without control chars.")
        if v is not None and not isinstance(v, (str, int, bool)):
            raise ValueError(
                f"{label}[{k!r}] must be a string, int, bool, or null, got {type(v).__name__}."
            )
        out[k] = v
    return out


def _strict_val_eq(a: Any, b: Any) -> bool:
    return type(a) is type(b) and bool(a == b)


def _validate_forbids(
    state_prefix: str,
    name_prefix: str,
    databases: Sequence[Mapping[str, str]],
    forbid_prefixes: Collection[str],
    forbid_name_prefixes: Collection[str],
    forbid_databases: Collection[str],
) -> None:
    for fp in ("retcon/build", *forbid_prefixes):
        if _prefixes_overlap(state_prefix, fp):
            raise ValueError(f"state_prefix {state_prefix!r} overlaps forbidden prefix {fp!r}.")
    if name_prefix in set(forbid_name_prefixes):
        raise ValueError(f"name_prefix {name_prefix!r} is forbidden.")
    bad_dbs = set(forbid_databases)
    for d in databases:
        if d["id"] in bad_dbs or d["database"] in bad_dbs:
            raise ValueError(f"database target {d['id']!r} ({d['database']!r}) is forbidden.")


def ownership_record_path(
    state_dir: str, stack: str, bucket: str, state_prefix: str, ownership_file: str = ""
) -> Path:
    """Compute the absolute ownership record path without creating directories."""
    if not isinstance(stack, str) or not _STACK_RE.fullmatch(stack):
        raise ValueError(f"stack must match {_STACK_RE.pattern}, got {stack!r}.")
    _validate_token(bucket, "bucket")
    _validate_state_prefix(state_prefix)
    if ownership_file:
        return Path(os.path.abspath(ownership_file))
    digest = hashlib.sha256(f"{bucket}\x00{state_prefix}".encode()).hexdigest()[:16]
    return Path(os.path.abspath(state_dir)) / "ownership" / f"{stack}-{digest}.json"


def _ownership_dir(state_dir: str) -> Path:
    return Path(os.path.abspath(state_dir)) / "ownership"


def validate_ownership_record(data: Any, label: str) -> dict[str, Any]:
    """Strictly validate a parsed ownership record JSON object."""
    if not isinstance(data, dict):
        raise TypeError(f"{label}: ownership record must be a JSON object.")
    if set(data) != _OWNERSHIP_TOP_KEYS:
        raise ValueError(
            f"{label}: ownership record keys must be {sorted(_OWNERSHIP_TOP_KEYS)}, "
            f"got {sorted(data)}."
        )
    sv = data["schema_version"]
    if type(sv) is not int or sv != OWNERSHIP_SCHEMA_VERSION:
        raise ValueError(f"{label}: unsupported schema_version {sv!r}.")
    stack = data["stack"]
    if not isinstance(stack, str) or not _STACK_RE.fullmatch(stack):
        raise ValueError(f"{label}: invalid stack {stack!r}.")
    project = _validate_token(data["project"], f"{label}.project")
    inst_raw = data["instance"]
    if not isinstance(inst_raw, str):
        raise TypeError(f"{label}: instance must be a string.")
    instance = "" if inst_raw == "" else _validate_token(inst_raw, f"{label}.instance")
    region = _validate_token(data["region"], f"{label}.region")
    root = _validate_rel_posix_root(data["root"])
    bucket = _validate_token(data["bucket"], f"{label}.bucket")
    state_prefix = _validate_state_prefix(data["state_prefix"], f"{label}.state_prefix")
    name_prefix = data["name_prefix"]
    if not isinstance(name_prefix, str) or not _NAME_PREFIX_RE.fullmatch(name_prefix):
        raise ValueError(f"{label}: invalid name_prefix {name_prefix!r}.")
    databases = normalize_ownership_databases(data["databases"], project, strict_keys=True)
    if instance and instance not in {d["instance"] for d in databases}:
        raise ValueError(
            f"{label}: instance {instance!r} does not match any recorded database instance."
        )
    extras = _normalize_extras(data["extras"], f"{label}.extras")
    status = data["status"]
    if not isinstance(status, str) or status not in OWNERSHIP_STATUSES:
        raise ValueError(f"{label}: invalid status {status!r}.")
    ts = data["timestamps"]
    if not isinstance(ts, dict) or set(ts) != _OWNERSHIP_TS_KEYS:
        raise ValueError(f"{label}: timestamps must have keys {sorted(_OWNERSHIP_TS_KEYS)}.")
    for k in ("created_at", "updated_at"):
        if not isinstance(ts[k], str) or not _ISO_UTC_RE.fullmatch(ts[k]):
            raise ValueError(f"{label}: timestamps.{k} must be ISO-8601 UTC.")
    act, dest = ts["activated_at"], ts["destroying_at"]
    if status == "reserved" and act is not None:
        raise ValueError(f"{label}: reserved record must have activated_at=null.")
    if status == "active" and (not isinstance(act, str) or not _ISO_UTC_RE.fullmatch(act)):
        raise ValueError(f"{label}: active record must have ISO-8601 UTC activated_at.")
    if (
        status == "destroying"
        and act is not None
        and (not isinstance(act, str) or not _ISO_UTC_RE.fullmatch(act))
    ):
        raise ValueError(f"{label}: destroying record activated_at must be ISO-8601 UTC or null.")
    if status in ("reserved", "active") and dest is not None:
        raise ValueError(f"{label}: {status} record must have destroying_at=null.")
    if status == "destroying" and (not isinstance(dest, str) or not _ISO_UTC_RE.fullmatch(dest)):
        raise ValueError(f"{label}: destroying record must have ISO-8601 UTC destroying_at.")
    return {
        "schema_version": sv,
        "stack": stack,
        "project": project,
        "instance": instance,
        "region": region,
        "root": root,
        "bucket": bucket,
        "state_prefix": state_prefix,
        "name_prefix": name_prefix,
        "databases": databases,
        "extras": extras,
        "status": status,
        "timestamps": dict(ts),
    }


def _read_ownership_file(path: Path, *, allow_missing: bool = False) -> dict[str, Any] | None:
    if path.is_symlink():
        raise ValueError(f"ownership record must not be a symlink: {path}")
    if path.parent.is_symlink():
        raise ValueError(f"ownership parent directory must not be a symlink: {path.parent}")
    if not path.exists():
        if allow_missing:
            return None
        raise FileNotFoundError(
            f"ownership record not found: {path} "
            "(pass --reserve-ownership on a new isolated stack or run "
            "'deploy_plan.py ownership reserve')."
        )
    if not path.is_file():
        raise ValueError(f"ownership record is not a regular file: {path}")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
        with os.fdopen(fd, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"cannot read ownership record {path}: {exc}") from exc
    return validate_ownership_record(raw, str(path))


def _scan_sibling_collisions(
    ownership_dir: Path,
    *,
    bucket: str,
    state_prefix: str,
    project: str,
    region: str,
    name_prefix: str,
    databases: Sequence[Mapping[str, str]],
    skip_path: Path | None = None,
) -> None:
    if ownership_dir.is_symlink():
        raise ValueError(f"ownership directory must not be a symlink: {ownership_dir}")
    if not ownership_dir.exists():
        return
    if not ownership_dir.is_dir():
        raise ValueError(f"ownership path is not a directory: {ownership_dir}")
    my_dbs = {(d["project"], d["instance"], d["database"]) for d in databases}
    skip_exists = skip_path is not None and not skip_path.is_symlink() and skip_path.exists()
    for entry in sorted(ownership_dir.iterdir(), key=lambda p: p.name):
        if not entry.name.endswith(".json"):
            continue
        if skip_exists and skip_path is not None and not entry.is_symlink():
            try:
                if os.path.samefile(entry, skip_path):
                    continue
            except OSError:
                pass
        sib = _read_ownership_file(entry)
        assert sib is not None
        if sib["bucket"] == bucket and _prefixes_overlap(sib["state_prefix"], state_prefix):
            raise ValueError(
                f"ownership collision with {entry.name}: backend gs://{bucket}/{state_prefix} "
                f"overlaps gs://{sib['bucket']}/{sib['state_prefix']}."
            )
        if (
            sib["project"] == project
            and sib["region"] == region
            and sib["name_prefix"] == name_prefix
        ):
            raise ValueError(
                f"ownership collision with {entry.name}: ({project}, {region}, {name_prefix}) "
                "is already claimed."
            )
        sib_dbs = {(d["project"], d["instance"], d["database"]) for d in sib["databases"]}
        overlap = sorted(my_dbs & sib_dbs)
        if overlap:
            joined = ", ".join(f"{p}/{i}/{d}" for p, i, d in overlap)
            raise ValueError(
                f"ownership collision with {entry.name}: database(s) already claimed: {joined}."
            )


def _resolve_ownership_scope(args: argparse.Namespace) -> dict[str, Any]:
    stack = args.stack
    if not isinstance(stack, str) or not _STACK_RE.fullmatch(stack):
        raise ValueError(f"stack must match {_STACK_RE.pattern}, got {stack!r}.")
    project = _validate_token(args.project, "project")
    region = _validate_token(args.region, "region")
    root = _validate_rel_posix_root(args.root)
    bucket = _validate_token(args.bucket, "bucket")
    state_prefix = _validate_state_prefix(args.state_prefix)
    name_prefix = args.name_prefix
    if not isinstance(name_prefix, str) or not _NAME_PREFIX_RE.fullmatch(name_prefix):
        raise ValueError(f"name_prefix must match {_NAME_PREFIX_RE.pattern}, got {name_prefix!r}.")
    try:
        dbs_raw = json.loads(args.databases_json)
    except json.JSONDecodeError as exc:
        raise ValueError(f"--databases-json is not valid JSON: {exc}") from exc
    databases = normalize_ownership_databases(dbs_raw, project)
    instances = sorted({d["instance"] for d in databases})
    if args.instance:
        instance = _validate_token(args.instance, "instance")
        if instance not in instances:
            raise ValueError(
                f"instance {instance!r} does not match any resolved database instance {instances!r}."
            )
    else:
        instance = instances[0] if len(instances) == 1 else ""
    try:
        extras_raw = json.loads(args.extras_json)
    except json.JSONDecodeError as exc:
        raise ValueError(f"--extras-json is not valid JSON: {exc}") from exc
    extras = _normalize_extras(extras_raw)
    _validate_forbids(
        state_prefix,
        name_prefix,
        databases,
        args.forbid_prefix,
        args.forbid_name_prefix,
        args.forbid_database,
    )
    return {
        "stack": stack,
        "project": project,
        "instance": instance,
        "region": region,
        "root": root,
        "bucket": bucket,
        "state_prefix": state_prefix,
        "name_prefix": name_prefix,
        "databases": databases,
        "extras": extras,
    }


def _verify_live_outputs(record: Mapping[str, Any], outputs: Mapping[str, Any]) -> None:
    if record["status"] == "reserved":
        if outputs:
            raise ValueError("reserved stack must have empty Terraform outputs.")
        return
    if not outputs:
        return
    proj, pfx = record["project"], record["name_prefix"]
    has_reg, reg_val = tf_out_value(outputs, "registry_json")
    if has_reg:
        if isinstance(reg_val, str):
            try:
                parsed = json.loads(reg_val)
            except json.JSONDecodeError as exc:
                raise ValueError(f"live registry_json is not valid JSON: {exc}") from exc
        elif isinstance(reg_val, list):
            parsed = reg_val
        else:
            raise ValueError("live registry_json output must be a JSON string or array.")
        live_dbs = normalize_ownership_databases(parsed, proj)
        if live_dbs != record["databases"]:
            raise ValueError("live registry_json output does not match ownership record databases.")
    has_si, si_val = tf_out_value(outputs, "spanner_instance")
    has_sd, sd_val = tf_out_value(outputs, "spanner_database")
    if has_si or has_sd:
        if len(record["databases"]) != 1:
            raise ValueError(
                "live spanner_instance/spanner_database output cannot match multi-DB ownership record."
            )
        only = record["databases"][0]
        if has_si and si_val != only["instance"]:
            raise ValueError(
                f"live spanner_instance {si_val!r} != ownership record {only['instance']!r}."
            )
        if has_sd and sd_val != only["database"]:
            raise ValueError(
                f"live spanner_database {sd_val!r} != ownership record {only['database']!r}."
            )
    has_q, q_val = tf_out_value(outputs, "queue_name")
    if has_q and "queue_name" in record["extras"] and q_val != record["extras"]["queue_name"]:
        raise ValueError(
            f"live queue_name {q_val!r} != ownership record {record['extras']['queue_name']!r}."
        )
    has_dbae, dbae_val = tf_out_value(outputs, "database_service_account_emails")
    if has_dbae:
        if not isinstance(dbae_val, dict):
            raise ValueError("live database_service_account_emails output must be an object.")
        exp_ids = {d["id"] for d in record["databases"]}
        if set(dbae_val) != exp_ids:
            raise ValueError(
                f"live database_service_account_emails keys {sorted(dbae_val)} != {sorted(exp_ids)}."
            )
        for email in dbae_val.values():
            if (
                isinstance(email, str)
                and (m := _SA_EMAIL_RE.fullmatch(email))
                and (m.group(2) != proj or not m.group(1).startswith(f"{pfx}-"))
            ):
                raise ValueError(
                    f"live database service account {email!r} is outside {proj}/{pfx}-*."
                )
    if "smoke_fixtures" in record["extras"]:
        exp_smoke = bool(record["extras"]["smoke_fixtures"])
        if "smoke_agent_email" in outputs:
            hs, sv = tf_out_value(outputs, "smoke_agent_email")
            if hs and sv and not exp_smoke:
                raise ValueError("live smoke_agent_email present when smoke_fixtures=false.")
            if (not hs or not sv) and exp_smoke and record["status"] == "active":
                raise ValueError("live smoke_agent_email missing when smoke_fixtures=true.")
        if "mcp_url_b" in outputs:
            hm, mv = tf_out_value(outputs, "mcp_url_b")
            if hm and mv and not exp_smoke:
                raise ValueError("live mcp_url_b present when smoke_fixtures=false.")
    for key in outputs:
        if key.endswith("_service_account_email") or (
            key.startswith("smoke_") and key.endswith("_email")
        ):
            hv, val = tf_out_value(outputs, key)
            if (
                hv
                and isinstance(val, str)
                and (m := _SA_EMAIL_RE.fullmatch(val))
                and (m.group(2) != proj or not m.group(1).startswith(f"{pfx}-"))
            ):
                raise ValueError(f"live output {key} ({val!r}) is outside {proj}/{pfx}-*.")


def _check_loc_path(
    raw: str, proj: str, reg: str, *, prefix: str | None = None, exact: str | None = None
) -> str | None:
    if "/" in raw:
        m = _LOC_PATH_RE.fullmatch(raw)
        if not m:
            return f"unexpected resource path {raw!r}"
        if m.group(1) != proj:
            return f"path project {m.group(1)!r} != {proj!r}"
        if m.group(2) != reg:
            return f"path location {m.group(2)!r} != {reg!r}"
        short = m.group(4)
    else:
        short = raw
    if exact is not None and short != exact:
        return f"name {short!r} != expected {exact!r}"
    if prefix is not None and not short.startswith(prefix):
        return f"name {short!r} does not start with {prefix!r}"
    return None


def _check_iap_run_service_name(raw: Any, proj: str, reg: str, pfx: str) -> str | None:
    if not isinstance(raw, str) or not _TOKEN_RE.fullmatch(raw):
        return f"cloud_run_service_name must be a non-empty string without whitespace, got {raw!r}"
    if "/" not in raw:
        short = raw
    elif m := _IAP_RUN_PATH_RE.fullmatch(raw):
        if m.group(1) != proj:
            return f"path project {m.group(1)!r} != {proj!r}"
        if m.group(2) != reg:
            return f"path location {m.group(2)!r} != {reg!r}"
        short = m.group(3)
    elif m := _LOC_PATH_RE.fullmatch(raw):
        if m.group(3) != "services":
            return f"unexpected resource path {raw!r}"
        if m.group(1) != proj:
            return f"path project {m.group(1)!r} != {proj!r}"
        if m.group(2) != reg:
            return f"path location {m.group(2)!r} != {reg!r}"
        short = m.group(4)
    else:
        return f"unexpected resource path {raw!r}"
    if not short.startswith(f"{pfx}-"):
        return f"name {short!r} does not start with '{pfx}-'"
    return None


def _check_sa_path(raw: str, proj: str, pfx: str) -> str | None:
    m = _SA_PATH_RE.fullmatch(raw)
    if not m:
        return f"unexpected service account path {raw!r}"
    if m.group(1) != proj or m.group(3) != proj:
        return f"service account path {raw!r} project != {proj!r}"
    if not m.group(2).startswith(f"{pfx}-"):
        return f"service account {m.group(2)!r} does not start with '{pfx}-'"
    return None


def _check_plan_variables(plan: Mapping[str, Any], record: Mapping[str, Any]) -> list[str]:
    errs: list[str] = []
    variables = plan.get("variables")
    if not isinstance(variables, dict):
        return errs

    def _var(name: str) -> tuple[bool, Any]:
        entry = variables.get(name)
        if isinstance(entry, dict) and "value" in entry:
            return True, entry["value"]
        return False, None

    for vname, rkey in (
        ("project_id", "project"),
        ("region", "region"),
        ("name_prefix", "name_prefix"),
    ):
        ok, val = _var(vname)
        if ok and val is not None and val != record[rkey]:
            errs.append(f"plan variable {vname}={val!r} != ownership {record[rkey]!r}.")
    ok_si, si = _var("spanner_instance")
    ok_sd, sd = _var("spanner_database")
    if (ok_si and si not in (None, "")) or (ok_sd and sd not in (None, "")):
        if len(record["databases"]) != 1:
            errs.append(
                "plan variable spanner_instance/spanner_database conflicts with multi-DB record."
            )
        else:
            only = record["databases"][0]
            if ok_si and si not in (None, "") and si != only["instance"]:
                errs.append(
                    f"plan variable spanner_instance={si!r} != ownership {only['instance']!r}."
                )
            if ok_sd and sd not in (None, "") and sd != only["database"]:
                errs.append(
                    f"plan variable spanner_database={sd!r} != ownership {only['database']!r}."
                )
    ok_dbs, dbs_val = _var("databases")
    if ok_dbs and isinstance(dbs_val, list):
        try:
            norm = normalize_ownership_databases(dbs_val, record["project"])
        except (ValueError, TypeError) as exc:
            errs.append(f"plan variable databases invalid: {exc}")
        else:
            if norm != record["databases"]:
                errs.append("plan variable databases does not match ownership record databases.")
    if "queue_name" in record["extras"]:
        ok_q, q_val = _var("work_queue_name")
        if ok_q:
            eff_q = q_val if isinstance(q_val, str) and q_val else f"{record['name_prefix']}-work"
            if eff_q != record["extras"]["queue_name"]:
                errs.append(
                    f"plan variable work_queue_name resolves to {eff_q!r} "
                    f"!= ownership {record['extras']['queue_name']!r}."
                )
    return errs


def _check_plan_resource_obj(
    addr: str,
    rtype: str,
    side: str,
    obj: Mapping[str, Any],
    record: Mapping[str, Any],
    db_triples: set[tuple[str, str, str]],
) -> list[str]:
    errs: list[str] = []
    proj, reg, pfx = record["project"], record["region"], record["name_prefix"]
    pfx_u = pfx.replace("-", "_")

    if rtype.startswith("google_spanner_database_iam_"):
        rp = obj.get("project")
        eff_p = rp if isinstance(rp, str) and rp else proj
        inst = obj.get("instance")
        db = obj.get("database")
        if isinstance(inst, str) and inst and isinstance(db, str) and db:
            if (eff_p, inst, db) not in db_triples:
                errs.append(
                    f"{addr} ({side}): Spanner DB IAM target {eff_p}/{inst}/{db} is not owned."
                )
        elif isinstance(rp, str) and rp and rp not in {p for p, _, _ in db_triples}:
            errs.append(f"{addr} ({side}): Spanner DB IAM project {rp!r} is not owned.")
        return errs

    rp = obj.get("project")
    if isinstance(rp, str) and rp and rp != proj:
        errs.append(f"{addr} ({side}): project {rp!r} != ownership {proj!r}.")

    if rtype in _REGIONAL_RESOURCE_TYPES:
        for lk in ("location", "region"):
            lv = obj.get(lk)
            if isinstance(lv, str) and lv and lv != reg:
                errs.append(f"{addr} ({side}): {lk} {lv!r} != ownership {reg!r}.")

    if rtype == "google_service_account":
        aid = obj.get("account_id")
        if isinstance(aid, str) and aid and not aid.startswith(f"{pfx}-"):
            errs.append(f"{addr} ({side}): account_id {aid!r} does not start with '{pfx}-'.")
        nm = obj.get("name")
        if isinstance(nm, str) and nm and (err := _check_sa_path(nm, proj, pfx)):
            errs.append(f"{addr} ({side}): {err}.")
    elif rtype.startswith("google_service_account_iam_"):
        said = obj.get("service_account_id")
        if isinstance(said, str) and said and (err := _check_sa_path(said, proj, pfx)):
            errs.append(f"{addr} ({side}): {err}.")
    elif rtype in _PREFIXED_NAME_RESOURCE_TYPES:
        nm = obj.get("name")
        if isinstance(nm, str) and nm and (err := _check_loc_path(nm, proj, reg, prefix=f"{pfx}-")):
            errs.append(f"{addr} ({side}): {err}.")
    elif rtype.startswith("google_iap_web_cloud_run_service_iam_"):
        if (
            "cloud_run_service_name" in obj
            and obj["cloud_run_service_name"] is not None
            and (err := _check_iap_run_service_name(obj["cloud_run_service_name"], proj, reg, pfx))
        ):
            errs.append(f"{addr} ({side}): {err}.")
    elif rtype in _QUEUE_RESOURCE_TYPES:
        nm = obj.get("name")
        if isinstance(nm, str) and nm:
            exp_q = record["extras"].get("queue_name") if "queue_name" in record["extras"] else None
            if isinstance(exp_q, str) and exp_q:
                err = _check_loc_path(nm, proj, reg, exact=exp_q)
            else:
                err = _check_loc_path(nm, proj, reg, prefix=f"{pfx}-")
            if err:
                errs.append(f"{addr} ({side}): {err}.")
    elif rtype == "google_logging_metric":
        nm = obj.get("name")
        if isinstance(nm, str) and nm and not nm.startswith((f"{pfx_u}_", f"{pfx}-")):
            errs.append(
                f"{addr} ({side}): metric name {nm!r} does not start with '{pfx_u}_' or '{pfx}-'."
            )
    elif rtype not in _PROJECT_ONLY_RESOURCE_TYPES:
        rv = obj.get("region")
        if isinstance(rv, str) and rv and rv != reg:
            errs.append(f"{addr} ({side}): region {rv!r} != ownership {reg!r}.")
    return errs


def validate_ownership_plan(
    plan: Any,
    record: Mapping[str, Any] | None,
    *,
    mode: str,
    allow_update_types: Collection[str] = (),
    allow_update_addresses: Collection[str] = (),
) -> list[str]:
    """Validate saved Terraform plan JSON against an ownership record and ``mode``."""
    if mode not in _PLAN_ALLOWED_STATUSES:
        return [f"unsupported check-plan mode {mode!r}."]
    if not isinstance(plan, dict):
        return ["Terraform plan JSON root must be an object."]
    errs: list[str] = []
    if plan.get("errored"):
        errs.append("Terraform plan reports errored=true.")
    if plan.get("deferred_changes"):
        errs.append("Terraform plan contains deferred_changes.")
    if record is not None and record["status"] not in _PLAN_ALLOWED_STATUSES[mode]:
        errs.append(
            f"ownership status {record['status']!r} is not allowed for mode {mode!r} "
            f"(expected {sorted(_PLAN_ALLOWED_STATUSES[mode])})."
        )
    if record is not None:
        errs.extend(_check_plan_variables(plan, record))
    rcs = plan.get("resource_changes")
    if rcs is None:
        return errs
    if not isinstance(rcs, list):
        errs.append("Terraform plan resource_changes must be a list.")
        return errs

    allowed_types = set(allow_update_types)
    allowed_addrs = set(allow_update_addresses)
    db_triples = (
        {(d["project"], d["instance"], d["database"]) for d in record["databases"]}
        if record is not None
        else set()
    )
    seen: set[str] = set()
    for idx, rc in enumerate(rcs):
        if not isinstance(rc, dict) or not isinstance(rc.get("address"), str) or not rc["address"]:
            errs.append(f"resource_changes[{idx}] must be an object with a valid address.")
            continue
        addr = rc["address"]
        rmode = rc.get("mode")
        rtype = rc.get("type") if isinstance(rc.get("type"), str) else ""
        change = rc.get("change")
        actions = change.get("actions") if isinstance(change, dict) else None
        if (
            rmode not in ("managed", "data")
            or not isinstance(change, dict)
            or not isinstance(actions, list)
            or not all(isinstance(a, str) for a in actions)
        ):
            errs.append(f"{addr}: invalid mode, change, or actions.")
            continue
        if rmode == "data":
            if actions not in (["no-op"], ["read"]):
                errs.append(f"{addr}: data source has disallowed action(s) {actions}.")
            continue
        if not rc.get("deposed"):
            if addr in seen:
                errs.append(f"{addr}: duplicate managed resource entry in plan.")
                continue
            seen.add(addr)
        if addr.startswith("module.build.") or rtype in _FORBIDDEN_ISOLATED_RESOURCE_TYPES:
            errs.append(f"{addr}: forbidden shared/external resource type in isolated plan.")
            continue
        if actions == ["no-op"]:
            continue
        rp = change.get("replace_paths") or []
        moved = bool(rc.get("previous_address") and rc["previous_address"] != addr)
        if mode == "pause":
            if actions != ["update"] or rp or change.get("importing") or moved or rc.get("deposed"):
                errs.append(f"{addr}: pause plan allows only in-place updates (got {actions}).")
            elif rtype not in allowed_types and addr not in allowed_addrs:
                errs.append(f"{addr}: resource is not allowlisted for pause update (type={rtype}).")
        elif mode == "destroy" and (
            actions != ["delete"] or rp or change.get("importing") or moved
        ):
            errs.append(f"{addr}: destroy plan allows only deletes (got {actions}).")
        if record is not None:
            for side in ("before", "after"):
                obj = change.get(side)
                if isinstance(obj, dict):
                    errs.extend(
                        _check_plan_resource_obj(addr, rtype, side, obj, record, db_triples)
                    )
    return errs


def _emit_ownership(path: Path, *, exists: bool, status: str, as_kv: bool) -> None:
    if as_kv:
        emit_kv(
            {
                "OWNERSHIP_EXISTS": "true" if exists else "false",
                "OWNERSHIP_PATH": str(path),
                "OWNERSHIP_STATUS": status,
            }
        )
    else:
        print(
            json.dumps(
                {"exists": exists, "path": str(path), "status": status},
                sort_keys=True,
                separators=(",", ":"),
            )
        )


def _cmd_ownership_path(args: argparse.Namespace) -> int:
    try:
        path = ownership_record_path(
            args.state_dir, args.stack, args.bucket, args.state_prefix, args.ownership_file
        )
    except ValueError as exc:
        return die(str(exc), 2)
    print(path)
    return 0


def _cmd_ownership_reserve(args: argparse.Namespace) -> int:
    try:
        scope = _resolve_ownership_scope(args)
        path = ownership_record_path(
            args.state_dir,
            scope["stack"],
            scope["bucket"],
            scope["state_prefix"],
            args.ownership_file,
        )
    except (ValueError, TypeError) as exc:
        return die(str(exc), 2)
    try:
        if path.is_symlink():
            return die(f"ownership record must not be a symlink: {path}")
        if path.exists():
            return die(f"ownership record already exists: {path}")
        _scan_sibling_collisions(
            _ownership_dir(args.state_dir),
            bucket=scope["bucket"],
            state_prefix=scope["state_prefix"],
            project=scope["project"],
            region=scope["region"],
            name_prefix=scope["name_prefix"],
            databases=scope["databases"],
        )
        now = _utc_now()
        record = {
            "schema_version": OWNERSHIP_SCHEMA_VERSION,
            **scope,
            "status": "reserved",
            "timestamps": {
                "created_at": now,
                "updated_at": now,
                "activated_at": None,
                "destroying_at": None,
            },
        }
        is_default_dir = path.parent == _ownership_dir(args.state_dir)
        atomic_write_json(
            path,
            record,
            mode=0o600,
            dir_mode=0o700 if (is_default_dir or not path.parent.exists()) else None,
        )
    except (ValueError, TypeError, OSError) as exc:
        return die(str(exc))
    _emit_ownership(path, exists=True, status="reserved", as_kv=args.kv)
    return 0


def _cmd_ownership_verify(args: argparse.Namespace) -> int:
    try:
        scope = _resolve_ownership_scope(args)
        allowed_statuses = {s.strip() for s in args.expect_status.split(",") if s.strip()}
        if not allowed_statuses or allowed_statuses - OWNERSHIP_STATUSES:
            return die(f"invalid --expect-status {args.expect_status!r}.", 2)
        path = ownership_record_path(
            args.state_dir,
            scope["stack"],
            scope["bucket"],
            scope["state_prefix"],
            args.ownership_file,
        )
    except (ValueError, TypeError) as exc:
        return die(str(exc), 2)
    try:
        record = _read_ownership_file(path, allow_missing=args.allow_missing)
        _scan_sibling_collisions(
            _ownership_dir(args.state_dir),
            bucket=scope["bucket"],
            state_prefix=scope["state_prefix"],
            project=scope["project"],
            region=scope["region"],
            name_prefix=scope["name_prefix"],
            databases=scope["databases"],
            skip_path=path if record is not None else None,
        )
        if record is None:
            _emit_ownership(path, exists=False, status="", as_kv=args.kv)
            return 0
        if record["status"] not in allowed_statuses:
            return die(
                f"ownership status {record['status']!r} not in {sorted(allowed_statuses)} ({path})."
            )
        for field in (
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
            if record[field] != scope[field]:
                return die(
                    f"ownership mismatch on '{field}': expected {record[field]!r}, "
                    f"got {scope[field]!r} ({path})."
                )
        rec_extras = record["extras"]
        got_extras = scope["extras"]
        if args.allow_partial_extras:
            for k, v in got_extras.items():
                if k not in rec_extras or not _strict_val_eq(rec_extras[k], v):
                    return die(
                        f"ownership mismatch on extras[{k!r}]: expected "
                        f"{rec_extras.get(k)!r}, got {v!r} ({path})."
                    )
        elif set(rec_extras) != set(got_extras) or any(
            not _strict_val_eq(rec_extras[k], got_extras[k]) for k in rec_extras
        ):
            return die(
                f"ownership mismatch on 'extras': expected {rec_extras!r}, "
                f"got {got_extras!r} ({path})."
            )
        if args.outputs_file:
            _verify_live_outputs(record, read_outputs_dict(args.outputs_file))
        if args.target_database:
            owned = {(d["project"], d["instance"], d["database"]) for d in record["databases"]}
            for raw_target in args.target_database:
                parts = raw_target.split("/")
                if len(parts) != 3 or not all(parts):
                    return die(
                        f"--target-database must be <project>/<instance>/<database>, "
                        f"got {raw_target!r}.",
                        2,
                    )
                if tuple(parts) not in owned:
                    return die(
                        f"target database {raw_target!r} is not in ownership record ({path})."
                    )
    except (FileNotFoundError, ValueError, TypeError) as exc:
        return die(str(exc))
    _emit_ownership(path, exists=True, status=record["status"], as_kv=args.kv)
    return 0


def _cmd_ownership_check_plan(args: argparse.Namespace) -> int:
    try:
        path = ownership_record_path(
            args.state_dir, args.stack, args.bucket, args.state_prefix, args.ownership_file
        )
        record = _read_ownership_file(path, allow_missing=args.allow_missing)
        if record is not None and (
            record["stack"] != args.stack
            or record["bucket"] != args.bucket
            or record["state_prefix"] != args.state_prefix
        ):
            return die(f"ownership record {path} does not match requested stack/bucket/prefix.")
        plan = load_json(args.plan_json)
    except (FileNotFoundError, ValueError, TypeError) as exc:
        return die(str(exc))
    errs = validate_ownership_plan(
        plan,
        record,
        mode=args.mode,
        allow_update_types=args.allow_update_type,
        allow_update_addresses=args.allow_update_address,
    )
    if errs:
        for err in errs:
            print(f"  - {err}", file=sys.stderr)
        return 1
    return 0


def _cmd_ownership_transition(args: argparse.Namespace) -> int:
    try:
        path = ownership_record_path(
            args.state_dir, args.stack, args.bucket, args.state_prefix, args.ownership_file
        )
        record = _read_ownership_file(path)
        assert record is not None
        if (
            record["stack"] != args.stack
            or record["bucket"] != args.bucket
            or record["state_prefix"] != args.state_prefix
        ):
            return die(f"ownership record {path} does not match requested stack/bucket/prefix.")
        cur = record["status"]
        nxt = args.to
        allowed = (cur == "reserved" and nxt == "active") or (
            cur == "active" and nxt == "destroying"
        )
        if not allowed:
            return die(f"invalid ownership transition {cur!r} -> {nxt!r} ({path}).")
        now = _utc_now()
        record["status"] = nxt
        record["timestamps"]["updated_at"] = now
        if nxt == "active":
            record["timestamps"]["activated_at"] = now
        else:
            record["timestamps"]["destroying_at"] = now
        atomic_write_json(path, record, mode=0o600)
    except (FileNotFoundError, ValueError, TypeError, OSError) as exc:
        return die(str(exc))
    _emit_ownership(path, exists=True, status=nxt, as_kv=args.kv)
    return 0


def _cmd_ownership_release(args: argparse.Namespace) -> int:
    try:
        path = ownership_record_path(
            args.state_dir, args.stack, args.bucket, args.state_prefix, args.ownership_file
        )
        record = _read_ownership_file(path)
        assert record is not None
        if (
            record["stack"] != args.stack
            or record["bucket"] != args.bucket
            or record["state_prefix"] != args.state_prefix
            or (args.project and record["project"] != args.project)
        ):
            return die(f"ownership record {path} does not match requested stack/bucket/prefix.")
        if record["status"] == "active":
            return die(f"cannot release active ownership record ({path}); destroy stack first.")
        path.unlink()
    except (FileNotFoundError, ValueError, TypeError, OSError) as exc:
        return die(str(exc))
    return 0


_MAX_EMPTY_TFSTATE_BYTES = 4096
_TFSTATE_ALLOWED_KEYS = frozenset(
    {"version", "terraform_version", "serial", "lineage", "outputs", "resources", "check_results"}
)
_TFSTATE_REQUIRED_KEYS = frozenset({"version", "serial", "outputs", "resources"})


def _reject_json_constant(token: str) -> Any:
    raise ValueError(f"non-standard JSON constant {token!r}")


def is_empty_initial_tfstate(raw: bytes) -> tuple[bool, str]:
    """Return ``(True, "")`` iff ``raw`` is a fresh empty Terraform v4 initial state stub."""
    if not isinstance(raw, (bytes, bytearray, memoryview)):
        return False, "state payload must be bytes"
    if len(raw) > _MAX_EMPTY_TFSTATE_BYTES:
        return False, f"state exceeds {_MAX_EMPTY_TFSTATE_BYTES} bytes"
    try:
        text = bytes(raw).decode("utf-8")
        data = json.loads(text, parse_constant=_reject_json_constant)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        return False, f"invalid UTF-8 JSON ({exc})"
    if not isinstance(data, dict):
        return False, "top-level JSON value must be an object"
    keys = set(data)
    missing = sorted(_TFSTATE_REQUIRED_KEYS - keys)
    if missing:
        return False, f"missing required key(s): {', '.join(missing)}"
    extra = sorted(keys - _TFSTATE_ALLOWED_KEYS)
    if extra:
        return False, f"unexpected key(s): {', '.join(extra)}"
    version = data["version"]
    if type(version) is not int or version != 4:
        return False, f"version must be integer 4, got {version!r}"
    serial = data["serial"]
    if type(serial) is not int or serial not in (0, 1):
        return False, f"serial must be integer 0 or 1, got {serial!r}"
    resources = data["resources"]
    if type(resources) is not list or len(resources) != 0:
        return False, "resources must be an empty array"
    outputs = data["outputs"]
    if type(outputs) is not dict or len(outputs) != 0:
        return False, "outputs must be an empty object"
    if "check_results" in data:
        cr = data["check_results"]
        if cr is not None and (type(cr) is not list or len(cr) != 0):
            return False, "check_results must be null or an empty array"
    if "lineage" in data:
        lineage = data["lineage"]
        if type(lineage) is not str or not lineage.strip():
            return False, "lineage must be a non-empty string"
    if "terraform_version" in data and type(data["terraform_version"]) is not str:
        return False, "terraform_version must be a string"
    return True, ""


def _cmd_check_empty_tfstate(args: argparse.Namespace) -> int:
    path = Path(args.path)
    if path.is_symlink():
        return die(f"tfstate file must not be a symlink: {path}")
    if not path.exists():
        return die(f"tfstate file not found: {path}")
    if not path.is_file():
        return die(f"tfstate path is not a regular file: {path}")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
        with os.fdopen(fd, "rb") as fh:
            raw = fh.read(_MAX_EMPTY_TFSTATE_BYTES + 1)
    except OSError as exc:
        return die(f"cannot read tfstate file {path}: {exc}")
    ok, reason = is_empty_initial_tfstate(raw)
    if not ok:
        return die(f"not an empty initial Terraform state: {reason}")
    return 0


def _cmd_compare_databases(args: argparse.Namespace) -> int:
    try:
        proj = _validate_token(args.project, "project")
        a = normalize_ownership_databases(json.loads(args.first_json), proj)
        b = normalize_ownership_databases(json.loads(args.second_json), proj)
    except (ValueError, TypeError, json.JSONDecodeError) as exc:
        return die(str(exc), 2)
    if a != b:
        return die("conflicting TF_VAR_databases: does not match resolved database registry.", 2)
    return 0


def _cmd_csv(args: argparse.Namespace) -> int:
    fn = normalize_principals_csv if args.kind == "principals" else normalize_emails_csv
    print(json.dumps(fn(args.csv)))
    return 0


def _cmd_check_deletions(args: argparse.Namespace) -> int:
    try:
        for addr in find_deletions(load_json(args.plan_json)):
            print(addr)
        return 0
    except (ValueError, TypeError) as exc:
        return die(str(exc), 2)


def _cmd_check_incremental(args: argparse.Namespace) -> int:
    return run_check_incremental(
        args.plan_json,
        args.stack,
        args.current_images_json,
        args.expected_images_json,
        args.changed_images_json,
        as_json=args.json,
    )


def _cmd_validate_images(_args: argparse.Namespace) -> int:
    try:
        emit_kv(validate_images_from_env(CORE_IMAGE_SPECS))
        return 0
    except ValueError as exc:
        return die(str(exc), 1)


def _cmd_extract_built(args: argparse.Namespace) -> int:
    try:
        out = extract_built_images(args.digests_file, CORE_IMAGE_SPECS)
    except ValueError as exc:
        return die(str(exc), 2)
    except TypeError as exc:
        return die(str(exc), 1)
    emit_kv(out)
    return 0


def _cmd_resolve_preview(args: argparse.Namespace) -> int:
    try:
        outputs = read_outputs_dict(args.outputs_file)
        out, missing = resolve_preview_images(outputs, CORE_IMAGE_SPECS)
    except TypeError as exc:
        return die(str(exc), 2)
    except ValueError as exc:
        msg = str(exc)
        if msg.startswith("cannot load JSON"):
            return die(msg, 2)
        return die(msg, 1)
    if missing:
        format_missing_preview_error(
            missing,
            build_hint="./infra/build-images.sh --env",
            deploy_cmd="./infra/deploy.sh",
        )
        return 1
    emit_kv(out)
    return 0


def _cmd_inspect_live(args: argparse.Namespace) -> int:
    try:
        outputs = read_outputs_dict(args.outputs_file)
        cur_imgs, missing = inspect_live_images(
            outputs, CORE_IMAGE_SPECS, require_all=args.require_all
        )
    except TypeError as exc:
        return die(str(exc), 2)
    except ValueError as exc:
        msg = str(exc)
        if msg.startswith("cannot load JSON"):
            return die(msg, 2)
        return die(msg, 1)
    if args.require_all and missing:
        return die(
            f"incremental rollout requires existing Terraform outputs (missing: {','.join(missing)})."
        )
    emit_kv({"CURRENT_IMAGES_JSON": json.dumps(cur_imgs, sort_keys=True, separators=(",", ":"))})
    return 0


def _cmd_read_outputs(args: argparse.Namespace) -> int:
    try:
        outputs = read_outputs_dict(args.file)
        res = read_string_bool_outputs(outputs, args.keys)
        emit_kv(res, allowed_keys=set(res))
        return 0
    except (ValueError, TypeError) as exc:
        return die(str(exc), 2)


def _cmd_inspect_eval(args: argparse.Namespace) -> int:
    try:
        ev = load_json(args.eval_file)
        emit_kv(inspect_eval_dict(ev))
        return 0
    except (ValueError, TypeError) as exc:
        return die(str(exc), 2)


def _cmd_merge_images(args: argparse.Namespace) -> int:
    try:
        emit_kv(merge_images(args.current_json, args.built_file, _CORE_IMAGE_TO_KEY))
        return 0
    except (ValueError, TypeError) as exc:
        return die(str(exc), 2)


def _cmd_write_settings(args: argparse.Namespace) -> int:
    write_settings_file(args.out, args.kv, args.exclude_tf_var)
    return 0


def _cmd_validate_json(args: argparse.Namespace) -> int:
    try:
        parsed = json.loads(args.raw)
    except json.JSONDecodeError as exc:
        return die(f"{args.name} is not valid JSON: {exc}")
    if args.kind == "object" and not isinstance(parsed, dict):
        return die(f"{args.name} must be a JSON object.")
    if args.kind == "array" and (not isinstance(parsed, list) or not parsed):
        return die(f"{args.name} must be a non-empty JSON array.")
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
    sp.add_argument("--stack", required=True, choices=("runtime",))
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
        sp.add_argument("--stack", required=True, choices=("runtime",))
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

    sp = sub.add_parser("check-empty-tfstate")
    sp.add_argument("path")
    sp.set_defaults(func=_cmd_check_empty_tfstate)

    sp = sub.add_parser("compare-databases")
    sp.add_argument("--project", required=True)
    sp.add_argument("first_json")
    sp.add_argument("second_json")
    sp.set_defaults(func=_cmd_compare_databases)

    def _add_locator(parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--stack", required=True)
        parser.add_argument("--bucket", required=True)
        parser.add_argument("--state-prefix", required=True)
        parser.add_argument("--state-dir", required=True)
        parser.add_argument("--ownership-file", default="")

    def _add_scope(parser: argparse.ArgumentParser) -> None:
        _add_locator(parser)
        parser.add_argument("--project", required=True)
        parser.add_argument("--instance", default="")
        parser.add_argument("--region", required=True)
        parser.add_argument("--root", required=True)
        parser.add_argument("--name-prefix", required=True)
        parser.add_argument("--databases-json", required=True)
        parser.add_argument("--extras-json", default="{}")
        parser.add_argument("--forbid-prefix", action="append", default=[])
        parser.add_argument("--forbid-name-prefix", action="append", default=[])
        parser.add_argument("--forbid-database", action="append", default=[])

    own = sub.add_parser("ownership")
    own_sub = own.add_subparsers(dest="ownership_cmd", required=True)

    op = own_sub.add_parser("path")
    _add_locator(op)
    op.set_defaults(func=_cmd_ownership_path)

    op = own_sub.add_parser("reserve")
    _add_scope(op)
    op.add_argument("--kv", action="store_true")
    op.set_defaults(func=_cmd_ownership_reserve)

    op = own_sub.add_parser("verify")
    _add_scope(op)
    op.add_argument("--expect-status", required=True)
    op.add_argument("--allow-missing", action="store_true")
    op.add_argument("--allow-partial-extras", action="store_true")
    op.add_argument("--outputs-file", default="")
    op.add_argument("--target-database", action="append", default=[])
    op.add_argument("--kv", action="store_true")
    op.set_defaults(func=_cmd_ownership_verify)

    op = own_sub.add_parser("check-plan")
    _add_locator(op)
    op.add_argument("--plan-json", required=True)
    op.add_argument("--mode", required=True, choices=("deploy", "pause", "destroy"))
    op.add_argument("--allow-missing", action="store_true")
    op.add_argument("--allow-update-type", action="append", default=[])
    op.add_argument("--allow-update-address", action="append", default=[])
    op.set_defaults(func=_cmd_ownership_check_plan)

    op = own_sub.add_parser("transition")
    _add_locator(op)
    op.add_argument("--to", required=True, choices=("active", "destroying"))
    op.add_argument("--kv", action="store_true")
    op.set_defaults(func=_cmd_ownership_transition)

    op = own_sub.add_parser("release")
    _add_locator(op)
    op.add_argument("--project", default="")
    op.set_defaults(func=_cmd_ownership_release)

    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
