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


def atomic_write_json(path: Path, payload: Any, mode: int = 0o600) -> None:
    """Atomically write compact JSON to ``path`` with ``fsync`` and ``mode``."""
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
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
