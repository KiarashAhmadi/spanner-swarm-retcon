#!/usr/bin/env python3
"""Cloud Support Portal image input selection, staging, and baseline records (M14.2).

Demo-owned policy composing the platform's ``CORE_IMAGES`` with
``portal-backend`` and ``portal-web`` via validated generic helpers in
``infra/deploy_inputs.py`` (one-way ``demo -> infra`` dependency). Until M14.3
moves the support proxy/SPA under ``demo/``, ``portal-web`` continues to stage
its support-side sources from ``dashboard/``.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any


def _load_deploy_inputs() -> Any:
    """Load sibling ``infra/deploy_inputs.py`` without clobbering ``sys.modules``."""
    target = (Path(__file__).resolve().parents[2] / "infra" / "deploy_inputs.py").resolve()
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
    mod_name = f"_retcon_infra_deploy_inputs_{digest}"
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


deploy_inputs = _load_deploy_inputs()

InputError = deploy_inputs.InputError
UsageError = deploy_inputs.UsageError
INPUT_FORMAT_VERSION: int = deploy_inputs.INPUT_FORMAT_VERSION
RECORD_SCHEMA_VERSION: int = deploy_inputs.RECORD_SCHEMA_VERSION

PORTAL_STACK = "support-portal"
CORE_IMAGES: tuple[str, ...] = deploy_inputs.CORE_IMAGES
PORTAL_EXTRA_IMAGES: tuple[str, ...] = ("portal-backend", "portal-web")
PORTAL_IMAGES: tuple[str, ...] = (*CORE_IMAGES, *PORTAL_EXTRA_IMAGES)
STACK_IMAGES: dict[str, tuple[str, ...]] = {PORTAL_STACK: PORTAL_IMAGES}
IMAGE_OUTPUT_KEYS: dict[str, str] = {
    img: deploy_inputs.image_output_key(img) for img in PORTAL_IMAGES
}
PORTAL_IMAGE_CONTEXT_ROOTS: dict[str, str] = {
    **deploy_inputs.CORE_IMAGE_CONTEXT_ROOTS,
    "portal-backend": "",
    "portal-web": "dashboard",
}
PORTAL_IMAGE_CLOUDBUILD_FILES: dict[str, str] = {
    **deploy_inputs.CORE_IMAGE_CLOUDBUILD_FILES,
    "portal-backend": "demo/cloudbuild.yaml",
    "portal-web": "dashboard/cloudbuild.support.yaml",
}
PORTAL_TERRAFORM_ROOT = "demo/infra/terraform/live/support-portal"
PORTAL_SCHEMA_DIRS: tuple[str, ...] = ("schema/migrations", "demo/schema")
PORTAL_MANIFEST_FILE = "demo/infra/support-portal.example.yaml"
PORTAL_WRAPPER_FILES: tuple[str, ...] = (
    *deploy_inputs.SHARED_WRAPPER_FILES,
    "demo/infra/build-images.sh",
    "demo/infra/portal-deploy.sh",
    "demo/infra/portal_inputs.py",
    "demo/infra/portal_plan.py",
)
PORTAL_BOOTSTRAP_SEED_FILES: tuple[str, ...] = (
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


def _validate_images(images: Sequence[str]) -> list[str]:
    out = list(images)
    for img in out:
        if img not in PORTAL_IMAGES:
            raise InputError(f"unknown image {img!r}; expected subset of {','.join(PORTAL_IMAGES)}")
    return out


def _validate_stack(stack: str) -> str:
    if stack != PORTAL_STACK:
        raise InputError(f"invalid stack {stack!r}")
    return stack


def select_portal_image_files(
    scanner: Any, images: Sequence[str]
) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    """Select exact repo-relative files and warnings for any subset of ``PORTAL_IMAGES``."""
    selected = _validate_images(images)
    want = set(selected)
    files: dict[str, list[str]] = {}
    warns: dict[str, list[str]] = {img: [] for img in want}

    core_other = [img for img in ("controlplane", "mcp") if img in want]
    if core_other:
        c_files, c_warns = deploy_inputs.collect_core_image_files(scanner, core_other)
        files.update(c_files)
        warns.update(c_warns)

    if want & {"dashboard", "portal-web"}:
        dash, supp, web_warns = deploy_inputs.collect_dashboard_sources(
            scanner, require_support="portal-web" in want
        )
        if "dashboard" in want:
            files["dashboard"] = dash
            warns["dashboard"] = list(web_warns)
        if "portal-web" in want:
            files["portal-web"] = supp
            warns["portal-web"] = list(web_warns)

    if "portal-backend" in want:
        demo_files = deploy_inputs.collect_py_pkg(
            scanner,
            "demo",
            dockerfile=True,
            cloudbuild=True,
            schema=True,
            excluded_dirs=frozenset({"infra"}),
        )
        schema_files = scanner.walk("schema")
        if not schema_files:
            raise InputError("required schema files missing under schema/")
        files["portal-backend"] = sorted(set(demo_files) | set(schema_files))

    return files, warns


def compute_image_specs(
    repo_root: Path, images: Sequence[str], *, scanner: Any | None = None
) -> dict[str, dict[str, Any]]:
    selected = _validate_images(images)
    sc = scanner or deploy_inputs.RepoScanner(repo_root)
    files_map, warns_map = select_portal_image_files(sc, selected)
    return dict(
        deploy_inputs.compute_image_specs_for(
            sc,
            selected,
            files_map,
            warns_map,
            PORTAL_IMAGE_CONTEXT_ROOTS,
            PORTAL_IMAGE_CLOUDBUILD_FILES,
        )
    )


def compute_non_image_fingerprints(
    repo_root: Path, stack: str = PORTAL_STACK, *, scanner: Any | None = None
) -> dict[str, str]:
    _validate_stack(stack)
    sc = scanner or deploy_inputs.RepoScanner(repo_root)
    return dict(
        deploy_inputs.compute_non_image_fingerprints_for(
            sc,
            terraform_dirs=(*deploy_inputs.SHARED_TERRAFORM_DIRS, PORTAL_TERRAFORM_ROOT),
            schema_dirs=PORTAL_SCHEMA_DIRS,
            wrapper_files=PORTAL_WRAPPER_FILES,
            manifest_rel_files=(PORTAL_MANIFEST_FILE,),
            extra_groups={"bootstrap_seed": PORTAL_BOOTSTRAP_SEED_FILES},
            include_retcon_cli=True,
        )
    )


def evaluate_state(
    repo_root: Path,
    scope: dict[str, str],
    record_path: Path,
    live_outputs: dict[str, Any],
    settings_file: str | None = None,
) -> dict[str, Any]:
    _validate_stack(str(scope.get("stack") or ""))
    sc = deploy_inputs.RepoScanner(repo_root)
    specs = compute_image_specs(sc.repo_root, PORTAL_IMAGES, scanner=sc)
    non_image = compute_non_image_fingerprints(sc.repo_root, PORTAL_STACK, scanner=sc)
    return dict(
        deploy_inputs.evaluate_stack(
            scope=scope,
            record_path=record_path,
            stack_images=list(PORTAL_IMAGES),
            image_specs=specs,
            non_image_fingerprints=non_image,
            live_outputs=live_outputs,
            settings_file=settings_file,
        )
    )


def _scope_from_args(args: argparse.Namespace) -> tuple[Path, dict[str, str], Path]:
    return tuple(  # type: ignore[return-value]
        deploy_inputs.resolve_scope(
            repo_root=args.repo_root,
            backend=args.backend,
            project=args.project,
            region=args.region,
            repository=args.repository,
            stack=args.stack,
            state_dir=args.state_dir,
            allowed_stacks=(PORTAL_STACK,),
        )
    )


def cmd_fingerprint(args: argparse.Namespace) -> int:
    if args.images and args.stack:
        raise UsageError("cannot combine --images and --stack")
    images = (
        deploy_inputs.parse_image_csv(args.images, allowed_images=PORTAL_IMAGES)
        if args.images
        else list(PORTAL_IMAGES)
    )
    sc = deploy_inputs.RepoScanner(Path(args.repo_root))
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
    if args.stack == PORTAL_STACK:
        out["stack"] = PORTAL_STACK
        out["non_image_fingerprints"] = compute_non_image_fingerprints(
            sc.repo_root, PORTAL_STACK, scanner=sc
        )
    print(json.dumps(out, indent=2, sort_keys=True))
    return 0


def cmd_stage(args: argparse.Namespace) -> int:
    sc = deploy_inputs.RepoScanner(Path(args.repo_root))
    files_map, warns_map = select_portal_image_files(sc, [args.image])
    manifest = deploy_inputs.stage_image(
        sc,
        args.image,
        files_map[args.image],
        warns_map[args.image],
        Path(args.dest),
        Path(args.config_out) if args.config_out else None,
        context_root=PORTAL_IMAGE_CONTEXT_ROOTS[args.image],
        cloudbuild_file=PORTAL_IMAGE_CLOUDBUILD_FILES[args.image],
    )
    if args.manifest_out:
        deploy_inputs.atomic_write_json(Path(args.manifest_out), manifest)
    else:
        print(json.dumps(manifest, indent=2, sort_keys=True))
    return 0


def cmd_build_prep(args: argparse.Namespace) -> int:
    images = deploy_inputs.parse_image_csv(args.images, allowed_images=PORTAL_IMAGES)
    sc = deploy_inputs.RepoScanner(Path(args.repo_root))
    files_map, warns_map = select_portal_image_files(sc, images)
    deploy_inputs.run_build_prep(
        sc,
        images,
        files_map,
        warns_map,
        PORTAL_IMAGE_CONTEXT_ROOTS,
        PORTAL_IMAGE_CLOUDBUILD_FILES,
        tag=args.tag,
        dest_root=Path(args.dest_root),
    )
    return 0


def cmd_write_build_outputs(args: argparse.Namespace) -> int:
    images = deploy_inputs.parse_image_csv(args.images, allowed_images=PORTAL_IMAGES)
    deploy_inputs.write_build_outputs(
        Path(args.dest_root),
        images,
        fingerprints_out=args.fingerprints_out,
        digests_out=args.digests_out,
    )
    return 0


def cmd_evaluate(args: argparse.Namespace) -> int:
    repo_root, scope, rec_path = _scope_from_args(args)
    live = deploy_inputs.read_json_obj(args.live_outputs_file, "live outputs JSON")
    res = evaluate_state(repo_root, scope, rec_path, live, args.settings_file)
    print(json.dumps(res, indent=2, sort_keys=True))
    return 0


def cmd_record_begin(args: argparse.Namespace) -> int:
    _, scope, rec_path = _scope_from_args(args)
    deploy_inputs.write_pending_record(scope, rec_path)
    print(str(rec_path))
    return 0


def cmd_record_write(args: argparse.Namespace) -> int:
    _, scope, rec_path = _scope_from_args(args)
    deploy_inputs.write_complete_record(
        scope=scope,
        record_path=rec_path,
        stack_images=list(PORTAL_IMAGES),
        evaluate_file=args.evaluate_file,
        built_digests_file=args.built_digests_file,
        built_fingerprints_file=args.built_fingerprints_file,
        settings_file=args.settings_file,
    )
    print(str(rec_path))
    return 0


def cmd_record_clear(args: argparse.Namespace) -> int:
    _, _, rec_path = _scope_from_args(args)
    deploy_inputs.clear_record(rec_path)
    print(str(rec_path))
    return 0


def cmd_record_path(args: argparse.Namespace) -> int:
    _, _, rec_path = _scope_from_args(args)
    print(str(rec_path))
    return 0


def build_parser() -> argparse.ArgumentParser:
    root_default = str(Path(__file__).resolve().parents[2])
    p = argparse.ArgumentParser(
        prog="portal_inputs.py",
        description="Cloud Support Portal image input fingerprinting and baseline records.",
    )
    sub = p.add_subparsers(dest="command", required=True)

    def add_scope(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--stack", required=True, choices=(PORTAL_STACK,))
        for flag in ("--backend", "--project", "--region", "--repository"):
            sp.add_argument(flag, required=True)
        sp.add_argument("--state-dir", default=None)
        sp.add_argument("--repo-root", default=root_default)

    s = sub.add_parser("fingerprint")
    s.add_argument("--stack", choices=(PORTAL_STACK,), default=None)
    s.add_argument("--images", default=None)
    s.add_argument("--include-files", action="store_true")
    s.add_argument("--repo-root", default=root_default)
    s.set_defaults(func=cmd_fingerprint)

    s = sub.add_parser("stage")
    s.add_argument("--image", required=True, choices=PORTAL_IMAGES)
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
    raise SystemExit(main())
