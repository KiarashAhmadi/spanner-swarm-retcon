"""Offline tests for portal ``demo/infra/portal_inputs.py`` and ``demo/infra/build-images.sh`` (M14.2).

Pure workflow and build-input integrity tests (no Spanner invariant I1-I13).
Verifies demo-owned image selection, ``portal-backend`` and ``portal-web`` staging
and fingerprinting, cross-stack invalidation boundaries against ``infra/deploy_inputs.py``,
baseline lifecycle, and ``demo/infra/build-images.sh`` with fake ``gcloud`` and real
cloud/Retcon/portal environment variables stripped.
"""

from __future__ import annotations

import contextlib
import importlib.util
import json
import os
import re
import shutil
import stat
import subprocess
import sys
from io import StringIO
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
DEPLOY_INPUTS_SRC = REPO_ROOT / "infra" / "deploy_inputs.py"
DEPLOY_COMMON_SRC = REPO_ROOT / "infra" / "deploy-common.sh"
PLATFORM_BUILD_SRC = REPO_ROOT / "infra" / "build-images.sh"
PORTAL_INPUTS_SRC = REPO_ROOT / "demo" / "infra" / "portal_inputs.py"
PORTAL_BUILD_SRC = REPO_ROOT / "demo" / "infra" / "build-images.sh"

PORTAL_IMAGES = ("controlplane", "dashboard", "mcp", "portal-backend", "portal-web")
SCOPE = {
    "backend": "gs://test-proj-tfstate/retcon/support-portal",
    "project": "test-proj",
    "region": "europe-west1",
    "repository": "retcon",
    "stack": "support-portal",
}
DIGEST_RE = re.compile(
    r"^europe-west1-docker\.pkg\.dev/test-proj/retcon/"
    r"(controlplane|dashboard|mcp|portal-backend|portal-web)@sha256:[0-9a-f]{64}$"
)

SYNTH_FILES: dict[str, str] = {
    ".gitignore": ".env\n.retcon/\n*.localscratch\nignored_dir/\n",
    "controlplane/Dockerfile": "FROM scratch\n",
    "controlplane/cloudbuild.yaml": "steps: []\n",
    "controlplane/go.mod": "module example.test/cp\n",
    "controlplane/go.sum": "",
    "controlplane/README.md": "# cp\n",
    "controlplane/cmd/coordinator/main.go": "package main\n",
    "controlplane/cmd/guard/main.go": "package main\n",
    "controlplane/cmd/retcon/apply.go": "package main\n",
    "controlplane/cmd/migrate/main.go": "package main\n",
    "controlplane/internal/api/health.go": "package api\n",
    "controlplane/internal/api/api_test.go": "package api\n",
    "controlplane/internal/store/catalog.go": "package store\n",
    "controlplane/internal/migrate/core_schema.sql": "-- sql\n",
    "controlplane/internal/migrate/migrate.go": "package migrate\n//go:embed core_schema.sql\nvar s string\n",
    "controlplane/internal/testdb/client.go": "package testdb\n",
    "dashboard/Dockerfile": "FROM scratch\n",
    "dashboard/cloudbuild.yaml": "steps: []\n",
    "dashboard/go.mod": "module example.test/dash\n",
    "dashboard/go.sum": "",
    "dashboard/server.go": "package main\n",
    "dashboard/web/package.json": '{"name":"web"}\n',
    "dashboard/web/package-lock.json": "{}\n",
    "dashboard/web/tsconfig.json": '{"compilerOptions":{"strict":true},"include":["src"]}\n',
    "dashboard/web/index.html": '<script type="module" src="/src/main.tsx"></script>\n',
    "dashboard/web/vite.config.ts": "export default {};\n",
    "dashboard/web/src/main.tsx": "import './styles/app.css';\nimport './views/OverviewView';\nimport './views/LensCheckView';\n",
    "dashboard/web/src/styles/app.css": "body {}\n",
    "dashboard/web/src/styles/tokens.css": ":root {}\n",
    "dashboard/web/src/components/Icon.tsx": "export const Icon = 1;\n",
    "dashboard/web/src/views/OverviewView.tsx": "export const O = 1;\n",
    "dashboard/web/src/views/OverviewView.test.tsx": "export {};\n",
    "dashboard/web/src/views/LensCheckView.tsx": "export const L = 1;\n",
    "demo/portal/Dockerfile": "FROM scratch\n",
    "demo/portal/cloudbuild.yaml": "steps: []\n",
    "demo/portal/go.mod": "module example.test/portal\n",
    "demo/portal/go.sum": "",
    "demo/portal/main.go": "package main\n",
    "demo/portal/server_test.go": "package main\n",
    "demo/portal/README.md": "# portal\n",
    "demo/portal/web/package.json": '{"name":"portal-web"}\n',
    "demo/portal/web/package-lock.json": "{}\n",
    "demo/portal/web/tsconfig.json": '{"compilerOptions":{"strict":true},"include":["src"]}\n',
    "demo/portal/web/index.html": '<script type="module" src="/src/support/main.tsx"></script>\n',
    "demo/portal/web/vite.config.ts": "export default {};\n",
    "demo/portal/web/src/styles/tokens.css": ":root {}\n",
    "demo/portal/web/src/components/Icon.tsx": "export const Icon = 1;\n",
    "demo/portal/web/src/views/LensCheckView.tsx": "export const L = 1;\n",
    "demo/portal/web/src/support/main.tsx": "import '../styles/tokens.css';\nimport './support.css';\nimport './Inbox';\nimport '../views/LensCheckView';\n",
    "demo/portal/web/src/support/support.css": ".s {}\n",
    "demo/portal/web/src/support/Inbox.tsx": "import { Icon } from '../components/Icon';\nexport const I = Icon;\n",
    "demo/portal/web/src/support/SupportApp.test.tsx": "export {};\n",
    "mcp/Dockerfile": "FROM scratch\n",
    "mcp/cloudbuild.yaml": "steps: []\n",
    "mcp/pyproject.toml": "[project]\nname='mcp'\n",
    "mcp/README.md": "# mcp\n",
    "mcp/src/retcon_mcp/__init__.py": "",
    "mcp/src/retcon_mcp/_internal/__init__.py": "",
    "mcp/src/retcon_mcp/_internal/client.py": "X = 1\n",
    "mcp/tests/test_offline.py": "",
    "demo/Dockerfile": "FROM scratch\n",
    "demo/cloudbuild.yaml": "steps: []\n",
    "demo/pyproject.toml": "[project]\nname='demo'\n",
    "demo/README.md": "# demo\n",
    "demo/schema/support_portal.sql": "-- ddl\n",
    "demo/src/retcon_demo/__init__.py": "",
    "demo/src/retcon_demo/llm.py": "L = 1\n",
    "demo/src/retcon_demo/seed.py": "SE = 1\n",
    "demo/src/retcon_demo/portal/__init__.py": "",
    "demo/src/retcon_demo/portal/bootstrap.py": "B = 1\n",
    "demo/src/retcon_demo/portal/budget.py": "BU = 1\n",
    "demo/src/retcon_demo/portal/catalog.py": "CA = 1\n",
    "demo/src/retcon_demo/portal/config.py": "CF = 1\n",
    "demo/src/retcon_demo/portal/mcp_client.py": "M = 1\n",
    "demo/src/retcon_demo/portal/pending_ops.py": "P = 1\n",
    "demo/src/retcon_demo/portal/store.py": "S = 1\n",
    "demo/src/retcon_demo/portal/vip_seed.py": "VS = 1\n",
    "demo/src/retcon_demo/portal/worker.py": "W = 1\n",
    "demo/infra/build-images.sh": "#!/usr/bin/env bash\n",
    "demo/infra/portal-deploy.sh": "#!/usr/bin/env bash\n",
    "demo/infra/portal_inputs.py": "#!/usr/bin/env python3\n",
    "demo/infra/portal_plan.py": "#!/usr/bin/env python3\n",
    "demo/infra/support-portal.example.yaml": "apiVersion: retcon.dev/v1\n",
    "demo/infra/terraform/live/support-portal/main.tf": "# sp\n",
    "schema/migrations/0001_retcon_core.sql": "-- core\n",
    "schema/README.md": "# schema\n",
    "infra/build-images.sh": "#!/usr/bin/env bash\n",
    "infra/deploy-common.sh": "#!/usr/bin/env bash\n",
    "infra/deploy.sh": "#!/usr/bin/env bash\n",
    "infra/deploy_inputs.py": "#!/usr/bin/env python3\n",
    "infra/deploy_plan.py": "#!/usr/bin/env python3\n",
    "infra/terraform/modules/retcon/main.tf": "# mod\n",
    "infra/terraform/modules/retcon-build/main.tf": "# bmod\n",
    "infra/terraform/live/build/main.tf": "# b\n",
    "infra/terraform/live/runtime/main.tf": "# rt\n",
}


def _load_mod(name: str, path: Path) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def di() -> Any:
    return _load_mod("retcon_deploy_inputs_portal_t", DEPLOY_INPUTS_SRC)


@pytest.fixture(scope="module")
def pi() -> Any:
    return _load_mod("retcon_portal_inputs_t", PORTAL_INPUTS_SRC)


def _run_cli(mod: Any, argv: list[str]) -> tuple[int, str, str]:
    out, err = StringIO(), StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = mod.main(argv)
    return rc, out.getvalue(), err.getvalue()


def _make_repo(root: Path, *, with_scripts: bool = False) -> Path:
    for rel, body in SYNTH_FILES.items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(body, encoding="utf-8")
    if with_scripts:
        for src, rel in (
            (DEPLOY_INPUTS_SRC, "infra/deploy_inputs.py"),
            (DEPLOY_COMMON_SRC, "infra/deploy-common.sh"),
            (PLATFORM_BUILD_SRC, "infra/build-images.sh"),
            (PORTAL_INPUTS_SRC, "demo/infra/portal_inputs.py"),
            (PORTAL_BUILD_SRC, "demo/infra/build-images.sh"),
        ):
            dst = root / rel
            dst.write_bytes(src.read_bytes())
            os.chmod(dst, 0o755)
    return root


def _clean_env(tmp_path: Path, extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("GOOGLE_", "CLOUDSDK_", "RETCON_", "PORTAL_", "TF_VAR_"))
    }
    env.update(
        {
            "HOME": str(tmp_path / "home"),
            "CLOUDSDK_CONFIG": str(tmp_path / "gcfg"),
            "XDG_CONFIG_HOME": str(tmp_path / "xdg"),
            **(extra or {}),
        }
    )
    Path(env["HOME"]).mkdir(parents=True, exist_ok=True)
    return env


def _digest(img: str, ch: str, sc: dict[str, str] = SCOPE) -> str:
    return (
        f"{sc['region']}-docker.pkg.dev/{sc['project']}/{sc['repository']}/{img}@sha256:{ch * 64}"
    )


def _portal_fps(pi: Any, repo: Path) -> tuple[dict[str, str], dict[str, str], list[str]]:
    rc, out, err = _run_cli(
        pi, ["fingerprint", "--repo-root", str(repo), "--stack", "support-portal"]
    )
    assert rc == 0, err
    data = json.loads(out)
    return (
        {k: v["fingerprint"] for k, v in data["images"].items()},
        data["non_image_fingerprints"],
        data.get("input_warnings", []),
    )


def _runtime_fps(di: Any, repo: Path) -> tuple[dict[str, str], dict[str, str]]:
    sc = di.RepoScanner(repo)
    specs = di.compute_image_specs(repo, list(di.CORE_IMAGES), scanner=sc)
    ni = di.compute_non_image_fingerprints(repo, "runtime", None, scanner=sc)
    return {i: specs[i]["fingerprint"] for i in di.CORE_IMAGES}, ni


def test_portal_real_repo_partition_and_stage(pi: Any, tmp_path: Path) -> None:
    """Read-only check against real repository layout (5 images, 0 warnings, exact web split)."""
    assert tuple(pi.PORTAL_IMAGES) == PORTAL_IMAGES
    rc, out, err = _run_cli(
        pi,
        [
            "fingerprint",
            "--repo-root",
            str(REPO_ROOT),
            "--stack",
            "support-portal",
            "--include-files",
        ],
    )
    assert rc == 0, err
    data = json.loads(out)
    assert data.get("input_warnings", []) == []
    assert set(data["images"]) == set(PORTAL_IMAGES)
    dash = set(data["images"]["dashboard"]["files"])
    supp = set(data["images"]["portal-web"]["files"])
    assert all(f.startswith("dashboard/") for f in dash)
    assert all(f.startswith("demo/portal/") for f in supp)
    assert dash.isdisjoint(supp)
    assert "dashboard/web/src/views/OverviewView.tsx" in dash
    assert "dashboard/web/src/views/LensCheckView.tsx" in dash
    assert "demo/portal/web/src/support/main.tsx" in supp
    assert "demo/portal/web/src/support/Inbox.tsx" in supp
    assert "demo/portal/web/src/views/OverviewView.tsx" not in supp
    assert not any(f.endswith(("_test.go", ".test.ts", ".test.tsx")) for f in (dash | supp))

    pb_files = data["images"]["portal-backend"]["files"]
    assert all(f.startswith(("demo/", "schema/")) for f in pb_files)
    assert not any(f.startswith(("sdk/", "demo/infra/", "demo/portal/")) for f in pb_files)

    pw_dest, pw_manifest = tmp_path / "pw-stage", tmp_path / "pw-manifest.json"
    rc, _, err = _run_cli(
        pi,
        [
            "stage",
            "--repo-root",
            str(REPO_ROOT),
            "--image",
            "portal-web",
            "--dest",
            str(pw_dest),
            "--manifest-out",
            str(pw_manifest),
        ],
    )
    assert rc == 0, err
    pwm = json.loads(pw_manifest.read_text(encoding="utf-8"))
    assert pwm["fingerprint"] == data["images"]["portal-web"]["fingerprint"]
    assert pwm["context_root"] == "demo/portal"
    assert "web/src/support/Inbox.tsx" in pwm["staged_files"]
    assert not any(f.startswith("dashboard/") for f in pwm["staged_files"])
    assert not any(f.endswith(("_test.go", ".test.ts", ".test.tsx")) for f in pwm["staged_files"])
    assert (
        sorted(p.relative_to(pw_dest).as_posix() for p in pw_dest.rglob("*") if p.is_file())
        == pwm["staged_files"]
    )

    pb_dest, pb_manifest = tmp_path / "pb-stage", tmp_path / "pb-manifest.json"
    rc, _, err = _run_cli(
        pi,
        [
            "stage",
            "--repo-root",
            str(REPO_ROOT),
            "--image",
            "portal-backend",
            "--dest",
            str(pb_dest),
            "--manifest-out",
            str(pb_manifest),
        ],
    )
    assert rc == 0, err
    pbm = json.loads(pb_manifest.read_text(encoding="utf-8"))
    assert pbm["fingerprint"] == data["images"]["portal-backend"]["fingerprint"]
    assert not any(f.startswith(("demo/infra/", "demo/portal/")) for f in pbm["staged_files"])
    assert not (pb_dest / "demo" / "infra").exists()
    assert not (pb_dest / "demo" / "portal").exists()
    assert (
        sorted(p.relative_to(pb_dest).as_posix() for p in pb_dest.rglob("*") if p.is_file())
        == pbm["staged_files"]
    )

    assert set(data["non_image_fingerprints"]) == {
        "terraform",
        "schema",
        "wrappers",
        "bootstrap_seed",
        "manifest",
        "retcon_cli",
    }


def test_portal_determinism_and_ignored(di: Any, pi: Any, tmp_path: Path) -> None:
    repo = _make_repo(tmp_path / "repo")
    base, base_ni, _ = _portal_fps(pi, repo)
    base_rt, base_rt_ni = _runtime_fps(di, repo)
    assert _portal_fps(pi, repo)[0] == base

    # Portal cloudbuild edits invalidate only the matching image.
    for rel, img in (
        ("demo/cloudbuild.yaml", "portal-backend"),
        ("demo/portal/cloudbuild.yaml", "portal-web"),
    ):
        p = repo / rel
        p.write_text("steps: [] # edited\n", encoding="utf-8")
        assert {k for k in base if _portal_fps(pi, repo)[0][k] != base[k]} == {img}
        p.write_text("steps: []\n", encoding="utf-8")

    # Ignored portal files/symlinks and stale old portal TF root do not change hashes.
    (repo / "demo/infra/terraform/live/support-portal/a.tfvars").write_text(
        "x=1\n", encoding="utf-8"
    )
    (repo / "demo/infra/terraform/live/support-portal/terraform.tfstate").write_text(
        "{}\n", encoding="utf-8"
    )
    (repo / "demo/infra/terraform/live/support-portal/.terraform").mkdir()
    os.symlink(
        "/nonexistent", repo / "demo/infra/terraform/live/support-portal/.terraform/provider"
    )
    (repo / "demo/infra/README.md").write_text("# portal\n", encoding="utf-8")
    (repo / "demo/infra/support-swarm.example.yaml").write_text(
        "apiVersion: retcon.dev/v1\n", encoding="utf-8"
    )
    (repo / "demo/portal/portal").write_bytes(b"bin")
    (repo / "demo/portal/web/dist").mkdir(parents=True)
    (repo / "demo/portal/web/dist/app.js").write_text("js", encoding="utf-8")
    (repo / "demo/portal/web/node_modules").mkdir(parents=True)
    os.symlink("/nonexistent", repo / "demo/portal/web/node_modules/x")
    (repo / "demo/portal/README.md").write_text("# portal updated\n", encoding="utf-8")
    (repo / "infra/terraform/live/support-portal").mkdir(parents=True)
    os.symlink("/nonexistent", repo / "infra/terraform/live/support-portal/stale.tf")
    assert _portal_fps(pi, repo)[:2] == (base, base_ni)
    assert _runtime_fps(di, repo) == (base_rt, base_rt_ni)


@pytest.mark.parametrize(
    "case",
    [
        "demo_other_dir",
        "demo_infra_file",
        "demo_infra_symlink",
        "portal_tf_symlink",
        "portal_tf_parent_symlink",
        "portal_tf_key",
        "portal_manifest_symlink",
        "portal_wrapper_symlink",
        "demo_portal_file",
        "demo_portal_symlink",
        "demo_portal_infra_dir",
        "demo_portal_unexpected_root",
        "demo_portal_src_symlink",
        "demo_portal_key",
    ],
)
def test_portal_unsafe_and_unexpected_inputs_rejected(
    di: Any, pi: Any, tmp_path: Path, case: str
) -> None:
    repo = _make_repo(tmp_path / "repo")
    if case == "demo_other_dir":
        (repo / "demo/other").mkdir()
    elif case == "demo_infra_file":
        shutil.rmtree(repo / "demo/infra")
        (repo / "demo/infra").write_text("not a dir\n", encoding="utf-8")
    elif case == "demo_infra_symlink":
        ext = tmp_path / "ext-infra"
        shutil.move(str(repo / "demo/infra"), str(ext))
        os.symlink(ext, repo / "demo/infra")
    elif case == "portal_tf_symlink":
        os.symlink("/etc/hosts", repo / "demo/infra/terraform/live/support-portal/evil.tf")
    elif case == "portal_tf_parent_symlink":
        ext = tmp_path / "ext-tf"
        shutil.move(str(repo / "demo/infra/terraform"), str(ext))
        os.symlink(ext, repo / "demo/infra/terraform")
    elif case == "portal_tf_key":
        (repo / "demo/infra/terraform/live/support-portal/priv.pem").write_text(
            "S", encoding="utf-8"
        )
    elif case == "portal_manifest_symlink":
        ext = tmp_path / "m.yaml"
        ext.write_text("apiVersion: retcon.dev/v1\n", encoding="utf-8")
        (repo / "demo/infra/support-portal.example.yaml").unlink()
        os.symlink(ext, repo / "demo/infra/support-portal.example.yaml")
    elif case == "portal_wrapper_symlink":
        ext = tmp_path / "p.sh"
        ext.write_text("#!/usr/bin/env bash\n", encoding="utf-8")
        (repo / "demo/infra/portal-deploy.sh").unlink()
        os.symlink(ext, repo / "demo/infra/portal-deploy.sh")
    elif case == "demo_portal_file":
        shutil.rmtree(repo / "demo/portal")
        (repo / "demo/portal").write_text("not a dir\n", encoding="utf-8")
    elif case == "demo_portal_symlink":
        ext = tmp_path / "ext-portal"
        shutil.move(str(repo / "demo/portal"), str(ext))
        os.symlink(ext, repo / "demo/portal")
    elif case == "demo_portal_infra_dir":
        (repo / "demo/portal/infra").mkdir()
    elif case == "demo_portal_unexpected_root":
        (repo / "demo/portal/mystery.txt").write_text("?\n", encoding="utf-8")
    elif case == "demo_portal_src_symlink":
        os.symlink("/etc/hosts", repo / "demo/portal/web/src/support/evil.ts")
    elif case == "demo_portal_key":
        (repo / "demo/portal/web/src/support/priv.pem").write_text("S\n", encoding="utf-8")

    rc, _, err = _run_cli(
        pi, ["fingerprint", "--repo-root", str(repo), "--stack", "support-portal"]
    )
    assert rc == 1 and "Error:" in err, (case, rc, err)
    # Runtime remains unaffected by broken/unsafe portal inputs.
    _runtime_fps(di, repo)


def test_portal_invalidation_boundaries_and_cross_stack_isolation(
    di: Any, pi: Any, tmp_path: Path
) -> None:
    repo = _make_repo(tmp_path / "repo")
    base_sp = _portal_fps(pi, repo)[:2]
    base_rt = _runtime_fps(di, repo)

    def check(
        rel: str, text: str, exp_img: set[str], exp_ni: set[str], stack: str = "support-portal"
    ) -> None:
        b_img, b_ni = base_sp if stack == "support-portal" else base_rt
        p = repo / rel
        orig = p.read_text(encoding="utf-8") if p.exists() else None
        p.write_text(text, encoding="utf-8")
        try:
            a_img, a_ni = (
                _portal_fps(pi, repo)[:2] if stack == "support-portal" else _runtime_fps(di, repo)
            )
        finally:
            if orig is None:
                p.unlink()
            else:
                p.write_text(orig, encoding="utf-8")
        assert {k for k in b_img if a_img[k] != b_img[k]} == exp_img, (stack, rel)
        assert {k for k in b_ni if a_ni[k] != b_ni[k]} == exp_ni, (stack, rel)

    cases = [
        (
            "demo/src/retcon_demo/portal/worker.py",
            "W=2\n",
            {"portal-backend"},
            set(),
            "support-portal",
        ),
        (
            "demo/src/retcon_demo/portal/bootstrap.py",
            "B=2\n",
            {"portal-backend"},
            {"bootstrap_seed"},
            "support-portal",
        ),
        (
            "demo/src/retcon_demo/portal/mcp_client.py",
            "M=2\n",
            {"portal-backend"},
            {"bootstrap_seed"},
            "support-portal",
        ),
        (
            "demo/src/retcon_demo/portal/pending_ops.py",
            "P=2\n",
            {"portal-backend"},
            {"bootstrap_seed"},
            "support-portal",
        ),
        (
            "demo/src/retcon_demo/portal/store.py",
            "S=2\n",
            {"portal-backend"},
            {"bootstrap_seed"},
            "support-portal",
        ),
        (
            "demo/src/retcon_demo/llm.py",
            "L=2\n",
            {"portal-backend"},
            {"bootstrap_seed"},
            "support-portal",
        ),
        (
            "demo/pyproject.toml",
            "[project]\nname='d'\n",
            {"portal-backend"},
            {"bootstrap_seed"},
            "support-portal",
        ),
        (
            "demo/schema/support_portal.sql",
            "-- 2\n",
            {"portal-backend"},
            {"schema"},
            "support-portal",
        ),
        (
            "schema/migrations/0001_retcon_core.sql",
            "-- 2\n",
            {"portal-backend"},
            {"schema"},
            "support-portal",
        ),
        ("schema/README.md", "# 2\n", {"portal-backend"}, set(), "support-portal"),
        # Independent portal app edits invalidate only portal-web (never dashboard or runtime).
        (
            "demo/portal/web/src/support/Inbox.tsx",
            SYNTH_FILES["demo/portal/web/src/support/Inbox.tsx"] + "const u = /https:\\/\\//;\n",
            {"portal-web"},
            set(),
            "support-portal",
        ),
        ("demo/portal/web/src/support/Inbox.tsx", "export const I = 2;\n", set(), set(), "runtime"),
        (
            "demo/portal/web/src/support/support.css",
            ".s{color:red}\n",
            {"portal-web"},
            set(),
            "support-portal",
        ),
        (
            "demo/portal/web/index.html",
            SYNTH_FILES["demo/portal/web/index.html"] + "<!-- x -->\n",
            {"portal-web"},
            set(),
            "support-portal",
        ),
        (
            "demo/portal/web/vite.config.ts",
            "export default {x:1};\n",
            {"portal-web"},
            set(),
            "support-portal",
        ),
        ("demo/portal/main.go", "package main // 2\n", {"portal-web"}, set(), "support-portal"),
        ("demo/portal/main.go", "package main // 2\n", set(), set(), "runtime"),
        ("demo/portal/server_test.go", "package main // 2\n", set(), set(), "support-portal"),
        ("demo/portal/README.md", "# 2\n", set(), set(), "support-portal"),
        (
            "demo/portal/web/src/support/SupportApp.test.tsx",
            "export const t=1;\n",
            set(),
            set(),
            "support-portal",
        ),
        (
            "demo/portal/web/package.json",
            '{"name":"portal-web2"}\n',
            {"portal-web"},
            set(),
            "support-portal",
        ),
        # Independent dashboard app edits invalidate only dashboard (never portal-web).
        (
            "dashboard/web/src/views/OverviewView.tsx",
            "export const O = 2;\n",
            {"dashboard"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/src/views/OverviewView.test.tsx",
            "export const t = 2;\n",
            set(),
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/src/styles/app.css",
            "body{color:red}\n",
            {"dashboard"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/index.html",
            SYNTH_FILES["dashboard/web/index.html"] + "<!-- x -->\n",
            {"dashboard"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/vite.config.ts",
            "export default {x:1};\n",
            {"dashboard"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/src/components/Icon.tsx",
            "export const Icon = 2;\n",
            {"dashboard"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/src/styles/tokens.css",
            ":root{--a:1}\n",
            {"dashboard"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/src/views/LensCheckView.tsx",
            "export const L = 2;\n",
            {"dashboard"},
            set(),
            "support-portal",
        ),
        ("dashboard/server.go", "package main // 2\n", {"dashboard"}, set(), "support-portal"),
        (
            "dashboard/web/package.json",
            '{"name":"web2"}\n',
            {"dashboard"},
            set(),
            "support-portal",
        ),
        # Stack-specific vs shared non-image files (infra/build-images.sh is runtime-only in M14.2).
        ("infra/terraform/live/runtime/main.tf", "# 2\n", set(), set(), "support-portal"),
        (
            "demo/infra/terraform/live/support-portal/main.tf",
            "# 2\n",
            set(),
            {"terraform"},
            "support-portal",
        ),
        ("demo/infra/terraform/live/support-portal/main.tf", "# 2\n", set(), set(), "runtime"),
        ("infra/deploy.sh", "#!/usr/bin/env bash\n# 2\n", set(), set(), "support-portal"),
        ("infra/build-images.sh", "#!/usr/bin/env bash\n# 2\n", set(), set(), "support-portal"),
        ("infra/build-images.sh", "#!/usr/bin/env bash\n# 2\n", set(), {"wrappers"}, "runtime"),
        (
            "demo/infra/portal-deploy.sh",
            "#!/usr/bin/env bash\n# 2\n",
            set(),
            {"wrappers"},
            "support-portal",
        ),
        ("demo/infra/portal-deploy.sh", "#!/usr/bin/env bash\n# 2\n", set(), set(), "runtime"),
        (
            "demo/infra/build-images.sh",
            "#!/usr/bin/env bash\n# 2\n",
            set(),
            {"wrappers"},
            "support-portal",
        ),
        ("demo/infra/build-images.sh", "#!/usr/bin/env bash\n# 2\n", set(), set(), "runtime"),
        (
            "demo/infra/portal_inputs.py",
            "#!/usr/bin/env python3\n# 2\n",
            set(),
            {"wrappers"},
            "support-portal",
        ),
        ("demo/infra/portal_inputs.py", "#!/usr/bin/env python3\n# 2\n", set(), set(), "runtime"),
        (
            "demo/infra/portal_plan.py",
            "#!/usr/bin/env python3\n# 2\n",
            set(),
            {"wrappers"},
            "support-portal",
        ),
        ("demo/infra/portal_plan.py", "#!/usr/bin/env python3\n# 2\n", set(), set(), "runtime"),
        (
            "demo/infra/support-portal.example.yaml",
            "apiVersion: retcon.dev/v1 # 2\n",
            set(),
            {"manifest"},
            "support-portal",
        ),
        (
            "demo/infra/support-portal.example.yaml",
            "apiVersion: retcon.dev/v1 # 2\n",
            set(),
            set(),
            "runtime",
        ),
        ("demo/schema/support_portal.sql", "-- 2\n", set(), set(), "runtime"),
        ("demo/src/retcon_demo/portal/bootstrap.py", "B=2\n", set(), set(), "runtime"),
        ("demo/infra/README.md", "# doc\n", set(), set(), "support-portal"),
        ("demo/infra/README.md", "# doc\n", set(), set(), "runtime"),
        (
            "demo/infra/support-swarm.example.yaml",
            "apiVersion: v1\n",
            set(),
            set(),
            "support-portal",
        ),
        ("demo/infra/support-swarm.example.yaml", "apiVersion: v1\n", set(), set(), "runtime"),
        # Shared Terraform & helpers invalidate both stacks.
        ("infra/terraform/modules/retcon/main.tf", "# 2\n", set(), {"terraform"}, "support-portal"),
        ("infra/terraform/modules/retcon/main.tf", "# 2\n", set(), {"terraform"}, "runtime"),
        (
            "infra/terraform/modules/retcon-build/main.tf",
            "# 2\n",
            set(),
            {"terraform"},
            "support-portal",
        ),
        ("infra/terraform/live/build/main.tf", "# 2\n", set(), {"terraform"}, "support-portal"),
        (
            "infra/deploy-common.sh",
            "#!/usr/bin/env bash\n# 2\n",
            set(),
            {"wrappers"},
            "support-portal",
        ),
        ("infra/deploy-common.sh", "#!/usr/bin/env bash\n# 2\n", set(), {"wrappers"}, "runtime"),
        (
            "infra/deploy_inputs.py",
            "#!/usr/bin/env python3\n# 2\n",
            set(),
            {"wrappers"},
            "support-portal",
        ),
        ("infra/deploy_inputs.py", "#!/usr/bin/env python3\n# 2\n", set(), {"wrappers"}, "runtime"),
        (
            "infra/deploy_plan.py",
            "#!/usr/bin/env python3\n# 2\n",
            set(),
            {"wrappers"},
            "support-portal",
        ),
        ("infra/deploy_plan.py", "#!/usr/bin/env python3\n# 2\n", set(), {"wrappers"}, "runtime"),
        (
            "controlplane/cmd/retcon/apply.go",
            "// x\n",
            {"controlplane"},
            {"retcon_cli"},
            "support-portal",
        ),
        (
            "controlplane/internal/store/catalog.go",
            "// x\n",
            {"controlplane"},
            {"retcon_cli"},
            "support-portal",
        ),
        ("controlplane/go.mod", "module y\n", {"controlplane"}, {"retcon_cli"}, "support-portal"),
    ]
    for args in cases:
        check(*args)


def test_demo_infra_excluded_from_image_and_not_walked(di: Any, pi: Any, tmp_path: Path) -> None:
    """demo/infra and demo/portal are never walked or staged for portal-backend."""
    repo = _make_repo(tmp_path / "repo", with_scripts=True)
    rc, out, err = _run_cli(
        pi,
        ["fingerprint", "--repo-root", str(repo), "--images", "portal-backend", "--include-files"],
    )
    assert rc == 0, err
    base_spec = json.loads(out)["images"]["portal-backend"]
    assert not any(f.startswith(("demo/infra/", "demo/portal/")) for f in base_spec["files"])
    base_rt = _runtime_fps(di, repo)

    # Even unsafe files/symlinks nested inside demo/infra or demo/portal do not affect portal-backend or runtime.
    for parent in ("demo/infra/nested", "demo/portal/nested"):
        nested = repo / parent
        nested.mkdir()
        (nested / "extra.py").write_text("X = 1\n", encoding="utf-8")
        (nested / "secret.pem").write_text("SECRET\n", encoding="utf-8")
        os.symlink("/nonexistent", nested / "dangling")
    rc2, out2, err2 = _run_cli(
        pi,
        ["fingerprint", "--repo-root", str(repo), "--images", "portal-backend", "--include-files"],
    )
    assert rc2 == 0, err2
    assert json.loads(out2)["images"]["portal-backend"] == base_spec
    assert _runtime_fps(di, repo) == base_rt

    proc, calls, _ = _run_build(repo, tmp_path, "pb", ["--images", "portal-backend", "--env"])
    assert proc.returncode == 0, proc.stderr
    sub = next(c for c in calls if c["cmd"] == "submit" and c["image"] == "portal-backend")
    assert not any(f.startswith(("demo/infra/", "demo/portal/", "infra/")) for f in sub["staged"])

    # Removing demo/portal leaves portal-backend and runtime unchanged while failing portal-web.
    shutil.rmtree(repo / "demo/portal")
    rc_pw, _, err_pw = _run_cli(
        pi, ["fingerprint", "--repo-root", str(repo), "--images", "portal-web"]
    )
    assert rc_pw == 1 and "Error:" in err_pw, (rc_pw, err_pw)
    rc3, out3, err3 = _run_cli(
        pi,
        ["fingerprint", "--repo-root", str(repo), "--images", "portal-backend", "--include-files"],
    )
    assert rc3 == 0, err3
    assert json.loads(out3)["images"]["portal-backend"] == base_spec
    assert _runtime_fps(di, repo) == base_rt

    # Removing demo/infra also leaves portal-backend image fingerprint unchanged.
    shutil.rmtree(repo / "demo/infra")
    rc4, out4, err4 = _run_cli(
        pi,
        ["fingerprint", "--repo-root", str(repo), "--images", "portal-backend", "--include-files"],
    )
    assert rc4 == 0, err4
    assert json.loads(out4)["images"]["portal-backend"] == base_spec


def test_portal_fails_without_demo_tree_while_runtime_succeeds(
    di: Any, pi: Any, tmp_path: Path
) -> None:
    """When demo/ is absent, portal helpers fail clearly while runtime ignores stale portal dirs."""
    repo = _make_repo(tmp_path / "repo", with_scripts=True)
    shutil.rmtree(repo / "demo")
    old_dir = repo / "infra/terraform/live/support-portal"
    old_dir.mkdir(parents=True)
    os.symlink("/nonexistent", old_dir / "stale.tf")

    _runtime_fps(di, repo)

    rc_pb, _, err_pb = _run_cli(
        pi, ["fingerprint", "--repo-root", str(repo), "--images", "portal-backend"]
    )
    assert rc_pb == 1 and "demo/" in err_pb, (rc_pb, err_pb)
    rc_sp, _, err_sp = _run_cli(
        pi, ["fingerprint", "--repo-root", str(repo), "--stack", "support-portal"]
    )
    assert rc_sp == 1 and "Error:" in err_sp and "demo/" in err_sp, (rc_sp, err_sp)

    # portal_inputs.py rejects runtime stack with exit 2.
    proc = subprocess.run(
        [
            sys.executable,
            str(PORTAL_INPUTS_SRC),
            "fingerprint",
            "--repo-root",
            str(repo),
            "--stack",
            "runtime",
        ],
        env=_clean_env(tmp_path),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 2, (proc.returncode, proc.stderr)

    # Platform deploy_inputs.py rejects real protected portal stack name with exit 2.
    proc_di = subprocess.run(
        [
            sys.executable,
            str(DEPLOY_INPUTS_SRC),
            "fingerprint",
            "--repo-root",
            str(repo),
            "--stack",
            "support-portal",
        ],
        env=_clean_env(tmp_path),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc_di.returncode == 2, (proc_di.returncode, proc_di.stderr)


@pytest.mark.parametrize(
    ("target", "kind", "fail_portal", "fail_runtime", "match"),
    [
        (
            "demo/infra/terraform/live/support-portal",
            "rmdir",
            True,
            False,
            "missing: demo/infra/terraform/live/support-portal",
        ),
        (
            "demo/infra/terraform/live/support-portal",
            "empty_ignored",
            True,
            False,
            "empty: demo/infra/terraform/live/support-portal",
        ),
        ("demo/infra/portal-deploy.sh", "unlink", True, False, "portal-deploy.sh"),
        ("demo/infra/build-images.sh", "unlink", True, False, "build-images.sh"),
        ("demo/infra/portal_inputs.py", "unlink", True, False, "portal_inputs.py"),
        ("demo/infra/portal_plan.py", "unlink", True, False, "portal_plan.py"),
        (
            "demo/infra/support-portal.example.yaml",
            "unlink",
            True,
            False,
            "support-portal.example.yaml",
        ),
        ("demo/schema", "rmdir", True, False, "missing: demo/schema"),
        ("demo/src/retcon_demo/portal/bootstrap.py", "unlink", True, False, "bootstrap.py"),
        ("infra/terraform/live/runtime", "rmdir", False, True, "infra/terraform/live/runtime"),
        ("infra/deploy.sh", "unlink", False, True, "infra/deploy.sh"),
        ("infra/build-images.sh", "unlink", False, True, "infra/build-images.sh"),
        ("infra/terraform/modules/retcon", "rmdir", True, True, "modules/retcon"),
        ("infra/terraform/modules/retcon-build", "rmdir", True, True, "modules/retcon-build"),
        ("infra/terraform/live/build", "rmdir", True, True, "live/build"),
        ("infra/deploy-common.sh", "unlink", True, True, "deploy-common.sh"),
        ("schema/migrations", "rmdir", True, True, "schema/migrations"),
    ],
)
def test_portal_missing_required_selected_inputs_fail_clearly(
    di: Any,
    pi: Any,
    tmp_path: Path,
    target: str,
    kind: str,
    fail_portal: bool,
    fail_runtime: bool,
    match: str,
) -> None:
    repo = _make_repo(tmp_path / "repo")
    p = repo / target
    if kind == "rmdir":
        shutil.rmtree(p)
    elif kind == "empty_ignored":
        for child in list(p.iterdir()):
            child.unlink()
        (p / "local.tfvars").write_text("x = 1\n", encoding="utf-8")
    else:
        p.unlink()

    rc_p, _, err_p = _run_cli(
        pi, ["fingerprint", "--repo-root", str(repo), "--stack", "support-portal"]
    )
    if fail_portal:
        assert rc_p == 1 and match in err_p, (target, rc_p, err_p)
    else:
        assert rc_p == 0, (target, err_p)

    if fail_runtime:
        with pytest.raises(di.InputError, match=re.escape(match)):
            di.compute_non_image_fingerprints(repo, "runtime")
    else:
        di.compute_non_image_fingerprints(repo, "runtime")


def test_portal_missing_support_web_files_rejected(pi: Any, tmp_path: Path) -> None:
    """Removing any required demo/portal entrypoint fails portal-web closed."""
    for rel in (
        "demo/portal/Dockerfile",
        "demo/portal/cloudbuild.yaml",
        "demo/portal/go.mod",
        "demo/portal/go.sum",
        "demo/portal/web/index.html",
        "demo/portal/web/vite.config.ts",
    ):
        repo = _make_repo(tmp_path / rel.replace("/", "_"))
        (repo / rel).unlink()
        rc, _, err = _run_cli(
            pi, ["fingerprint", "--repo-root", str(repo), "--images", "portal-web"]
        )
        assert rc == 1 and "Error:" in err, (rel, rc, err)


def test_broken_portal_does_not_break_operator_go_build_or_staging(
    di: Any, pi: Any, tmp_path: Path
) -> None:
    """M14.3 exit: deliberate Go error and unsafe symlink in demo/portal cannot break dashboard."""
    fix = tmp_path / "fixture"
    dash_root = REPO_ROOT / "dashboard"
    portal_root = REPO_ROOT / "demo" / "portal"

    def _ignore_app(root: Path, binary: str):
        def _cb(dirpath: str, names: list[str]) -> set[str]:
            p = Path(dirpath)
            skip: set[str] = set()
            if p == root and binary in names:
                skip.add(binary)
            if p == root / "web":
                skip.update(n for n in ("node_modules", "dist", "dist-support") if n in names)
            return skip

        return _cb

    shutil.copytree(dash_root, fix / "dashboard", ignore=_ignore_app(dash_root, "dashboard"))
    shutil.copytree(portal_root, fix / "demo" / "portal", ignore=_ignore_app(portal_root, "portal"))
    # Break portal Go compilation and drop an unsafe symlink inside demo/portal.
    (fix / "demo" / "portal" / "main.go").write_text("this is not valid go\n", encoding="utf-8")
    os.symlink("/nonexistent", fix / "demo" / "portal" / "web" / "src" / "support" / "evil.ts")

    bad_portal = subprocess.run(
        ["go", "build", "-o", "/dev/null", "."],
        cwd=fix / "demo" / "portal",
        capture_output=True,
        text=True,
        check=False,
    )
    assert bad_portal.returncode != 0, "expected broken demo/portal/main.go to fail go build"

    rc_pw, _, err_pw = _run_cli(
        pi,
        [
            "stage",
            "--repo-root",
            str(fix),
            "--image",
            "portal-web",
            "--dest",
            str(tmp_path / "pw-stage"),
            "--manifest-out",
            str(tmp_path / "pw-manifest.json"),
        ],
    )
    assert rc_pw == 1 and "Error:" in err_pw, (rc_pw, err_pw)

    ok_dash = subprocess.run(
        ["go", "build", "-o", "/dev/null", "."],
        cwd=fix / "dashboard",
        capture_output=True,
        text=True,
        check=False,
    )
    assert ok_dash.returncode == 0, ok_dash.stderr

    dest, manifest_out = tmp_path / "dash-stage", tmp_path / "dash-manifest.json"
    rc, _, err = _run_cli(
        di,
        [
            "stage",
            "--repo-root",
            str(fix),
            "--image",
            "dashboard",
            "--dest",
            str(dest),
            "--manifest-out",
            str(manifest_out),
        ],
    )
    assert rc == 0, err
    manifest = json.loads(manifest_out.read_text(encoding="utf-8"))
    assert manifest["context_root"] == "dashboard"
    assert not any(
        f.startswith(("demo/", "portal/")) or "/support/" in f for f in manifest["staged_files"]
    )


def test_portal_baseline_lifecycle_and_cli_roundtrip(pi: Any, tmp_path: Path) -> None:
    repo = _make_repo(tmp_path / "repo")
    state_dir = tmp_path / "state"
    sc_args = [
        "--repo-root",
        str(repo),
        "--state-dir",
        str(state_dir),
        "--stack",
        "support-portal",
        "--backend",
        SCOPE["backend"],
        "--project",
        SCOPE["project"],
        "--region",
        SCOPE["region"],
        "--repository",
        SCOPE["repository"],
    ]
    digests = {img: _digest(img, str(i + 1)) for i, img in enumerate(PORTAL_IMAGES)}
    live_file = tmp_path / "live.json"
    live_file.write_text(
        json.dumps({f"{k.replace('-', '_')}_image": {"value": v} for k, v in digests.items()}),
        encoding="utf-8",
    )
    settings_file = tmp_path / "settings.json"
    settings_file.write_text(
        json.dumps({"schedules_paused": False, "secret_member": "user:hidden@example.test"}),
        encoding="utf-8",
    )

    rc, ev_text, err = _run_cli(
        pi,
        [
            "evaluate",
            *sc_args,
            "--live-outputs-file",
            str(live_file),
            "--settings-file",
            str(settings_file),
        ],
    )
    assert rc == 0, err
    ev = json.loads(ev_text)
    assert (ev["eligible"], ev["baseline_status"], ev["reuse"]) == (False, "missing", {})
    ev_file = tmp_path / "ev.json"
    ev_file.write_text(ev_text, encoding="utf-8")

    rc, rp_out, err = _run_cli(pi, ["record-begin", *sc_args])
    assert rc == 0, err
    rec_path = Path(rp_out.strip())
    assert re.fullmatch(r"support-portal-[0-9a-f]{24}\.json", rec_path.name)
    assert stat.S_IMODE(rec_path.stat().st_mode) == 0o600

    bd, bf = tmp_path / "bd.json", tmp_path / "bf.json"
    bd.write_text(json.dumps(digests), encoding="utf-8")
    bf.write_text(json.dumps(ev["fingerprints"]), encoding="utf-8")
    # Supplied digests without built-fingerprints/built-digests are rejected.
    assert _run_cli(pi, ["record-write", *sc_args, "--evaluate-file", str(ev_file)])[0] == 1
    assert (
        _run_cli(
            pi,
            [
                "record-write",
                *sc_args,
                "--evaluate-file",
                str(ev_file),
                "--built-digests-file",
                str(bd),
                "--built-fingerprints-file",
                str(bf),
            ],
        )[0]
        == 0
    )
    assert "hidden@example.test" not in rec_path.read_text(encoding="utf-8")
    assert [p for p in state_dir.iterdir() if p.name.endswith(".tmp")] == []

    # Repeat = 0 builds; portal-web CSS edit = 1 build; merge + mcp_catalog_revision change.
    assert (
        json.loads(
            _run_cli(
                pi,
                [
                    "evaluate",
                    *sc_args,
                    "--live-outputs-file",
                    str(live_file),
                    "--settings-file",
                    str(settings_file),
                ],
            )[1]
        )["build"]
        == []
    )
    (repo / "demo/portal/web/src/support/support.css").write_text(
        ".s{padding:1px}\n", encoding="utf-8"
    )
    rc, ev2_txt, err = _run_cli(
        pi,
        [
            "evaluate",
            *sc_args,
            "--live-outputs-file",
            str(live_file),
            "--settings-file",
            str(settings_file),
        ],
    )
    assert rc == 0, err
    ev2 = json.loads(ev2_txt)
    assert (ev2["eligible"], ev2["build"]) == (True, ["portal-web"])
    new_pw = _digest("portal-web", "f")
    (tmp_path / "ev2.json").write_text(ev2_txt, encoding="utf-8")
    (tmp_path / "bd2.json").write_text(json.dumps({"portal-web": new_pw}), encoding="utf-8")
    (tmp_path / "bf2.json").write_text(
        json.dumps({"portal-web": ev2["fingerprints"]["portal-web"]}), encoding="utf-8"
    )
    final_s = tmp_path / "final_s.json"
    final_s.write_text(
        json.dumps(
            {
                "schedules_paused": False,
                "secret_member": "user:hidden@example.test",
                "mcp_catalog_revision": "r1-0123456789abcdef",
            }
        ),
        encoding="utf-8",
    )
    assert (
        _run_cli(
            pi,
            [
                "record-write",
                *sc_args,
                "--evaluate-file",
                str(tmp_path / "ev2.json"),
                "--built-digests-file",
                str(tmp_path / "bd2.json"),
                "--built-fingerprints-file",
                str(tmp_path / "bf2.json"),
                "--settings-file",
                str(final_s),
            ],
        )[0]
        == 0
    )

    digests["portal-web"] = new_pw
    live_ok = tmp_path / "live_ok.json"
    live_ok.write_text(
        json.dumps({f"{k.replace('-', '_')}_image": {"value": v} for k, v in digests.items()}),
        encoding="utf-8",
    )
    ev3 = json.loads(
        _run_cli(
            pi,
            [
                "evaluate",
                *sc_args,
                "--live-outputs-file",
                str(live_ok),
                "--settings-file",
                str(settings_file),
            ],
        )[1]
    )
    assert ev3["changed_settings"] == ["mcp_catalog_revision"]

    # record-clear preserves sibling catalog-refresh marker.
    marker = state_dir / "catalog-refresh-0123456789abcdef.json"
    marker.write_text('{"status":"pending"}\n', encoding="utf-8")
    proc = subprocess.run(
        [sys.executable, str(PORTAL_INPUTS_SRC), "record-clear", *sc_args],
        env=_clean_env(tmp_path),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0 and not rec_path.exists() and marker.exists()


def _write_fake_gcloud(bin_dir: Path, log_dir: Path) -> None:
    bin_dir.mkdir(parents=True, exist_ok=True)
    log_dir.mkdir(parents=True, exist_ok=True)
    shim = bin_dir / "gcloud"
    shim.write_text(
        f"""#!{sys.executable}
import fcntl, hashlib, json, os, sys, time
from pathlib import Path
args, ld = sys.argv[1:], Path({str(log_dir)!r})
def locked(fn):
    with open(ld / "lock", "a+") as lf:
        fcntl.flock(lf, fcntl.LOCK_EX)
        try: return fn()
        finally: fcntl.flock(lf, fcntl.LOCK_UN)
def flag(p): return next((a[len(p):] for a in args if a.startswith(p)), "")
if args[:2] == ["builds", "submit"]:
    subs = dict(x.split("=", 1) for x in flag("--substitutions=").split(",") if "=" in x)
    ref = subs.get("_IMAGE", ""); img = ref.rsplit("/", 1)[-1].split(":", 1)[0]; tag = ref.split(":", 1)[1]
    staged = sorted(p.relative_to(args[2]).as_posix() for p in Path(args[2]).rglob("*") if p.is_file() or p.is_symlink())
    def enter():
        af, mf = ld / "active", ld / "max"
        n = (int(af.read_text()) if af.exists() else 0) + 1; af.write_text(str(n))
        if n > (int(mf.read_text()) if mf.exists() else 0): mf.write_text(str(n))
        with open(ld / "calls.jsonl", "a") as cf:
            cf.write(json.dumps({{"cmd": "submit", "image": img, "ref": ref, "tag": tag, "staged": staged}}) + "\\n")
    locked(enter)
    try:
        sp = os.environ.get("FAKE_SLEEP", "")
        d = float(dict(x.split("=") for x in sp.split(",")).get(img, 0)) if "=" in sp else (float(sp) if sp else 0)
        if d: time.sleep(d)
        print(f"OUT_{{img}}"); print(f"ERR_{{img}}", file=sys.stderr)
        fail = img in {{x for x in os.environ.get("FAKE_FAIL", "").split(",") if x}}
        (ld / f"done_{{img}}").write_text("fail" if fail else "ok")
        sys.exit(7 if fail else 0)
    finally:
        locked(lambda: (ld / "active").write_text(str(int((ld / "active").read_text()) - 1)))
if args[:4] == ["artifacts", "docker", "images", "describe"]:
    ref, fmt = args[4], flag("--format=")
    locked(lambda: open(ld / "calls.jsonl", "a").write(json.dumps({{"cmd": "describe", "ref": ref}}) + "\\n"))
    base, tag = ref.rsplit(":", 1); img = base.rsplit("/", 1)[-1]
    hx = hashlib.sha256(f"{{img}}:{{tag}}".encode()).hexdigest()
    if img in {{x for x in os.environ.get("FAKE_BAD", "").split(",") if x}}:
        print(f"{{base}}:latest"); sys.exit(0)
    if "fully_qualified_digest" in fmt:
        if img not in {{x for x in os.environ.get("FAKE_FALLBACK", "").split(",") if x}}:
            print(f"{{base}}@sha256:{{hx}}")
        sys.exit(0)
    print(f"sha256:{{hx}}"); sys.exit(0)
sys.exit(99)
""",
        encoding="utf-8",
    )
    os.chmod(shim, 0o755)


def _run_build(
    repo: Path,
    tmp_path: Path,
    name: str,
    args: list[str],
    extra: dict[str, str] | None = None,
    *,
    cwd: Path | None = None,
) -> tuple[subprocess.CompletedProcess[str], list[dict[str, Any]], Path]:
    bd, ld = tmp_path / f"bin-{name}", tmp_path / f"log-{name}"
    _write_fake_gcloud(bd, ld)
    env = _clean_env(
        tmp_path,
        {
            "PATH": f"{bd}:{os.environ.get('PATH', '')}",
            "RETCON_SPANNER_PROJECT": "test-proj",
            "RETCON_IMAGE_TAG": "abc1234",
            **(extra or {}),
        },
    )
    p = subprocess.run(
        [str(repo / "demo/infra/build-images.sh"), *args],
        cwd=cwd or repo,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    cf = ld / "calls.jsonl"
    calls = [json.loads(ln) for ln in cf.read_text().splitlines() if ln] if cf.exists() else []
    return p, calls, ld


def test_portal_build_images_end_to_end(pi: Any, tmp_path: Path) -> None:
    repo = _make_repo(tmp_path / "repo with spaces", with_scripts=True)
    (repo / ".env").write_text("SECRET=1\n", encoding="utf-8")
    caller = tmp_path / "outside caller"
    caller.mkdir()
    long_tag = "v1/rel-" + ("x" * 100)

    # Selection, canonical ordering, unique tags <= 128, fallback digest, narrow stage, caller-relative outputs.
    p, calls, _ = _run_build(
        repo,
        tmp_path,
        "sel",
        [
            "--images",
            "portal-web,dashboard",
            "--env",
            "--fingerprints-out",
            "rel/fps.json",
            "--digests-out",
            "rel/dgs.json",
        ],
        {"RETCON_IMAGE_TAG": long_tag, "FAKE_FALLBACK": "portal-web"},
        cwd=caller,
    )
    assert p.returncode == 0, p.stderr
    lines = p.stdout.strip().splitlines()
    assert [ln.split("=", 1)[0] for ln in lines] == ["DASHBOARD_IMAGE", "PORTAL_WEB_IMAGE"]
    assert all(DIGEST_RE.match(ln.split("=", 1)[1]) for ln in lines)
    assert json.loads((caller / "rel/fps.json").read_text()) == {
        k: _portal_fps(pi, repo)[0][k] for k in ("dashboard", "portal-web")
    }
    subs = {c["image"]: c for c in calls if c["cmd"] == "submit"}
    for c in subs.values():
        assert len(c["tag"]) <= 128 and re.search(
            r"-\d{8}T\d{6}Z-[0-9a-f]{8}-[0-9a-f]{8}$", c["tag"]
        )
    assert "web/src/support/Inbox.tsx" not in subs["dashboard"]["staged"]
    assert "web/src/views/OverviewView.tsx" in subs["dashboard"]["staged"]
    assert "web/src/views/OverviewView.tsx" not in subs["portal-web"]["staged"]
    assert "web/src/support/Inbox.tsx" in subs["portal-web"]["staged"]
    assert "web/src/support/SupportApp.test.tsx" not in subs["portal-web"]["staged"]
    assert "server_test.go" not in subs["portal-web"]["staged"]

    # Default (no image flag) and --with-portal build all 5; --portal-only builds 2.
    pd, cd, _ = _run_build(repo, tmp_path, "def", ["--env"])
    assert pd.returncode == 0 and sorted(c["image"] for c in cd if c["cmd"] == "submit") == sorted(
        PORTAL_IMAGES
    )
    pw, cw, _ = _run_build(repo, tmp_path, "with", ["--with-portal", "--env"])
    assert pw.returncode == 0 and sorted(c["image"] for c in cw if c["cmd"] == "submit") == sorted(
        PORTAL_IMAGES
    )
    ps, cs, ls = _run_build(
        repo,
        tmp_path,
        "ponly",
        ["--portal-only", "--concurrency", "1", "--env"],
        {"FAKE_SLEEP": "0.02"},
    )
    assert (
        ps.returncode == 0
        and sorted(c["image"] for c in cs if c["cmd"] == "submit")
        == ["portal-backend", "portal-web"]
        and int((ls / "max").read_text()) == 1
    )

    # Failure writes empty stdout and no output files; bad digest fails.
    ffp, fdg = tmp_path / "ffp.json", tmp_path / "fdg.json"
    pf, _, _ = _run_build(
        repo,
        tmp_path,
        "fail",
        [
            "--portal-only",
            "--concurrency",
            "2",
            "--env",
            "--fingerprints-out",
            str(ffp),
            "--digests-out",
            str(fdg),
        ],
        {"FAKE_FAIL": "portal-backend"},
    )
    assert pf.returncode == 1 and pf.stdout == "" and not ffp.exists() and not fdg.exists()
    pb, _, _ = _run_build(
        repo, tmp_path, "bad", ["--images", "portal-web", "--env"], {"FAKE_BAD": "portal-web"}
    )
    assert pb.returncode == 1 and pb.stdout == ""

    # CLI exit-2 errors (incl. conflicting --with-portal + --portal-only) and unsafe symlink abort.
    for i, bad in enumerate(
        (
            ["--images"],
            ["--images", ""],
            ["--images", "portal-web,"],
            ["--images", "portal-web,portal-web"],
            ["--images", "unknown"],
            ["--images", "mcp", "--with-portal"],
            ["--images", "mcp", "--portal-only"],
            ["--with-portal", "--portal-only"],
            ["--concurrency"],
            ["--concurrency", "0"],
            ["--concurrency", "a"],
            ["--fingerprints-out"],
            ["--digests-out"],
        )
    ):
        pe, ce, _ = _run_build(repo, tmp_path, f"cli{i}", bad)
        assert pe.returncode == 2 and ce == [], (bad, pe.returncode, pe.stderr)

    os.symlink("/etc/hosts", repo / "demo/src/retcon_demo/portal/bad.py")
    pu, cu, _ = _run_build(repo, tmp_path, "uns", ["--images", "portal-backend", "--env"])
    assert pu.returncode == 1 and pu.stdout == "" and cu == []


@pytest.mark.parametrize(
    "legacy_rel",
    [
        "dashboard/Dockerfile.support",
        "dashboard/cloudbuild.support.yaml",
        "dashboard/web/support.html",
        "dashboard/web/vite.support.config.ts",
        "dashboard/web/dist-support/app.js",
    ],
)
def test_platform_deploy_inputs_rejects_legacy_dashboard_support_files(
    di: Any, tmp_path: Path, legacy_rel: str
) -> None:
    """Relocated M14.3 check: platform deploy_inputs.py rejects removed dashboard support files."""
    repo = _make_repo(tmp_path / "repo")
    target = repo / legacy_rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("legacy\n", encoding="utf-8")
    with pytest.raises(di.InputError):
        di.compute_image_specs(repo, ["dashboard"])


def test_platform_build_and_inputs_reject_removed_portal_targets(di: Any, tmp_path: Path) -> None:
    """Relocated M14.2 check: platform deploy_inputs.py and build-images.sh reject portal targets."""
    real_dash = di.compute_image_specs(REPO_ROOT, ["dashboard"])["dashboard"]["files"]
    assert not any(
        f.endswith(
            (
                "Dockerfile.support",
                "cloudbuild.support.yaml",
                "support.html",
                "vite.support.config.ts",
            )
        )
        or "/src/support/" in f
        for f in real_dash
    )
    repo = _make_repo(tmp_path / "repo", with_scripts=True)
    for bad_img in ("portal-backend", "portal-web"):
        with pytest.raises(di.InputError):
            di.compute_image_specs(repo, [bad_img])
        proc = subprocess.run(
            [
                sys.executable,
                str(DEPLOY_INPUTS_SRC),
                "fingerprint",
                "--repo-root",
                str(repo),
                "--images",
                bad_img,
            ],
            env=_clean_env(tmp_path),
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 2, (bad_img, proc.returncode, proc.stderr)

    for idx, args in enumerate(
        (
            ["--with-portal", "--env"],
            ["--portal-only", "--env"],
            ["--images", "portal-backend", "--env"],
            ["--images", "portal-web", "--env"],
            ["--images", "mcp", "--with-portal"],
            ["--images", "mcp", "--portal-only"],
        )
    ):
        bd, ld = tmp_path / f"pbin-{idx}", tmp_path / f"plog-{idx}"
        _write_fake_gcloud(bd, ld)
        env = _clean_env(
            tmp_path,
            {
                "PATH": f"{bd}:{os.environ.get('PATH', '')}",
                "RETCON_SPANNER_PROJECT": "test-proj",
                "RETCON_IMAGE_TAG": "abc1234",
            },
        )
        proc = subprocess.run(
            [str(repo / "infra/build-images.sh"), *args],
            cwd=repo,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        cf = ld / "calls.jsonl"
        calls = [json.loads(ln) for ln in cf.read_text().splitlines() if ln] if cf.exists() else []
        assert proc.returncode == 2 and calls == [], (args, proc.returncode, proc.stderr)
