"""Offline tests for ``infra/deploy_inputs.py`` and ``infra/build-images.sh`` (MI.3).

Pure workflow and build-input integrity tests (no Spanner invariant I1-I13).
Runs input/baseline tests in-process on tiny synthetic fixtures for speed, plus
one read-only real-repo boundary check, one CLI round-trip, and fake-``gcloud``
tests of ``build-images.sh`` with real cloud/Retcon environment variables stripped.
"""

from __future__ import annotations

import importlib.util
import json
import os
import re
import shutil
import stat
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
DEPLOY_INPUTS_SRC = REPO_ROOT / "infra" / "deploy_inputs.py"
BUILD_IMAGES_SRC = REPO_ROOT / "infra" / "build-images.sh"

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
    "dashboard/Dockerfile.support": "FROM scratch\n",
    "dashboard/cloudbuild.yaml": "steps: []\n",
    "dashboard/cloudbuild.support.yaml": "steps: []\n",
    "dashboard/go.mod": "module example.test/dash\n",
    "dashboard/go.sum": "",
    "dashboard/server.go": "package main\n",
    "dashboard/support.go": "package main\n",
    "dashboard/web/package.json": '{"name":"web"}\n',
    "dashboard/web/package-lock.json": "{}\n",
    "dashboard/web/tsconfig.json": '{"compilerOptions":{"strict":true},"include":["src"]}\n',
    "dashboard/web/index.html": '<script type="module" src="/src/main.tsx"></script>\n',
    "dashboard/web/support.html": '<script type="module" src="/src/support/main.tsx"></script>\n',
    "dashboard/web/vite.config.ts": "export default {};\n",
    "dashboard/web/vite.support.config.ts": "export default {};\n",
    "dashboard/web/src/main.tsx": "import './styles/app.css';\nimport './views/OverviewView';\nimport './views/LensCheckView';\n",
    "dashboard/web/src/styles/app.css": "body {}\n",
    "dashboard/web/src/styles/tokens.css": ":root {}\n",
    "dashboard/web/src/components/Icon.tsx": "export const Icon = 1;\n",
    "dashboard/web/src/views/OverviewView.tsx": "export const O = 1;\n",
    "dashboard/web/src/views/LensCheckView.tsx": "export const L = 1;\n",
    "dashboard/web/src/support/main.tsx": "import '../styles/tokens.css';\nimport './support.css';\nimport './Inbox';\nimport '../views/LensCheckView';\n",
    "dashboard/web/src/support/support.css": ".s {}\n",
    "dashboard/web/src/support/Inbox.tsx": "import { Icon } from '../components/Icon';\nexport const I = Icon;\n",
    "dashboard/web/src/support/SupportApp.test.tsx": "export {};\n",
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
    "demo/infra/portal-deploy.sh": "#!/usr/bin/env bash\n",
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


def _load_di() -> Any:
    spec = importlib.util.spec_from_file_location("deploy_inputs", DEPLOY_INPUTS_SRC)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


DI = _load_di()


def _make_repo(root: Path, *, with_scripts: bool = False) -> Path:
    for rel, body in SYNTH_FILES.items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(body, encoding="utf-8")
    if with_scripts:
        for src, rel in (
            (DEPLOY_INPUTS_SRC, "infra/deploy_inputs.py"),
            (BUILD_IMAGES_SRC, "infra/build-images.sh"),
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


def _fps(
    repo: Path, stack: str = "support-portal"
) -> tuple[dict[str, str], dict[str, str], list[str]]:
    imgs = list(DI.STACK_IMAGES[stack])
    sc = DI._RepoScanner(repo)
    specs = DI.compute_image_specs(repo, imgs, scanner=sc)
    ni = DI.compute_non_image_fingerprints(repo, stack, None, scanner=sc)
    warns = [w for i in imgs for w in specs[i]["warnings"]]
    return {i: specs[i]["fingerprint"] for i in imgs}, ni, warns


def test_real_repo_partition_and_stage(tmp_path: Path) -> None:
    """Read-only check against the actual repository layout (0 warnings, exact web split)."""
    specs = DI.compute_image_specs(REPO_ROOT, list(DI.CANONICAL_IMAGES))
    for img, sp in specs.items():
        assert sp["warnings"] == [], (img, sp["warnings"])
    dash, supp = set(specs["dashboard"]["files"]), set(specs["portal-web"]["files"])
    assert "dashboard/web/src/views/LensCheckView.tsx" in (dash & supp)
    assert "dashboard/web/src/support/Inbox.tsx" in (supp - dash)
    assert "dashboard/web/src/views/OverviewView.tsx" in (dash - supp)
    assert "dashboard/web/src/support/SupportApp.test.tsx" not in (dash | supp)

    dest, manifest_out = tmp_path / "stage", tmp_path / "manifest.json"
    assert (
        DI.main(
            [
                "stage",
                "--repo-root",
                str(REPO_ROOT),
                "--image",
                "mcp",
                "--dest",
                str(dest),
                "--manifest-out",
                str(manifest_out),
            ]
        )
        == 0
    )
    m = json.loads(manifest_out.read_text(encoding="utf-8"))
    assert m["fingerprint"] == specs["mcp"]["fingerprint"]
    assert m["context_root"] == "mcp"
    assert all(f.startswith("mcp/") for f in specs["mcp"]["files"])
    expected_mcp = {
        "Dockerfile",
        "pyproject.toml",
        "README.md",
        "src/retcon_mcp/_internal/client.py",
    }
    assert expected_mcp <= set(m["staged_files"])
    assert (REPO_ROOT / "demo" / "infra").is_dir()
    assert not any(f.startswith(("sdk/", "demo/", "mcp/")) for f in m["staged_files"])
    assert all(f.startswith(("demo/", "schema/")) for f in specs["portal-backend"]["files"])
    assert not any(f.startswith(("sdk/", "demo/infra/")) for f in specs["portal-backend"]["files"])
    assert (
        sorted(p.relative_to(dest).as_posix() for p in dest.rglob("*") if p.is_file())
        == m["staged_files"]
    )

    pb_dest, pb_manifest = tmp_path / "pb-stage", tmp_path / "pb-manifest.json"
    assert (
        DI.main(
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
            ]
        )
        == 0
    )
    pbm = json.loads(pb_manifest.read_text(encoding="utf-8"))
    assert pbm["fingerprint"] == specs["portal-backend"]["fingerprint"]
    assert not any(f.startswith("demo/infra/") for f in pbm["staged_files"])
    assert not (pb_dest / "demo" / "infra").exists()

    assert set(DI.compute_non_image_fingerprints(REPO_ROOT, "runtime")) == {
        "terraform",
        "schema",
        "wrappers",
        "manifest",
        "retcon_cli",
    }
    assert set(DI.compute_non_image_fingerprints(REPO_ROOT, "support-portal")) == {
        "terraform",
        "schema",
        "wrappers",
        "bootstrap_seed",
        "manifest",
        "retcon_cli",
    }


def test_determinism_mode_add_delete_and_ignored(tmp_path: Path) -> None:
    repo = _make_repo(tmp_path / "repo")
    base, base_ni, _ = _fps(repo)
    base_rt, base_rt_ni, _ = _fps(repo, "runtime")
    assert _fps(repo)[0] == base

    # mtime ignored; mode, add, delete, and cloudbuild.yaml invalidate.
    target = repo / "mcp/src/retcon_mcp/_internal/client.py"
    st = target.stat()
    os.utime(target, (st.st_atime + 60, st.st_mtime + 60))
    assert _fps(repo)[0] == base
    os.chmod(target, 0o755)
    assert {k for k in base if _fps(repo)[0][k] != base[k]} == {"mcp"}
    os.chmod(target, stat.S_IMODE(st.st_mode))
    added = repo / "mcp/src/retcon_mcp/new.py"
    added.write_text("Z = 1\n", encoding="utf-8")
    assert {k for k in base if _fps(repo)[0][k] != base[k]} == {"mcp"}
    added.unlink()
    cb = repo / "controlplane/cloudbuild.yaml"
    cb.write_text("steps: [] # edited\n", encoding="utf-8")
    assert {k for k in base if _fps(repo)[0][k] != base[k]} == {"controlplane"}
    cb.write_text("steps: []\n", encoding="utf-8")
    mcp_cb = repo / "mcp/cloudbuild.yaml"
    mcp_cb.write_text("steps: [] # edited\n", encoding="utf-8")
    assert {k for k in base if _fps(repo)[0][k] != base[k]} == {"mcp"}
    mcp_cb.write_text("steps: []\n", encoding="utf-8")

    # Hardcoded ignored files and symlinks inside pruned dirs are never hashed or staged.
    (repo / ".env").write_text("SECRET=1\n", encoding="utf-8")
    (repo / "controlplane/.env.local").write_text("SECRET=2\n", encoding="utf-8")
    (repo / "retcon.yaml").write_text("x: 1\n", encoding="utf-8")
    (repo / "infra/terraform/live/runtime/a.tfvars").write_text("x=1\n", encoding="utf-8")
    (repo / "infra/terraform/live/runtime/terraform.tfstate").write_text("{}\n", encoding="utf-8")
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
    (repo / "infra/terraform/live/support-portal").mkdir(parents=True)
    os.symlink("/nonexistent", repo / "infra/terraform/live/support-portal/stale.tf")
    (repo / "mcp/.venv/bin").mkdir(parents=True)
    os.symlink("/nonexistent", repo / "mcp/.venv/bin/python")
    (repo / "dashboard/web/node_modules").mkdir(parents=True)
    os.symlink("/nonexistent", repo / "dashboard/web/node_modules/x")
    (repo / "dashboard/web/dist").mkdir(parents=True)
    (repo / "dashboard/web/dist/app.js").write_text("js", encoding="utf-8")
    (repo / "dashboard/dashboard").write_bytes(b"bin")
    (repo / ".retcon/deploy-state").mkdir(parents=True)
    (repo / ".retcon/deploy-state/x.json").write_text("{}\n", encoding="utf-8")
    assert _fps(repo)[:2] == (base, base_ni)
    assert _fps(repo, "runtime")[:2] == (base_rt, base_rt_ni)

    # Custom .gitignore patterns (file, symlink, directory) require git repo.
    subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
    (repo / "mcp/src/retcon_mcp/_internal/a.localscratch").write_text("ign\n", encoding="utf-8")
    os.symlink("/nonexistent", repo / "mcp/src/retcon_mcp/_internal/l.localscratch")
    (repo / "mcp/src/retcon_mcp/_internal/ignored_dir").mkdir()
    os.symlink("/nonexistent", repo / "mcp/src/retcon_mcp/_internal/ignored_dir/bad")
    assert _fps(repo)[:2] == (base, base_ni)


@pytest.mark.parametrize(
    "case",
    [
        "symlink",
        "fifo",
        "key",
        "unexpected_root",
        "unexpected_web",
        "bad_go_import",
        "bad_go_embed",
        "mcp_infra_dir",
        "controlplane_infra_dir",
        "dashboard_infra_dir",
        "dashboard_web_infra_dir",
        "demo_other_dir",
        "demo_infra_file",
        "demo_infra_symlink",
        "portal_tf_symlink",
        "portal_tf_parent_symlink",
        "portal_tf_key",
        "portal_manifest_symlink",
        "portal_wrapper_symlink",
    ],
)
def test_unsafe_and_unexpected_inputs_rejected(tmp_path: Path, case: str) -> None:
    repo = _make_repo(tmp_path / "repo")
    runtime_ok = False
    if case == "symlink":
        os.symlink("/etc/hosts", repo / "mcp/src/retcon_mcp/_internal/evil.py")
    elif case == "fifo":
        os.mkfifo(repo / "mcp/src/retcon_mcp/_internal/pipe.py")
    elif case == "key":
        (repo / "mcp/src/retcon_mcp/_internal/priv.pem").write_text("S", encoding="utf-8")
    elif case == "unexpected_root":
        (repo / "mcp/mystery.txt").write_text("?", encoding="utf-8")
    elif case == "unexpected_web":
        (repo / "dashboard/web/postcss.config.js").write_text("", encoding="utf-8")
    elif case == "bad_go_import":
        (repo / "controlplane/internal/api/bad.go").write_text(
            'package api\nimport _ "example.test/internal/testdb"\n', encoding="utf-8"
        )
    elif case == "bad_go_embed":
        (repo / "controlplane/internal/api/e.go").write_text(
            "package api\n//go:embed missing.sql\nvar x string\n", encoding="utf-8"
        )
    elif case == "mcp_infra_dir":
        (repo / "mcp/infra").mkdir()
    elif case == "controlplane_infra_dir":
        (repo / "controlplane/infra").mkdir()
    elif case == "dashboard_infra_dir":
        (repo / "dashboard/infra").mkdir()
    elif case == "dashboard_web_infra_dir":
        (repo / "dashboard/web/infra").mkdir()
    elif case == "demo_other_dir":
        (repo / "demo/other").mkdir()
        runtime_ok = True
    elif case == "demo_infra_file":
        shutil.rmtree(repo / "demo/infra")
        (repo / "demo/infra").write_text("not a dir\n", encoding="utf-8")
        runtime_ok = True
    elif case == "demo_infra_symlink":
        ext = tmp_path / "ext-infra"
        shutil.move(str(repo / "demo/infra"), str(ext))
        os.symlink(ext, repo / "demo/infra")
        runtime_ok = True
    elif case == "portal_tf_symlink":
        os.symlink("/etc/hosts", repo / "demo/infra/terraform/live/support-portal/evil.tf")
        runtime_ok = True
    elif case == "portal_tf_parent_symlink":
        ext = tmp_path / "ext-tf"
        shutil.move(str(repo / "demo/infra/terraform"), str(ext))
        os.symlink(ext, repo / "demo/infra/terraform")
        runtime_ok = True
    elif case == "portal_tf_key":
        (repo / "demo/infra/terraform/live/support-portal/priv.pem").write_text(
            "S", encoding="utf-8"
        )
        runtime_ok = True
    elif case == "portal_manifest_symlink":
        ext = tmp_path / "m.yaml"
        ext.write_text("apiVersion: retcon.dev/v1\n", encoding="utf-8")
        (repo / "demo/infra/support-portal.example.yaml").unlink()
        os.symlink(ext, repo / "demo/infra/support-portal.example.yaml")
        runtime_ok = True
    elif case == "portal_wrapper_symlink":
        ext = tmp_path / "p.sh"
        ext.write_text("#!/usr/bin/env bash\n", encoding="utf-8")
        (repo / "demo/infra/portal-deploy.sh").unlink()
        os.symlink(ext, repo / "demo/infra/portal-deploy.sh")
        runtime_ok = True
    with pytest.raises(DI.InputError):
        _fps(repo)
    if runtime_ok:
        _fps(repo, "runtime")


def test_invalidation_boundaries_and_web_fail_closed(tmp_path: Path) -> None:
    repo = _make_repo(tmp_path / "repo")
    base_sp = _fps(repo, "support-portal")[:2]
    base_rt = _fps(repo, "runtime")[:2]

    def check(
        rel: str, text: str, exp_img: set[str], exp_ni: set[str], stack: str = "support-portal"
    ) -> None:
        b_img, b_ni = base_sp if stack == "support-portal" else base_rt
        p = repo / rel
        orig = p.read_text(encoding="utf-8") if p.exists() else None
        p.write_text(text, encoding="utf-8")
        try:
            a_img, a_ni, _ = _fps(repo, stack)
        finally:
            if orig is None:
                p.unlink()
            else:
                p.write_text(orig, encoding="utf-8")
        assert {k for k in b_img if a_img[k] != b_img[k]} == exp_img, rel
        assert {k for k in b_ni if a_ni[k] != b_ni[k]} == exp_ni, rel

    cases = [
        (
            "controlplane/internal/api/health.go",
            "// x\n",
            {"controlplane"},
            set(),
            "support-portal",
        ),
        ("controlplane/internal/api/api_test.go", "// x\n", set(), set(), "support-portal"),
        ("controlplane/README.md", "# x\n", set(), set(), "support-portal"),
        ("controlplane/cmd/migrate/main.go", "// x\n", set(), set(), "support-portal"),
        ("controlplane/internal/testdb/client.go", "// x\n", set(), set(), "support-portal"),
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
        ("mcp/src/retcon_mcp/_internal/client.py", "X=2\n", {"mcp"}, set(), "support-portal"),
        ("mcp/src/retcon_mcp/_internal/client.py", "X=2\n", {"mcp"}, set(), "runtime"),
        ("mcp/src/retcon_mcp/__init__.py", "X=1\n", {"mcp"}, set(), "support-portal"),
        ("mcp/README.md", "# x\n", {"mcp"}, set(), "support-portal"),
        ("mcp/tests/test_offline.py", "X=1\n", set(), set(), "support-portal"),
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
        (
            "dashboard/web/src/support/Inbox.tsx",
            SYNTH_FILES["dashboard/web/src/support/Inbox.tsx"] + "const u = /https:\\/\\//;\n",
            {"portal-web"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/src/support/support.css",
            ".s{color:red}\n",
            {"portal-web"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/support.html",
            SYNTH_FILES["dashboard/web/support.html"] + "<!-- x -->\n",
            {"portal-web"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/vite.support.config.ts",
            "export default {x:1};\n",
            {"portal-web"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/src/views/OverviewView.tsx",
            "export const O = 2;\n",
            {"dashboard"},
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
            "dashboard/web/src/support/SupportApp.test.tsx",
            "export const t=1;\n",
            set(),
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/src/components/Icon.tsx",
            "export const Icon = 2;\n",
            {"dashboard", "portal-web"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/src/styles/tokens.css",
            ":root{--a:1}\n",
            {"dashboard", "portal-web"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/src/views/LensCheckView.tsx",
            "export const L = 2;\n",
            {"dashboard", "portal-web"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/server.go",
            "package main // 2\n",
            {"dashboard", "portal-web"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/support.go",
            "package main // 2\n",
            {"dashboard", "portal-web"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/package.json",
            '{"name":"web2"}\n',
            {"dashboard", "portal-web"},
            set(),
            "support-portal",
        ),
        ("infra/terraform/live/runtime/main.tf", "# 2\n", set(), set(), "support-portal"),
        ("infra/terraform/live/runtime/main.tf", "# 2\n", set(), {"terraform"}, "runtime"),
        (
            "demo/infra/terraform/live/support-portal/main.tf",
            "# 2\n",
            set(),
            {"terraform"},
            "support-portal",
        ),
        ("demo/infra/terraform/live/support-portal/main.tf", "# 2\n", set(), set(), "runtime"),
        ("infra/deploy.sh", "#!/usr/bin/env bash\n# 2\n", set(), {"wrappers"}, "runtime"),
        ("infra/deploy.sh", "#!/usr/bin/env bash\n# 2\n", set(), set(), "support-portal"),
        (
            "demo/infra/portal-deploy.sh",
            "#!/usr/bin/env bash\n# 2\n",
            set(),
            {"wrappers"},
            "support-portal",
        ),
        ("demo/infra/portal-deploy.sh", "#!/usr/bin/env bash\n# 2\n", set(), set(), "runtime"),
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
        ("infra/terraform/modules/retcon/main.tf", "# 2\n", set(), {"terraform"}, "support-portal"),
        ("infra/terraform/modules/retcon/main.tf", "# 2\n", set(), {"terraform"}, "runtime"),
        (
            "infra/terraform/modules/retcon-build/main.tf",
            "# 2\n",
            set(),
            {"terraform"},
            "support-portal",
        ),
        ("infra/terraform/modules/retcon-build/main.tf", "# 2\n", set(), {"terraform"}, "runtime"),
        ("infra/terraform/live/build/main.tf", "# 2\n", set(), {"terraform"}, "support-portal"),
        ("infra/terraform/live/build/main.tf", "# 2\n", set(), {"terraform"}, "runtime"),
        (
            "infra/deploy-common.sh",
            "#!/usr/bin/env bash\n# 2\n",
            set(),
            {"wrappers"},
            "support-portal",
        ),
        ("infra/deploy-common.sh", "#!/usr/bin/env bash\n# 2\n", set(), {"wrappers"}, "runtime"),
        (
            "infra/build-images.sh",
            "#!/usr/bin/env bash\n# 2\n",
            set(),
            {"wrappers"},
            "support-portal",
        ),
        ("infra/build-images.sh", "#!/usr/bin/env bash\n# 2\n", set(), {"wrappers"}, "runtime"),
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
        ("schema/migrations/0001_retcon_core.sql", "-- 2\n", set(), {"schema"}, "runtime"),
        # Ambiguous / ambient web changes must fail closed into BOTH images.
        (
            "dashboard/web/src/support/Inbox.tsx",
            SYNTH_FILES["dashboard/web/src/support/Inbox.tsx"] + "const f=(x:string)=>import(x);\n",
            {"dashboard", "portal-web"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/src/support/Inbox.tsx",
            "import './missing';\n" + SYNTH_FILES["dashboard/web/src/support/Inbox.tsx"],
            {"dashboard", "portal-web"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/src/support/global.d.ts",
            "declare const X: string;\n",
            {"dashboard", "portal-web"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/src/support/amb.ts",
            "declare global { interface Window { a?: number } }\n",
            {"dashboard", "portal-web"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/src/views/OverviewView.tsx",
            "import '../support/Inbox';\n",
            {"dashboard", "portal-web"},
            set(),
            "support-portal",
        ),
        (
            "dashboard/web/tsconfig.json",
            '{"compilerOptions":{"paths":{"@/*":["src/*"]}}}\n',
            {"dashboard", "portal-web"},
            set(),
            "support-portal",
        ),
    ]
    for args in cases:
        check(*args)

    # Explicit runtime config_file invalidates only runtime's manifest (not support-portal).
    cfg = tmp_path / "runtime.yaml"
    cfg.write_text("apiVersion: retcon.dev/v1\n", encoding="utf-8")
    rt_cfg1 = DI.compute_non_image_fingerprints(repo, "runtime", str(cfg))
    cfg.write_text("apiVersion: retcon.dev/v1\n# edited\n", encoding="utf-8")
    rt_cfg2 = DI.compute_non_image_fingerprints(repo, "runtime", str(cfg))
    assert {k for k in rt_cfg1 if rt_cfg1[k] != rt_cfg2[k]} == {"manifest"}


def test_demo_infra_excluded_from_image_and_not_walked(tmp_path: Path) -> None:
    """demo/infra is allowed at demo root without being walked, required, or staged for images."""
    repo = _make_repo(tmp_path / "repo", with_scripts=True)
    base_spec = DI.compute_image_specs(repo, ["portal-backend"])["portal-backend"]
    assert not any(f.startswith("demo/infra/") for f in base_spec["files"])

    # Even unsafe files/symlinks nested inside demo/infra are not walked or staged for images.
    nested = repo / "demo/infra/nested"
    nested.mkdir()
    (nested / "extra.py").write_text("X = 1\n", encoding="utf-8")
    (nested / "secret.pem").write_text("SECRET\n", encoding="utf-8")
    os.symlink("/nonexistent", nested / "dangling")
    after_spec = DI.compute_image_specs(repo, ["portal-backend"])["portal-backend"]
    assert after_spec == base_spec

    proc, calls, _ = _run_build(repo, tmp_path, "pb", ["--images", "portal-backend", "--env"])
    assert proc.returncode == 0, proc.stderr
    sub = next(c for c in calls if c["cmd"] == "submit" and c["image"] == "portal-backend")
    assert not any(f.startswith(("demo/infra/", "infra/")) for f in sub["staged"])

    # Removing demo/infra leaves portal-backend image fingerprint unchanged (separation of inputs).
    shutil.rmtree(repo / "demo/infra")
    assert DI.compute_image_specs(repo, ["portal-backend"])["portal-backend"] == base_spec


def test_standalone_without_demo_tree(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Standalone runtime works when demo/ is absent; portal targets fail clearly."""
    repo = _make_repo(tmp_path / "repo", with_scripts=True)
    shutil.rmtree(repo / "demo")
    # Lingering old portal path (even with a broken symlink) is never read by runtime.
    old_dir = repo / "infra/terraform/live/support-portal"
    old_dir.mkdir(parents=True)
    os.symlink("/nonexistent", old_dir / "stale.tf")

    specs = DI.compute_image_specs(repo, list(DI.STACK_IMAGES["runtime"]))
    assert set(specs) == {"controlplane", "dashboard", "mcp"}
    assert all(sp["warnings"] == [] for sp in specs.values())
    assert DI.main(["fingerprint", "--repo-root", str(repo), "--stack", "runtime"]) == 0
    fp_out = json.loads(capsys.readouterr().out)
    assert set(fp_out["images"]) == {"controlplane", "dashboard", "mcp"}
    assert set(fp_out["non_image_fingerprints"]) == {
        "terraform",
        "schema",
        "wrappers",
        "manifest",
        "retcon_cli",
    }

    rt_scope = {**SCOPE, "backend": "gs://test-proj-tfstate/retcon/runtime", "stack": "runtime"}
    ev = DI.evaluate_state(repo, rt_scope, tmp_path / "state/rt.json", {})
    assert ev["baseline_status"] == "missing" and ev["build"] == list(DI.STACK_IMAGES["runtime"])

    proc, calls, _ = _run_build(repo, tmp_path, "nodemo", ["--env"])
    assert proc.returncode == 0, proc.stderr
    assert sorted(c["image"] for c in calls if c["cmd"] == "submit") == [
        "controlplane",
        "dashboard",
        "mcp",
    ]

    with pytest.raises(DI.InputError, match="demo/"):
        DI.compute_image_specs(repo, ["portal-backend"])
    with pytest.raises(DI.InputError, match="demo/infra/terraform/live/support-portal"):
        DI.compute_non_image_fingerprints(repo, "support-portal")
    assert DI.main(["fingerprint", "--repo-root", str(repo), "--stack", "support-portal"]) == 1
    assert "Error:" in capsys.readouterr().err
    for flag in ("--with-portal", "--portal-only"):
        pf, cf, _ = _run_build(repo, tmp_path, f"nodemo-{flag}", [flag, "--env"])
        assert pf.returncode == 1 and cf == [], flag


@pytest.mark.parametrize(
    ("target", "kind", "fail_stacks", "match"),
    [
        (
            "demo/infra/terraform/live/support-portal",
            "rmdir",
            ("support-portal",),
            "missing: demo/infra/terraform/live/support-portal",
        ),
        (
            "demo/infra/terraform/live/support-portal",
            "empty_ignored",
            ("support-portal",),
            "empty: demo/infra/terraform/live/support-portal",
        ),
        ("demo/infra/portal-deploy.sh", "unlink", ("support-portal",), "portal-deploy.sh"),
        (
            "demo/infra/support-portal.example.yaml",
            "unlink",
            ("support-portal",),
            "support-portal.example.yaml",
        ),
        ("demo/schema", "rmdir", ("support-portal",), "missing: demo/schema"),
        ("demo/src/retcon_demo/portal/bootstrap.py", "unlink", ("support-portal",), "bootstrap.py"),
        ("infra/terraform/live/runtime", "rmdir", ("runtime",), "infra/terraform/live/runtime"),
        ("infra/deploy.sh", "unlink", ("runtime",), "infra/deploy.sh"),
        (
            "infra/terraform/modules/retcon",
            "rmdir",
            ("runtime", "support-portal"),
            "modules/retcon",
        ),
        (
            "infra/terraform/modules/retcon-build",
            "rmdir",
            ("runtime", "support-portal"),
            "modules/retcon-build",
        ),
        ("infra/terraform/live/build", "rmdir", ("runtime", "support-portal"), "live/build"),
        ("infra/deploy-common.sh", "unlink", ("runtime", "support-portal"), "deploy-common.sh"),
        ("schema/migrations", "rmdir", ("runtime", "support-portal"), "schema/migrations"),
    ],
)
def test_missing_required_selected_inputs_fail_clearly(
    tmp_path: Path, target: str, kind: str, fail_stacks: tuple[str, ...], match: str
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

    for stack in ("runtime", "support-portal"):
        if stack in fail_stacks:
            with pytest.raises(DI.InputError, match=re.escape(match)):
                DI.compute_non_image_fingerprints(repo, stack)
        else:
            DI.compute_non_image_fingerprints(repo, stack)


def test_invalid_stack_and_missing_config_rejected(tmp_path: Path) -> None:
    repo = _make_repo(tmp_path / "repo")
    with pytest.raises(DI.InputError, match="invalid stack"):
        DI.compute_non_image_fingerprints(repo, "bogus")
    with pytest.raises(DI.InputError, match="config file is missing"):
        DI.compute_non_image_fingerprints(repo, "runtime", str(tmp_path / "nope.yaml"))


def test_baseline_lifecycle_and_cli_roundtrip(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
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
    digests = {img: _digest(img, str(i + 1)) for i, img in enumerate(DI.CANONICAL_IMAGES)}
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

    # Missing -> pending -> complete.
    assert (
        DI.main(
            [
                "evaluate",
                *sc_args,
                "--live-outputs-file",
                str(live_file),
                "--settings-file",
                str(settings_file),
            ]
        )
        == 0
    )
    ev_text = capsys.readouterr().out
    ev = json.loads(ev_text)
    assert (ev["eligible"], ev["baseline_status"], ev["reuse"]) == (False, "missing", {})
    ev_file = tmp_path / "ev.json"
    ev_file.write_text(ev_text, encoding="utf-8")

    assert DI.main(["record-begin", *sc_args]) == 0
    rec_path = Path(capsys.readouterr().out.strip())
    assert stat.S_IMODE(rec_path.stat().st_mode) == 0o600
    assert DI.main(["evaluate", *sc_args, "--live-outputs-file", str(live_file)]) == 0
    assert json.loads(capsys.readouterr().out)["baseline_status"] == "pending"

    # Reject missing scope or missing built images when ineligible.
    assert DI.main(["record-write", *sc_args, "--evaluate-file", str(ev_file)]) == 1
    no_scope = tmp_path / "no_scope.json"
    ev_ns = dict(ev)
    ev_ns.pop("scope")
    no_scope.write_text(json.dumps(ev_ns), encoding="utf-8")
    bd, bf = tmp_path / "bd.json", tmp_path / "bf.json"
    bd.write_text(json.dumps(digests), encoding="utf-8")
    bf.write_text(json.dumps(ev["fingerprints"]), encoding="utf-8")
    assert (
        DI.main(
            [
                "record-write",
                *sc_args,
                "--evaluate-file",
                str(no_scope),
                "--built-digests-file",
                str(bd),
                "--built-fingerprints-file",
                str(bf),
            ]
        )
        == 1
    )

    assert (
        DI.main(
            [
                "record-write",
                *sc_args,
                "--evaluate-file",
                str(ev_file),
                "--built-digests-file",
                str(bd),
                "--built-fingerprints-file",
                str(bf),
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert "hidden@example.test" not in rec_path.read_text(encoding="utf-8")
    assert [p for p in state_dir.iterdir() if p.name.endswith(".tmp")] == []

    # Repeat = 0 builds; portal UI edit = 1 build; merge + --settings-file override.
    assert (
        DI.main(
            [
                "evaluate",
                *sc_args,
                "--live-outputs-file",
                str(live_file),
                "--settings-file",
                str(settings_file),
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["build"] == []
    (repo / "dashboard/web/src/support/support.css").write_text(
        ".s{padding:1px}\n", encoding="utf-8"
    )
    assert (
        DI.main(
            [
                "evaluate",
                *sc_args,
                "--live-outputs-file",
                str(live_file),
                "--settings-file",
                str(settings_file),
            ]
        )
        == 0
    )
    ev2_txt = capsys.readouterr().out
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
        DI.main(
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
            ]
        )
        == 0
    )
    capsys.readouterr()

    # Live mismatch, :latest tag, bare-string live output, setting change, bool version, corrupt, symlink.
    digests["portal-web"] = new_pw
    for bad_val in (_digest("mcp", "9"), "europe-west1-docker.pkg.dev/test-proj/retcon/mcp:latest"):
        live_obj = {
            f"{k.replace('-', '_')}_image": {"value": bad_val if k == "mcp" else v}
            for k, v in digests.items()
        }
        assert (
            DI.evaluate_state(repo, SCOPE, rec_path, live_obj, str(final_s))["baseline_status"]
            == "live_mismatch"
        )
    assert (
        DI.evaluate_state(
            repo,
            SCOPE,
            rec_path,
            {f"{k.replace('-', '_')}_image": v for k, v in digests.items()},
            str(final_s),
        )["baseline_status"]
        == "live_mismatch"
    )

    live_ok = {f"{k.replace('-', '_')}_image": {"value": v} for k, v in digests.items()}
    assert DI.evaluate_state(repo, SCOPE, rec_path, live_ok, str(settings_file))[
        "changed_settings"
    ] == ["mcp_catalog_revision"]

    rec_obj = json.loads(rec_path.read_text(encoding="utf-8"))
    rec_obj["schema_version"] = True
    rec_path.write_text(json.dumps(rec_obj), encoding="utf-8")
    assert (
        DI.evaluate_state(repo, SCOPE, rec_path, live_ok, str(final_s))["baseline_status"]
        == "incompatible"
    )
    rec_path.write_text("{bad", encoding="utf-8")
    assert (
        DI.evaluate_state(repo, SCOPE, rec_path, live_ok, str(final_s))["baseline_status"]
        == "corrupt"
    )

    # record-clear leaves sibling catalog-refresh marker intact; real CLI subprocess works.
    marker = state_dir / "catalog-refresh-0123456789abcdef.json"
    marker.write_text('{"status":"pending"}\n', encoding="utf-8")
    proc = subprocess.run(
        [sys.executable, str(DEPLOY_INPUTS_SRC), "record-clear", *sc_args],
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
    repo: Path, tmp_path: Path, name: str, args: list[str], extra: dict[str, str] | None = None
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
        [str(repo / "infra/build-images.sh"), *args],
        cwd=repo,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    cf = ld / "calls.jsonl"
    calls = [json.loads(ln) for ln in cf.read_text().splitlines() if ln] if cf.exists() else []
    return p, calls, ld


def test_build_images_end_to_end(tmp_path: Path) -> None:
    repo = _make_repo(tmp_path / "repo", with_scripts=True)
    (repo / ".env").write_text("SECRET=1\n", encoding="utf-8")
    fp_out, dg_out = tmp_path / "fps.json", tmp_path / "dgs.json"
    long_tag = "v1/rel-" + ("x" * 100)

    # Selection, canonical ordering, unique tags <= 128, fallback digest, narrow stage.
    p, calls, _ = _run_build(
        repo,
        tmp_path,
        "sel",
        [
            "--images",
            "portal-web,dashboard",
            "--env",
            "--fingerprints-out",
            str(fp_out),
            "--digests-out",
            str(dg_out),
        ],
        {"RETCON_IMAGE_TAG": long_tag, "FAKE_FALLBACK": "portal-web"},
    )
    assert p.returncode == 0, p.stderr
    lines = p.stdout.strip().splitlines()
    assert [ln.split("=", 1)[0] for ln in lines] == ["DASHBOARD_IMAGE", "PORTAL_WEB_IMAGE"]
    assert all(DIGEST_RE.match(ln.split("=", 1)[1]) for ln in lines)
    assert json.loads(fp_out.read_text()) == {
        k: _fps(repo)[0][k] for k in ("dashboard", "portal-web")
    }
    subs = {c["image"]: c for c in calls if c["cmd"] == "submit"}
    for c in subs.values():
        assert len(c["tag"]) <= 128 and re.search(
            r"-\d{8}T\d{6}Z-[0-9a-f]{8}-[0-9a-f]{8}$", c["tag"]
        )
    assert all(
        c["ref"] in {subs["dashboard"]["ref"], subs["portal-web"]["ref"]}
        for c in calls
        if c["cmd"] == "describe"
    )
    assert "web/src/support/Inbox.tsx" not in subs["dashboard"]["staged"]
    assert "web/src/views/OverviewView.tsx" not in subs["portal-web"]["staged"]
    assert "web/src/views/LensCheckView.tsx" in subs["portal-web"]["staged"]

    # Repeat uses distinct submission tag.
    p2, c2, _ = _run_build(
        repo, tmp_path, "sel2", ["--images", "dashboard", "--env"], {"RETCON_IMAGE_TAG": long_tag}
    )
    assert (
        p2.returncode == 0
        and next(c for c in c2 if c["cmd"] == "submit")["tag"] != subs["dashboard"]["tag"]
    )

    # Concurrency=2 overlaps; concurrency=1 is serial.
    pp, cp, lp = _run_build(
        repo, tmp_path, "par", ["--concurrency", "2", "--env"], {"FAKE_SLEEP": "0.2"}
    )
    assert (
        pp.returncode == 0
        and int((lp / "max").read_text()) == 2
        and len(pp.stdout.strip().splitlines()) == 3
    )
    mcp_sub = next(c for c in cp if c["cmd"] == "submit" and c["image"] == "mcp")
    assert "Dockerfile" in mcp_sub["staged"]
    assert "src/retcon_mcp/_internal/client.py" in mcp_sub["staged"]
    assert not any(f.startswith(("sdk/", "demo/", "mcp/")) for f in mcp_sub["staged"])
    ps, _, ls = _run_build(
        repo,
        tmp_path,
        "ser",
        ["--portal-only", "--concurrency", "1", "--env"],
        {"FAKE_SLEEP": "0.02"},
    )
    assert ps.returncode == 0 and int((ls / "max").read_text()) == 1

    # Parallel failure drains active worker, skips queued 3rd, empty stdout, no output files.
    ffp, fdg = tmp_path / "ffp.json", tmp_path / "fdg.json"
    pf, cf, lf = _run_build(
        repo,
        tmp_path,
        "fail",
        ["--concurrency", "2", "--env", "--fingerprints-out", str(ffp), "--digests-out", str(fdg)],
        {"FAKE_SLEEP": "controlplane=0.03,dashboard=0.25,mcp=0.03", "FAKE_FAIL": "controlplane"},
    )
    assert pf.returncode == 1 and pf.stdout == "" and not ffp.exists() and not fdg.exists()
    assert "OUT_controlplane" in pf.stderr and "ERR_controlplane" in pf.stderr
    assert (lf / "done_dashboard").read_text() == "ok"
    assert "mcp" not in [c["image"] for c in cf if c["cmd"] == "submit"]

    # Bad digest, CLI exit-2 errors, and unsafe input abort with 0 submissions.
    pb, _, _ = _run_build(repo, tmp_path, "bad", ["--images", "mcp", "--env"], {"FAKE_BAD": "mcp"})
    assert pb.returncode == 1 and pb.stdout == ""
    for i, bad in enumerate(
        (
            ["--images"],
            ["--images", ""],
            ["--images", "mcp,"],
            ["--images", "mcp,mcp"],
            ["--images", "x"],
            ["--images", "mcp", "--with-portal"],
            ["--images", "mcp", "--portal-only"],
            ["--concurrency"],
            ["--concurrency", "0"],
            ["--concurrency", "a"],
            ["--fingerprints-out"],
            ["--digests-out"],
        )
    ):
        pe, ce, _ = _run_build(repo, tmp_path, f"cli{i}", bad)
        assert pe.returncode == 2 and ce == [], (bad, pe.returncode, pe.stderr)
    os.symlink("/etc/hosts", repo / "mcp/src/retcon_mcp/_internal/bad.py")
    pu, cu, _ = _run_build(repo, tmp_path, "uns", ["--images", "mcp", "--env"])
    assert pu.returncode == 1 and pu.stdout == "" and cu == []
