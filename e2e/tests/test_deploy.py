"""Focused offline command-recording wrapper checks for platform deployment orchestration.

Covers ``infra/deploy.sh``, ``infra/teardown.sh``, ``infra/deploy-common.sh``,
and ``infra/deploy_plan.py`` using a strict-allowlist minimal platform-only
synthetic repository fixture in ``tmp_path`` and ``PATH``-prepended recording
shims for ``gcloud``, ``terraform``, ``go``, and ``uv`` (plus fail-closed stubs
for ``gsutil``, ``curl``, and ``wget``). Never accesses real cloud resources.

Invariant coverage:
- **I12**: verifies read-only ``--plan-only`` previews mutate nothing, alongside
  standalone runtime operation without ``demo/``, ownership enforcement, and
  saved-plan isolated teardown.
"""

from __future__ import annotations

import importlib.util
import json
import os
import shutil
import stat
import subprocess
import sys
import textwrap
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
INFRA_DIR = REPO_ROOT / "infra"

PROJECT, REGION, AR_REPO = "test-proj", "europe-west1", "retcon"
INSTANCE, RUNTIME_DB = "test-inst", "test-db"
BUCKET = f"{PROJECT}-retcon-tfstate"
REGISTRY = f"{REGION}-docker.pkg.dev/{PROJECT}/{AR_REPO}"

RUNTIME_IMAGES = ("controlplane", "dashboard", "mcp")
IMG_KEY = {i: f"{i.replace('-', '_')}_image" for i in RUNTIME_IMAGES}
IMG_ENV = {
    "controlplane": "RETCON_CONTROLPLANE_IMAGE",
    "dashboard": "RETCON_DASHBOARD_IMAGE",
    "mcp": "RETCON_MCP_IMAGE",
}

ALLOWLIST_COPY = (
    ".gitignore",
    "infra/build-images.sh",
    "infra/deploy-common.sh",
    "infra/deploy.sh",
    "infra/teardown.sh",
    "infra/deploy_inputs.py",
    "infra/deploy_plan.py",
    "controlplane/cloudbuild.yaml",
    "dashboard/cloudbuild.yaml",
    "mcp/cloudbuild.yaml",
)

FORBIDDEN_ENV = (
    "GOOGLE_",
    "CLOUDSDK_",
    "GCLOUD_",
    "RETCON_",
    "PORTAL_",
    "TF_",
    "AWS_",
    "GITHUB_",
    "GH_",
    "SSH_",
    "XDG_",
)


SYNTHETIC_FILES: dict[str, str] = {
    "controlplane/go.mod": "module example.com/retcon/controlplane\n\ngo 1.24\n",
    "controlplane/go.sum": "",
    "controlplane/Dockerfile": "FROM scratch\n",
    "controlplane/cmd/coordinator/main.go": "package main\nfunc main() {}\n",
    "controlplane/cmd/guard/main.go": "package main\nfunc main() {}\n",
    "controlplane/cmd/retcon/main.go": "package main\nfunc main() {}\n",
    "controlplane/internal/store/store.go": "package store\n",
    "dashboard/go.mod": "module example.com/retcon/dashboard\n\ngo 1.24\n",
    "dashboard/go.sum": "",
    "dashboard/Dockerfile": "FROM scratch\n",
    "dashboard/main.go": "package main\nfunc main() {}\n",
    "dashboard/web/package.json": '{"name":"web","private":true}\n',
    "dashboard/web/package-lock.json": '{"name":"web","lockfileVersion":3}\n',
    "dashboard/web/tsconfig.json": '{"compilerOptions":{"strict":true},"include":["src"]}\n',
    "dashboard/web/index.html": '<html><script type="module" src="/src/main.tsx"></script></html>\n',
    "dashboard/web/vite.config.ts": "export default {};\n",
    "dashboard/web/src/shared.ts": "export const shared = 1;\n",
    "dashboard/web/src/operator.ts": "export const op = 1;\n",
    "dashboard/web/src/main.tsx": "import './shared';\nimport './operator';\n",
    "mcp/Dockerfile": "FROM scratch\n",
    "mcp/pyproject.toml": '[project]\nname="retcon-mcp"\nversion="0.0.0"\n',
    "mcp/README.md": "# mcp\n",
    "mcp/src/retcon_mcp/__init__.py": "VERSION = '0'\n",
    "mcp/src/retcon_mcp/_internal/__init__.py": "",
    "mcp/src/retcon_mcp/_internal/client.py": "X = 1\n",
    "schema/migrations/0001_retcon_core.sql": "CREATE TABLE R (Id STRING(1)) PRIMARY KEY (Id);\n",
    "infra/terraform/modules/retcon/main.tf": "# stub\n",
    "infra/terraform/modules/retcon-build/main.tf": "# stub\n",
    "infra/terraform/live/build/main.tf": "# stub\n",
    "infra/terraform/live/runtime/main.tf": "# stub\n",
}

# Lightweight symlinked driver invoked via `python3 -S` (no site/pathlib/runpy overhead).
_SHIM_BODY = textwrap.dedent(
    """\
    import fcntl, json, os, sys

    SD = os.environ["HARNESS_STATE_DIR"]
    SF, LF, KF = SD + "/state.json", SD + "/commands.jsonl", SD + "/lock"
    IMGS_R = ("controlplane", "dashboard", "mcp")
    CU = ("conditions","etag","generation","last_modifier","observed_generation","reconciling","terminal_condition","update_time")
    SU = {k: True for k in CU + ("latest_created_revision","latest_ready_revision","traffic_statuses")}
    JU = {k: True for k in CU + ("execution_count","latest_created_execution")}

    def tx(fn):
        with open(KF, "a+") as lf:
            fcntl.flock(lf, fcntl.LOCK_EX)
            with open(SF, encoding="utf-8") as fh:
                st = json.load(fh)
            res = fn(st)
            with open(SF, "w", encoding="utf-8") as fh:
                json.dump(st, fh)
            return res

    def tv(outs, k, d=None):
        e = outs.get(k)
        return e["value"] if isinstance(e, dict) and "value" in e else d

    def rc_obj(addr, mod, rtype, name, old_i, new_i, *, job=False, idx=None):
        u = JU if job else SU
        def wrap(v):
            c = [{"containers": [{"image": v, "env": []}]}]
            return {"template": [{"template": c}] if job else c, **{k: None for k in u}}
        b, a = wrap(old_i), wrap(new_i)
        for k in u:
            b[k] = "old"
        o = {"address": addr, "module_address": mod, "mode": "managed", "type": rtype, "name": name,
             "change": {"actions": ["update"], "before": b, "after": a, "after_unknown": dict(u), "before_sensitive": {}, "after_sensitive": {}}}
        if idx is not None:
            o["index"] = idx
        return o

    def synth(st, root, tfv, *, destroy=False):
        cur = st["outputs"].get(root, {})
        no = json.loads(json.dumps(cur))
        rcs = [{"address": "data.google_project.current", "mode": "data", "type": "google_project", "name": "current",
                "change": {"actions": ["read"], "before": None, "after": None, "after_unknown": {}}}]
        oc, chg = {}, False
        proj = tfv.get("TF_VAR_project_id", "test-proj")
        reg = tfv.get("TF_VAR_region", "europe-west1")
        pfx = tfv.get("TF_VAR_name_prefix", "retcon")
        plan_vars = {}
        for vk, vv in tfv.items():
            short = vk.removeprefix("TF_VAR_")
            if short == "databases":
                try:
                    plan_vars[short] = {"value": json.loads(vv)}
                except ValueError:
                    plan_vars[short] = {"value": vv}
            else:
                plan_vars[short] = {"value": vv}
        if destroy:
            if root == "build":
                if st.get("build_applied"):
                    chg = True
                    rcs.append({"address": "module.build.google_artifact_registry_repository.repo", "mode": "managed",
                                "type": "google_artifact_registry_repository", "name": "repo",
                                "change": {"actions": ["delete"], "before": {"project": proj, "location": reg}, "after": None, "after_unknown": {}}})
                return (2 if chg else 0), {"format_version": "1.2", "variables": plan_vars, "resource_changes": rcs, "output_changes": {}}, {}
            if cur:
                chg = True
                for img in IMGS_R:
                    svc = "coordinator" if img == "controlplane" else img
                    rcs.append({"address": f"module.retcon.google_cloud_run_v2_service.{svc}", "mode": "managed",
                                "type": "google_cloud_run_v2_service", "name": svc,
                                "change": {"actions": ["delete"], "before": {"project": proj, "location": reg, "name": f"{pfx}-{svc}"}, "after": None, "after_unknown": {}}})
            return (2 if chg else 0), {"format_version": "1.2", "variables": plan_vars, "resource_changes": rcs, "output_changes": {}}, {}
        if root == "build":
            if not st.get("build_applied"):
                chg = True
                rcs.append({"address": "module.build.google_artifact_registry_repository.repo", "mode": "managed",
                            "type": "google_artifact_registry_repository", "name": "repo",
                            "change": {"actions": ["create"], "before": None, "after": {"project": proj, "location": reg}, "after_unknown": {}}})
            return (2 if chg else 0), {"format_version": "1.2", "variables": plan_vars, "resource_changes": rcs}, no
        for img in IMGS_R:
            k = img.replace("-", "_") + "_image"
            ov, nv = tv(cur, k), tfv.get("TF_VAR_" + k, tv(cur, k))
            if nv is not None:
                no[k] = {"value": nv}
            if ov != nv:
                chg = True
                svc = "coordinator" if img == "controlplane" else img
                if ov is None:
                    rcs.append({"address": f"module.retcon.google_cloud_run_v2_service.{svc}", "mode": "managed",
                                "type": "google_cloud_run_v2_service", "name": svc,
                                "change": {"actions": ["create"], "before": None, "after": {"project": proj, "location": reg, "name": f"{pfx}-{svc}"}, "after_unknown": {}}})
                elif img == "controlplane":
                    rcs.append(rc_obj("module.retcon.google_cloud_run_v2_service.coordinator", "module.retcon", "google_cloud_run_v2_service", "coordinator", ov, nv))
                    rcs.append(rc_obj('module.retcon.google_cloud_run_v2_job.guard["test-db"]', "module.retcon", "google_cloud_run_v2_job", "guard", ov, nv, job=True, idx="test-db"))
                else:
                    rcs.append(rc_obj(f"module.retcon.google_cloud_run_v2_service.{img}", "module.retcon", "google_cloud_run_v2_service", img, ov, nv))
                oc[k] = {"actions": ["update" if ov is not None else "create"], "before": ov, "after": nv, "after_unknown": False}
            elif ov is not None:
                oc[k] = {"actions": ["no-op"], "before": ov, "after": ov, "after_unknown": False}
        if tfv.get("TF_VAR_schedules_paused") == "true" and cur and tv(cur, "schedules_paused") is not True:
            chg = True
            no["schedules_paused"] = {"value": True}
            rcs.append({"address": "module.retcon.google_cloud_scheduler_job.resume", "mode": "managed",
                        "type": "google_cloud_scheduler_job", "name": "resume",
                        "change": {"actions": ["update"], "before": {"project": proj, "region": reg, "name": f"{pfx}-resume", "paused": False}, "after": {"project": proj, "region": reg, "name": f"{pfx}-resume", "paused": True}, "after_unknown": {}}})
        if "TF_VAR_databases" in tfv:
            no["registry_json"] = {"value": tfv["TF_VAR_databases"]}
        no.setdefault("coordinator_url", {"value": "https://coord.example.test"})
        return (2 if chg else 0), {"format_version": "1.2", "variables": plan_vars, "resource_changes": rcs, "output_changes": oc}, no

    def gcloud(a):
        if a[:3] == ["config", "get-value", "account"]:
            print(tx(lambda s: s.get("active_account", "operator@example.com"))); return 0
        if a[:3] == ["iam", "service-accounts", "describe"]:
            return 0 if tx(lambda s: bool(s.get("service_accounts", {}).get(a[3]))) else 1
        if a[:3] == ["storage", "buckets", "describe"]:
            return 0 if tx(lambda s: bool(s["buckets"].get(a[3].removeprefix("gs://")))) else 1
        if a[:3] == ["storage", "buckets", "create"]:
            tx(lambda s: s["buckets"].__setitem__(a[3].removeprefix("gs://"), True)); return 0
        if a[:3] == ["storage", "buckets", "update"] or a[:4] == ["beta", "services", "identity", "create"]:
            return 0
        if a[:3] == ["artifacts", "repositories", "describe"]:
            return 0 if tx(lambda s: bool(s["ar_repos"].get(a[3]))) else 1
        if a[:2] == ["builds", "submit"]:
            import hashlib
            sdir = a[2]
            subs = next((x.split("=", 1)[1] for x in a if x.startswith("--substitutions=")), "")
            ref = next((p.split("=", 1)[1] for p in subs.split(",") if p.startswith("_IMAGE=")), "")
            base, _, tag = ref.rpartition(":")
            name = base.rsplit("/", 1)[-1]
            def _b(s):
                s["active_builds"] += 1
                s["max_concurrent"] = max(s["max_concurrent"], s["active_builds"])
                files = sorted(os.path.relpath(os.path.join(dp, f), sdir) for dp, _, fs in os.walk(sdir) for f in fs)
                s["submitted"].append({"image": name, "tag": tag, "files": files})
                fail = s["build_failures"].get(name) or s["build_failures"].get("*")
                s["active_builds"] -= 1
                if fail:
                    return int(fail.get("exit_code", 1)), str(fail.get("stderr", "build failed"))
                s["build_counter"] += 1
                h = hashlib.sha256(f"{name}:{s['build_counter']}".encode()).hexdigest()
                s.setdefault("tag_digests", {})[ref] = f"{base}@sha256:{h}"
                return 0, ""
            rc, err = tx(_b)
            if err:
                print(err, file=sys.stderr)
            return rc
        if a[:4] == ["artifacts", "docker", "images", "describe"]:
            fq = tx(lambda s: s.get("tag_digests", {}).get(a[4], ""))
            if not fq:
                return 1
            print(fq.split("@", 1)[1] if any("image_summary.digest" in x and "fully_qualified" not in x for x in a) else fq)
            return 0
        if a[:3] == ["spanner", "databases", "describe"]:
            return 0 if tx(lambda s: bool(s["spanner_dbs"].get(a[3]))) else 1
        if a[:2] == ["storage", "ls"]:
            err = tx(lambda s: s.get("gcs_ls_error", ""))
            if err:
                print(err, file=sys.stderr); return 1
            raw_pat = next(x for x in a[2:] if not x.startswith("-"))
            pat = raw_pat.removesuffix("/**").removesuffix("/*").rstrip("/")
            def _ls(s):
                raw_objs = s.get("gcs_objects", [])
                keys = list(raw_objs.keys()) if isinstance(raw_objs, dict) else list(raw_objs)
                return [o for o in keys if o == pat or o.startswith(pat + "/")]
            objs = tx(_ls)
            if objs:
                for o in sorted(objs):
                    print(o)
                return 0
            print("ERROR: (gcloud.storage.ls) One or more URLs matched no objects.", file=sys.stderr)
            return 1
        if a[:2] == ["storage", "cat"]:
            err = tx(lambda s: s.get("gcs_cat_error", ""))
            if err:
                print(err, file=sys.stderr); return 1
            uri = next(x for x in a[2:] if not x.startswith("-"))
            def _cat(s):
                raw_objs = s.get("gcs_objects", [])
                if isinstance(raw_objs, dict):
                    if uri not in raw_objs:
                        return None
                    val = raw_objs[uri]
                    return val if val is not None else json.dumps({"version": 4, "serial": 2, "outputs": {}, "resources": [{"type": "managed"}]})
                if uri not in raw_objs:
                    return None
                contents = s.get("gcs_object_contents", {})
                return contents.get(uri, json.dumps({"version": 4, "serial": 2, "outputs": {}, "resources": [{"type": "managed"}]}))
            data = tx(_cat)
            if data is None:
                print(f"ERROR: (gcloud.storage.cat) The following URLs matched no objects or files:\\n{uri}", file=sys.stderr)
                return 1
            try:
                sys.stdout.buffer.write(data.encode("utf-8") if isinstance(data, str) else bytes(data))
                sys.stdout.buffer.flush()
            except BrokenPipeError:
                pass
            return 0
        print(f"unexpected gcloud: {a}", file=sys.stderr); return 98

    def terraform(a):
        root, rest = "unknown", list(a)
        if rest and rest[0].startswith("-chdir="):
            chdir = rest.pop(0).split("=", 1)[1]
            if not os.path.isdir(chdir):
                print(f"missing chdir: {chdir}", file=sys.stderr); return 1
            root = os.path.basename(chdir)
        sub = rest[0] if rest else ""
        if sub == "init":
            bkt, pfx = "", ""
            for x in rest[1:]:
                if x.startswith("-backend-config=bucket="):
                    bkt = x.split("=", 2)[2]
                elif x.startswith("-backend-config=prefix="):
                    pfx = x.split("=", 2)[2]
            if bkt or pfx:
                def _init(s):
                    s.setdefault("backends", {})[root] = {"bucket": bkt, "prefix": pfx}
                    if s.get("init_writes_empty_tfstate") and bkt and pfx:
                        obj = f"gs://{bkt}/{pfx}/default.tfstate"
                        stub = json.dumps({"version": 4, "terraform_version": "1.10.5", "serial": 1, "lineage": "00000000-0000-4000-8000-000000000001", "outputs": {}, "resources": [], "check_results": None}, indent=2) + "\\n"
                        raw_objs = s.setdefault("gcs_objects", [])
                        if isinstance(raw_objs, dict):
                            raw_objs.setdefault(obj, stub)
                        elif obj not in raw_objs:
                            raw_objs.append(obj)
                            s.setdefault("gcs_object_contents", {})[obj] = stub
                tx(_init)
            return 0
        if sub == "state" and rest[1:] == ["list"]:
            def _sl(s):
                explicit = s.get("state_resources", {})
                if root in explicit:
                    return list(explicit[root])
                return ["module.retcon.google_cloud_run_v2_service.coordinator"] if s["outputs"].get(root) else []
            for item in tx(_sl):
                print(item)
            return 0
        if sub == "output":
            outs = tx(lambda s: s["outputs"].get(root, {}))
            if "-raw" in rest:
                k = rest[rest.index("-raw") + 1]
                if k in outs:
                    print(outs[k]["value"]); return 0
                return 1
            print(json.dumps(outs)); return 0
        if sub == "plan":
            pf = next((x.split("=", 1)[1] for x in rest if x.startswith("-out=")), None)
            is_destroy = "-destroy" in rest
            tfv = {k: v for k, v in os.environ.items() if k.startswith("TF_VAR_")}
            def _p(s):
                q = s["plan_queue"].get(root)
                rc, pj, no = synth(s, root, tfv, destroy=is_destroy)
                if q:
                    sp = q.pop(0)
                    return int(sp.get("exit_code", 2)), sp.get("plan_json", pj), sp.get("new_outputs", no), sp.get("stderr", "")
                return rc, pj, no, ""
            rc, pj, no, err = tx(_p)
            if err:
                print(err, file=sys.stderr)
            if pf:
                with open(pf, "w", encoding="utf-8") as fh:
                    json.dump({"plan_json": pj, "new_outputs": no}, fh)
            return rc if "-detailed-exitcode" in rest else (0 if rc in (0, 2) else rc)
        if sub == "show":
            with open(rest[-1], encoding="utf-8") as fh:
                print(json.dumps(json.load(fh)["plan_json"]))
            return 0
        if sub == "apply":
            rc = tx(lambda s: int(s["apply_exit_queue"][root].pop(0)) if s["apply_exit_queue"].get(root) else 0)
            if rc:
                print(f"apply failed for {root}", file=sys.stderr); return rc
            cand = rest[-1] if rest and not rest[-1].startswith("-") and rest[-1] != "apply" else None
            tfv = {k: v for k, v in os.environ.items() if k.startswith("TF_VAR_")}
            def _a(s):
                if cand and os.path.isfile(cand):
                    with open(cand, encoding="utf-8") as fh:
                        no = json.load(fh)["new_outputs"]
                else:
                    _, _, no = synth(s, root, tfv)
                if root == "build":
                    s["build_applied"] = True
                else:
                    s["outputs"][root] = no
                bk = s.get("backends", {}).get(root)
                if bk and bk.get("bucket") and bk.get("prefix"):
                    obj = f"gs://{bk['bucket']}/{bk['prefix']}/default.tfstate"
                    nonempty = json.dumps({"version": 4, "serial": 2, "outputs": {}, "resources": [{"type": "managed"}]})
                    objs = s.setdefault("gcs_objects", [])
                    if isinstance(objs, dict):
                        objs[obj] = nonempty
                    else:
                        if obj not in objs:
                            objs.append(obj)
                        s.setdefault("gcs_object_contents", {})[obj] = nonempty
            tx(_a); return 0
        if sub == "destroy":
            def _d(s):
                if root == "build":
                    s["build_applied"] = False
                else:
                    s["outputs"][root] = {}
            tx(_d); return 0
        print(f"unexpected terraform: {a}", file=sys.stderr); return 98

    def go_cmd(a):
        if a[:3] == ["run", "./cmd/retcon", "registry"]:
            cfg = a[a.index("-f") + 1] if "-f" in a else ""
            if not cfg or not os.path.isfile(cfg):
                print(f"missing config: {cfg}", file=sys.stderr); return 1
            sp = tx(lambda s: s["registry_queue"].pop(0) if s["registry_queue"] else {"exit_code": 0, "stdout": '[{"id":"test-db","project":"test-proj","instance":"test-inst","database":"test-db"}]'})
            if sp.get("stderr"):
                print(sp["stderr"], file=sys.stderr)
            if sp.get("exit_code", 0) == 0:
                print(sp["stdout"])
            return int(sp.get("exit_code", 0))
        if a[:3] == ["run", "./cmd/migrate", "drop"]:
            db = os.environ.get("RETCON_DATABASE", "")
            tx(lambda s: s["spanner_dbs"].pop(db, None))
            return 0
        print(f"unexpected go: {a}", file=sys.stderr); return 98

    tool, args = os.path.basename(sys.argv[0]), sys.argv[1:]
    def _log(s):
        s["seq"] += 1
        with open(LF, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({"seq": s["seq"], "tool": tool, "args": args, "cwd": os.getcwd(),
                                 "tf_data_dir": os.environ.get("TF_DATA_DIR", ""),
                                 "cloudsdk_project": os.environ.get("CLOUDSDK_CORE_PROJECT", ""),
                                 "tf_vars": {k: v for k, v in os.environ.items() if k.startswith("TF_VAR_")}}) + "\\n")
    tx(_log)
    fn = {"gcloud": gcloud, "terraform": terraform, "go": go_cmd}.get(tool)
    if not fn:
        print(f"forbidden tool: {tool}", file=sys.stderr); sys.exit(99)
    sys.exit(fn(args))
    """
)


def _digest(image: str, ch: str = "a") -> str:
    return f"{REGISTRY}/{image}@sha256:{ch * 64}"


def _load_mod(name: str, path: Path) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _is_sensitive_rel(rel: str) -> bool:
    parts = rel.split("/")
    name = parts[-1]
    return (
        any(
            p in (".git", ".retcon", ".venv", "__pycache__", ".terraform", "node_modules")
            for p in parts
        )
        or name in (".env", "retcon.yaml", ".terraform.lock.hcl")
        or name.startswith(".env.")
        or name.endswith((".tfvars", ".tfvars.json", ".pem", ".key", ".p12", ".pfx", ".pyc"))
        or ".tfstate" in name
    )


@pytest.fixture(scope="module")
def plan_mod() -> Any:
    return _load_mod("retcon_deploy_plan_t", INFRA_DIR / "deploy_plan.py")


@pytest.fixture(scope="module")
def repo_template(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Materialize one git-initialized minimal platform fixture from allowlisted files."""
    tpl = tmp_path_factory.mktemp("deploy-repo-tpl")
    for rel in ALLOWLIST_COPY:
        assert not _is_sensitive_rel(rel), rel
        src = REPO_ROOT / rel
        assert src.is_file(), f"missing allowlisted file {rel}"
        dst = tpl / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
    for rel, content in SYNTHETIC_FILES.items():
        dst = tpl / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_text(content, encoding="utf-8")
    git_env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_CONFIG_NOSYSTEM": "1",
        "HOME": str(tpl),
    }
    for cmd in (
        ["git", "init", "-q"],
        ["git", "config", "user.email", "test@example.com"],
        ["git", "config", "user.name", "Retcon Test"],
        ["git", "add", "-A"],
        ["git", "commit", "-qm", "fixture"],
    ):
        subprocess.run(cmd, cwd=tpl, env=git_env, check=True)
    return tpl


class DeployHarness:
    """Isolated platform wrapper environment with strict symlinked recording shims."""

    def __init__(self, tmp_path: Path, template: Path, *, repo_name: str = "repo") -> None:
        self.root = tmp_path
        self.repo = tmp_path / repo_name
        shutil.copytree(template, self.repo, symlinks=False)
        self.bin_dir, self.state_dir = tmp_path / "bin", tmp_path / "state"
        self.home, self.tmp, self.caller = (
            tmp_path / "home",
            tmp_path / "tmp",
            tmp_path / "caller/sub",
        )
        for d in (self.bin_dir, self.state_dir, self.home, self.tmp, self.caller):
            d.mkdir(parents=True)

        py = shutil.which("python3") or sys.executable
        shebang = f"#!{py} -S\n" if " " not in py else f"#!{py}\n"
        driver = self.bin_dir / "_driver.py"
        driver.write_text(shebang + _SHIM_BODY, encoding="utf-8")
        driver.chmod(0o755)
        for tool in ("gcloud", "terraform", "go", "uv", "gsutil", "curl", "wget"):
            (self.bin_dir / tool).symlink_to(driver)

        self.state_file = self.state_dir / "state.json"
        self.log_file = self.state_dir / "commands.jsonl"
        self._cursor = 0
        self.write_state(
            {
                "seq": 0,
                "active_account": "operator@example.com",
                "buckets": {},
                "ar_repos": {},
                "service_accounts": {},
                "spanner_dbs": {},
                "outputs": {"runtime": {}},
                "plan_queue": {},
                "apply_exit_queue": {},
                "build_failures": {},
                "registry_queue": [],
                "build_applied": False,
                "build_counter": 0,
                "active_builds": 0,
                "max_concurrent": 0,
                "submitted": [],
            }
        )

    def read_state(self) -> dict[str, Any]:
        return json.loads(self.state_file.read_text(encoding="utf-8"))

    def write_state(self, state: dict[str, Any]) -> None:
        self.state_file.write_text(json.dumps(state), encoding="utf-8")

    def update(self, **kw: Any) -> None:
        st = self.read_state()
        st.update(kw)
        self.write_state(st)

    def _base_env(self) -> dict[str, str]:
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith(FORBIDDEN_ENV) and k not in ("HOME", "TMPDIR")
        }
        sys_dirs = list(
            dict.fromkeys(
                str(Path(p).parent) for t in ("bash", "python3", "git") if (p := shutil.which(t))
            )
        )
        env.update(
            {
                "PATH": os.pathsep.join([str(self.bin_dir), *sys_dirs]),
                "HOME": str(self.home),
                "TMPDIR": str(self.tmp),
                "CLOUDSDK_CONFIG": str(self.root / "gcloud-cfg"),
                "CLOUDSDK_CORE_DISABLE_PROMPTS": "1",
                "XDG_CONFIG_HOME": str(self.root / "xdg-cfg"),
                "XDG_CACHE_HOME": str(self.root / "xdg-cache"),
                "GIT_CONFIG_GLOBAL": "/dev/null",
                "GIT_CONFIG_NOSYSTEM": "1",
                "PYTHONDONTWRITEBYTECODE": "1",
                "LANG": "C.UTF-8",
                "LC_ALL": "C.UTF-8",
                "HARNESS_STATE_DIR": str(self.state_dir),
            }
        )
        return env

    def run(
        self, script: str, *args: str, env: dict[str, str] | None = None, cwd: Path | None = None
    ) -> tuple[subprocess.CompletedProcess[str], list[dict[str, Any]]]:
        full_env = self._base_env()
        if env:
            full_env.update(env)
        proc = subprocess.run(
            [str(self.repo / script), *args],
            cwd=cwd or self.repo,
            env=full_env,
            capture_output=True,
            text=True,
            check=False,
        )
        lines = (
            self.log_file.read_text(encoding="utf-8").splitlines() if self.log_file.exists() else []
        )
        cmds = [json.loads(ln) for ln in lines[self._cursor :] if ln]
        self._cursor = len(lines)
        return proc, cmds

    def state_dir_repo(self) -> Path:
        return self.repo / ".retcon" / "deploy-state"

    def baselines(self, stack: str) -> list[Path]:
        d = self.state_dir_repo()
        return sorted(d.glob(f"{stack}-*.json")) if d.is_dir() else []

    def edit(self, rel: str, suffix: str) -> str:
        p = self.repo / rel
        orig = p.read_text(encoding="utf-8")
        p.write_text(orig + suffix, encoding="utf-8")
        return orig


@pytest.fixture
def harness(tmp_path: Path, repo_template: Path) -> DeployHarness:
    return DeployHarness(tmp_path, repo_template)


def _rt_env(**extra: str) -> dict[str, str]:
    return {
        "RETCON_SPANNER_PROJECT": PROJECT,
        "RETCON_SPANNER_INSTANCE": INSTANCE,
        "RETCON_DATABASE": RUNTIME_DB,
        "RETCON_REGION": REGION,
        "RETCON_AR_REPO": AR_REPO,
        "RETCON_INVOKER_EMAIL": "op@example.com",
        **extra,
    }


def _img_env(ch: str = "a") -> dict[str, str]:
    return {IMG_ENV[i]: _digest(i, ch) for i in RUNTIME_IMAGES}


def _rt_outs(ch: str = "a") -> dict[str, Any]:
    return {IMG_KEY[i]: {"value": _digest(i, ch)} for i in RUNTIME_IMAGES} | {
        "coordinator_url": {"value": "https://coord.example.test"}
    }


def _tf_chdir(cmd: dict[str, Any]) -> str:
    a = cmd["args"]
    return a[0].split("=", 1)[1] if a and a[0].startswith("-chdir=") else ""


def _tf(cmds: list[dict[str, Any]], sub: str, root: str | None = None) -> list[dict[str, Any]]:
    out = []
    for c in cmds:
        if c["tool"] != "terraform":
            continue
        a = c["args"]
        r = os.path.basename(a[0].split("=", 1)[1]) if a and a[0].startswith("-chdir=") else ""
        rest = a[1:] if a and a[0].startswith("-chdir=") else a
        if rest and rest[0] == sub and (root is None or r == root):
            out.append(c)
    return out


def _builds(cmds: list[dict[str, Any]]) -> list[str]:
    names = []
    for c in cmds:
        if c["tool"] == "gcloud" and c["args"][:2] == ["builds", "submit"]:
            subs = next(x.split("=", 1)[1] for x in c["args"] if x.startswith("--substitutions="))
            ref = next(p.split("=", 1)[1] for p in subs.split(",") if p.startswith("_IMAGE="))
            names.append(ref.rpartition(":")[0].rsplit("/", 1)[-1])
    return sorted(names)


def _assert_no_mutations(
    cmds: list[dict[str, Any]], *, allow_placeholder_destroy: bool = False
) -> None:
    for c in cmds:
        t, a = c["tool"], c["args"]
        assert t not in ("gsutil", "curl", "wget", "uv"), t
        if t == "terraform":
            rest = a[1:] if a and a[0].startswith("-chdir=") else a
            assert rest[0] not in ("apply", "destroy"), a
            assert not any(x.startswith("-target") for x in a), a
            if not allow_placeholder_destroy:
                assert "placeholder" not in c["tf_vars"].values(), c["tf_vars"]
        if t == "gcloud":
            assert a[:3] not in (
                ["storage", "buckets", "create"],
                ["storage", "buckets", "update"],
                ["run", "services", "update"],
                ["spanner", "databases", "delete"],
            ), a
            assert a[:2] != ["builds", "submit"], a
            assert a[:4] != ["beta", "services", "identity", "create"], a
        if t == "go":
            assert a[:3] not in (
                ["run", "./cmd/retcon", "apply"],
                ["run", "./cmd/migrate", "drop"],
            ), a


def test_i12_standalone_runtime_without_demo_tree(tmp_path: Path, repo_template: Path) -> None:
    """I12 (preview) + workflow: runtime works standalone; no external stack root is read."""
    h = DeployHarness(tmp_path, repo_template)
    assert not (h.repo / "external-workload").exists()
    # Lingering unrelated Terraform dir (even with a broken symlink) must never be read or touched.
    stale_dir = h.repo / "infra/terraform/live/unrelated-stack"
    (stale_dir / ".terraform").mkdir(parents=True)
    os.symlink("/nonexistent", stale_dir / "stale.tf")

    def _assert_only_platform_roots(cmds: list[dict[str, Any]]) -> None:
        for c in cmds:
            if c["tool"] == "terraform":
                assert _tf_chdir(c) in {
                    str(h.repo / "infra/terraform/live/build"),
                    str(h.repo / "infra/terraform/live/runtime"),
                }, c["args"]
            assert not any("external-workload" in a or "unrelated-stack" in a for a in c["args"]), (
                c["args"]
            )

    # Read-only --plan-only preview (default and explicit --config).
    h.update(buckets={BUCKET: True}, outputs={"runtime": _rt_outs("a")})
    proc, cmds = h.run("infra/deploy.sh", "--plan-only", env=_rt_env())
    assert proc.returncode == 0, proc.stderr
    _assert_no_mutations(cmds)
    _assert_only_platform_roots(cmds)

    cfg = h.caller / "runtime.yaml"
    cfg.write_text("apiVersion: retcon.dev/v1\ndatabases: []\n", encoding="utf-8")
    proc, cmds = h.run(
        "infra/deploy.sh", "--plan-only", "--config", "runtime.yaml", env=_rt_env(), cwd=h.caller
    )
    assert proc.returncode == 0, proc.stderr
    _assert_no_mutations(cmds)
    _assert_only_platform_roots(cmds)

    # Full deploy builds only the 3 runtime images and applies build + runtime roots.
    h.update(buckets={}, outputs={"runtime": {}}, build_applied=False)
    proc, cmds = h.run("infra/deploy.sh", env=_rt_env())
    assert proc.returncode == 0, proc.stderr
    assert _builds(cmds) == list(RUNTIME_IMAGES)
    assert len(_tf(cmds, "apply", "build")) == 1 and len(_tf(cmds, "apply", "runtime")) == 1
    assert h.baselines("runtime")
    _assert_only_platform_roots(cmds)

    # Repeat --incremental is a no-op; editing mcp rebuilds only mcp.
    proc, cmds = h.run("infra/deploy.sh", "--incremental", env=_rt_env())
    assert proc.returncode == 0 and _builds(cmds) == [] and _tf(cmds, "apply") == []
    _assert_only_platform_roots(cmds)

    h.edit("mcp/src/retcon_mcp/_internal/client.py", "X = 9\n")
    proc, cmds = h.run("infra/deploy.sh", "--incremental", env=_rt_env())
    assert proc.returncode == 0 and _builds(cmds) == ["mcp"]
    assert len(_tf(cmds, "apply", "runtime")) == 1
    _assert_only_platform_roots(cmds)

    # Teardown works without an external workload tree.
    proc, cmds = h.run("infra/teardown.sh", "--yes", "--runtime-only", env=_rt_env())
    assert proc.returncode == 0, proc.stderr
    assert len(_tf(cmds, "destroy", "runtime")) == 1 and _tf(cmds, "destroy", "build") == []
    _assert_only_platform_roots(cmds)


def test_i12_runtime_ownership_and_saved_plan_teardown(
    harness: DeployHarness, plan_mod: Any
) -> None:
    """I12 (preview) + workflow: positive ownership verification & saved-plan isolated teardown."""
    build_bucket = f"{PROJECT}-retcon-build-sources"
    build_sa = f"retcon-build@{PROJECT}.iam.gserviceaccount.com"
    harness.update(
        buckets={BUCKET: True, build_bucket: True},
        ar_repos={AR_REPO: True},
        service_accounts={build_sa: True},
        spanner_dbs={"m14r-db": True, "foreign-db": True},
    )
    iso_prefix = "retcon/runs/m14r/runtime"
    iso_env = _rt_env(
        RETCON_TFSTATE_PREFIX=iso_prefix,
        RETCON_NAME_PREFIX="m14r",
        RETCON_DATABASE="m14r-db",
        RETCON_DEPLOY_STATE_DIR="own state",
        **_img_env("a"),
    )
    own_dir = harness.caller / "own state" / "ownership"

    # --plan-only with missing ownership record stays read-only and never creates ownership dir (I12).
    proc, cmds = harness.run("infra/deploy.sh", "--plan-only", env=iso_env, cwd=harness.caller)
    assert proc.returncode == 0, proc.stderr
    _assert_no_mutations(cmds)
    assert not own_dir.exists()

    # --reserve-ownership rejects pre-existing GCS state object and GCS ls error with zero mutations.
    harness.update(gcs_objects=[f"gs://{BUCKET}/{iso_prefix}/default.tfstate"])
    proc, cmds = harness.run(
        "infra/deploy.sh", "--reserve-ownership", "--skip-build", env=iso_env, cwd=harness.caller
    )
    assert proc.returncode != 0
    _assert_no_mutations(cmds)
    assert not own_dir.exists()

    harness.update(gcs_objects=[], gcs_ls_error="ERROR: PERMISSION_DENIED")
    proc, cmds = harness.run(
        "infra/deploy.sh", "--reserve-ownership", "--skip-build", env=iso_env, cwd=harness.caller
    )
    assert proc.returncode != 0
    _assert_no_mutations(cmds)
    assert not own_dir.exists()
    harness.update(gcs_ls_error="")

    # Missing ownership record blocks isolated pause, destroy, and delete-database with zero mutations.
    for args, extra in (
        (("--pause",), {}),
        (("--yes", "--runtime-only"), {}),
        (("--yes", "--runtime-only", "--delete-database"), {"RETCON_DATABASE": "foreign-db"}),
    ):
        proc, cmds = harness.run(
            "infra/teardown.sh", *args, env={**iso_env, **extra}, cwd=harness.caller
        )
        assert proc.returncode != 0, (args, extra)
        _assert_no_mutations(cmds, allow_placeholder_destroy=True)
    assert harness.read_state()["spanner_dbs"]["foreign-db"] is True

    # Corrupt and symlink ownership files via RETCON_OWNERSHIP_FILE (relative to caller cwd) are rejected even on --plan-only.
    rel_own = "custom own/rec.json"
    abs_own = harness.caller / rel_own
    abs_own.parent.mkdir(parents=True)
    abs_own.write_text("{not-json\n", encoding="utf-8")
    proc, cmds = harness.run(
        "infra/deploy.sh",
        "--plan-only",
        env={**iso_env, "RETCON_OWNERSHIP_FILE": rel_own},
        cwd=harness.caller,
    )
    assert proc.returncode != 0
    _assert_no_mutations(cmds)
    abs_own.unlink()
    abs_own.symlink_to("/etc/hosts")
    proc, cmds = harness.run(
        "infra/deploy.sh",
        "--plan-only",
        env={**iso_env, "RETCON_OWNERSHIP_FILE": rel_own},
        cwd=harness.caller,
    )
    assert proc.returncode != 0
    _assert_no_mutations(cmds)
    abs_own.unlink()

    # Conflicting TF_VAR_* overrides are rejected before any mutation.
    for bad_tfv in (
        {"TF_VAR_project_id": "other-proj"},
        {"TF_VAR_region": "us-central1"},
        {"TF_VAR_name_prefix": "other"},
        {
            "TF_VAR_databases": json.dumps(
                [
                    {
                        "id": "foreign-db",
                        "project": PROJECT,
                        "instance": INSTANCE,
                        "database": "foreign-db",
                    }
                ]
            )
        },
    ):
        proc, cmds = harness.run(
            "infra/deploy.sh",
            "--reserve-ownership",
            "--skip-build",
            env={**iso_env, **bad_tfv},
            cwd=harness.caller,
        )
        assert proc.returncode == 2, (bad_tfv, proc.stderr)
        _assert_no_mutations(cmds)

    # Reserve and deploy using explicit RETCON_OWNERSHIP_FILE relative to caller cwd.
    proc, cmds = harness.run(
        "infra/deploy.sh",
        "--reserve-ownership",
        "--skip-build",
        env=iso_env,
        cwd=harness.caller,
    )
    assert proc.returncode == 0, proc.stderr
    own_files = sorted(own_dir.glob("runtime-*.json"))
    assert len(own_files) == 1
    own_file = own_files[0]
    assert json.loads(own_file.read_text(encoding="utf-8"))["status"] == "active"

    # Sibling collisions (child prefix, parent prefix, same name_prefix, same DB) fail closed.
    for label, col_env in (
        (
            "child-prefix",
            {
                **iso_env,
                "RETCON_TFSTATE_PREFIX": f"{iso_prefix}/nested",
                "RETCON_NAME_PREFIX": "m14r2",
                "RETCON_DATABASE": "m14r2-db",
            },
        ),
        (
            "same-name",
            {
                **iso_env,
                "RETCON_TFSTATE_PREFIX": "retcon/runs/m14r2/runtime",
                "RETCON_NAME_PREFIX": "m14r",
                "RETCON_DATABASE": "m14r2-db",
            },
        ),
        (
            "same-db",
            {
                **iso_env,
                "RETCON_TFSTATE_PREFIX": "retcon/runs/m14r3/runtime",
                "RETCON_NAME_PREFIX": "m14r3",
                "RETCON_DATABASE": "m14r-db",
            },
        ),
    ):
        proc, cmds = harness.run(
            "infra/deploy.sh",
            "--reserve-ownership",
            "--skip-build",
            env=col_env,
            cwd=harness.caller,
        )
        assert proc.returncode != 0, (label, proc.stderr)
        _assert_no_mutations(cmds)

    # Isolated teardown --pause --plan-only is strictly read-only (I12).
    proc, cmds = harness.run(
        "infra/teardown.sh", "--pause", "--plan-only", env=iso_env, cwd=harness.caller
    )
    assert proc.returncode == 0, proc.stderr
    _assert_no_mutations(cmds)
    assert _tf(cmds, "plan", "runtime") and _tf(cmds, "show", "runtime")
    assert json.loads(own_file.read_text(encoding="utf-8"))["status"] == "active"

    # Isolated teardown --pause rejects plan updating a disallowed resource type.
    bad_pause_plan = {
        "format_version": "1.2",
        "resource_changes": [
            {
                "address": "module.retcon.google_cloud_run_v2_service.coordinator",
                "mode": "managed",
                "type": "google_cloud_run_v2_service",
                "name": "coordinator",
                "change": {
                    "actions": ["update"],
                    "before": {"project": PROJECT, "location": REGION, "name": "m14r-coordinator"},
                    "after": {"project": PROJECT, "location": REGION, "name": "m14r-coordinator"},
                    "after_unknown": {},
                },
            }
        ],
    }
    harness.update(plan_queue={"runtime": [{"exit_code": 2, "plan_json": bad_pause_plan}]})
    proc, cmds = harness.run("infra/teardown.sh", "--pause", env=iso_env, cwd=harness.caller)
    assert proc.returncode != 0
    _assert_no_mutations(cmds)

    # Isolated teardown --pause succeeds via saved plan.
    proc, cmds = harness.run("infra/teardown.sh", "--pause", env=iso_env, cwd=harness.caller)
    assert proc.returncode == 0, proc.stderr
    assert _tf(cmds, "plan", "runtime") and _tf(cmds, "show", "runtime")
    assert len(_tf(cmds, "apply", "runtime")) == 1

    # Isolated teardown --runtime-only --plan-only is strictly read-only (I12).
    proc, cmds = harness.run(
        "infra/teardown.sh", "--runtime-only", "--plan-only", env=iso_env, cwd=harness.caller
    )
    assert proc.returncode == 0, proc.stderr
    _assert_no_mutations(cmds)
    assert "-destroy" in _tf(cmds, "plan", "runtime")[0]["args"]
    assert json.loads(own_file.read_text(encoding="utf-8"))["status"] == "active"

    # Foreign database target in --delete-database is rejected before any TF mutation.
    proc, cmds = harness.run(
        "infra/teardown.sh",
        "--yes",
        "--runtime-only",
        "--delete-database",
        env={**iso_env, "RETCON_DATABASE": "foreign-db"},
        cwd=harness.caller,
    )
    assert proc.returncode != 0
    _assert_no_mutations(cmds, allow_placeholder_destroy=True)
    assert harness.read_state()["spanner_dbs"]["foreign-db"] is True

    # Destroy plan touching forbidden/foreign resources is rejected with zero mutations.
    for addr, rtype, before in (
        (
            "module.build.google_artifact_registry_repository.repo",
            "google_artifact_registry_repository",
            {"project": PROJECT},
        ),
        (
            "google_spanner_database.foreign",
            "google_spanner_database",
            {"project": PROJECT, "name": "foreign-db"},
        ),
        (
            "module.retcon.google_cloud_run_v2_service.mcp",
            "google_cloud_run_v2_service",
            {"project": PROJECT, "location": REGION, "name": "other-mcp"},
        ),
    ):
        bad_destroy = {
            "format_version": "1.2",
            "resource_changes": [
                {
                    "address": addr,
                    "mode": "managed",
                    "type": rtype,
                    "name": "x",
                    "change": {
                        "actions": ["delete"],
                        "before": before,
                        "after": None,
                        "after_unknown": {},
                    },
                }
            ],
        }
        harness.update(plan_queue={"runtime": [{"exit_code": 2, "plan_json": bad_destroy}]})
        proc, cmds = harness.run(
            "infra/teardown.sh", "--yes", "--runtime-only", env=iso_env, cwd=harness.caller
        )
        assert proc.returncode != 0, addr
        _assert_no_mutations(cmds)

    # ownership release refuses active status.
    rc_rel = plan_mod.main(
        [
            "ownership",
            "release",
            "--state-dir",
            str(harness.caller / "own state"),
            "--stack",
            "runtime",
            "--bucket",
            BUCKET,
            "--state-prefix",
            iso_prefix,
        ]
    )
    assert rc_rel != 0 and own_file.is_file()

    # Destroy + --delete-database for owned DB succeeds via saved plan, keeps status=destroying.
    proc, cmds = harness.run(
        "infra/teardown.sh",
        "--yes",
        "--runtime-only",
        "--delete-database",
        env=iso_env,
        cwd=harness.caller,
    )
    assert proc.returncode == 0, proc.stderr
    assert _tf(cmds, "destroy") == []
    assert len(_tf(cmds, "apply", "runtime")) == 1
    assert any(
        c["tool"] == "go" and c["args"][:3] == ["run", "./cmd/migrate", "drop"] for c in cmds
    )
    assert "m14r-db" not in harness.read_state()["spanner_dbs"]
    assert harness.read_state()["spanner_dbs"]["foreign-db"] is True
    assert json.loads(own_file.read_text(encoding="utf-8"))["status"] == "destroying"

    # Retry on empty destroy plan still allows --delete-database when status=destroying.
    harness.update(spanner_dbs={"m14r-db": True, "foreign-db": True})
    proc, cmds = harness.run(
        "infra/teardown.sh",
        "--yes",
        "--runtime-only",
        "--delete-database",
        env=iso_env,
        cwd=harness.caller,
    )
    assert proc.returncode == 0, proc.stderr
    assert "m14r-db" not in harness.read_state()["spanner_dbs"]

    # ownership release succeeds on destroying and removes record.
    rc_rel = plan_mod.main(
        [
            "ownership",
            "release",
            "--state-dir",
            str(harness.caller / "own state"),
            "--stack",
            "runtime",
            "--bucket",
            BUCKET,
            "--state-prefix",
            iso_prefix,
        ]
    )
    assert rc_rel == 0 and not own_file.exists()

    # Caller-supplied RETCON_OWNERSHIP_FILE in an existing 0755 dir preserves parent mode (0600 file).
    abs_own.parent.chmod(0o755)
    harness.update(
        outputs={"runtime": {}},
        gcs_objects=[],
        spanner_dbs={"m14r-custom-db": True},
    )
    custom_env = {
        **iso_env,
        "RETCON_TFSTATE_PREFIX": "retcon/runs/m14r-c/runtime",
        "RETCON_NAME_PREFIX": "m14r-c",
        "RETCON_DATABASE": "m14r-custom-db",
        "RETCON_OWNERSHIP_FILE": rel_own,
    }
    proc, cmds = harness.run(
        "infra/deploy.sh", "--reserve-ownership", "--skip-build", env=custom_env, cwd=harness.caller
    )
    assert proc.returncode == 0, proc.stderr
    assert stat.S_IMODE(abs_own.parent.stat().st_mode) == 0o755
    assert abs_own.is_file() and stat.S_IMODE(abs_own.stat().st_mode) == 0o600
