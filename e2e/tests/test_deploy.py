"""Offline command-recording wrapper tests for platform deployment orchestration (MI.6, M14.2).

Covers ``infra/deploy.sh``, ``infra/teardown.sh``, ``infra/deploy-common.sh``,
and ``infra/deploy_plan.py`` using a strict-allowlist minimal platform-only
synthetic repository fixture in ``tmp_path`` (never copying external workloads,
arbitrary untracked files, or sensitive files) and ``PATH``-prepended recording
shims for ``gcloud``, ``terraform``, ``go``, and ``uv`` (plus fail-closed stubs
for ``gsutil``, ``curl``, and ``wget``). Real cloud/Retcon/Terraform environment
variables are stripped and ``HOME`` / ``CLOUDSDK_CONFIG`` / ``XDG_CONFIG_HOME``
are isolated. Never accesses real cloud resources, credentials, or a Spanner emulator.

Invariant coverage:
- **I12**: ``test_i12_*`` verify read-only ``--plan-only`` previews mutate nothing.
- **I13**: ``test_i13_*`` verify CSV principal/email normalization and caller binding
  validation/forwarding (``RETCON_MCP_AGENT_BINDINGS``).
- All ``test_workflow_*`` functions are pure workflow tests (no core invariant).
"""

from __future__ import annotations

import contextlib
import copy
import importlib.util
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import textwrap
from concurrent.futures import ThreadPoolExecutor
from io import StringIO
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

_COMMON_U = (
    "conditions",
    "etag",
    "generation",
    "last_modifier",
    "observed_generation",
    "reconciling",
    "terminal_condition",
    "update_time",
)
SVC_U = _COMMON_U + ("latest_created_revision", "latest_ready_revision", "traffic_statuses")
JOB_U = _COMMON_U + ("execution_count", "latest_created_execution")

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
                    if img == "mcp" and tfv.get("TF_VAR_smoke_fixtures") == "true":
                        rcs.append(rc_obj("google_cloud_run_v2_service.mcp_b[0]", "", "google_cloud_run_v2_service", "mcp_b", ov, nv, idx=0))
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
        if tfv.get("TF_VAR_smoke_fixtures") == "true":
            no["smoke_agent_email"] = {"value": f"{pfx}-smoke-agent@{proj}.iam.gserviceaccount.com"}
            no["mcp_url_b"] = {"value": "https://mcp-b.example.test"}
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


def _rc(
    addr: str,
    mod: str,
    rtype: str,
    name: str,
    old_i: str,
    new_i: str,
    *,
    job: bool = False,
    idx: str | int | None = None,
    actions: list[str] | None = None,
) -> dict[str, Any]:
    ukeys = JOB_U if job else SVC_U
    c = lambda v: [{"containers": [{"image": v, "env": [{"name": "A", "value": "1"}]}]}]
    before: dict[str, Any] = {
        "template": [{"template": c(old_i)}] if job else c(old_i),
        "scaling_flag": 0,
        **{k: "old" for k in ukeys},
    }
    after: dict[str, Any] = {
        "template": [{"template": c(new_i)}] if job else c(new_i),
        "scaling_flag": 0,
        **{k: None for k in ukeys},
    }
    obj: dict[str, Any] = {
        "address": addr,
        "module_address": mod,
        "mode": "managed",
        "type": rtype,
        "name": name,
        "change": {
            "actions": actions or ["update"],
            "before": before,
            "after": after,
            "after_unknown": {k: True for k in ukeys},
            "before_sensitive": {},
            "after_sensitive": {},
        },
    }
    if idx is not None:
        obj["index"] = idx
    return obj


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
def inputs_mod() -> Any:
    return _load_mod("retcon_deploy_inputs_t", INFRA_DIR / "deploy_inputs.py")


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

    def restore(self, rel: str, orig: str) -> None:
        (self.repo / rel).write_text(orig, encoding="utf-8")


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


def _del_plan(addr: str, *, actions: list[str] | None = None) -> dict[str, Any]:
    return {
        "exit_code": 2,
        "plan_json": {
            "format_version": "1.2",
            "resource_changes": [
                {
                    "address": addr,
                    "mode": "managed",
                    "type": "google_cloud_run_v2_service",
                    "name": "x",
                    "change": {"actions": actions or ["delete", "create"], "replace_paths": []},
                }
            ],
        },
    }


def _seed_runtime_baseline(
    h: DeployHarness, inputs_mod: Any, work_dir: Path, ch: str = "a"
) -> Path:
    """Write a verified runtime baseline in-process matching default ``_rt_env()``."""
    settings = {
        "project": PROJECT,
        "region": REGION,
        "name_prefix": "retcon",
        "ar_repo": AR_REPO,
        "build_bucket": f"{PROJECT}-retcon-build-sources",
        "mcp_database_id": "",
        "mcp_database_id_b": "",
        "mcp_agent_bindings": "{}",
        "databases": json.dumps(
            [{"id": RUNTIME_DB, "project": PROJECT, "instance": INSTANCE, "database": RUNTIME_DB}]
        ),
        "coordinator_invokers": '["user:op@example.com"]',
        "dashboard_iap_members": '["user:op@example.com"]',
        "smoke_fixtures": "false",
        "schedules_paused": "false",
        "has_config": "false",
    }
    work_dir.mkdir(parents=True, exist_ok=True)
    sf, of, ef, df, ff = (work_dir / n for n in ("s.json", "o.json", "e.json", "d.json", "f.json"))
    sf.write_text(json.dumps(settings), encoding="utf-8")
    of.write_text(json.dumps(_rt_outs(ch)), encoding="utf-8")
    scope = [
        "--stack",
        "runtime",
        "--backend",
        f"gs://{BUCKET}/retcon/runtime",
        "--project",
        PROJECT,
        "--region",
        REGION,
        "--repository",
        AR_REPO,
        "--state-dir",
        str(h.state_dir_repo()),
        "--repo-root",
        str(h.repo),
    ]
    buf = StringIO()
    with contextlib.redirect_stdout(buf):
        assert (
            inputs_mod.main(
                ["evaluate", *scope, "--live-outputs-file", str(of), "--settings-file", str(sf)]
            )
            == 0
        )
    ev = json.loads(buf.getvalue())
    ef.write_text(buf.getvalue(), encoding="utf-8")
    df.write_text(json.dumps({i: _digest(i, ch) for i in RUNTIME_IMAGES}), encoding="utf-8")
    ff.write_text(json.dumps(ev["fingerprints"]), encoding="utf-8")
    with contextlib.redirect_stdout(StringIO()):
        assert (
            inputs_mod.main(
                [
                    "record-write",
                    *scope,
                    "--evaluate-file",
                    str(ef),
                    "--built-digests-file",
                    str(df),
                    "--built-fingerprints-file",
                    str(ff),
                    "--settings-file",
                    str(sf),
                ]
            )
            == 0
        )
    return h.baselines("runtime")[0]


def test_i13_csv_principal_and_email_normalization(plan_mod: Any) -> None:
    """I13: CSV principal/email normalization and removal of format_principal in infra/."""
    raw = (
        " alice@example.com , , bot@proj.iam.gserviceaccount.com, user:bob@example.com, "
        "group:ops@example.com, serviceAccount:sa@proj.iam.gserviceaccount.com, domain:example.com "
    )
    assert plan_mod.normalize_principals_csv(raw) == [
        "user:alice@example.com",
        "serviceAccount:bot@proj.iam.gserviceaccount.com",
        "user:bob@example.com",
        "group:ops@example.com",
        "serviceAccount:sa@proj.iam.gserviceaccount.com",
        "domain:example.com",
    ]
    assert plan_mod.normalize_principals_csv(" , ") == []
    assert plan_mod.normalize_emails_csv(
        "user:Alice@Example.COM, serviceAccount:Bot@proj.iam.gserviceaccount.com, carol@example.com,"
    ) == ["alice@example.com", "bot@proj.iam.gserviceaccount.com", "carol@example.com"]
    for rel in ("infra/deploy.sh", "infra/deploy-common.sh"):
        assert "format_principal" not in (REPO_ROOT / rel).read_text(encoding="utf-8")


def test_workflow_validators_and_hardening(plan_mod: Any, tmp_path: Path) -> None:
    """Workflow test: image refs, deletions, malformed TF outputs, removed CLI commands, no eval."""
    assert plan_mod.is_immutable_image_ref(_digest("mcp", "a"))
    for bad in (
        "",
        "placeholder",
        f"{REGISTRY}/mcp:latest",
        f"{REGISTRY}/mcp@sha256:{'a' * 63}",
        f"{REGISTRY}/mcp@sha256:{'A' * 64}",
        f" {_digest('mcp')}",
    ):
        assert not plan_mod.is_immutable_image_ref(bad), bad

    assert plan_mod.find_deletions({"resource_changes": []}) == []
    assert plan_mod.find_deletions(_del_plan("r.a", actions=["delete"])["plan_json"]) == ["r.a"]
    assert plan_mod.find_deletions(
        {
            "resource_changes": [
                {"address": "r.b", "change": {"actions": ["update"], "replace_paths": [["name"]]}}
            ]
        }
    ) == ["r.b"]
    with pytest.raises(ValueError, match="errored"):
        plan_mod.find_deletions({"errored": True})

    # Malformed Terraform output entries fail closed (exit 2).
    of = tmp_path / "bad_out.json"
    for bad_out in (
        {"mcp_image": "bare-string"},
        {"mcp_image": {}},
        {**_rt_outs(), "mcp_image": {"value": 123}},
    ):
        of.write_text(json.dumps(bad_out), encoding="utf-8")
        assert (
            plan_mod.main(
                ["inspect-live", "--stack", "runtime", "--outputs-file", str(of), "--require-all"]
            )
            == 2
        )
    of.write_text(json.dumps({"coordinator_url": {"value": ["list"]}}), encoding="utf-8")
    assert plan_mod.main(["read-outputs", str(of), "coordinator_url"]) == 2
    of.write_text(json.dumps({"BadKey": {"value": "x"}}), encoding="utf-8")
    assert plan_mod.main(["read-outputs", str(of), "BadKey"]) == 2

    # Platform deploy_plan.py rejects unknown subcommands and non-runtime --stack with exit 2.
    plan_py = str(INFRA_DIR / "deploy_plan.py")
    for argv in (
        ["unknown-subcmd", "read"],
        ["extra-subcmd"],
        ["invalid-action"],
        ["inspect-live", "--stack", "foreign-stack", "--outputs-file", str(of)],
        ["resolve-preview", "--stack", "foreign-stack", "--outputs-file", str(of)],
        ["validate-images", "--stack", "foreign-stack"],
    ):
        res = subprocess.run(
            [sys.executable, plan_py, *argv],
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 2, (argv, res.returncode, res.stderr)

    # Zero `eval` in platform wrapper/build scripts, and deploy_load_py hardening.
    for rel in (
        "infra/deploy.sh",
        "infra/teardown.sh",
        "infra/deploy-common.sh",
        "infra/build-images.sh",
    ):
        for line in (REPO_ROOT / rel).read_text(encoding="utf-8").splitlines():
            code = line.split("#", 1)[0]
            assert not re.search(r"(?<![A-Za-z0-9_-])eval(?![A-Za-z0-9_-])", code), (
                f"eval found in {rel}: {line}"
            )
    pwn = tmp_path / "pwned"
    stub = tmp_path / "kv_stub.py"
    stub.write_text(
        "import sys; sys.stdout.buffer.write(sys.argv[1].encode('latin1').decode('unicode_escape').encode('latin1'))\n",
        encoding="utf-8",
    )
    common = str(INFRA_DIR / "deploy-common.sh")
    tricky = f"$(touch {pwn}) `id` 'q' \"d\"\\nline2"
    r = subprocess.run(
        [
            "bash",
            "-euo",
            "pipefail",
            "-c",
            f'source "{common}"; DEPLOY_TMP_DIR="{tmp_path}"; DEPLOY_PLAN_PY="{stub}"; deploy_load_py "$1"; printf "%s" "$OUT_X"',
            "_",
            f"OUT_X\\x00{tricky}\\x00",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert r.returncode == 0 and not pwn.exists() and r.stdout == tricky.replace("\\n", "\n")
    for bad_stream in ("OUT_X\\x00", "PATH\\x00/tmp\\x00", "OUT_X", "MARKER_STATUS\\x00ok\\x00"):
        r = subprocess.run(
            [
                "bash",
                "-euo",
                "pipefail",
                "-c",
                f'source "{common}"; DEPLOY_TMP_DIR="{tmp_path}"; DEPLOY_PLAN_PY="{stub}"; deploy_load_py "$1"',
                "_",
                bad_stream,
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert r.returncode == 2, bad_stream
    rc_stub = tmp_path / "rc_stub.py"
    rc_stub.write_text("import sys; sys.exit(int(sys.argv[1]))\n", encoding="utf-8")
    for expected_rc in (1, 2):
        r = subprocess.run(
            [
                "bash",
                "-euo",
                "pipefail",
                "-c",
                (
                    f'source "{common}"; DEPLOY_TMP_DIR="{tmp_path}"; DEPLOY_PLAN_PY="{rc_stub}"; '
                    'rc=0; deploy_load_py "$1" || rc=$?; echo "$rc"'
                ),
                "_",
                str(expected_rc),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert r.returncode == 0 and r.stdout.strip() == str(expected_rc), (expected_rc, r.stdout)


def test_workflow_incremental_plan_allowlist_valid(plan_mod: Any) -> None:
    """Workflow test: accepts valid runtime image-only fan-out plans with read-only unknowns."""
    cur_r = {i: _digest(i, "a") for i in RUNTIME_IMAGES}
    exp_r = {**cur_r, "controlplane": _digest("controlplane", "b")}
    plan_r = {
        "format_version": "1.2",
        "resource_changes": [
            {
                "address": "data.google_project.current",
                "mode": "data",
                "type": "google_project",
                "name": "current",
                "change": {"actions": ["read"], "before": None, "after": None},
            },
            _rc(
                "module.retcon.google_cloud_run_v2_service.coordinator",
                "module.retcon",
                "google_cloud_run_v2_service",
                "coordinator",
                cur_r["controlplane"],
                exp_r["controlplane"],
            ),
            _rc(
                'module.retcon.google_cloud_run_v2_job.guard["db-a"]',
                "module.retcon",
                "google_cloud_run_v2_job",
                "guard",
                cur_r["controlplane"],
                exp_r["controlplane"],
                job=True,
                idx="db-a",
            ),
        ],
        "output_changes": {
            "controlplane_image": {
                "actions": ["update"],
                "before": cur_r["controlplane"],
                "after": exp_r["controlplane"],
                "after_unknown": False,
            }
        },
    }
    ok, reasons, res, outs = plan_mod.validate_incremental_plan(
        plan_r, "runtime", cur_r, exp_r, {"controlplane"}
    )
    assert ok and len(res) == 2 and outs == ["controlplane_image"], reasons

    # Non-runtime stacks are rejected when no explicit target spec is supplied.
    for bad_stack in ("foreign-stack", "bogus"):
        ok_b, reasons_b, _, _ = plan_mod.validate_incremental_plan(
            plan_r, bad_stack, cur_r, exp_r, {"controlplane"}
        )
        assert not ok_b and reasons_b, bad_stack


@pytest.mark.parametrize(
    "case",
    [
        "errored",
        "deferred",
        "replace",
        "delete",
        "create_iam",
        "env_change",
        "replace_paths",
        "importing",
        "moved",
        "bad_unknown",
        "unknown_non_null",
        "sensitive_image",
        "bool_vs_int",
        "unchanged_updated",
        "wrong_before",
        "wrong_after",
        "missing_coordinator",
        "stale_guard_noop",
        "bad_output",
        "output_mismatch",
        "output_wrong_before",
        "output_stale_noop",
        "empty_updates",
        "extra_container",
    ],
)
def test_workflow_incremental_plan_rejects_disallowed(plan_mod: Any, case: str) -> None:
    """Workflow test: runtime incremental plan guard fails closed on disallowed/ambiguous diffs."""
    cur = {i: _digest(i, "a") for i in RUNTIME_IMAGES}
    exp = {**cur, "controlplane": _digest("controlplane", "b")}
    changed = {"controlplane"}
    coord = _rc(
        "module.retcon.google_cloud_run_v2_service.coordinator",
        "module.retcon",
        "google_cloud_run_v2_service",
        "coordinator",
        cur["controlplane"],
        exp["controlplane"],
    )
    guard = _rc(
        'module.retcon.google_cloud_run_v2_job.guard["db-a"]',
        "module.retcon",
        "google_cloud_run_v2_job",
        "guard",
        cur["controlplane"],
        exp["controlplane"],
        job=True,
        idx="db-a",
    )
    plan: dict[str, Any] = {
        "format_version": "1.2",
        "resource_changes": [coord, guard],
        "output_changes": {
            "controlplane_image": {
                "actions": ["update"],
                "before": cur["controlplane"],
                "after": exp["controlplane"],
                "after_unknown": False,
            }
        },
    }
    c = coord["change"]
    if case == "errored":
        plan["errored"] = True
    elif case == "deferred":
        plan["deferred_changes"] = [{"reason": "x"}]
    elif case == "replace":
        c["actions"] = ["delete", "create"]
    elif case == "delete":
        c["actions"] = ["delete"]
    elif case == "create_iam":
        plan["resource_changes"].append(
            {
                "address": "google_project_iam_member.x",
                "mode": "managed",
                "type": "google_project_iam_member",
                "name": "x",
                "change": {"actions": ["create"], "before": None, "after": {}},
            }
        )
    elif case == "env_change":
        c["after"]["template"][0]["containers"][0]["env"][0]["value"] = "2"
    elif case == "replace_paths":
        c["replace_paths"] = [["name"]]
    elif case == "importing":
        c["importing"] = {"id": "p/s"}
    elif case == "moved":
        coord["previous_address"] = "module.retcon.google_cloud_run_v2_service.old"
    elif case == "bad_unknown":
        c["after_unknown"]["ingress"] = True
    elif case == "unknown_non_null":
        c["after"]["etag"] = "unexpected"
    elif case == "sensitive_image":
        c["after_sensitive"] = {"template": [{"containers": [{"image": True}]}]}
    elif case == "bool_vs_int":
        c["after"]["scaling_flag"] = False
    elif case == "unchanged_updated":
        plan["resource_changes"].append(
            _rc(
                "module.retcon.google_cloud_run_v2_service.dashboard",
                "module.retcon",
                "google_cloud_run_v2_service",
                "dashboard",
                cur["dashboard"],
                _digest("dashboard", "c"),
            )
        )
    elif case == "wrong_before":
        c["before"]["template"][0]["containers"][0]["image"] = _digest("controlplane", "9")
    elif case == "wrong_after":
        c["after"]["template"][0]["containers"][0]["image"] = _digest("controlplane", "9")
    elif case == "missing_coordinator":
        plan["resource_changes"] = [guard]
    elif case == "stale_guard_noop":
        guard["change"]["actions"] = ["no-op"]
        guard["change"]["after"] = copy.deepcopy(guard["change"]["before"])
        plan["output_changes"] = {}
    elif case == "bad_output":
        plan["output_changes"]["coordinator_url"] = {
            "actions": ["update"],
            "before": "https://a.example.test",
            "after": "https://b.example.test",
        }
    elif case == "output_mismatch":
        plan["output_changes"]["controlplane_image"]["after"] = _digest("controlplane", "9")
    elif case == "output_wrong_before":
        plan["output_changes"]["controlplane_image"]["before"] = _digest("controlplane", "9")
    elif case == "output_stale_noop":
        plan["output_changes"]["controlplane_image"] = {
            "actions": ["no-op"],
            "before": cur["controlplane"],
            "after": cur["controlplane"],
        }
    elif case == "empty_updates":
        plan["resource_changes"], plan["output_changes"] = [], {}
    elif case == "extra_container":
        c["after"]["template"][0]["containers"].append(
            copy.deepcopy(c["after"]["template"][0]["containers"][0])
        )

    ok, reasons, _, _ = plan_mod.validate_incremental_plan(plan, "runtime", cur, exp, changed)
    assert not ok and reasons, case


def test_i12_runtime_plan_only_is_read_only_and_rejects_missing_inputs(
    harness: DeployHarness,
) -> None:
    """I12: runtime --plan-only never mutates infra/state and rejects missing/placeholder inputs."""
    for args, extra, rc in (
        (("--incremental", "--plan-only"), {}, 2),
        (("--incremental", "--skip-build"), {}, 2),
        (("--incremental", "--allow-deletions"), {}, 2),
        (("--config",), {}, 2),
        (("--concurrency",), {}, 2),
        (("--plan-only",), {"RETCON_ENABLE_MCP": "false"}, 1),
        (("--plan-only",), {"RETCON_WORKER_INSTANCES": "1"}, 1),
    ):
        proc, cmds = harness.run("infra/deploy.sh", *args, env=_rt_env(**extra))
        assert proc.returncode == rc and cmds == [], (args, proc.stderr)

    proc, cmds = harness.run("infra/deploy.sh", "--plan-only", env=_rt_env())
    assert proc.returncode != 0 and _tf(cmds, "init") == []
    _assert_no_mutations(cmds)

    harness.update(buckets={BUCKET: True})
    for extra in (
        {},
        {**_img_env(), "RETCON_CONTROLPLANE_IMAGE": "placeholder"},
        {**_img_env(), "RETCON_CONTROLPLANE_IMAGE": f"{REGISTRY}/controlplane:latest"},
    ):
        proc, cmds = harness.run("infra/deploy.sh", "--plan-only", env=_rt_env(**extra))
        assert proc.returncode != 0 and _tf(cmds, "plan") == []
        _assert_no_mutations(cmds)

    st = harness.read_state()
    st["outputs"]["runtime"] = _rt_outs("a")
    harness.write_state(st)
    proc, cmds = harness.run("infra/deploy.sh", "--plan-only", env=_rt_env())
    assert (
        proc.returncode == 0
        and "current deployed stack digests" in proc.stdout
        and "images needing build:" in proc.stdout
    )
    assert len(_tf(cmds, "plan", "runtime")) == 1 and harness.baselines("runtime") == []
    _assert_no_mutations(cmds)

    new_mcp = _digest("mcp", "b")
    proc, cmds = harness.run(
        "infra/deploy.sh", "--plan-only", env=_rt_env(RETCON_MCP_IMAGE=new_mcp)
    )
    assert proc.returncode == 0 and "newly supplied immutable digest(s) for: mcp" in proc.stdout
    assert _tf(cmds, "plan", "runtime")[0]["tf_vars"]["TF_VAR_mcp_image"] == new_mcp
    _assert_no_mutations(cmds)

    st["plan_queue"]["runtime"] = [{"exit_code": 1, "stderr": "plan boom"}]
    harness.write_state(st)
    proc, cmds = harness.run("infra/deploy.sh", "--plan-only", env=_rt_env())
    assert proc.returncode == 1
    _assert_no_mutations(cmds)


def test_i13_runtime_relative_config_and_caller_bindings(harness: DeployHarness) -> None:
    """I13: validates caller bindings and resolves relative --config before any cloud work."""
    for args, extra in (
        (("--plan-only",), {"RETCON_MCP_AGENT_BINDINGS": "{bad"}),
        (("--plan-only",), {"RETCON_MCP_AGENT_BINDINGS": "[]"}),
        (("--config", "missing.yaml", "--plan-only"), {}),
    ):
        proc, cmds = harness.run("infra/deploy.sh", *args, env=_rt_env(**extra), cwd=harness.caller)
        assert proc.returncode != 0 and cmds == []

    cfg = harness.caller.parent / "cfg" / "retcon.yaml"
    cfg.parent.mkdir(parents=True)
    cfg.write_text("apiVersion: retcon.dev/v1\ndatabases: []\n", encoding="utf-8")
    env = {
        "RETCON_SPANNER_PROJECT": PROJECT,
        "RETCON_REGION": REGION,
        "RETCON_INVOKER_EMAIL": "op@example.com, ci@proj.iam.gserviceaccount.com",
        "RETCON_DASHBOARD_USERS": "op@example.com, group:admins@example.com",
        "RETCON_MCP_AGENT_BINDINGS": '{"serviceAccount:a@p.iam.gserviceaccount.com":{"agents":["a"],"kinds":["AGENT"]}}',
    }
    harness.update(registry_queue=[{"exit_code": 1, "stderr": "bad manifest"}])
    proc, cmds = harness.run(
        "infra/deploy.sh", "--config", "../cfg/retcon.yaml", env=env, cwd=harness.caller
    )
    assert (
        proc.returncode != 0
        and len(cmds) == 1
        and cmds[0]["tool"] == "go"
        and str(cfg.resolve()) in cmds[0]["args"]
    )

    harness.update(buckets={BUCKET: True}, outputs={"runtime": _rt_outs("a")})
    proc, cmds = harness.run(
        "infra/deploy.sh",
        "--config",
        "../cfg/retcon.yaml",
        "--plan-only",
        env=env,
        cwd=harness.caller,
    )
    assert proc.returncode == 0 and cmds[0]["tool"] == "go"
    pv = _tf(cmds, "plan", "runtime")[0]["tf_vars"]
    assert json.loads(pv["TF_VAR_coordinator_invokers"]) == [
        "user:op@example.com",
        "serviceAccount:ci@proj.iam.gserviceaccount.com",
    ]
    assert json.loads(pv["TF_VAR_dashboard_iap_members"]) == [
        "user:op@example.com",
        "group:admins@example.com",
    ]
    assert pv["TF_VAR_mcp_agent_bindings"] == env["RETCON_MCP_AGENT_BINDINGS"]


def _flow_runtime_matrix(harness: DeployHarness) -> None:
    """Workflow test: runtime deletion guards, baseline lifecycle, and incremental matrix."""
    st = harness.read_state()
    st["plan_queue"]["build"] = [
        _del_plan("module.build.google_artifact_registry_repository.r")
    ] * 2
    harness.write_state(st)
    proc, cmds = harness.run("infra/deploy.sh", env=_rt_env())
    assert (
        proc.returncode != 0
        and "--allow-deletions" in proc.stderr
        and _tf(cmds, "apply") == []
        and _builds(cmds) == []
    )

    proc, cmds = harness.run("infra/deploy.sh", "--allow-deletions", env=_rt_env())
    assert proc.returncode == 0, proc.stderr
    assert (
        len(_tf(cmds, "apply", "build")) == 1
        and _builds(cmds) == list(RUNTIME_IMAGES)
        and len(_tf(cmds, "apply", "runtime")) == 1
    )
    bfile = harness.baselines("runtime")[0]
    assert (
        json.loads(bfile.read_text())["status"] == "complete"
        and not (REPO_ROOT / ".retcon" / "deploy-state" / bfile.name).exists()
    )

    # Ignored files + unchanged repeat -> 0 builds, 0 applies.
    (harness.repo / ".env").write_text("SECRET=nope\n", encoding="utf-8")
    (harness.repo / "local.tfvars").write_text('x = "y"\n', encoding="utf-8")
    proc, cmds = harness.run("infra/deploy.sh", "--incremental", env=_rt_env())
    assert proc.returncode == 0 and _builds(cmds) == [] and _tf(cmds, "apply") == []

    # Dirty private engine -> mcp only (and .env never staged); dirty coordinator -> controlplane only.
    harness.edit("mcp/src/retcon_mcp/_internal/client.py", "X = 2\n")
    proc, cmds = harness.run("infra/deploy.sh", "--incremental", env=_rt_env())
    assert (
        proc.returncode == 0
        and _builds(cmds) == ["mcp"]
        and len(_tf(cmds, "apply", "runtime")) == 1
    )
    assert _tf(cmds, "init", "build") == [] and all(
        not any(a.startswith("-target") for a in c["args"]) for c in cmds
    )
    assert all(".env" not in s["files"] for s in harness.read_state()["submitted"])

    harness.edit("controlplane/cmd/coordinator/main.go", "// edit\n")
    proc, cmds = harness.run("infra/deploy.sh", "--incremental", env=_rt_env())
    assert (
        proc.returncode == 0
        and _builds(cmds) == ["controlplane"]
        and len(_tf(cmds, "apply", "runtime")) == 1
    )

    # Non-image, setting, binding, and live digest mismatches -> 0 builds, 0 applies.
    orig_tf = harness.edit("infra/terraform/live/runtime/main.tf", "# drift\n")
    proc, cmds = harness.run("infra/deploy.sh", "--incremental", env=_rt_env())
    assert proc.returncode != 0 and _builds(cmds) == [] and _tf(cmds, "apply") == []
    harness.restore("infra/terraform/live/runtime/main.tf", orig_tf)

    for extra in (
        {"RETCON_SCHEDULES_PAUSED": "true"},
        {"RETCON_MCP_AGENT_BINDINGS": '{"user:a@b.com":{"agents":["a"],"kinds":["AGENT"]}}'},
        {"TF_VAR_custom_extra": "1"},
    ):
        proc, cmds = harness.run("infra/deploy.sh", "--incremental", env=_rt_env(**extra))
        assert proc.returncode != 0 and _builds(cmds) == []

    st = harness.read_state()
    saved = copy.deepcopy(st["outputs"]["runtime"])
    st["outputs"]["runtime"]["mcp_image"] = {"value": _digest("mcp", "f")}
    harness.write_state(st)
    proc, cmds = harness.run("infra/deploy.sh", "--incremental", env=_rt_env())
    assert proc.returncode != 0 and _builds(cmds) == []
    st["outputs"]["runtime"] = saved
    harness.write_state(st)

    # Rejected incremental plan after build preserves prior verified baseline.
    before_txt = bfile.read_text()
    orig_op = harness.edit("dashboard/web/src/operator.ts", "export const y = 2;\n")
    st["plan_queue"]["runtime"] = [_del_plan("module.retcon.google_cloud_run_v2_service.dashboard")]
    harness.write_state(st)
    proc, cmds = harness.run("infra/deploy.sh", "--incremental", env=_rt_env())
    assert proc.returncode != 0 and _builds(cmds) == ["dashboard"] and _tf(cmds, "apply") == []
    assert bfile.read_text() == before_txt
    harness.restore("dashboard/web/src/operator.ts", orig_op)

    # Full deploy runtime deletion guard & --skip-build baseline clearing (never promote supplied digests).
    st["plan_queue"]["runtime"] = [_del_plan("module.retcon.google_cloud_run_v2_service.mcp")]
    harness.write_state(st)
    sb_env = _rt_env(
        RETCON_CONTROLPLANE_IMAGE=saved["controlplane_image"]["value"],
        RETCON_DASHBOARD_IMAGE=saved["dashboard_image"]["value"],
        RETCON_MCP_IMAGE=_digest("mcp", "e"),
    )
    proc, cmds = harness.run("infra/deploy.sh", "--skip-build", env=sb_env)
    assert proc.returncode != 0 and _tf(cmds, "apply", "runtime") == []
    proc, cmds = harness.run("infra/deploy.sh", "--skip-build", env=sb_env)
    assert proc.returncode == 0 and _builds(cmds) == [] and len(_tf(cmds, "apply", "runtime")) == 1
    assert harness.baselines("runtime") == []
    proc, cmds = harness.run("infra/deploy.sh", "--incremental", env=_rt_env())
    assert proc.returncode != 0 and _builds(cmds) == []


def _flow_runtime_parallel_build_failure(harness: DeployHarness, bfile: Path) -> None:
    """Workflow helper: runtime parallel build failure and plan error never apply or corrupt baseline."""
    before_txt = bfile.read_text()
    harness.update(build_failures={"mcp": {"exit_code": 1, "stderr": "mcp boom"}})
    harness.edit("mcp/src/retcon_mcp/_internal/client.py", "X = 9\n")
    harness.edit("dashboard/web/src/operator.ts", "export const z = 9;\n")
    proc, cmds = harness.run(
        "infra/deploy.sh", "--incremental", "--concurrency", "2", env=_rt_env()
    )
    assert (
        proc.returncode != 0
        and "mcp boom" in proc.stderr
        and _tf(cmds, "plan", "runtime") == []
        and _tf(cmds, "apply", "runtime") == []
    )
    assert bfile.read_text() == before_txt

    harness.update(
        build_failures={}, plan_queue={"runtime": [{"exit_code": 1, "stderr": "plan fail"}]}
    )
    proc, cmds = harness.run("infra/deploy.sh", "--incremental", env=_rt_env())
    assert proc.returncode == 1 and _tf(cmds, "apply") == [] and bfile.read_text() == before_txt

    # Full deploy build failure skips runtime plan/apply completely.
    harness.update(build_failures={"mcp": {"exit_code": 1, "stderr": "full mcp boom"}})
    proc, cmds = harness.run("infra/deploy.sh", "--concurrency", "2", env=_rt_env())
    assert (
        proc.returncode != 0
        and "full mcp boom" in proc.stderr
        and _tf(cmds, "plan", "runtime") == []
        and _tf(cmds, "apply", "runtime") == []
    )


def test_workflow_runtime_deploy_flows(
    tmp_path: Path, repo_template: Path, inputs_mod: Any
) -> None:
    """Workflow test: runs isolated runtime wrapper flows in parallel."""
    h_rt = DeployHarness(tmp_path / "rt", repo_template)
    h_bf = DeployHarness(tmp_path / "bf", repo_template)
    h_bf.update(
        buckets={BUCKET: True},
        ar_repos={AR_REPO: True},
        build_applied=True,
        outputs={"runtime": _rt_outs("a")},
    )
    bf_base = _seed_runtime_baseline(h_bf, inputs_mod, tmp_path / "seed-bf", "a")

    jobs = [
        ("runtime_matrix", lambda: _flow_runtime_matrix(h_rt)),
        (
            "runtime_parallel_build_failure",
            lambda: _flow_runtime_parallel_build_failure(h_bf, bf_base),
        ),
    ]
    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        futs = [(name, pool.submit(fn)) for name, fn in jobs]
        for name, fut in futs:
            try:
                fut.result()
            except Exception as exc:
                raise AssertionError(f"workflow flow '{name}' failed: {exc}") from exc


def test_workflow_incremental_plan_secondary_mcp(plan_mod: Any) -> None:
    """Workflow test: runtime incremental guard handles optional smoke mcp_b[0] fail-closed."""
    cur_r = {i: _digest(i, "a") for i in RUNTIME_IMAGES}
    exp_r = {**cur_r, "mcp": _digest("mcp", "b")}
    out_mcp = {
        "mcp_image": {
            "actions": ["update"],
            "before": cur_r["mcp"],
            "after": exp_r["mcp"],
            "after_unknown": False,
        }
    }
    mcp_a = _rc(
        "module.retcon.google_cloud_run_v2_service.mcp",
        "module.retcon",
        "google_cloud_run_v2_service",
        "mcp",
        cur_r["mcp"],
        exp_r["mcp"],
    )
    mcp_b = _rc(
        "google_cloud_run_v2_service.mcp_b[0]",
        "",
        "google_cloud_run_v2_service",
        "mcp_b",
        cur_r["mcp"],
        exp_r["mcp"],
        idx=0,
    )

    ok, reasons, res, _ = plan_mod.validate_incremental_plan(
        {"format_version": "1.2", "resource_changes": [mcp_a], "output_changes": out_mcp},
        "runtime",
        cur_r,
        exp_r,
        {"mcp"},
    )
    assert ok and res == ["module.retcon.google_cloud_run_v2_service.mcp"], reasons

    ok, reasons, res, _ = plan_mod.validate_incremental_plan(
        {"format_version": "1.2", "resource_changes": [mcp_a, mcp_b], "output_changes": out_mcp},
        "runtime",
        cur_r,
        exp_r,
        {"mcp"},
    )
    assert ok and len(res) == 2, reasons

    stale_b = copy.deepcopy(mcp_b)
    stale_b["change"]["actions"] = ["no-op"]
    stale_b["change"]["after"] = copy.deepcopy(stale_b["change"]["before"])
    ok, reasons, _, _ = plan_mod.validate_incremental_plan(
        {"format_version": "1.2", "resource_changes": [mcp_a, stale_b], "output_changes": out_mcp},
        "runtime",
        cur_r,
        exp_r,
        {"mcp"},
    )
    assert not ok and any("mcp_b[0]" in r for r in reasons), reasons

    bad_idx = copy.deepcopy(mcp_b)
    bad_idx["index"] = False
    ok, _, _, _ = plan_mod.validate_incremental_plan(
        {"format_version": "1.2", "resource_changes": [mcp_a, bad_idx], "output_changes": out_mcp},
        "runtime",
        cur_r,
        exp_r,
        {"mcp"},
    )
    assert not ok


def test_workflow_runtime_isolated_state_and_smoke_b(harness: DeployHarness) -> None:
    """Workflow test: isolated runtime state prefix, root-scoped TF_DATA_DIR, mcp-b, and teardown."""
    iso_prefix = "retcon/runs/m13r-a1b2/runtime"
    iso_env = _rt_env(
        RETCON_TFSTATE_PREFIX=iso_prefix,
        RETCON_NAME_PREFIX="m13r-a1b2",
        RETCON_DATABASE="m13r-a1b2-a",
    )

    for bad_prefix in (
        "",
        "../x",
        "/abs",
        "a/",
        "a//b",
        "retcon",
        "retcon/build",
        "retcon/build/sub",
    ):
        proc, cmds = harness.run(
            "infra/deploy.sh", "--plan-only", env={**iso_env, "RETCON_TFSTATE_PREFIX": bad_prefix}
        )
        assert proc.returncode == 2 and cmds == [], (bad_prefix, proc.stderr)
        proc, cmds = harness.run(
            "infra/teardown.sh",
            "--yes",
            "--runtime-only",
            env={**iso_env, "RETCON_TFSTATE_PREFIX": bad_prefix},
        )
        assert proc.returncode == 2 and cmds == [], (bad_prefix, proc.stderr)

    # Isolated prefix requires non-default RETCON_NAME_PREFIX; teardown also requires --runtime-only.
    proc, cmds = harness.run(
        "infra/deploy.sh", "--plan-only", env={**iso_env, "RETCON_NAME_PREFIX": "retcon"}
    )
    assert proc.returncode == 2 and cmds == []
    proc, cmds = harness.run(
        "infra/teardown.sh",
        "--yes",
        "--runtime-only",
        env={**iso_env, "RETCON_NAME_PREFIX": "retcon"},
    )
    assert proc.returncode == 2 and cmds == []
    proc, cmds = harness.run("infra/teardown.sh", "--yes", env=iso_env)
    assert proc.returncode == 2 and cmds == []

    # --reserve-ownership is rejected on default prefix and conflicts with --plan-only / --incremental.
    for bad_args, bad_env in (
        (("--reserve-ownership",), _rt_env()),
        (("--reserve-ownership", "--plan-only"), iso_env),
        (("--reserve-ownership", "--incremental"), iso_env),
    ):
        proc, cmds = harness.run("infra/deploy.sh", *bad_args, env=bad_env)
        assert proc.returncode == 2 and cmds == [], (bad_args, proc.stderr)

    # --smoke-fixtures requires distinct RETCON_MCP_DATABASE_ID_B; rejected when smoke disabled.
    proc, cmds = harness.run("infra/deploy.sh", "--plan-only", "--smoke-fixtures", env=iso_env)
    assert proc.returncode == 2 and cmds == []
    proc, cmds = harness.run(
        "infra/deploy.sh",
        "--plan-only",
        "--smoke-fixtures",
        env={**iso_env, "RETCON_MCP_DATABASE_ID": "db-a", "RETCON_MCP_DATABASE_ID_B": "db-a"},
    )
    assert proc.returncode == 2 and cmds == []
    proc, cmds = harness.run(
        "infra/deploy.sh",
        "--plan-only",
        env={**iso_env, "RETCON_MCP_DATABASE_ID_B": "db-b"},
    )
    assert proc.returncode == 2 and cmds == []

    # Unknown or duplicate secondary DB B against resolved registry fails before any cloud call.
    cfg = harness.caller / "run.yaml"
    cfg.write_text("apiVersion: retcon.dev/v1\ndatabases: []\n", encoding="utf-8")
    reg_two = json.dumps(
        [
            {
                "id": "m13r-a1b2-a",
                "project": PROJECT,
                "instance": INSTANCE,
                "database": "m13r-a1b2-a",
            },
            {
                "id": "m13r-a1b2-b",
                "project": PROJECT,
                "instance": INSTANCE,
                "database": "m13r-a1b2-b",
            },
        ]
    )
    for bad_b in ("missing-db", "m13r-a1b2-a"):
        harness.update(registry_queue=[{"exit_code": 0, "stdout": reg_two}])
        proc, cmds = harness.run(
            "infra/deploy.sh",
            "--plan-only",
            "--smoke-fixtures",
            "--config",
            "run.yaml",
            env={**iso_env, "RETCON_MCP_DATABASE_ID_B": bad_b},
            cwd=harness.caller,
        )
        assert proc.returncode == 2 and len(cmds) == 1 and cmds[0]["tool"] == "go", bad_b

    # Isolated runtime deploy does NOT auto-load repo-root retcon.yaml when --config is omitted.
    (harness.repo / "retcon.yaml").write_text("invalid: true\n", encoding="utf-8")
    harness.update(registry_queue=[{"exit_code": 1, "stderr": "should not run"}])
    proc, cmds = harness.run("infra/deploy.sh", "--plan-only", env=iso_env)
    assert not any(c["tool"] == "go" for c in cmds)

    # Missing shared build infra fails closed without mutations.
    build_bucket = f"{PROJECT}-retcon-build-sources"
    build_sa = f"retcon-build@{PROJECT}.iam.gserviceaccount.com"
    sb_smoke = {
        **iso_env,
        **_img_env("a"),
        "RETCON_MCP_DATABASE_ID_B": "m13r-a1b2-b",
        "RETCON_DEPLOY_STATE_DIR": "rel-rt",
    }
    harness.update(
        buckets={BUCKET: True},
        ar_repos={AR_REPO: True},
        service_accounts={},
        registry_queue=[{"exit_code": 0, "stdout": reg_two}],
    )
    proc, cmds = harness.run(
        "infra/deploy.sh",
        "--skip-build",
        "--smoke-fixtures",
        "--config",
        "run.yaml",
        env=sb_smoke,
        cwd=harness.caller,
    )
    assert proc.returncode != 0 and _tf(cmds, "apply") == []
    _assert_no_mutations(cmds)

    # Full isolated deploy without ownership record fails closed with zero mutations.
    harness.update(
        buckets={BUCKET: True, build_bucket: True},
        ar_repos={AR_REPO: True},
        service_accounts={build_sa: True},
        registry_queue=[{"exit_code": 0, "stdout": reg_two}],
    )
    proc, cmds = harness.run(
        "infra/deploy.sh",
        "--skip-build",
        "--smoke-fixtures",
        "--config",
        "run.yaml",
        env=sb_smoke,
        cwd=harness.caller,
    )
    assert proc.returncode != 0
    _assert_no_mutations(cmds)
    assert not (harness.caller / "rel-rt" / "ownership").exists()

    # Full isolated deploy with --reserve-ownership & --smoke-fixtures skips live/build & shared writes.
    harness.update(registry_queue=[{"exit_code": 0, "stdout": reg_two}])
    proc, cmds = harness.run(
        "infra/deploy.sh",
        "--reserve-ownership",
        "--skip-build",
        "--smoke-fixtures",
        "--config",
        "run.yaml",
        env=sb_smoke,
        cwd=harness.caller,
    )
    assert proc.returncode == 0, proc.stderr
    assert _tf(cmds, "init", "build") == [] and _tf(cmds, "apply", "build") == []
    assert not any(
        c["tool"] == "gcloud"
        and (
            c["args"][:3] in (["storage", "buckets", "create"], ["storage", "buckets", "update"])
            or c["args"][:4] == ["beta", "services", "identity", "create"]
        )
        for c in cmds
    )
    rt_init = _tf(cmds, "init", "runtime")[0]
    assert f"-backend-config=prefix={iso_prefix}" in rt_init["args"]
    tf_data = rt_init["tf_data_dir"]
    assert os.path.isabs(tf_data)
    assert tf_data.startswith(str(harness.caller / "rel-rt" / "tfdata" / "runtime-"))
    assert all(c["cloudsdk_project"] == PROJECT for c in cmds)
    rt_apply = _tf(cmds, "apply", "runtime")[0]
    assert rt_apply["tf_vars"]["TF_VAR_name_prefix"] == "m13r-a1b2"
    assert rt_apply["tf_vars"]["TF_VAR_smoke_fixtures"] == "true"
    assert rt_apply["tf_vars"]["TF_VAR_mcp_database_id_b"] == "m13r-a1b2-b"

    # Ownership record written with 0600 permissions inside 0700 dir and status=active.
    own_dir = harness.caller / "rel-rt" / "ownership"
    assert own_dir.is_dir() and stat.S_IMODE(own_dir.stat().st_mode) == 0o700
    own_files = sorted(own_dir.glob("runtime-*.json"))
    assert len(own_files) == 1
    assert stat.S_IMODE(own_files[0].stat().st_mode) == 0o600
    own_rec = json.loads(own_files[0].read_text(encoding="utf-8"))
    assert own_rec["status"] == "active"
    assert own_rec["state_prefix"] == iso_prefix
    assert own_rec["name_prefix"] == "m13r-a1b2"
    assert [d["id"] for d in own_rec["databases"]] == ["m13r-a1b2-a", "m13r-a1b2-b"]

    # Isolated teardown.sh --yes --runtime-only uses saved plan -destroy -> apply (no bare destroy).
    td_env = {
        **iso_env,
        "RETCON_DEPLOY_STATE_DIR": "rel-rt",
        "RETCON_MCP_DATABASE_ID_B": "m13r-a1b2-b",
    }
    harness.update(registry_queue=[{"exit_code": 0, "stdout": reg_two}])
    proc, cmds = harness.run(
        "infra/teardown.sh",
        "--yes",
        "--runtime-only",
        "--config",
        "run.yaml",
        env=td_env,
        cwd=harness.caller,
    )
    assert proc.returncode == 0, proc.stderr
    assert _tf(cmds, "init", "build") == [] and _tf(cmds, "destroy") == []
    td_init = _tf(cmds, "init", "runtime")[0]
    assert f"-backend-config=prefix={iso_prefix}" in td_init["args"]
    assert td_init["tf_data_dir"] == tf_data
    td_plans = _tf(cmds, "plan", "runtime")
    assert td_plans and "-destroy" in td_plans[0]["args"]
    assert _tf(cmds, "show", "runtime")
    td_applies = _tf(cmds, "apply", "runtime")
    assert len(td_applies) == 1
    own_after = json.loads(own_files[0].read_text(encoding="utf-8"))
    assert own_after["status"] == "destroying"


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


def test_workflow_runtime_smoke_fixtures_retains_generic_identities() -> None:
    """Workflow test: live/runtime retains generic smoke fixture resources."""
    runtime_tf = REPO_ROOT / "infra" / "terraform" / "live" / "runtime"
    combined = "\n".join(
        (runtime_tf / name).read_text(encoding="utf-8")
        for name in ("smoke_fixtures.tf", "main.tf", "outputs.tf", "variables.tf")
    )
    for kept in ("smoke_agent", "smoke_bf", "mcp_b", "smoke_fixtures"):
        assert kept in combined, f"live/runtime missing {kept!r}"


def test_workflow_runtime_empty_initial_tfstate_and_rejections(
    harness: DeployHarness, plan_mod: Any, tmp_path: Path
) -> None:
    """Workflow test: accept sole empty initial GCS default.tfstate; reject all other state shapes."""
    stub_v4_s1 = (
        json.dumps(
            {
                "version": 4,
                "terraform_version": "1.10.5",
                "serial": 1,
                "lineage": "00000000-0000-4000-8000-000000000001",
                "outputs": {},
                "resources": [],
                "check_results": None,
            },
            indent=2,
        )
        + "\n"
    )
    stub_v4_s0 = json.dumps(
        {"version": 4, "serial": 0, "outputs": {}, "resources": [], "check_results": []}
    )
    padded_4096 = stub_v4_s0 + (" " * (4096 - len(stub_v4_s0)))
    assert len(padded_4096.encode("utf-8")) == 4096

    for ok_raw in (stub_v4_s1.encode(), stub_v4_s0.encode(), padded_4096.encode()):
        ok, reason = plan_mod.is_empty_initial_tfstate(ok_raw)
        assert ok, (reason, ok_raw[:120])

    # CLI check-empty-tfstate succeeds on valid file, rejects missing/symlink/invalid files.
    ok_file = tmp_path / "ok.tfstate"
    ok_file.write_text(stub_v4_s1, encoding="utf-8")
    assert plan_mod.main(["check-empty-tfstate", str(ok_file)]) == 0
    assert plan_mod.main(["check-empty-tfstate", str(tmp_path / "missing.tfstate")]) == 1
    sym_file = tmp_path / "sym.tfstate"
    sym_file.symlink_to(ok_file)
    assert plan_mod.main(["check-empty-tfstate", str(sym_file)]) == 1

    bad_payloads: list[tuple[str, bytes]] = [
        (
            "serial_2",
            json.dumps({"version": 4, "serial": 2, "outputs": {}, "resources": []}).encode(),
        ),
        (
            "serial_neg",
            json.dumps({"version": 4, "serial": -1, "outputs": {}, "resources": []}).encode(),
        ),
        (
            "serial_bool",
            json.dumps({"version": 4, "serial": True, "outputs": {}, "resources": []}).encode(),
        ),
        (
            "version_3",
            json.dumps({"version": 3, "serial": 1, "outputs": {}, "resources": []}).encode(),
        ),
        (
            "version_bool",
            json.dumps({"version": True, "serial": 1, "outputs": {}, "resources": []}).encode(),
        ),
        (
            "nonempty_resources",
            json.dumps(
                {"version": 4, "serial": 1, "outputs": {}, "resources": [{"type": "x"}]}
            ).encode(),
        ),
        (
            "nonempty_outputs",
            json.dumps(
                {"version": 4, "serial": 1, "outputs": {"k": {"value": "v"}}, "resources": []}
            ).encode(),
        ),
        (
            "nonempty_checks",
            json.dumps(
                {"version": 4, "serial": 1, "outputs": {}, "resources": [], "check_results": [{}]}
            ).encode(),
        ),
        (
            "extra_key",
            json.dumps(
                {"version": 4, "serial": 1, "outputs": {}, "resources": [], "extra": 1}
            ).encode(),
        ),
        ("missing_key", json.dumps({"version": 4, "serial": 1, "outputs": {}}).encode()),
        (
            "empty_lineage",
            json.dumps(
                {"version": 4, "serial": 1, "outputs": {}, "resources": [], "lineage": ""}
            ).encode(),
        ),
        (
            "bad_tf_ver",
            json.dumps(
                {"version": 4, "serial": 1, "outputs": {}, "resources": [], "terraform_version": 1}
            ).encode(),
        ),
        ("corrupt_json", b"{not-json"),
        ("json_list", b"[]"),
        ("bad_utf8", b"\xff\xfe"),
        ("oversized", (padded_4096 + " ").encode()),
    ]
    for label, raw in bad_payloads:
        ok, _ = plan_mod.is_empty_initial_tfstate(raw)
        assert not ok, f"expected is_empty_initial_tfstate to reject {label}"

    build_bucket = f"{PROJECT}-retcon-build-sources"
    build_sa = f"retcon-build@{PROJECT}.iam.gserviceaccount.com"
    harness.update(
        buckets={BUCKET: True, build_bucket: True},
        ar_repos={AR_REPO: True},
        service_accounts={build_sa: True},
        init_writes_empty_tfstate=True,
    )
    iso_prefix = "verify/m14-e1/runtime"
    state_uri = f"gs://{BUCKET}/{iso_prefix}/default.tfstate"
    iso_env = _rt_env(
        RETCON_TFSTATE_PREFIX=iso_prefix,
        RETCON_NAME_PREFIX="m14-e1",
        RETCON_DATABASE="m14-e1-db",
        RETCON_DEPLOY_STATE_DIR="e1-state",
        **_img_env("a"),
    )
    own_dir = harness.caller / "e1-state" / "ownership"

    # Real sequence: --plan-only writes sole empty serial=1 default.tfstate; repeat --plan-only keeps it unchanged;
    # --reserve-ownership then succeeds without mutating anything during previews.
    proc, cmds = harness.run("infra/deploy.sh", "--plan-only", env=iso_env, cwd=harness.caller)
    assert proc.returncode == 0, proc.stderr
    _assert_no_mutations(cmds)
    assert not own_dir.exists()
    assert state_uri in harness.read_state()["gcs_objects"]

    first_stub = harness.read_state()["gcs_object_contents"][state_uri]
    proc, cmds = harness.run("infra/deploy.sh", "--plan-only", env=iso_env, cwd=harness.caller)
    assert proc.returncode == 0, proc.stderr
    _assert_no_mutations(cmds)
    assert harness.read_state()["gcs_object_contents"][state_uri] == first_stub

    proc, cmds = harness.run(
        "infra/deploy.sh", "--reserve-ownership", "--skip-build", env=iso_env, cwd=harness.caller
    )
    assert proc.returncode == 0, proc.stderr
    assert any(c["tool"] == "gcloud" and c["args"][:2] == ["storage", "cat"] for c in cmds)
    assert "Note:" in proc.stderr
    own_files = sorted(own_dir.glob("runtime-*.json"))
    assert len(own_files) == 1
    assert json.loads(own_files[0].read_text(encoding="utf-8"))["status"] == "active"

    # serial=0 sole default.tfstate also succeeds.
    s0_prefix = "verify/m14-e0/runtime"
    s0_uri = f"gs://{BUCKET}/{s0_prefix}/default.tfstate"
    harness.update(
        init_writes_empty_tfstate=False,
        outputs={"runtime": {}},
        gcs_objects={s0_uri: stub_v4_s0},
    )
    s0_env = _rt_env(
        RETCON_TFSTATE_PREFIX=s0_prefix,
        RETCON_NAME_PREFIX="m14-e0",
        RETCON_DATABASE="m14-e0-db",
        RETCON_DEPLOY_STATE_DIR="e0-state",
        **_img_env("a"),
    )
    proc, _ = harness.run(
        "infra/deploy.sh", "--reserve-ownership", "--skip-build", env=s0_env, cwd=harness.caller
    )
    assert proc.returncode == 0, proc.stderr

    # All invalid/ambiguous/unreadable GCS states fail closed (exit 1, zero ownership record).
    rej_prefix = "verify/m14-rej/runtime"
    rej_base = f"gs://{BUCKET}/{rej_prefix}"
    rej_state = f"{rej_base}/default.tfstate"
    rej_env = _rt_env(
        RETCON_TFSTATE_PREFIX=rej_prefix,
        RETCON_NAME_PREFIX="m14-rej",
        RETCON_DATABASE="m14-rej-db",
        RETCON_DEPLOY_STATE_DIR="rej-state",
        **_img_env("a"),
    )
    rej_own = harness.caller / "rej-state" / "ownership"
    wrapper_bad_cases: list[tuple[str, dict[str, str], str]] = [
        (label, {rej_state: raw.decode("utf-8")}, "")
        for label, raw in bad_payloads
        if label
        in {
            "serial_2",
            "serial_bool",
            "version_3",
            "nonempty_resources",
            "nonempty_outputs",
            "nonempty_checks",
            "extra_key",
            "corrupt_json",
            "oversized",
        }
    ] + [
        ("extra_sibling", {rej_state: stub_v4_s1, f"{rej_base}/extra.txt": "x"}, ""),
        ("tflock", {rej_state: stub_v4_s1, f"{rej_base}/default.tflock": "{}"}, ""),
        ("wrong_filename", {f"{rej_base}/other.tfstate": stub_v4_s1}, ""),
        ("cat_403", {rej_state: stub_v4_s1}, "ERROR: (gcloud.storage.cat) PERMISSION_DENIED: 403"),
    ]
    for label, gcs_map, cat_err in wrapper_bad_cases:
        if rej_own.exists():
            shutil.rmtree(rej_own)
        harness.update(outputs={"runtime": {}}, gcs_objects=gcs_map, gcs_cat_error=cat_err)
        proc, cmds = harness.run(
            "infra/deploy.sh",
            "--reserve-ownership",
            "--skip-build",
            env=rej_env,
            cwd=harness.caller,
        )
        assert proc.returncode == 1, (label, proc.returncode, proc.stderr)
        _assert_no_mutations(cmds)
        assert not rej_own.exists(), f"ownership record created on rejected case {label}"


def test_workflow_runtime_iap_cloud_run_iam_paths(plan_mod: Any) -> None:
    """Workflow test: IAP Cloud Run IAM accepts canonical iap_web/locations/bare paths; rejects others."""
    pfx = "m14r-iap"
    record = {
        "schema_version": 1,
        "stack": "runtime",
        "project": PROJECT,
        "instance": INSTANCE,
        "region": REGION,
        "root": "infra/terraform/live/runtime",
        "bucket": BUCKET,
        "state_prefix": "verify/m14-iap/runtime",
        "name_prefix": pfx,
        "databases": [
            {"id": f"{pfx}-a", "project": PROJECT, "instance": INSTANCE, "database": f"{pfx}-a"}
        ],
        "extras": {},
        "status": "active",
        "timestamps": {
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:00:00Z",
            "activated_at": "2026-01-01T00:00:00Z",
            "destroying_at": None,
        },
    }

    def _plan(
        rtype: str, actions: list[str], before: Any, after: Any, after_unknown: Any = None
    ) -> dict[str, Any]:
        return {
            "format_version": "1.2",
            "resource_changes": [
                {
                    "address": f'module.retcon.{rtype}.dashboard_users["user:op@example.com"]',
                    "module_address": "module.retcon",
                    "mode": "managed",
                    "type": rtype,
                    "name": "dashboard_users",
                    "change": {
                        "actions": actions,
                        "before": before,
                        "after": after,
                        "after_unknown": after_unknown or {},
                    },
                }
            ],
        }

    valid_names = (
        f"projects/{PROJECT}/iap_web/cloud_run-{REGION}/services/{pfx}-dashboard",
        f"projects/{PROJECT}/locations/{REGION}/services/{pfx}-dashboard",
        f"{pfx}-dashboard",
    )
    bad_names: list[tuple[str, Any]] = [
        (
            "wrong_project",
            f"projects/other-proj/iap_web/cloud_run-{REGION}/services/{pfx}-dashboard",
        ),
        (
            "wrong_region",
            f"projects/{PROJECT}/iap_web/cloud_run-us-central1/services/{pfx}-dashboard",
        ),
        ("wrong_prefix", f"projects/{PROJECT}/iap_web/cloud_run-{REGION}/services/other-dashboard"),
        ("compute_backend", f"projects/{PROJECT}/iap_web/compute/services/{pfx}-dashboard"),
        ("appengine_backend", f"projects/{PROJECT}/iap_web/appengine/services/{pfx}-dashboard"),
        ("app_engine_backend", f"projects/{PROJECT}/iap_web/app_engine/services/{pfx}-dashboard"),
        ("locations_jobs", f"projects/{PROJECT}/locations/{REGION}/jobs/{pfx}-dashboard"),
        ("iap_jobs", f"projects/{PROJECT}/iap_web/cloud_run-{REGION}/jobs/{pfx}-dashboard"),
        (
            "extra_segment",
            f"projects/{PROJECT}/iap_web/cloud_run-{REGION}/services/{pfx}-dashboard/extra",
        ),
        ("empty_service", f"projects/{PROJECT}/iap_web/cloud_run-{REGION}/services/"),
        ("empty_project", f"projects//iap_web/cloud_run-{REGION}/services/{pfx}-dashboard"),
        ("bare_wrong_prefix", "other-dashboard"),
        ("int_val", 123),
        ("bool_val", True),
        ("list_val", [f"{pfx}-dashboard"]),
        ("dict_val", {"name": f"{pfx}-dashboard"}),
    ]

    for rtype in (
        "google_iap_web_cloud_run_service_iam_member",
        "google_iap_web_cloud_run_service_iam_binding",
    ):
        for sn in valid_names:
            obj = {"project": PROJECT, "location": REGION, "cloud_run_service_name": sn}
            assert (
                plan_mod.validate_ownership_plan(
                    _plan(rtype, ["delete"], obj, None), record, mode="destroy"
                )
                == []
            ), (rtype, sn)
            bare_after = {
                "project": PROJECT,
                "location": REGION,
                "cloud_run_service_name": f"{pfx}-dashboard",
            }
            assert (
                plan_mod.validate_ownership_plan(
                    _plan(rtype, ["update"], obj, bare_after), record, mode="deploy"
                )
                == []
            ), (rtype, sn)

        unknown_after = {"project": PROJECT, "location": REGION, "cloud_run_service_name": None}
        assert (
            plan_mod.validate_ownership_plan(
                _plan(rtype, ["create"], None, unknown_after, {"cloud_run_service_name": True}),
                record,
                mode="deploy",
            )
            == []
        ), rtype

        for label, bad_sn in bad_names:
            bad_obj = {"project": PROJECT, "location": REGION, "cloud_run_service_name": bad_sn}
            errs_d = plan_mod.validate_ownership_plan(
                _plan(rtype, ["delete"], bad_obj, None), record, mode="destroy"
            )
            assert errs_d, f"destroy should reject {rtype} {label}: {bad_sn!r}"
            errs_c = plan_mod.validate_ownership_plan(
                _plan(rtype, ["create"], None, bad_obj), record, mode="deploy"
            )
            assert errs_c, f"deploy should reject {rtype} {label}: {bad_sn!r}"
