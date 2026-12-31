"""Focused offline command-recording wrapper check for portal ownership and targeting.

Covers ``demo/infra/portal-deploy.sh`` and ``demo/infra/portal-teardown.sh``
(and cross-stack protection against ``infra/deploy.sh`` / ``infra/teardown.sh``)
using a strict-allowlist minimal synthetic repository fixture in ``tmp_path`` and
``PATH``-prepended recording shims. Never accesses real cloud resources.

Invariant coverage:
- **I12**: verifies read-only ``--plan-only`` previews mutate nothing, alongside
  protected portal names, ownership enforcement, unsafe pause-plan rejection, and
  saved-plan isolated teardown.
"""

from __future__ import annotations

import fcntl
import json
import os
import shutil
import stat
import subprocess
import sys
import textwrap
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Self

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
INFRA_DIR = REPO_ROOT / "infra"

PROJECT, REGION, AR_REPO = "test-proj", "europe-west1", "retcon"
INSTANCE, RUNTIME_DB, PORTAL_DB = "test-inst", "test-db", "support-portal"
BUCKET = f"{PROJECT}-retcon-tfstate"
REGISTRY = f"{REGION}-docker.pkg.dev/{PROJECT}/{AR_REPO}"

RUNTIME_IMAGES = ("controlplane", "dashboard", "mcp")
PORTAL_IMAGES = ("controlplane", "dashboard", "mcp", "portal-backend", "portal-web")
IMG_ENV = {
    "controlplane": "RETCON_CONTROLPLANE_IMAGE",
    "dashboard": "RETCON_DASHBOARD_IMAGE",
    "mcp": "RETCON_MCP_IMAGE",
    "portal-backend": "PORTAL_BACKEND_IMAGE",
    "portal-web": "PORTAL_WEB_IMAGE",
}

ALLOWLIST_COPY = (
    ".gitignore",
    "infra/build-images.sh",
    "infra/deploy-common.sh",
    "infra/deploy.sh",
    "infra/teardown.sh",
    "infra/deploy_inputs.py",
    "infra/deploy_plan.py",
    "demo/infra/build-images.sh",
    "demo/infra/portal-deploy.sh",
    "demo/infra/portal-teardown.sh",
    "demo/infra/portal_inputs.py",
    "demo/infra/portal_plan.py",
    "demo/infra/support-portal.example.yaml",
    "controlplane/cloudbuild.yaml",
    "dashboard/cloudbuild.yaml",
    "demo/portal/cloudbuild.yaml",
    "mcp/cloudbuild.yaml",
    "demo/cloudbuild.yaml",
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
    "demo/portal/go.mod": "module example.com/retcon/demo/portal\n\ngo 1.24\n",
    "demo/portal/go.sum": "",
    "demo/portal/Dockerfile": "FROM scratch\n",
    "demo/portal/main.go": "package main\nfunc main() {}\n",
    "demo/portal/web/package.json": '{"name":"portal-web","private":true}\n',
    "demo/portal/web/package-lock.json": '{"name":"portal-web","lockfileVersion":3}\n',
    "demo/portal/web/tsconfig.json": '{"compilerOptions":{"strict":true},"include":["src"]}\n',
    "demo/portal/web/index.html": (
        '<html><script type="module" src="/src/support/main.tsx"></script></html>\n'
    ),
    "demo/portal/web/vite.config.ts": "export default {};\n",
    "demo/portal/web/src/shared.ts": "export const shared = 1;\n",
    "demo/portal/web/src/support/supportOnly.ts": "export const sup = 1;\n",
    "demo/portal/web/src/support/main.tsx": "import '../shared';\nimport './supportOnly';\n",
    "mcp/Dockerfile": "FROM scratch\n",
    "mcp/pyproject.toml": '[project]\nname="retcon-mcp"\nversion="0.0.0"\n',
    "mcp/README.md": "# mcp\n",
    "mcp/src/retcon_mcp/__init__.py": "VERSION = '0'\n",
    "mcp/src/retcon_mcp/_internal/__init__.py": "",
    "mcp/src/retcon_mcp/_internal/client.py": "X = 1\n",
    "demo/Dockerfile": "FROM scratch\n",
    "demo/pyproject.toml": '[project]\nname="retcon-demo"\nversion="0.0.0"\n',
    "demo/README.md": "# demo\n",
    "demo/schema/support_swarm.sql": "CREATE TABLE T (Id STRING(1)) PRIMARY KEY (Id);\n",
    "demo/schema/support_portal.sql": "CREATE TABLE P (Id STRING(1)) PRIMARY KEY (Id);\n",
    "demo/src/retcon_demo/__init__.py": "",
    "demo/src/retcon_demo/llm.py": "MODEL = 'test'\n",
    "demo/src/retcon_demo/seed.py": "SEED = 1\n",
    "demo/src/retcon_demo/portal/__init__.py": "",
    "demo/src/retcon_demo/portal/bootstrap.py": "BOOT = 1\n",
    "demo/src/retcon_demo/portal/budget.py": "BUDGET = 1\n",
    "demo/src/retcon_demo/portal/catalog.py": "CAT = 1\n",
    "demo/src/retcon_demo/portal/config.py": "CFG = 1\n",
    "demo/src/retcon_demo/portal/mcp_client.py": "MCP = 1\n",
    "demo/src/retcon_demo/portal/pending_ops.py": "OPS = 1\n",
    "demo/src/retcon_demo/portal/store.py": "STORE = 1\n",
    "demo/src/retcon_demo/portal/vip_seed.py": "VIP = 1\n",
    "demo/src/retcon_demo/portal/worker.py": "WORKER = 1\n",
    "schema/migrations/0001_retcon_core.sql": "CREATE TABLE R (Id STRING(1)) PRIMARY KEY (Id);\n",
    "infra/terraform/modules/retcon/main.tf": "# stub\n",
    "infra/terraform/modules/retcon-build/main.tf": "# stub\n",
    "infra/terraform/live/build/main.tf": "# stub\n",
    "infra/terraform/live/runtime/main.tf": "# stub\n",
    "demo/infra/terraform/live/support-portal/main.tf": "# stub\n",
}

_SHIM_BODY = textwrap.dedent(
    """\
    import fcntl, json, os, sys

    SD = os.environ["HARNESS_STATE_DIR"]
    SF, LF, KF = SD + "/state.json", SD + "/commands.jsonl", SD + "/lock"
    IMGS_R = ("controlplane", "dashboard", "mcp")
    IMGS_P = ("controlplane", "dashboard", "mcp", "portal-backend", "portal-web")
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
        portal = root == "support-portal"
        proj = tfv.get("TF_VAR_project_id", "test-proj")
        reg = tfv.get("TF_VAR_region", "europe-west1")
        pfx = tfv.get("TF_VAR_name_prefix", "portal" if portal else "retcon")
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
            if cur:
                chg = True
                if portal:
                    rcs.append({"address": "google_cloud_run_v2_service.web", "mode": "managed",
                                "type": "google_cloud_run_v2_service", "name": "web",
                                "change": {"actions": ["delete"], "before": {"project": proj, "location": reg, "name": f"{pfx}-web"}, "after": None, "after_unknown": {}}})
                else:
                    rcs.append({"address": "module.retcon.google_cloud_run_v2_service.coordinator", "mode": "managed",
                                "type": "google_cloud_run_v2_service", "name": "coordinator",
                                "change": {"actions": ["delete"], "before": {"project": proj, "location": reg, "name": f"{pfx}-coordinator"}, "after": None, "after_unknown": {}}})
            return (2 if chg else 0), {"format_version": "1.2", "variables": plan_vars, "resource_changes": rcs, "output_changes": {}}, {}
        if root == "build":
            if not st.get("build_applied"):
                chg = True
                rcs.append({"address": "module.build.google_artifact_registry_repository.repo", "mode": "managed",
                            "type": "google_artifact_registry_repository", "name": "repo",
                            "change": {"actions": ["create"], "before": None, "after": {"project": proj, "location": reg}, "after_unknown": {}}})
            return (2 if chg else 0), {"format_version": "1.2", "variables": plan_vars, "resource_changes": rcs}, no
        for img in (IMGS_P if portal else IMGS_R):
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
                    rcs.append(rc_obj('module.retcon.google_cloud_run_v2_job.guard["support-swarm"]', "module.retcon", "google_cloud_run_v2_job", "guard", ov, nv, job=True, idx="support-swarm"))
                elif img in ("dashboard", "mcp"):
                    rcs.append(rc_obj(f"module.retcon.google_cloud_run_v2_service.{img}", "module.retcon", "google_cloud_run_v2_service", img, ov, nv))
                elif img == "portal-backend":
                    rcs.append(rc_obj("google_cloud_run_v2_service.controller", "", "google_cloud_run_v2_service", "controller", ov, nv))
                    rcs.append(rc_obj("google_cloud_run_v2_service.worker", "", "google_cloud_run_v2_service", "worker", ov, nv))
                else:
                    rcs.append(rc_obj("google_cloud_run_v2_service.web", "", "google_cloud_run_v2_service", "web", ov, nv))
                oc[k] = {"actions": ["update" if ov is not None else "create"], "before": ov, "after": nv, "after_unknown": False}
            elif ov is not None:
                oc[k] = {"actions": ["no-op"], "before": ov, "after": ov, "after_unknown": False}
        if portal:
            q = tfv.get("TF_VAR_work_queue_name") or (pfx + "-work")
            chg = chg or tv(cur, "queue_name") != q
            no["queue_name"] = {"value": q}
            rev = tfv.get("TF_VAR_mcp_catalog_revision", tv(cur, "mcp_catalog_revision", ""))
            if tv(cur, "mcp_catalog_revision") != rev:
                chg = True
                oc["mcp_catalog_revision"] = {"actions": ["update"], "before": tv(cur, "mcp_catalog_revision"), "after": rev, "after_unknown": False}
                if cur and not any(r["address"] == "module.retcon.google_cloud_run_v2_service.mcp" for r in rcs):
                    rcs.append({"address": "module.retcon.google_cloud_run_v2_service.mcp", "mode": "managed", "type": "google_cloud_run_v2_service",
                                "name": "mcp", "change": {"actions": ["update"], "before": {"project": proj, "location": reg, "name": f"{pfx}-mcp", "rev": tv(cur, "mcp_catalog_revision")}, "after": {"project": proj, "location": reg, "name": f"{pfx}-mcp", "rev": rev}, "after_unknown": {}}})
            else:
                oc["mcp_catalog_revision"] = {"actions": ["no-op"], "before": rev, "after": rev, "after_unknown": False}
            no["mcp_catalog_revision"] = {"value": rev}
            for bk in ("intake_enabled", "schedules_paused"):
                bv = tfv.get("TF_VAR_" + bk, str(tv(cur, bk, False)).lower()) == "true"
                diff = tv(cur, bk) != bv
                chg = chg or diff
                no[bk] = {"value": bv}
                oc[bk] = {"actions": ["update" if diff else "no-op"], "before": tv(cur, bk), "after": bv, "after_unknown": False}
            if cur and tfv.get("TF_VAR_schedules_paused") == "true" and (tv(cur, "schedules_paused") is not True or tv(cur, "intake_enabled") is not False):
                rcs.append({"address": "module.retcon.google_cloud_scheduler_job.resume", "mode": "managed",
                            "type": "google_cloud_scheduler_job", "name": "resume",
                            "change": {"actions": ["update"], "before": {"project": proj, "region": reg, "name": f"{pfx}-resume", "paused": False}, "after": {"project": proj, "region": reg, "name": f"{pfx}-resume", "paused": True}, "after_unknown": {}}})
                rcs.append({"address": "google_cloud_run_v2_service.controller", "mode": "managed",
                            "type": "google_cloud_run_v2_service", "name": "controller",
                            "change": {"actions": ["update"], "before": {"project": proj, "location": reg, "name": f"{pfx}-controller", "intake": True}, "after": {"project": proj, "location": reg, "name": f"{pfx}-controller", "intake": False}, "after_unknown": {}}})
            no["spanner_instance"] = {"value": tfv.get("TF_VAR_spanner_instance", tv(cur, "spanner_instance", "test-inst"))}
            no["spanner_database"] = {"value": tfv.get("TF_VAR_spanner_database", tv(cur, "spanner_database", "support-portal"))}
            no["controller_url"] = {"value": st.get("controller_url", "https://ctrl.example.test")}
            no["portal_web_url"] = {"value": "https://portal.example.test"}
            no["dashboard_url"] = {"value": "https://dash.example.test"}
        else:
            if "TF_VAR_databases" in tfv:
                no["registry_json"] = {"value": tfv["TF_VAR_databases"]}
            no.setdefault("coordinator_url", {"value": "https://coord.example.test"})
        return (2 if chg else 0), {"format_version": "1.2", "variables": plan_vars, "resource_changes": rcs, "output_changes": oc}, no

    def gcloud(a):
        if a[:3] == ["config", "get-value", "account"]:
            print(tx(lambda s: s.get("active_account", "operator@example.com"))); return 0
        if a[:2] == ["auth", "print-identity-token"]:
            print(tx(lambda s: s.get("seed_token", "fake-id-token"))); return 0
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
            err = tx(lambda s: s.get("spanner_describe_error", ""))
            if err:
                print(err, file=sys.stderr)
                return 1
            if tx(lambda s: bool(s["spanner_dbs"].get(a[3]))):
                return 0
            print("ERROR: (gcloud.spanner.databases.describe) NOT_FOUND: Database not found", file=sys.stderr)
            return 1
        if a[:3] == ["spanner", "databases", "execute-sql"]:
            owner = tx(lambda s: s.get("db_owners", {}).get(a[3], ""))
            print(json.dumps({"rows": [[owner]] if owner else []}))
            return 0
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
        if a[:3] == ["tasks", "queues", "resume"]:
            rc = tx(lambda s: int(s["queue_resume_queue"].pop(0)) if s["queue_resume_queue"] else 0)
            if rc:
                print("FAILED_PRECONDITION", file=sys.stderr)
            else:
                tx(lambda s: s.__setitem__("queue_state", "RUNNING"))
            return rc
        if a[:3] == ["tasks", "queues", "pause"]:
            tx(lambda s: s.__setitem__("queue_state", "PAUSED")); return 0
        if a[:3] == ["tasks", "queues", "describe"]:
            v = tx(lambda s: s.get("queue_state", "RUNNING"))
            sys.stdout.write(v if v.endswith("\\n") else v + "\\n"); return 0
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
                        stub = json.dumps({"version": 4, "terraform_version": "1.10.5", "serial": 1, "lineage": "00000000-0000-4000-8000-000000000002", "outputs": {}, "resources": [], "check_results": None}, indent=2) + "\\n"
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
                return ["google_cloud_run_v2_service.web"] if s["outputs"].get(root) else []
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
            sp = tx(lambda s: s["registry_queue"].pop(0) if s["registry_queue"] else {"exit_code": 0, "stdout": '[{"id":"support-swarm","project":"test-proj","instance":"test-inst","database":"support-swarm"}]'})
            if sp.get("stderr"):
                print(sp["stderr"], file=sys.stderr)
            if sp.get("exit_code", 0) == 0:
                print(sp["stdout"])
            return int(sp.get("exit_code", 0))
        if a[:3] == ["run", "./cmd/retcon", "apply"]:
            cfg = a[a.index("-f") + 1] if "-f" in a else ""
            if not cfg or not os.path.isfile(cfg):
                print(f"missing manifest: {cfg}", file=sys.stderr); return 1
            sp = tx(lambda s: s["retcon_apply_queue"].pop(0) if s["retcon_apply_queue"] else {"exit_code": 0, "json": {"mode":"apply","changed":False,"applied":False,"mcp_catalog_changed":False,"mcp_catalog_digest":"0123456789abcdef","ddl_count":0,"metadata_change_count":0,"databases":[]}})
            if sp.get("stderr"):
                print(sp["stderr"], file=sys.stderr)
            if int(sp.get("exit_code", 0)) != 0:
                return int(sp["exit_code"])
            print(json.dumps(sp["json"]) if "--json" in a else "Database support-portal: no changes required.")
            return 0
        if a[:3] == ["run", "./cmd/migrate", "drop"]:
            db = os.environ.get("RETCON_DATABASE", "")
            tx(lambda s: s["spanner_dbs"].pop(db, None))
            return 0
        print(f"unexpected go: {a}", file=sys.stderr); return 98

    def uv_cmd(a):
        if a[:2] == ["run", "retcon-portal-bootstrap"]:
            def _u(s):
                if "--seed-only" not in a:
                    s["spanner_dbs"][os.environ.get("RETCON_DATABASE", "support-portal")] = True
                return 0
            return tx(_u)
        print(f"unexpected uv: {a}", file=sys.stderr); return 98

    tool, args = os.path.basename(sys.argv[0]), sys.argv[1:]
    def _log(s):
        s["seq"] += 1
        with open(LF, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({"seq": s["seq"], "tool": tool, "args": args, "cwd": os.getcwd(),
                                 "tf_data_dir": os.environ.get("TF_DATA_DIR", ""),
                                 "cloudsdk_project": os.environ.get("CLOUDSDK_CORE_PROJECT", ""),
                                 "tf_vars": {k: v for k, v in os.environ.items() if k.startswith("TF_VAR_")}}) + "\\n")
    tx(_log)
    fn = {"gcloud": gcloud, "terraform": terraform, "go": go_cmd, "uv": uv_cmd}.get(tool)
    if not fn:
        print(f"forbidden tool: {tool}", file=sys.stderr); sys.exit(99)
    sys.exit(fn(args))
    """
)


def _digest(image: str, ch: str = "a") -> str:
    return f"{REGISTRY}/{image}@sha256:{ch * 64}"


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
def repo_template(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Materialize one git-initialized minimal fixture from strict allowlisted files."""
    tpl = tmp_path_factory.mktemp("portal-deploy-repo-tpl")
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
    """Isolated wrapper environment with strict symlinked recording shims."""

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
                "controller_url": "https://ctrl.example.test",
                "outputs": {"runtime": {}, "support-portal": {}},
                "plan_queue": {},
                "apply_exit_queue": {},
                "build_failures": {},
                "retcon_apply_queue": [],
                "registry_queue": [],
                "queue_resume_queue": [],
                "queue_state": "RUNNING",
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


def _pt_env(**extra: str) -> dict[str, str]:
    return {
        "RETCON_SPANNER_PROJECT": PROJECT,
        "RETCON_SPANNER_INSTANCE": INSTANCE,
        "RETCON_PORTAL_DATABASE": PORTAL_DB,
        "RETCON_REGION": REGION,
        "RETCON_AR_REPO": AR_REPO,
        "RETCON_INVOKER_EMAIL": "op@example.com",
        **extra,
    }


def _img_env(stack: str, ch: str = "a") -> dict[str, str]:
    imgs = PORTAL_IMAGES if stack == "support-portal" else RUNTIME_IMAGES
    return {IMG_ENV[i]: _digest(i, ch) for i in imgs}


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


def _assert_no_mutations(
    cmds: list[dict[str, Any]], *, allow_placeholder_destroy: bool = False
) -> None:
    for c in cmds:
        t, a = c["tool"], c["args"]
        assert t not in ("gsutil", "curl", "wget"), t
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
                ["tasks", "queues", "resume"],
                ["tasks", "queues", "pause"],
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
        assert t not in ("uv", "seed_http"), a


class _SeedServer:
    """Loopback HTTP stub for controller ``POST /internal/seed`` recording into ``harness`` log."""

    def __init__(self, harness: DeployHarness) -> None:
        self._harness = harness
        self.queue: list[tuple[int, dict[str, Any] | str]] = []
        self.calls: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        outer = self

        class _Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                raw = self.rfile.read(length).decode("utf-8", errors="replace") if length else ""
                try:
                    body: Any = json.loads(raw) if raw else {}
                except json.JSONDecodeError:
                    body = raw
                auth = self.headers.get("Authorization", "")
                with outer._lock:
                    if outer.queue:
                        status, resp_obj = outer.queue.pop(0)
                    else:
                        status, resp_obj = (
                            200,
                            {
                                "seeded": True,
                                "already_seeded": False,
                                "seed_version": "1",
                                "slots_created": 20,
                                "intake_enabled": bool(
                                    isinstance(body, dict) and body.get("enable_intake")
                                ),
                            },
                        )
                    rec = {"path": self.path, "auth": auth, "body": body, "status": status}
                    outer.calls.append(rec)
                outer._append_log(rec)
                resp_text = resp_obj if isinstance(resp_obj, str) else json.dumps(resp_obj)
                payload = resp_text.encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, _fmt: str, *_args: object) -> None:
                return

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self.url = f"http://127.0.0.1:{self._server.server_address[1]}"

    def _append_log(self, rec: dict[str, Any]) -> None:
        lock_path = self._harness.state_dir / "lock"
        with open(lock_path, "a+") as lf:
            fcntl.flock(lf, fcntl.LOCK_EX)
            st = json.loads(self._harness.state_file.read_text(encoding="utf-8"))
            st["seq"] += 1
            self._harness.state_file.write_text(json.dumps(st), encoding="utf-8")
            with open(self._harness.log_file, "a", encoding="utf-8") as fh:
                fh.write(
                    json.dumps(
                        {
                            "seq": st["seq"],
                            "tool": "seed_http",
                            "args": [rec["path"]],
                            "auth": rec["auth"],
                            "body": rec["body"],
                            "status": rec["status"],
                            "tf_vars": {},
                        }
                    )
                    + "\n"
                )

    def __enter__(self) -> Self:
        self._thread.start()
        self._harness.update(controller_url=self.url)
        return self

    def __exit__(self, *_exc: object) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5.0)


def _apply_resp(changed: bool, digest: str, *, exit_code: int = 0) -> dict[str, Any]:
    return {
        "exit_code": exit_code,
        "json": {
            "mode": "apply",
            "changed": changed,
            "applied": changed,
            "mcp_catalog_changed": changed,
            "mcp_catalog_digest": digest,
            "ddl_count": 0,
            "metadata_change_count": 1 if changed else 0,
            "databases": [],
        },
    }


def test_workflow_portal_ownership_and_protected_names(harness: DeployHarness) -> None:
    """Workflow test: real protected portal names refused on isolated deploy/teardown; saved-plan pause/destroy."""
    # Platform deploy_plan.py rejects --stack support-portal with exit 2.
    plan_py = str(INFRA_DIR / "deploy_plan.py")
    dummy_out = harness.root / "outs.json"
    dummy_out.write_text("{}", encoding="utf-8")
    for argv in (
        ["inspect-live", "--stack", "support-portal", "--outputs-file", str(dummy_out)],
        ["resolve-preview", "--stack", "support-portal", "--outputs-file", str(dummy_out)],
        ["validate-images", "--stack", "support-portal"],
    ):
        res = subprocess.run(
            [sys.executable, plan_py, *argv], capture_output=True, text=True, check=False
        )
        assert res.returncode == 2, (argv, res.returncode, res.stderr)

    # Isolated runtime wrappers refuse real protected portal prefix/DB without ownership (zero mutations).
    build_bucket = f"{PROJECT}-retcon-build-sources"
    build_sa = f"retcon-build@{PROJECT}.iam.gserviceaccount.com"
    harness.update(
        buckets={BUCKET: True, build_bucket: True},
        ar_repos={AR_REPO: True},
        service_accounts={build_sa: True},
        spanner_dbs={"support-portal": True, "m14p-db": True, "foreign-db": True},
        db_owners={"support-portal": "support-portal", "m14p-db": "other-owner"},
    )
    rt_bad = _rt_env(
        RETCON_TFSTATE_PREFIX="retcon/support-portal",
        RETCON_NAME_PREFIX="m14r",
        RETCON_DATABASE="support-portal",
        **_img_env("runtime", "a"),
    )
    for script, args in (
        ("infra/deploy.sh", ("--skip-build",)),
        ("infra/teardown.sh", ("--pause",)),
        ("infra/teardown.sh", ("--yes", "--runtime-only", "--delete-database")),
    ):
        proc, cmds = harness.run(script, *args, env=rt_bad)
        assert proc.returncode != 0, (script, args)
        _assert_no_mutations(cmds, allow_placeholder_destroy=True)
    assert harness.read_state()["spanner_dbs"]["support-portal"] is True

    # Isolated runtime --reserve-ownership also refuses pre-existing portal state prefix in GCS.
    harness.update(gcs_objects=[f"gs://{BUCKET}/retcon/support-portal/default.tfstate"])
    proc, cmds = harness.run("infra/deploy.sh", "--reserve-ownership", "--skip-build", env=rt_bad)
    assert proc.returncode != 0
    _assert_no_mutations(cmds)
    harness.update(gcs_objects=[])

    iso_prefix = "retcon/runs/m14p/support-portal"
    iso_env = _pt_env(
        RETCON_TFSTATE_PREFIX=iso_prefix,
        RETCON_PORTAL_PREFIX="m14p",
        RETCON_PORTAL_DATABASE="m14p-db",
        **_img_env("support-portal", "a"),
    )
    own_dir = harness.state_dir_repo() / "ownership"

    # --reserve-ownership conflicts with --plan-only / --incremental and default prefix.
    for bad_args, bad_env in (
        (("--reserve-ownership",), _pt_env()),
        (("--reserve-ownership", "--plan-only"), iso_env),
        (("--reserve-ownership", "--incremental"), iso_env),
    ):
        proc, cmds = harness.run("demo/infra/portal-deploy.sh", *bad_args, env=bad_env)
        assert proc.returncode == 2 and cmds == [], (bad_args, proc.stderr)

    # Isolated portal teardown requires explicit RETCON_PORTAL_DATABASE and RETCON_SPANNER_INSTANCE.
    for drop_key in ("RETCON_PORTAL_DATABASE", "RETCON_SPANNER_INSTANCE"):
        missing_env = {k: v for k, v in iso_env.items() if k != drop_key}
        proc, cmds = harness.run(
            "demo/infra/portal-teardown.sh", "--destroy", "--yes", env=missing_env
        )
        assert proc.returncode != 0, drop_key
        _assert_no_mutations(cmds, allow_placeholder_destroy=True)

    # Conflicting TF_VAR_* overrides rejected before init/build/bootstrap/apply.
    for bad_tfv in (
        {"TF_VAR_project_id": "other-proj"},
        {"TF_VAR_region": "us-central1"},
        {"TF_VAR_name_prefix": "other"},
        {"TF_VAR_spanner_instance": "other-inst"},
        {"TF_VAR_spanner_database": "support-portal"},
    ):
        proc, cmds = harness.run(
            "demo/infra/portal-deploy.sh",
            "--reserve-ownership",
            "--skip-build",
            env={**iso_env, **bad_tfv},
        )
        assert proc.returncode == 2, (bad_tfv, proc.stderr)
        _assert_no_mutations(cmds)

    # --plan-only stays read-only and creates no ownership directory (I12).
    proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--plan-only", env=iso_env)
    assert proc.returncode == 0, proc.stderr
    _assert_no_mutations(cmds)
    assert not own_dir.exists()

    # --reserve-ownership refuses pre-existing unowned Spanner DB and uncertain describe errors (no reserved record).
    proc, cmds = harness.run(
        "demo/infra/portal-deploy.sh", "--reserve-ownership", "--skip-build", env=iso_env
    )
    assert proc.returncode == 1
    _assert_no_mutations(cmds)
    assert not own_dir.exists()

    harness.update(spanner_dbs={"support-portal": True, "foreign-db": True})
    for desc_err in (
        "ERROR: (gcloud.spanner.databases.describe) PERMISSION_DENIED: 403",
        "ERROR: (gcloud.spanner.databases.describe) UNAVAILABLE: transient",
    ):
        harness.update(spanner_describe_error=desc_err)
        proc, cmds = harness.run(
            "demo/infra/portal-deploy.sh", "--reserve-ownership", "--skip-build", env=iso_env
        )
        assert proc.returncode == 1, (desc_err, proc.returncode, proc.stderr)
        _assert_no_mutations(cmds)
        assert not own_dir.exists()
    harness.update(spanner_describe_error="")

    # Clean DB: reserve + deploy succeeds and writes active ownership record.
    harness.update(
        spanner_dbs={"support-portal": True, "foreign-db": True},
        retcon_apply_queue=[_apply_resp(True, "4444444444444444")],
    )
    if own_dir.exists():
        shutil.rmtree(own_dir)
    with _SeedServer(harness):
        proc, cmds = harness.run(
            "demo/infra/portal-deploy.sh", "--reserve-ownership", "--skip-build", env=iso_env
        )
        assert proc.returncode == 0, proc.stderr
    own_files = sorted(own_dir.glob("support-portal-*.json"))
    assert len(own_files) == 1
    own_file = own_files[0]
    assert stat.S_IMODE(own_file.stat().st_mode) == 0o600
    assert json.loads(own_file.read_text(encoding="utf-8"))["status"] == "active"

    # Conflicting TF_VAR_work_queue_name against an active ownership record is rejected.
    proc, cmds = harness.run(
        "demo/infra/portal-deploy.sh",
        "--skip-build",
        env={**iso_env, "TF_VAR_work_queue_name": "other-q"},
    )
    assert proc.returncode != 0
    _assert_no_mutations(cmds)

    # Cross-stack sibling collision: runtime --reserve-ownership cannot claim the portal's owned DB.
    proc, cmds = harness.run(
        "infra/deploy.sh",
        "--reserve-ownership",
        "--skip-build",
        env=_rt_env(
            RETCON_TFSTATE_PREFIX="retcon/runs/m14r-col/runtime",
            RETCON_NAME_PREFIX="m14r-col",
            RETCON_DATABASE="m14p-db",
            **_img_env("runtime", "a"),
        ),
    )
    assert proc.returncode != 0
    _assert_no_mutations(cmds)

    # Isolated portal-teardown --pause --plan-only and --destroy --plan-only are strictly read-only (I12).
    for action in ("--pause", "--destroy"):
        proc, cmds = harness.run(
            "demo/infra/portal-teardown.sh", action, "--plan-only", env=iso_env
        )
        assert proc.returncode == 0, (action, proc.stderr)
        _assert_no_mutations(cmds)
        assert json.loads(own_file.read_text(encoding="utf-8"))["status"] == "active"

    # Isolated --pause rejects plan updating a disallowed resource (e.g. web service).
    bad_pause = {
        "format_version": "1.2",
        "resource_changes": [
            {
                "address": "google_cloud_run_v2_service.web",
                "mode": "managed",
                "type": "google_cloud_run_v2_service",
                "name": "web",
                "change": {
                    "actions": ["update"],
                    "before": {"project": PROJECT, "location": REGION, "name": "m14p-web"},
                    "after": {"project": PROJECT, "location": REGION, "name": "m14p-web"},
                    "after_unknown": {},
                },
            }
        ],
    }
    harness.update(plan_queue={"support-portal": [{"exit_code": 2, "plan_json": bad_pause}]})
    proc, cmds = harness.run("demo/infra/portal-teardown.sh", "--pause", env=iso_env)
    assert proc.returncode != 0
    _assert_no_mutations(cmds)

    # Foreign DB target in --drop-database is rejected before any TF mutation.
    proc, cmds = harness.run(
        "demo/infra/portal-teardown.sh",
        "--destroy",
        "--yes",
        "--drop-database",
        env={**iso_env, "RETCON_PORTAL_DATABASE": "foreign-db"},
    )
    assert proc.returncode != 0
    _assert_no_mutations(cmds, allow_placeholder_destroy=True)
    assert harness.read_state()["spanner_dbs"]["foreign-db"] is True

    # Destroy with --drop-database uses saved plan, refuses wrong portal.Meta owner, keeps status=destroying.
    proc, cmds = harness.run(
        "demo/infra/portal-teardown.sh", "--destroy", "--yes", "--drop-database", env=iso_env
    )
    assert proc.returncode != 0
    assert _tf(cmds, "destroy") == []
    assert len(_tf(cmds, "apply", "support-portal")) == 1
    assert "m14p-db" in harness.read_state()["spanner_dbs"]
    assert json.loads(own_file.read_text(encoding="utf-8"))["status"] == "destroying"

    # Retry with matching portal.Meta owner='support-portal' drops owned DB cleanly.
    harness.update(db_owners={"support-portal": "support-portal", "m14p-db": "support-portal"})
    proc, cmds = harness.run(
        "demo/infra/portal-teardown.sh", "--destroy", "--yes", "--drop-database", env=iso_env
    )
    assert proc.returncode == 0, proc.stderr
    assert "m14p-db" not in harness.read_state()["spanner_dbs"]
    assert harness.read_state()["spanner_dbs"]["support-portal"] is True
    assert json.loads(own_file.read_text(encoding="utf-8"))["status"] == "destroying"
