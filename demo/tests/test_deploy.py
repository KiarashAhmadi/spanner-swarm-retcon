"""Offline command-recording wrapper tests for portal deployment orchestration (MI.6, M14.2).

Covers ``demo/infra/portal-deploy.sh``, ``demo/infra/portal-teardown.sh``,
``demo/infra/build-images.sh``, ``demo/infra/portal_inputs.py``, and
``demo/infra/portal_plan.py`` (plus cross-stack invalidation isolation against
``infra/deploy.sh``) using a strict-allowlist minimal synthetic repository
fixture in ``tmp_path`` and ``PATH``-prepended recording shims for ``gcloud``,
``terraform``, ``go``, and ``uv`` (plus fail-closed stubs for ``gsutil``,
``curl``, and ``wget``). Real cloud/Retcon/portal/Terraform environment variables
are stripped. Never accesses real cloud resources or a Spanner emulator.

Invariant coverage:
- **I12**: ``test_i12_portal_plan_only_is_read_only_preserves_queue_and_markers``
  verifies read-only ``--plan-only`` previews mutate nothing.
- All ``test_workflow_*`` functions are pure workflow tests (no core invariant).
"""

from __future__ import annotations

import contextlib
import copy
import fcntl
import importlib.util
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import textwrap
import threading
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import StringIO
from pathlib import Path
from typing import Any, Self

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
INFRA_DIR = REPO_ROOT / "infra"
DEMO_INFRA_DIR = REPO_ROOT / "demo" / "infra"

PROJECT, REGION, AR_REPO = "test-proj", "europe-west1", "retcon"
INSTANCE, RUNTIME_DB, PORTAL_DB = "test-inst", "test-db", "support-portal"
BUCKET = f"{PROJECT}-retcon-tfstate"
REGISTRY = f"{REGION}-docker.pkg.dev/{PROJECT}/{AR_REPO}"

RUNTIME_IMAGES = ("controlplane", "dashboard", "mcp")
PORTAL_IMAGES = ("controlplane", "dashboard", "mcp", "portal-backend", "portal-web")
IMG_KEY = {i: f"{i.replace('-', '_')}_image" for i in PORTAL_IMAGES}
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
def runtime_inputs_mod() -> Any:
    return _load_mod("retcon_deploy_inputs_demo_t", INFRA_DIR / "deploy_inputs.py")


@pytest.fixture(scope="module")
def portal_inputs_mod() -> Any:
    return _load_mod("retcon_portal_inputs_demo_t", DEMO_INFRA_DIR / "portal_inputs.py")


@pytest.fixture(scope="module")
def portal_plan_mod() -> Any:
    return _load_mod("retcon_portal_plan_demo_t", DEMO_INFRA_DIR / "portal_plan.py")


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

    def baselines(self, stack: str) -> list[Path]:
        d = self.state_dir_repo()
        return sorted(d.glob(f"{stack}-*.json")) if d.is_dir() else []

    def markers(self) -> list[Path]:
        d = self.state_dir_repo()
        return sorted(d.glob("catalog-refresh-*.json")) if d.is_dir() else []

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


def _rt_outs(ch: str = "a") -> dict[str, Any]:
    return {IMG_KEY[i]: {"value": _digest(i, ch)} for i in RUNTIME_IMAGES} | {
        "coordinator_url": {"value": "https://coord.example.test"}
    }


def _pt_outs(
    ch: str = "a",
    *,
    rev: str = "r1-0123456789abcdef",
    intake: bool = True,
    paused: bool = False,
    queue: str = "portal-work",
    controller_url: str = "https://ctrl.example.test",
    legacy: bool = False,
) -> dict[str, Any]:
    out: dict[str, Any] = {
        **{IMG_KEY[i]: {"value": _digest(i, ch)} for i in PORTAL_IMAGES},
        "queue_name": {"value": queue},
        "spanner_instance": {"value": INSTANCE},
        "spanner_database": {"value": PORTAL_DB},
        "controller_url": {"value": controller_url},
        "portal_web_url": {"value": "https://portal.example.test"},
        "dashboard_url": {"value": "https://dash.example.test"},
    }
    if not legacy:
        out.update(
            {
                "mcp_catalog_revision": {"value": rev},
                "intake_enabled": {"value": intake},
                "schedules_paused": {"value": paused},
            }
        )
    return out


_STALE_PORTAL_REF_RE = re.compile(
    r"(?<!demo/)infra/"
    r"(?:portal-deploy\.sh|portal-teardown\.sh|support-portal\.example\.yaml"
    r"|terraform/live/support-portal|build-images\.sh\s+--(?:with-portal|portal-only))"
)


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


def _seed_portal_baseline(
    h: DeployHarness,
    inputs_mod: Any,
    work_dir: Path,
    ch: str = "a",
    *,
    rev: str = "r1-0123456789abcdef",
    queue: str = "portal-work",
) -> Path:
    """Write a verified portal baseline in-process to avoid redundant full builds."""
    settings = {
        "project": PROJECT,
        "region": REGION,
        "spanner_instance": INSTANCE,
        "spanner_database": PORTAL_DB,
        "name_prefix": "portal",
        "ar_repo": AR_REPO,
        "build_bucket": f"{PROJECT}-retcon-build-sources",
        "enable_iap": "true",
        "staff_iap_members": '["user:op@example.com"]',
        "operator_iap_members": '["user:op@example.com"]',
        "supervisor_emails": '["op@example.com"]',
        "extra_invokers": '["user:op@example.com"]',
        "seed_invokers": '["user:op@example.com"]',
        "allow_web_impersonation": "false",
        "portal_max_slots": "",
    }
    work_dir.mkdir(parents=True, exist_ok=True)
    sf, of, ef, df, ff = (work_dir / n for n in ("s.json", "o.json", "e.json", "d.json", "f.json"))
    sf.write_text(json.dumps(settings), encoding="utf-8")
    of.write_text(json.dumps(_pt_outs(ch, rev=rev, queue=queue)), encoding="utf-8")
    scope = [
        "--stack",
        "support-portal",
        "--backend",
        f"gs://{BUCKET}/retcon/support-portal",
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
    df.write_text(json.dumps({i: _digest(i, ch) for i in PORTAL_IMAGES}), encoding="utf-8")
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
    return h.baselines("support-portal")[0]


def test_workflow_portal_validators_and_hardening(portal_plan_mod: Any, tmp_path: Path) -> None:
    """Workflow test: portal TF output checks, symlink marker, trimmed rev, zero eval, no format_principal."""
    assert "format_principal" not in (DEMO_INFRA_DIR / "portal-deploy.sh").read_text(
        encoding="utf-8"
    )

    of = tmp_path / "bad_out.json"
    for bad_out in (
        {"queue_name": "bare-string"},
        {"mcp_catalog_revision": {}},
        {**_pt_outs(), "spanner_instance": {"value": 123}},
        {**_pt_outs(), "schedules_paused": {"value": "true"}},
    ):
        of.write_text(json.dumps(bad_out), encoding="utf-8")
        assert (
            portal_plan_mod.main(
                [
                    "inspect-live",
                    "--stack",
                    "support-portal",
                    "--outputs-file",
                    str(of),
                    "--require-all",
                ]
            )
            == 2
        )

    sdir = tmp_path / "st"
    sdir.mkdir()
    mpath = portal_plan_mod.catalog_marker_path(
        sdir, BUCKET, "retcon/support-portal", PROJECT, REGION, "portal", INSTANCE, PORTAL_DB
    )
    mpath.symlink_to(tmp_path / "missing-target")
    margs = [
        "--state-dir",
        str(sdir),
        "--backend-bucket",
        BUCKET,
        "--backend-prefix",
        "retcon/support-portal",
        "--project",
        PROJECT,
        "--region",
        REGION,
        "--name-prefix",
        "portal",
        "--spanner-instance",
        INSTANCE,
        "--spanner-database",
        PORTAL_DB,
    ]
    res = subprocess.run(
        [sys.executable, str(DEMO_INFRA_DIR / "portal_plan.py"), "catalog-marker", "read", *margs],
        capture_output=True,
        check=False,
    )
    assert res.returncode == 0
    assert (
        b"MARKER_EXISTS\x00true\x00" in res.stdout and b"MARKER_CORRUPT\x00true\x00" in res.stdout
    )
    assert mpath.is_symlink()

    aj = tmp_path / "apply.json"
    aj.write_text(json.dumps(_apply_resp(False, "0123456789abcdef")["json"]), encoding="utf-8")
    res = subprocess.run(
        [
            sys.executable,
            str(DEMO_INFRA_DIR / "portal_plan.py"),
            "catalog-decide",
            "--apply-json-file",
            str(aj),
            "--current-revision",
            "  r1-0123456789abcdef  ",
        ],
        capture_output=True,
        check=False,
    )
    assert res.returncode == 0
    assert (
        b"REFRESH_NEEDED\x00false\x00" in res.stdout
        and b"TARGET_REV\x00r1-0123456789abcdef\x00" in res.stdout
    )
    res_p = subprocess.run(
        [
            sys.executable,
            str(DEMO_INFRA_DIR / "portal_plan.py"),
            "catalog-decide",
            "--apply-json-file",
            str(aj),
            "--current-revision",
            "r1-0123456789abcdef",
            "--prior-marker-status",
            "pending",
            "--prior-marker-target",
            "  r2-0123456789abcdef  ",
        ],
        capture_output=True,
        check=False,
    )
    assert res_p.returncode == 0 and b"TARGET_REV\x00r2-0123456789abcdef\x00" in res_p.stdout

    # Zero `eval` in demo/infra shell scripts.
    for rel in (
        "demo/infra/build-images.sh",
        "demo/infra/portal-deploy.sh",
        "demo/infra/portal-teardown.sh",
    ):
        for line in (REPO_ROOT / rel).read_text(encoding="utf-8").splitlines():
            code = line.split("#", 1)[0]
            assert not re.search(r"(?<![A-Za-z0-9_-])eval(?![A-Za-z0-9_-])", code), (
                f"eval found in {rel}: {line}"
            )


def _check_portal_incremental(
    portal_plan_mod: Any,
    tmp_path: Path,
    plan: dict[str, Any],
    cur: dict[str, str],
    exp: dict[str, str],
    changed: list[str],
) -> int:
    pf = tmp_path / "plan.json"
    pf.write_text(json.dumps(plan), encoding="utf-8")
    with contextlib.redirect_stdout(StringIO()), contextlib.redirect_stderr(StringIO()):
        return int(
            portal_plan_mod.main(
                [
                    "check-incremental",
                    str(pf),
                    "--stack",
                    "support-portal",
                    "--current-images-json",
                    json.dumps(cur),
                    "--expected-images-json",
                    json.dumps(exp),
                    "--changed-images-json",
                    json.dumps(changed),
                ]
            )
        )


def test_workflow_portal_incremental_plan_allowlist_and_rejects(
    portal_plan_mod: Any, tmp_path: Path
) -> None:
    """Workflow test: portal-backend fan-out (controller + worker) and fail-closed rejections."""
    cur = {i: _digest(i, "a") for i in PORTAL_IMAGES}
    exp = {**cur, "portal-backend": _digest("portal-backend", "b")}
    ctrl = _rc(
        "google_cloud_run_v2_service.controller",
        "",
        "google_cloud_run_v2_service",
        "controller",
        cur["portal-backend"],
        exp["portal-backend"],
    )
    work = _rc(
        "google_cloud_run_v2_service.worker",
        "",
        "google_cloud_run_v2_service",
        "worker",
        cur["portal-backend"],
        exp["portal-backend"],
    )
    base_plan: dict[str, Any] = {
        "format_version": "1.2",
        "resource_changes": [ctrl, work],
        "output_changes": {
            "portal_backend_image": {
                "actions": ["update"],
                "before": cur["portal-backend"],
                "after": exp["portal-backend"],
                "after_unknown": False,
            },
            "mcp_catalog_revision": {"actions": ["no-op"], "before": "r1-0", "after": "r1-0"},
        },
    }
    assert (
        _check_portal_incremental(
            portal_plan_mod, tmp_path, base_plan, cur, exp, ["portal-backend"]
        )
        == 0
    )

    for case in (
        "missing_worker",
        "missing_controller",
        "unchanged_updated_web",
        "bad_output_intake",
        "output_mismatch",
        "create_iam",
        "replace",
        "env_change",
        "bad_unknown",
        "stale_guard_noop",
    ):
        plan = copy.deepcopy(base_plan)
        c_exp, c_chg = exp, ["portal-backend"]
        if case == "missing_worker":
            plan["resource_changes"] = [plan["resource_changes"][0]]
        elif case == "missing_controller":
            plan["resource_changes"] = [plan["resource_changes"][1]]
        elif case == "unchanged_updated_web":
            plan["resource_changes"].append(
                _rc(
                    "google_cloud_run_v2_service.web",
                    "",
                    "google_cloud_run_v2_service",
                    "web",
                    cur["portal-web"],
                    _digest("portal-web", "c"),
                )
            )
        elif case == "bad_output_intake":
            plan["output_changes"]["intake_enabled"] = {
                "actions": ["update"],
                "before": False,
                "after": True,
            }
        elif case == "output_mismatch":
            plan["output_changes"]["portal_backend_image"]["after"] = _digest("portal-backend", "9")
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
        elif case == "replace":
            plan["resource_changes"][0]["change"]["actions"] = ["delete", "create"]
        elif case == "env_change":
            plan["resource_changes"][0]["change"]["after"]["template"][0]["containers"][0]["env"][
                0
            ]["value"] = "2"
        elif case == "bad_unknown":
            plan["resource_changes"][0]["change"]["after_unknown"]["ingress"] = True
        elif case == "stale_guard_noop":
            c_exp, c_chg = {**cur, "controlplane": _digest("controlplane", "b")}, ["controlplane"]
            plan["resource_changes"] = [
                _rc(
                    "module.retcon.google_cloud_run_v2_service.coordinator",
                    "module.retcon",
                    "google_cloud_run_v2_service",
                    "coordinator",
                    cur["controlplane"],
                    c_exp["controlplane"],
                ),
                _rc(
                    'module.retcon.google_cloud_run_v2_job.guard["db-a"]',
                    "module.retcon",
                    "google_cloud_run_v2_job",
                    "guard",
                    cur["controlplane"],
                    cur["controlplane"],
                    job=True,
                    idx="db-a",
                    actions=["no-op"],
                ),
            ]
            plan["output_changes"] = {}
        assert _check_portal_incremental(portal_plan_mod, tmp_path, plan, cur, c_exp, c_chg) != 0, (
            case
        )

    # mcp_b[0] is disallowed on support-portal stack.
    exp_mcp = {**cur, "mcp": _digest("mcp", "b")}
    mcp_plan = {
        "format_version": "1.2",
        "resource_changes": [
            _rc(
                "module.retcon.google_cloud_run_v2_service.mcp",
                "module.retcon",
                "google_cloud_run_v2_service",
                "mcp",
                cur["mcp"],
                exp_mcp["mcp"],
            ),
            _rc(
                "google_cloud_run_v2_service.mcp_b[0]",
                "",
                "google_cloud_run_v2_service",
                "mcp_b",
                cur["mcp"],
                exp_mcp["mcp"],
                idx=0,
            ),
        ],
        "output_changes": {
            "mcp_image": {
                "actions": ["update"],
                "before": cur["mcp"],
                "after": exp_mcp["mcp"],
                "after_unknown": False,
            }
        },
    }
    assert (
        _check_portal_incremental(portal_plan_mod, tmp_path, mcp_plan, cur, exp_mcp, ["mcp"]) != 0
    )


def test_i12_portal_plan_only_is_read_only_preserves_queue_and_markers(
    harness: DeployHarness, portal_plan_mod: Any
) -> None:
    """I12: portal --plan-only never mutates infra/markers, preserves queue, ignores caller overrides."""
    for args, extra, rc in (
        (("--incremental", "--plan-only"), {}, 2),
        (("--incremental", "--skip-build"), {}, 2),
        (("--incremental", "--skip-bootstrap"), {}, 2),
        (("--incremental", "--enable-intake"), {}, 2),
        (("--incremental", "--allow-deletions"), {}, 2),
        (("--concurrency",), {}, 2),
        (("--plan-only",), {"PORTAL_WORKER_INSTANCES": "1"}, 1),
    ):
        proc, cmds = harness.run("demo/infra/portal-deploy.sh", *args, env=_pt_env(**extra))
        assert proc.returncode == rc and cmds == [], (args, proc.stderr)

    proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--plan-only", env=_pt_env())
    assert proc.returncode != 0
    assert "./demo/infra/portal-deploy.sh" in proc.stderr
    assert not _STALE_PORTAL_REF_RE.search(proc.stderr)
    _assert_no_mutations(cmds)
    harness.update(buckets={BUCKET: True})
    proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--plan-only", env=_pt_env())
    assert proc.returncode != 0 and "placeholder" in proc.stderr.lower()
    assert "./demo/infra/build-images.sh --with-portal --env" in proc.stderr
    assert "./demo/infra/portal-deploy.sh" in proc.stderr
    assert not _STALE_PORTAL_REF_RE.search(proc.stderr)
    _assert_no_mutations(cmds)

    st = harness.read_state()
    st["outputs"]["support-portal"] = _pt_outs("a", legacy=True)
    harness.write_state(st)
    proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--plan-only", env=_pt_env())
    assert proc.returncode == 0 and "missing newer Terraform output(s)" in proc.stdout
    assert "demo/infra/terraform/live/support-portal" in proc.stdout
    assert not _STALE_PORTAL_REF_RE.search(proc.stdout)
    assert _tf_chdir(_tf(cmds, "plan", "support-portal")[0]) == str(
        harness.repo / "demo/infra/terraform/live/support-portal"
    )
    _assert_no_mutations(cmds)

    rev1, rev2 = "r1-0123456789abcdef", "r2-fedcba9876543210"
    st["outputs"]["support-portal"] = _pt_outs("a", rev=rev1, intake=False, queue="custom-q")
    harness.write_state(st)
    mpath = portal_plan_mod.catalog_marker_path(
        harness.state_dir_repo(),
        BUCKET,
        "retcon/support-portal",
        PROJECT,
        REGION,
        "portal",
        INSTANCE,
        PORTAL_DB,
    )
    mpath.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps({"status": "pending", "base_revision": rev1, "target_revision": rev2})
    mpath.write_text(payload, encoding="utf-8")
    proc, cmds = harness.run(
        "demo/infra/portal-deploy.sh",
        "--plan-only",
        env=_pt_env(
            TF_VAR_mcp_catalog_revision="r9-0000000000000000", TF_VAR_intake_enabled="false"
        ),
    )
    assert proc.returncode == 0 and "Catalog refresh: PENDING" in proc.stdout
    assert "Staged intake transition: current=false -> stage1=false -> final=true" in proc.stdout
    pv = _tf(cmds, "plan", "support-portal")[0]["tf_vars"]
    assert (
        pv["TF_VAR_work_queue_name"] == "custom-q"
        and pv["TF_VAR_mcp_catalog_revision"] == rev2
        and pv["TF_VAR_intake_enabled"] == "true"
    )
    assert mpath.read_text() == payload
    _assert_no_mutations(cmds)

    conv = json.dumps({"status": "pending", "base_revision": "", "target_revision": rev1})
    mpath.write_text(conv, encoding="utf-8")
    st["plan_queue"]["support-portal"] = [{"exit_code": 0}, {"exit_code": 1, "stderr": "err"}]
    harness.write_state(st)
    proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--plan-only", env=_pt_env())
    assert proc.returncode == 0 and "converged" in proc.stdout and mpath.read_text() == conv
    _assert_no_mutations(cmds)
    proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--plan-only", env=_pt_env())
    assert proc.returncode == 1
    _assert_no_mutations(cmds)

    mpath.unlink()
    mpath.symlink_to(harness.root / "nonexistent-marker-target")
    proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--incremental", env=_pt_env())
    assert proc.returncode != 0 and cmds == [] and mpath.is_symlink()


def _flow_portal_full_matrix(harness: DeployHarness) -> None:
    """Workflow test: portal full rollout, incremental dependency matrix, and custom queue."""
    d1 = "1111111111111111"
    with _SeedServer(harness):
        harness.update(retcon_apply_queue=[_apply_resp(True, d1)])
        proc, cmds = harness.run(
            "demo/infra/portal-deploy.sh", env=_pt_env(TF_VAR_work_queue_name="custom-q")
        )
        assert proc.returncode == 0, proc.stderr
        build_applies = _tf(cmds, "apply", "build")
        assert len(build_applies) == 1 and _builds(cmds) == list(PORTAL_IMAGES)
        assert _tf_chdir(build_applies[0]) == str(harness.repo / "infra/terraform/live/build")
        assert harness.read_state()["max_concurrent"] <= 2 and harness.markers() == []
        submitted_by_image = {s["image"]: s["files"] for s in harness.read_state()["submitted"]}
        assert all(
            not any(f.startswith(("demo/infra/", "demo/portal/")) for f in files)
            for files in submitted_by_image.values()
        )
        assert not any(
            f.startswith(("dashboard/", "web/src/operator"))
            for f in submitted_by_image["portal-web"]
        )
        assert "web/src/support/main.tsx" in submitted_by_image["portal-web"]
        assert not any(
            f.startswith(("demo/", "web/src/support/")) or f.endswith(".support")
            for f in submitted_by_image["dashboard"]
        )
        assert not any(
            c["tool"] == "gcloud" and c["args"][:3] == ["run", "services", "update"] for c in cmds
        )
        assert not any(c["tool"] == "uv" and "--seed" in c["args"] for c in cmds)

        applies = _tf(cmds, "apply", "support-portal")
        ra = next(c for c in cmds if c["tool"] == "go" and "apply" in c["args"])
        seed = next(c for c in cmds if c["tool"] == "seed_http")
        res = next(
            c
            for c in cmds
            if c["tool"] == "gcloud" and c["args"][:3] == ["tasks", "queues", "resume"]
        )
        assert len(applies) == 3 and "--json" in ra["args"]
        assert str(harness.repo / "demo/infra/support-portal.example.yaml") in ra["args"]
        assert all(
            _tf_chdir(c) == str(harness.repo / "demo/infra/terraform/live/support-portal")
            for c in applies
        )
        assert (
            applies[0]["seq"]
            < ra["seq"]
            < applies[1]["seq"]
            < seed["seq"]
            < applies[2]["seq"]
            < res["seq"]
        )
        assert seed["args"] == ["/internal/seed"]
        assert seed["auth"] == "Bearer fake-id-token"
        assert seed["body"] == {"enable_intake": True}
        assert applies[0]["cloudsdk_project"] == PROJECT
        assert applies[0]["tf_vars"]["TF_VAR_seed_invokers"] == '["user:op@example.com"]'
        assert applies[0]["tf_vars"]["TF_VAR_allow_web_impersonation"] == "false"
        assert applies[1]["tf_vars"]["TF_VAR_mcp_catalog_revision"] == f"r1-{d1}"
        assert (
            applies[1]["tf_vars"]["TF_VAR_intake_enabled"] == "false"
            and applies[2]["tf_vars"]["TF_VAR_intake_enabled"] == "true"
        )
        assert res["args"][3] == "custom-q"

    proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--incremental", env=_pt_env())
    assert proc.returncode == 0 and _builds(cmds) == [] and _tf(cmds, "apply") == []
    assert _tf(cmds, "plan", "support-portal")[0]["tf_vars"]["TF_VAR_work_queue_name"] == "custom-q"

    for rel, edit, exp_b in (
        ("demo/portal/web/src/support/supportOnly.ts", "export const s2 = 2;\n", ["portal-web"]),
        ("dashboard/main.go", "// proxy\n", ["dashboard"]),
        ("demo/portal/main.go", "// portal proxy\n", ["portal-web"]),
        ("mcp/src/retcon_mcp/_internal/client.py", "V = 2\n", ["mcp"]),
        ("demo/src/retcon_demo/portal/worker.py", "W = 2\n", ["portal-backend"]),
    ):
        harness.edit(rel, edit)
        proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--incremental", env=_pt_env())
        assert (
            proc.returncode == 0
            and _builds(cmds) == exp_b
            and len(_tf(cmds, "apply", "support-portal")) == 1
        )
        assert not any(c["tool"] in ("uv", "go") for c in cmds)
        assert not any(
            c["tool"] == "gcloud" and c["args"][:3] == ["tasks", "queues", "resume"] for c in cmds
        )

    for rel in (
        "demo/src/retcon_demo/portal/bootstrap.py",
        "demo/src/retcon_demo/portal/mcp_client.py",
        "demo/src/retcon_demo/portal/pending_ops.py",
        "demo/infra/terraform/live/support-portal/main.tf",
    ):
        orig = harness.edit(rel, "\n# change\n")
        proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--incremental", env=_pt_env())
        assert proc.returncode != 0 and _builds(cmds) == [] and _tf(cmds, "apply") == []
        assert "./demo/infra/portal-deploy.sh" in proc.stderr
        assert not _STALE_PORTAL_REF_RE.search(proc.stderr)
        harness.restore(rel, orig)


def _flow_portal_pause_and_overrides(harness: DeployHarness) -> None:
    """Workflow helper: pause preserves revision/queue; incremental preserves paused state."""
    d1 = "1111111111111111"
    proc, cmds = harness.run(
        "demo/infra/portal-teardown.sh",
        "--pause",
        env=_pt_env(TF_VAR_mcp_catalog_revision="r99-stale0000000000"),
    )
    assert proc.returncode == 0
    pa = _tf(cmds, "apply", "support-portal")[0]["tf_vars"]
    assert (
        pa["TF_VAR_mcp_catalog_revision"] == f"r1-{d1}"
        and pa["TF_VAR_schedules_paused"] == "true"
        and pa["TF_VAR_intake_enabled"] == "false"
    )

    harness.edit("demo/portal/web/src/support/supportOnly.ts", "export const s3 = 3;\n")
    proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--incremental", env=_pt_env())
    assert proc.returncode == 0 and _builds(cmds) == ["portal-web"]
    iv = _tf(cmds, "apply", "support-portal")[0]["tf_vars"]
    assert (
        iv["TF_VAR_intake_enabled"] == "false"
        and iv["TF_VAR_schedules_paused"] == "true"
        and iv["TF_VAR_work_queue_name"] == "custom-q"
    )
    assert not any(
        c["tool"] == "gcloud" and c["args"][:3] == ["tasks", "queues", "resume"] for c in cmds
    )

    for extra in (
        {"PORTAL_SCHEDULES_PAUSED": "false"},
        {"TF_VAR_intake_enabled": "true"},
        {"TF_VAR_mcp_catalog_revision": f"r2-{d1}"},
        {"TF_VAR_work_queue_name": "other-q"},
    ):
        proc, cmds = harness.run(
            "demo/infra/portal-deploy.sh", "--incremental", env=_pt_env(**extra)
        )
        assert proc.returncode != 0 and _builds(cmds) == []
    for outs in (_pt_outs("a", legacy=True), _pt_outs("a", rev="")):
        harness.update(outputs={"runtime": {}, "support-portal": outs})
        proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--incremental", env=_pt_env())
        assert proc.returncode != 0 and _builds(cmds) == []


def _flow_portal_catalog_refresh(harness: DeployHarness) -> None:
    """Workflow test: no-op revision stability, interrupted refresh retry, skip-bootstrap, queue resume."""
    d1, d2, d3 = "1111111111111111", "2222222222222222", "3333333333333333"
    sb = _pt_env(**_img_env("support-portal", "a"))
    with _SeedServer(harness) as srv:
        harness.update(
            buckets={BUCKET: True},
            ar_repos={AR_REPO: True},
            spanner_dbs={PORTAL_DB: True},
            build_applied=True,
            outputs={
                "runtime": {},
                "support-portal": _pt_outs(
                    "a", rev=f"r1-{d1}", intake=True, controller_url=srv.url
                ),
            },
            retcon_apply_queue=[_apply_resp(False, d1)],
        )

        proc, cmds = harness.run(
            "demo/infra/portal-deploy.sh",
            "--skip-build",
            "--skip-bootstrap",
            "--enable-intake",
            env=sb,
        )
        assert (
            proc.returncode == 0
            and _tf(cmds, "apply", "support-portal") == []
            and harness.markers() == []
        )

        harness.update(retcon_apply_queue=[_apply_resp(False, d1, exit_code=1)])
        proc, _ = harness.run(
            "demo/infra/portal-deploy.sh",
            "--skip-build",
            "--skip-bootstrap",
            "--enable-intake",
            env=sb,
        )
        assert (
            proc.returncode != 0
            and json.loads(harness.markers()[0].read_text())["status"] == "applying"
        )
        proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--incremental", env=_pt_env())
        assert proc.returncode != 0 and _builds(cmds) == [] and _tf(cmds, "init") == []

        harness.update(
            retcon_apply_queue=[_apply_resp(True, d2)], apply_exit_queue={"support-portal": [0, 1]}
        )
        proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--skip-build", env=sb)
        assert proc.returncode != 0 and json.loads(harness.markers()[0].read_text()) == {
            "base_revision": f"r1-{d1}",
            "status": "pending",
            "target_revision": f"r2-{d2}",
        }
        assert not any(c["tool"] == "seed_http" for c in cmds)
        assert not any(c["tool"] == "uv" and "--seed" in c["args"] for c in cmds)

        harness.update(
            retcon_apply_queue=[_apply_resp(False, d2)], apply_exit_queue={"support-portal": []}
        )
        proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--skip-build", env=sb)
        assert proc.returncode == 0 and harness.markers() == []
        assert sum(1 for c in cmds if c["tool"] == "seed_http") == 1
        op = harness.read_state()["outputs"]["support-portal"]
        assert (
            op["mcp_catalog_revision"]["value"] == f"r2-{d2}"
            and op["intake_enabled"]["value"] is True
        )

        for bad_resp in (
            (500, {"error": "seed failed"}),
            (200, {"seeded": False, "intake_enabled": False}),
            (200, {"seeded": True, "intake_enabled": False}),
        ):
            srv.queue.append(bad_resp)
            harness.update(retcon_apply_queue=[_apply_resp(False, d2)])
            proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--skip-build", env=sb)
            assert proc.returncode != 0, bad_resp
            cur_out = harness.read_state()["outputs"]["support-portal"]
            assert cur_out["intake_enabled"]["value"] is False
            assert not any(
                c["tool"] == "gcloud" and c["args"][:3] == ["tasks", "queues", "resume"]
                for c in cmds
            )

        harness.update(retcon_apply_queue=[_apply_resp(False, d2)])
        proc, _ = harness.run("demo/infra/portal-deploy.sh", "--skip-build", env=sb)
        assert proc.returncode == 0, proc.stderr
        assert harness.read_state()["outputs"]["support-portal"]["intake_enabled"]["value"] is True

    harness.edit("demo/src/retcon_demo/portal/bootstrap.py", "B = 2\n")
    harness.update(retcon_apply_queue=[_apply_resp(True, d3)])
    proc, _ = harness.run(
        "demo/infra/portal-deploy.sh", "--skip-bootstrap", "--enable-intake", env=_pt_env()
    )
    assert proc.returncode == 0 and harness.baselines("support-portal") == []
    op = harness.read_state()["outputs"]["support-portal"]
    assert (
        op["mcp_catalog_revision"]["value"] == f"r3-{d3}" and op["intake_enabled"]["value"] is True
    )

    sb_cur = _pt_env(**{IMG_ENV[i]: op[IMG_KEY[i]]["value"] for i in PORTAL_IMAGES})
    for q_state, expect_ok in (("PAUSED", False), ("  RUNNING\r\n", True)):
        harness.update(
            retcon_apply_queue=[_apply_resp(False, d3)], queue_resume_queue=[1], queue_state=q_state
        )
        proc, cmds = harness.run(
            "demo/infra/portal-deploy.sh",
            "--skip-build",
            "--skip-bootstrap",
            "--enable-intake",
            env=sb_cur,
        )
        assert (proc.returncode == 0) is expect_ok, (q_state, proc.stderr)
        assert any(
            c["tool"] == "gcloud" and c["args"][:3] == ["tasks", "queues", "describe"] for c in cmds
        )


def _flow_portal_parallel_build_failure(harness: DeployHarness, bfile: Path) -> None:
    """Workflow helper: portal parallel build failure never applies or corrupts baseline."""
    harness.update(build_failures={"dashboard": {"exit_code": 1, "stderr": "dash boom"}})
    before_txt = bfile.read_text()
    harness.edit("dashboard/main.go", "// fail\n")
    harness.edit("demo/portal/main.go", "// portal edit\n")
    proc, cmds = harness.run(
        "demo/infra/portal-deploy.sh", "--incremental", "--concurrency", "2", env=_pt_env()
    )
    assert (
        proc.returncode != 0
        and "dash boom" in proc.stderr
        and _tf(cmds, "plan") == []
        and _tf(cmds, "apply") == []
    )
    assert bfile.read_text() == before_txt

    harness.update(
        build_failures={}, plan_queue={"support-portal": [{"exit_code": 1, "stderr": "plan fail"}]}
    )
    proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--incremental", env=_pt_env())
    assert proc.returncode == 1 and _tf(cmds, "apply") == [] and bfile.read_text() == before_txt


def test_workflow_portal_disqualifying_inputs_in_process(
    harness: DeployHarness, portal_inputs_mod: Any, tmp_path: Path
) -> None:
    """Workflow test: bootstrap/seed/schema/manifest/wrapper/retcon_cli edits disqualify incremental."""
    _seed_portal_baseline(harness, portal_inputs_mod, tmp_path / "seed")
    of = tmp_path / "live.json"
    of.write_text(json.dumps(_pt_outs("a")), encoding="utf-8")
    scope = [
        "--stack",
        "support-portal",
        "--backend",
        f"gs://{BUCKET}/retcon/support-portal",
        "--project",
        PROJECT,
        "--region",
        REGION,
        "--repository",
        AR_REPO,
        "--state-dir",
        str(harness.state_dir_repo()),
        "--repo-root",
        str(harness.repo),
    ]
    for rel in (
        "demo/src/retcon_demo/seed.py",
        "demo/src/retcon_demo/llm.py",
        "demo/src/retcon_demo/portal/mcp_client.py",
        "demo/src/retcon_demo/portal/pending_ops.py",
        "demo/infra/support-portal.example.yaml",
        "demo/infra/portal-deploy.sh",
        "demo/infra/build-images.sh",
        "demo/infra/portal_inputs.py",
        "demo/infra/portal_plan.py",
        "demo/infra/terraform/live/support-portal/main.tf",
        "schema/migrations/0001_retcon_core.sql",
        "controlplane/internal/store/store.go",
    ):
        orig = harness.edit(rel, "\n// x\n" if rel.endswith(".go") else "\n# x\n")
        buf = StringIO()
        with contextlib.redirect_stdout(buf):
            assert portal_inputs_mod.main(["evaluate", *scope, "--live-outputs-file", str(of)]) == 0
        ev = json.loads(buf.getvalue())
        assert not ev["eligible"] and ev["changed_non_image"], rel
        harness.restore(rel, orig)


def test_workflow_portal_deploy_flows(
    tmp_path: Path, repo_template: Path, portal_inputs_mod: Any
) -> None:
    """Workflow test: runs 4 isolated portal end-to-end wrapper flows in parallel."""
    h_pf = DeployHarness(tmp_path / "pf", repo_template)
    h_pp = DeployHarness(tmp_path / "pp", repo_template)
    h_pr = DeployHarness(tmp_path / "pr", repo_template)
    h_bf = DeployHarness(tmp_path / "bf", repo_template)

    rev1 = "r1-1111111111111111"
    h_pp.update(
        buckets={BUCKET: True},
        ar_repos={AR_REPO: True},
        outputs={"runtime": {}, "support-portal": _pt_outs("a", rev=rev1, queue="custom-q")},
    )
    _seed_portal_baseline(
        h_pp, portal_inputs_mod, tmp_path / "seed-pp", "a", rev=rev1, queue="custom-q"
    )

    h_bf.update(
        buckets={BUCKET: True},
        ar_repos={AR_REPO: True},
        build_applied=True,
        outputs={"runtime": {}, "support-portal": _pt_outs("a")},
    )
    bf_base = _seed_portal_baseline(h_bf, portal_inputs_mod, tmp_path / "seed-bf", "a")

    jobs = [
        ("portal_full_matrix", lambda: _flow_portal_full_matrix(h_pf)),
        ("portal_pause_and_overrides", lambda: _flow_portal_pause_and_overrides(h_pp)),
        ("portal_catalog_refresh", lambda: _flow_portal_catalog_refresh(h_pr)),
        (
            "portal_parallel_build_failure",
            lambda: _flow_portal_parallel_build_failure(h_bf, bf_base),
        ),
    ]
    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        futs = [(name, pool.submit(fn)) for name, fn in jobs]
        for name, fut in futs:
            try:
                fut.result()
            except Exception as exc:
                raise AssertionError(f"workflow flow '{name}' failed: {exc}") from exc


def test_workflow_portal_isolated_state_and_seed_guards(
    harness: DeployHarness, portal_plan_mod: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Workflow test: isolated portal state prefix, root-scoped TF_DATA_DIR, and seed hardening."""
    iso_prefix = "retcon/runs/m13p-a1b2/support-portal"
    iso_env = _pt_env(
        RETCON_TFSTATE_PREFIX=iso_prefix,
        RETCON_PORTAL_PREFIX="m13p-a1b2",
        RETCON_PORTAL_DATABASE="m13p-a1b2",
    )

    for bad_prefix in ("", "../x", "/abs", "a/", "a//b", "retcon/build", "retcon/runtime"):
        proc, cmds = harness.run(
            "demo/infra/portal-deploy.sh",
            "--plan-only",
            env={**iso_env, "RETCON_TFSTATE_PREFIX": bad_prefix},
        )
        assert proc.returncode == 2 and cmds == [], (bad_prefix, proc.stderr)
        proc, cmds = harness.run(
            "demo/infra/portal-teardown.sh",
            "--pause",
            env={**iso_env, "RETCON_TFSTATE_PREFIX": bad_prefix},
        )
        assert proc.returncode == 2 and cmds == [], (bad_prefix, proc.stderr)

    for override in ({"RETCON_PORTAL_PREFIX": "portal"}, {"RETCON_PORTAL_DATABASE": PORTAL_DB}):
        proc, cmds = harness.run(
            "demo/infra/portal-deploy.sh", "--plan-only", env={**iso_env, **override}
        )
        assert proc.returncode == 2 and cmds == [], (override, proc.stderr)
        proc, cmds = harness.run(
            "demo/infra/portal-teardown.sh", "--pause", env={**iso_env, **override}
        )
        assert proc.returncode == 2 and cmds == [], (override, proc.stderr)

    build_bucket = f"{PROJECT}-retcon-build-sources"
    build_sa = f"retcon-build@{PROJECT}.iam.gserviceaccount.com"
    sb = {**iso_env, **_img_env("support-portal", "a")}

    for buckets, repos, sas in (
        ({}, {AR_REPO: True}, {build_sa: True}),
        ({BUCKET: True}, {}, {build_sa: True}),
        ({BUCKET: True}, {AR_REPO: True}, {build_sa: True}),
        ({BUCKET: True, build_bucket: True}, {AR_REPO: True}, {}),
    ):
        harness.update(buckets=buckets, ar_repos=repos, service_accounts=sas)
        proc, cmds = harness.run("demo/infra/portal-deploy.sh", "--skip-build", env=sb)
        assert proc.returncode != 0 and _tf(cmds, "apply") == []
        _assert_no_mutations(cmds)

    imp_sa = f"deployer@{PROJECT}.iam.gserviceaccount.com"
    harness.update(
        buckets={BUCKET: True, build_bucket: True},
        ar_repos={AR_REPO: True},
        service_accounts={build_sa: True},
        retcon_apply_queue=[_apply_resp(True, "abcdef0123456789")],
    )
    secret_tok = "tok-super-secret-value"
    with _SeedServer(harness) as srv:
        proc, cmds = harness.run(
            "demo/infra/portal-deploy.sh",
            "--reserve-ownership",
            "--skip-build",
            env={
                **sb,
                "PORTAL_SEED_IMPERSONATE_SA": imp_sa,
                "PORTAL_ALLOW_WEB_IMPERSONATION": "true",
            },
        )
        assert proc.returncode == 0, proc.stderr
        assert _tf(cmds, "apply", "build") == []
        assert not any(
            c["tool"] == "gcloud"
            and (
                c["args"][:3]
                in (["storage", "buckets", "create"], ["storage", "buckets", "update"])
                or c["args"][:4] == ["beta", "services", "identity", "create"]
            )
            for c in cmds
        )
        inits = _tf(cmds, "init", "support-portal")
        assert inits and f"-backend-config=prefix={iso_prefix}" in inits[0]["args"]
        assert _tf_chdir(inits[0]) == str(harness.repo / "demo/infra/terraform/live/support-portal")
        tf_data = inits[0]["tf_data_dir"]
        assert tf_data.startswith(str(harness.state_dir_repo() / "tfdata" / "support-portal-"))
        assert all(c["tf_data_dir"] == tf_data for c in _tf(cmds, "apply", "support-portal"))
        assert all(c["cloudsdk_project"] == PROJECT for c in cmds if c["tool"] != "seed_http")
        applies = _tf(cmds, "apply", "support-portal")
        assert applies[0]["tf_vars"]["TF_VAR_seed_invokers"] == f'["serviceAccount:{imp_sa}"]'
        assert applies[0]["tf_vars"]["TF_VAR_allow_web_impersonation"] == "true"
        tok_cmd = next(
            c
            for c in cmds
            if c["tool"] == "gcloud" and c["args"][:2] == ["auth", "print-identity-token"]
        )
        assert f"--impersonate-service-account={imp_sa}" in tok_cmd["args"]
        assert f"--audiences={srv.url}" in tok_cmd["args"]
        assert "--include-email" in tok_cmd["args"]
        assert len(srv.calls) == 1

        srv.queue.append((500, f"echo {secret_tok}"))
        monkeypatch.setattr(sys, "stdin", StringIO(secret_tok))
        err_buf = StringIO()
        with contextlib.redirect_stderr(err_buf):
            rc = portal_plan_mod.main(
                ["invoke-seed", "--url", f"{srv.url}/internal/seed", "--token-stdin"]
            )
        assert rc != 0 and secret_tok not in err_buf.getvalue()

    proc, cmds = harness.run(
        "demo/infra/portal-deploy.sh", "--plan-only", env={**sb, "PORTAL_SEED_INVOKERS": ""}
    )
    assert proc.returncode == 0, proc.stderr
    assert _tf(cmds, "plan", "support-portal")[0]["tf_vars"]["TF_VAR_seed_invokers"] == "[]"

    proc, cmds = harness.run(
        "demo/infra/portal-deploy.sh",
        "--plan-only",
        env={**sb, "RETCON_DEPLOY_STATE_DIR": "rel-state"},
        cwd=harness.caller,
    )
    assert proc.returncode == 0, proc.stderr
    rel_tf_data = _tf(cmds, "init", "support-portal")[0]["tf_data_dir"]
    assert os.path.isabs(rel_tf_data)
    assert rel_tf_data.startswith(str(harness.caller / "rel-state" / "tfdata" / "support-portal-"))

    proc, cmds = harness.run("demo/infra/portal-teardown.sh", "--pause", env=iso_env)
    assert proc.returncode == 0, proc.stderr
    td_init = _tf(cmds, "init", "support-portal")[0]
    assert f"-backend-config=prefix={iso_prefix}" in td_init["args"]
    assert _tf_chdir(td_init) == str(harness.repo / "demo/infra/terraform/live/support-portal")
    assert td_init["tf_data_dir"] == tf_data
    assert _tf(cmds, "plan", "support-portal") and _tf(cmds, "show", "support-portal")
    assert len(_tf(cmds, "apply", "support-portal")) == 1

    for argv, stdin_text in (
        (["invoke-seed", "--url", "http://example.com/internal/seed", "--token-stdin"], secret_tok),
        (["invoke-seed", "--url", "https://example.com/internal/seed", "--token-stdin"], "   "),
    ):
        monkeypatch.setattr(sys, "stdin", StringIO(stdin_text))
        err_buf = StringIO()
        with contextlib.redirect_stderr(err_buf):
            assert portal_plan_mod.main(argv) != 0
        assert secret_tok not in err_buf.getvalue()


def test_workflow_split_layout_and_modes() -> None:
    """Workflow test: portal build/deploy files live under demo/infra with no forwarding paths."""
    for rel in (
        "demo/infra/build-images.sh",
        "demo/infra/portal-deploy.sh",
        "demo/infra/portal-teardown.sh",
    ):
        p = REPO_ROOT / rel
        assert p.is_file() and not p.is_symlink(), rel
        assert stat.S_IMODE(p.stat().st_mode) & stat.S_IXUSR, f"missing +x on {rel}"
    for rel in (
        "demo/infra/portal_inputs.py",
        "demo/infra/portal_plan.py",
        "demo/infra/support-portal.example.yaml",
        "demo/infra/swarm-smoke.example.yaml",
        "demo/infra/terraform/live/support-portal/main.tf",
        "demo/infra/terraform/live/support-portal/outputs.tf",
        "demo/infra/terraform/live/support-portal/variables.tf",
        "demo/infra/terraform/live/support-portal/versions.tf",
        "demo/infra/terraform/live/swarm-smoke/main.tf",
        "demo/infra/terraform/live/swarm-smoke/outputs.tf",
        "demo/infra/terraform/live/swarm-smoke/variables.tf",
        "demo/infra/terraform/live/swarm-smoke/versions.tf",
        "demo/portal/Dockerfile",
        "demo/portal/cloudbuild.yaml",
        "demo/portal/go.mod",
        "demo/portal/go.sum",
        "demo/portal/main.go",
        "demo/portal/web/package.json",
        "demo/portal/web/package-lock.json",
        "demo/portal/web/index.html",
        "demo/portal/web/vite.config.ts",
    ):
        p = REPO_ROOT / rel
        assert p.is_file() and not p.is_symlink(), rel
    for old_rel in (
        "infra/portal-deploy.sh",
        "infra/portal-teardown.sh",
        "infra/support-portal.example.yaml",
        "infra/terraform/live/support-portal/main.tf",
        "infra/terraform/live/support-portal/outputs.tf",
        "infra/terraform/live/support-portal/variables.tf",
        "infra/terraform/live/support-portal/versions.tf",
        "dashboard/support.go",
        "dashboard/support_test.go",
        "dashboard/Dockerfile.support",
        "dashboard/cloudbuild.support.yaml",
        "dashboard/web/support.html",
        "dashboard/web/vite.support.config.ts",
        "dashboard/web/src/support",
    ):
        old_p = REPO_ROOT / old_rel
        assert not old_p.exists() and not old_p.is_symlink(), old_rel
    # M14.3: no symlinks committed anywhere under demo/portal (skip local node_modules/dist).
    portal_root = REPO_ROOT / "demo/portal"
    assert portal_root.is_dir() and not portal_root.is_symlink()
    for dirpath, dirnames, filenames in os.walk(portal_root, followlinks=False):
        dirnames[:] = [d for d in dirnames if d not in ("node_modules", "dist")]
        for name in (*dirnames, *filenames):
            entry = Path(dirpath) / name
            assert not entry.is_symlink(), f"unexpected symlink under demo/portal: {entry}"
    # M14.4: no symlinks under demo/infra/terraform/live/swarm-smoke and variables reject shared defaults.
    swarm_tf = REPO_ROOT / "demo/infra/terraform/live/swarm-smoke"
    assert swarm_tf.is_dir() and not swarm_tf.is_symlink()
    for dirpath, dirnames, filenames in os.walk(swarm_tf, followlinks=False):
        dirnames[:] = [d for d in dirnames if d != ".terraform"]
        for name in (*dirnames, *filenames):
            entry = Path(dirpath) / name
            assert not entry.is_symlink(), f"unexpected symlink under swarm-smoke: {entry}"
    swarm_vars = (swarm_tf / "variables.tf").read_text(encoding="utf-8")
    for token in ("retcon", "portal", "support-portal"):
        assert token in swarm_vars, f"swarm-smoke/variables.tf should reject {token!r}"


def test_workflow_portal_outside_cwd_and_spaces(tmp_path: Path, repo_template: Path) -> None:
    """Workflow test: portal wrapper resolves demo build script, roots, and manifest from outside cwd with spaces."""
    h = DeployHarness(tmp_path, repo_template, repo_name="repo with spaces")
    outside = tmp_path / "outside dir" / "nested cwd"
    outside_alt = tmp_path / "other cwd"
    outside.mkdir(parents=True)
    outside_alt.mkdir(parents=True)
    rel_state = "rel state/deploy"
    portal_root = str(h.repo / "demo/infra/terraform/live/support-portal")
    build_root = str(h.repo / "infra/terraform/live/build")
    manifest_path = str(h.repo / "demo/infra/support-portal.example.yaml")

    assert (h.repo / "demo/infra/build-images.sh").is_file()
    assert not (h.repo / "infra/portal-deploy.sh").exists()
    assert not (h.repo / "infra/support-portal.example.yaml").exists()

    with _SeedServer(h):
        h.update(
            plan_queue={"support-portal": [_del_plan("google_cloud_run_v2_service.web")]},
            retcon_apply_queue=[_apply_resp(True, "1111111111111111")],
        )
        proc, cmds = h.run(
            "demo/infra/portal-deploy.sh",
            env=_pt_env(RETCON_DEPLOY_STATE_DIR=rel_state),
            cwd=outside,
        )
        assert proc.returncode != 0 and "--allow-deletions" in proc.stderr
        assert _tf(cmds, "apply", "support-portal") == []

        h.update(retcon_apply_queue=[_apply_resp(True, "1111111111111111")])
        proc, cmds = h.run(
            "demo/infra/portal-deploy.sh",
            env=_pt_env(RETCON_DEPLOY_STATE_DIR=rel_state),
            cwd=outside,
        )
        assert proc.returncode == 0, proc.stderr
        assert _builds(cmds) == list(PORTAL_IMAGES)
        assert all(
            not any(f.startswith(("demo/infra/", "demo/portal/", "infra/")) for f in s["files"])
            for s in h.read_state()["submitted"]
        )
        tf_roots = {_tf_chdir(c) for c in cmds if c["tool"] == "terraform"}
        assert tf_roots == {portal_root} or tf_roots == {build_root, portal_root}
        ra = next(c for c in cmds if c["tool"] == "go" and "apply" in c["args"])
        assert manifest_path in ra["args"]

    caller_state = outside / rel_state
    assert sorted(caller_state.glob("support-portal-*.json"))
    assert h.baselines("support-portal") == []

    proc, cmds = h.run(
        "demo/infra/portal-deploy.sh",
        "--incremental",
        env=_pt_env(RETCON_DEPLOY_STATE_DIR=rel_state),
        cwd=outside,
    )
    assert proc.returncode == 0 and _builds(cmds) == [] and _tf(cmds, "apply") == []

    iso_prefix = "retcon/runs/sp1-a1b2/support-portal"
    iso_env = _pt_env(
        RETCON_TFSTATE_PREFIX=iso_prefix,
        RETCON_PORTAL_PREFIX="sp1-a1b2",
        RETCON_PORTAL_DATABASE="sp1-a1b2",
        RETCON_DEPLOY_STATE_DIR=rel_state,
    )
    proc, cmds = h.run("demo/infra/portal-deploy.sh", "--plan-only", env=iso_env, cwd=outside)
    assert proc.returncode == 0, proc.stderr
    _assert_no_mutations(cmds)
    assert not (caller_state / "ownership").exists()
    dep_init = _tf(cmds, "init", "support-portal")[0]
    assert _tf_chdir(dep_init) == portal_root
    assert f"-backend-config=prefix={iso_prefix}" in dep_init["args"]
    assert dep_init["tf_data_dir"].startswith(str(caller_state / "tfdata" / "support-portal-"))

    # Reserve and deploy isolated portal stack with spaces in caller cwd & state dir.
    build_bucket = f"{PROJECT}-retcon-build-sources"
    build_sa = f"retcon-build@{PROJECT}.iam.gserviceaccount.com"
    h.update(
        buckets={BUCKET: True, build_bucket: True},
        ar_repos={AR_REPO: True},
        service_accounts={build_sa: True},
        outputs={"runtime": {}, "support-portal": {}},
        gcs_objects=[],
        retcon_apply_queue=[_apply_resp(True, "2222222222222222")],
    )
    with _SeedServer(h):
        proc, cmds = h.run(
            "demo/infra/portal-deploy.sh",
            "--reserve-ownership",
            "--skip-build",
            env={**iso_env, **_img_env("support-portal", "a")},
            cwd=outside,
        )
        assert proc.returncode == 0, proc.stderr

    proc, cmds = h.run("demo/infra/portal-teardown.sh", "--pause", env=iso_env, cwd=outside)
    assert proc.returncode == 0, proc.stderr
    td_init = _tf(cmds, "init", "support-portal")[0]
    assert _tf_chdir(td_init) == portal_root
    assert f"-backend-config=prefix={iso_prefix}" in td_init["args"]
    assert td_init["tf_data_dir"] == dep_init["tf_data_dir"]

    # Default repo-root state dir with spaces in repo & alternate caller cwd.
    iso_default = {k: v for k, v in iso_env.items() if k != "RETCON_DEPLOY_STATE_DIR"} | {
        "RETCON_TFSTATE_PREFIX": "retcon/runs/sp2-a1b2/support-portal",
        "RETCON_PORTAL_PREFIX": "sp2-a1b2",
        "RETCON_PORTAL_DATABASE": "sp2-a1b2",
    }
    proc, cmds = h.run("demo/infra/portal-deploy.sh", "--plan-only", env=iso_default, cwd=outside)
    assert proc.returncode == 0, proc.stderr
    def_init = _tf(cmds, "init", "support-portal")[0]
    assert def_init["tf_data_dir"].startswith(
        str(h.repo / ".retcon" / "deploy-state" / "tfdata" / "support-portal-")
    )
    h.update(
        outputs={"runtime": {}, "support-portal": {}},
        retcon_apply_queue=[_apply_resp(True, "3333333333333333")],
    )
    with _SeedServer(h):
        proc, cmds = h.run(
            "demo/infra/portal-deploy.sh",
            "--reserve-ownership",
            "--skip-build",
            env={**iso_default, **_img_env("support-portal", "a")},
            cwd=outside,
        )
        assert proc.returncode == 0, proc.stderr

    proc, cmds = h.run("demo/infra/portal-teardown.sh", "--pause", env=iso_default, cwd=outside_alt)
    assert proc.returncode == 0, proc.stderr
    assert _tf(cmds, "init", "support-portal")[0]["tf_data_dir"] == def_init["tf_data_dir"]

    proc, cmds = h.run(
        "demo/infra/portal-teardown.sh", "--destroy", "--yes", env=iso_default, cwd=outside_alt
    )
    assert proc.returncode == 0, proc.stderr
    assert not _STALE_PORTAL_REF_RE.search(proc.stdout)
    assert _tf(cmds, "destroy") == []
    assert "-destroy" in _tf(cmds, "plan", "support-portal")[0]["args"]
    apply_cmds = _tf(cmds, "apply", "support-portal")
    assert len(apply_cmds) == 1 and _tf_chdir(apply_cmds[0]) == portal_root


def test_workflow_cross_stack_invalidation_isolation(
    harness: DeployHarness, runtime_inputs_mod: Any, portal_inputs_mod: Any, tmp_path: Path
) -> None:
    """Workflow test: portal-only edits keep runtime eligible; infra/build-images.sh is runtime-only; shared edits block both."""
    harness.update(
        buckets={BUCKET: True},
        ar_repos={AR_REPO: True},
        build_applied=True,
        outputs={"runtime": _rt_outs("a"), "support-portal": _pt_outs("a")},
    )
    _seed_runtime_baseline(harness, runtime_inputs_mod, tmp_path / "seed-rt", "a")
    _seed_portal_baseline(harness, portal_inputs_mod, tmp_path / "seed-pt", "a")

    cases = (
        ("demo/infra/terraform/live/support-portal/main.tf", "\n# edit\n", True, False),
        ("demo/infra/portal-deploy.sh", "\n# edit\n", True, False),
        ("demo/infra/build-images.sh", "\n# edit\n", True, False),
        ("demo/infra/portal_inputs.py", "\n# edit\n", True, False),
        ("demo/infra/portal_plan.py", "\n# edit\n", True, False),
        ("demo/infra/support-portal.example.yaml", "\n# edit\n", True, False),
        ("infra/deploy.sh", "\n# edit\n", False, True),
        ("infra/build-images.sh", "\n# edit\n", False, True),
        ("infra/terraform/live/runtime/main.tf", "\n# edit\n", False, True),
        ("infra/terraform/modules/retcon/main.tf", "\n# edit\n", False, False),
        ("infra/deploy-common.sh", "\n# edit\n", False, False),
        ("infra/deploy_inputs.py", "\n# edit\n", False, False),
        ("infra/deploy_plan.py", "\n# edit\n", False, False),
    )
    for rel, suffix, rt_ok, pt_ok in cases:
        orig = harness.edit(rel, suffix)
        try:
            pr, cr = harness.run("infra/deploy.sh", "--incremental", env=_rt_env())
            assert (pr.returncode == 0) is rt_ok, (rel, pr.stderr)
            assert _builds(cr) == [] and _tf(cr, "apply") == [], rel
            pp, cp = harness.run("demo/infra/portal-deploy.sh", "--incremental", env=_pt_env())
            assert (pp.returncode == 0) is pt_ok, (rel, pp.stderr)
            assert _builds(cp) == [] and _tf(cp, "apply") == [], rel
            if not pt_ok:
                assert not _STALE_PORTAL_REF_RE.search(pp.stderr), (rel, pp.stderr)
        finally:
            harness.restore(rel, orig)

    # Image-only portal UI and proxy edits rebuild only portal-web while runtime stays a no-op.
    for rel, content in (
        ("demo/portal/web/src/support/supportOnly.ts", "export const s9 = 9;\n"),
        ("demo/portal/main.go", "// portal proxy edit\n"),
    ):
        harness.edit(rel, content)
        pr, cr = harness.run("infra/deploy.sh", "--incremental", env=_rt_env())
        assert pr.returncode == 0 and _builds(cr) == [] and _tf(cr, "apply") == [], rel
        pp, cp = harness.run("demo/infra/portal-deploy.sh", "--incremental", env=_pt_env())
        assert pp.returncode == 0 and _builds(cp) == ["portal-web"], rel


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


def test_workflow_platform_omits_demo_smoke_and_portal_literals() -> None:
    """Workflow test: infra/, live/runtime, and controlplane registry test omit demo workload literals."""
    runtime_tf = REPO_ROOT / "infra" / "terraform" / "live" / "runtime"
    combined = "\n".join(
        (runtime_tf / name).read_text(encoding="utf-8")
        for name in ("smoke_fixtures.tf", "main.tf", "outputs.tf", "variables.tf")
    )
    for forbidden in ("smoke_demo", "smoke-demo", "support-portal", "support-swarm"):
        assert forbidden not in combined, f"live/runtime still mentions {forbidden!r}"

    for dirpath, dirnames, filenames in os.walk(REPO_ROOT / "infra"):
        dirnames[:] = [d for d in dirnames if d not in (".terraform", "__pycache__")]
        for fname in filenames:
            if fname.endswith(".md"):
                continue
            p = Path(dirpath) / fname
            text = p.read_text(encoding="utf-8")
            for forbidden in ("support-portal", "support-swarm", "smoke-demo", "smoke_demo"):
                assert forbidden not in text, f"{p.relative_to(REPO_ROOT)} mentions {forbidden!r}"

    reg_test = (REPO_ROOT / "controlplane/internal/registry/registry_test.go").read_text(
        encoding="utf-8"
    )
    assert "support-swarm" not in reg_test


def test_platform_deploy_plan_rejects_removed_portal_subcommands() -> None:
    """Workflow test: platform deploy_plan.py rejects legacy portal-only subcommands (exit 2)."""
    plan_py = str(INFRA_DIR / "deploy_plan.py")
    for argv in (["catalog-marker", "read"], ["catalog-decide"], ["invoke-seed"]):
        res = subprocess.run(
            [sys.executable, plan_py, *argv],
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 2, (argv, res.returncode, res.stderr)


def test_workflow_portal_empty_initial_tfstate_and_rejections(harness: DeployHarness) -> None:
    """Workflow test: portal-deploy.sh accepts sole empty initial default.tfstate; rejects all others."""
    stub_v4_s1 = (
        json.dumps(
            {
                "version": 4,
                "terraform_version": "1.10.5",
                "serial": 1,
                "lineage": "00000000-0000-4000-8000-000000000002",
                "outputs": {},
                "resources": [],
                "check_results": None,
            },
            indent=2,
        )
        + "\n"
    )
    stub_v4_s0 = json.dumps({"version": 4, "serial": 0, "outputs": {}, "resources": []})
    oversized = stub_v4_s0 + (" " * (4097 - len(stub_v4_s0)))

    build_bucket = f"{PROJECT}-retcon-build-sources"
    build_sa = f"retcon-build@{PROJECT}.iam.gserviceaccount.com"
    harness.update(
        buckets={BUCKET: True, build_bucket: True},
        ar_repos={AR_REPO: True},
        service_accounts={build_sa: True},
        init_writes_empty_tfstate=True,
        retcon_apply_queue=[_apply_resp(True, "5555555555555555")],
    )
    iso_prefix = "verify/m14-p1/support-portal"
    state_uri = f"gs://{BUCKET}/{iso_prefix}/default.tfstate"
    iso_env = _pt_env(
        RETCON_TFSTATE_PREFIX=iso_prefix,
        RETCON_PORTAL_PREFIX="m14-p1",
        RETCON_PORTAL_DATABASE="m14-p1-db",
        RETCON_DEPLOY_STATE_DIR="p1-state",
        **_img_env("support-portal", "a"),
    )
    own_dir = harness.caller / "p1-state" / "ownership"

    # --plan-only writes sole empty serial=1 default.tfstate; --reserve-ownership then succeeds.
    proc, cmds = harness.run(
        "demo/infra/portal-deploy.sh", "--plan-only", env=iso_env, cwd=harness.caller
    )
    assert proc.returncode == 0, proc.stderr
    _assert_no_mutations(cmds)
    assert not own_dir.exists()
    assert state_uri in harness.read_state()["gcs_objects"]

    with _SeedServer(harness):
        proc, cmds = harness.run(
            "demo/infra/portal-deploy.sh",
            "--reserve-ownership",
            "--skip-build",
            env=iso_env,
            cwd=harness.caller,
        )
        assert proc.returncode == 0, proc.stderr
    assert any(c["tool"] == "gcloud" and c["args"][:2] == ["storage", "cat"] for c in cmds)
    assert "Note:" in proc.stderr
    own_files = sorted(own_dir.glob("support-portal-*.json"))
    assert len(own_files) == 1
    assert json.loads(own_files[0].read_text(encoding="utf-8"))["status"] == "active"

    # serial=0 sole default.tfstate also succeeds.
    s0_prefix = "verify/m14-p0/support-portal"
    s0_uri = f"gs://{BUCKET}/{s0_prefix}/default.tfstate"
    harness.update(
        init_writes_empty_tfstate=False,
        outputs={"runtime": {}, "support-portal": {}},
        gcs_objects={s0_uri: stub_v4_s0},
        retcon_apply_queue=[_apply_resp(True, "6666666666666666")],
    )
    s0_env = _pt_env(
        RETCON_TFSTATE_PREFIX=s0_prefix,
        RETCON_PORTAL_PREFIX="m14-p0",
        RETCON_PORTAL_DATABASE="m14-p0-db",
        RETCON_DEPLOY_STATE_DIR="p0-state",
        **_img_env("support-portal", "a"),
    )
    with _SeedServer(harness):
        proc, _ = harness.run(
            "demo/infra/portal-deploy.sh",
            "--reserve-ownership",
            "--skip-build",
            env=s0_env,
            cwd=harness.caller,
        )
        assert proc.returncode == 0, proc.stderr

    # Invalid/ambiguous/unreadable states fail closed (exit 1, zero ownership record).
    rej_prefix = "verify/m14-prej/support-portal"
    rej_base = f"gs://{BUCKET}/{rej_prefix}"
    rej_state = f"{rej_base}/default.tfstate"
    rej_env = _pt_env(
        RETCON_TFSTATE_PREFIX=rej_prefix,
        RETCON_PORTAL_PREFIX="m14-prej",
        RETCON_PORTAL_DATABASE="m14-prej-db",
        RETCON_DEPLOY_STATE_DIR="prej-state",
        **_img_env("support-portal", "a"),
    )
    rej_own = harness.caller / "prej-state" / "ownership"
    bad_cases: list[tuple[str, dict[str, str], str]] = [
        (
            "serial_2",
            {rej_state: json.dumps({"version": 4, "serial": 2, "outputs": {}, "resources": []})},
            "",
        ),
        (
            "serial_bool",
            {rej_state: json.dumps({"version": 4, "serial": True, "outputs": {}, "resources": []})},
            "",
        ),
        (
            "version_3",
            {rej_state: json.dumps({"version": 3, "serial": 1, "outputs": {}, "resources": []})},
            "",
        ),
        (
            "nonempty_resources",
            {
                rej_state: json.dumps(
                    {"version": 4, "serial": 1, "outputs": {}, "resources": [{"type": "x"}]}
                )
            },
            "",
        ),
        (
            "nonempty_outputs",
            {
                rej_state: json.dumps(
                    {"version": 4, "serial": 1, "outputs": {"k": {"value": "v"}}, "resources": []}
                )
            },
            "",
        ),
        (
            "nonempty_checks",
            {
                rej_state: json.dumps(
                    {
                        "version": 4,
                        "serial": 1,
                        "outputs": {},
                        "resources": [],
                        "check_results": [{}],
                    }
                )
            },
            "",
        ),
        (
            "extra_key",
            {
                rej_state: json.dumps(
                    {"version": 4, "serial": 1, "outputs": {}, "resources": [], "extra": 1}
                )
            },
            "",
        ),
        ("corrupt_json", {rej_state: "{not-json"}, ""),
        ("oversized", {rej_state: oversized}, ""),
        ("extra_sibling", {rej_state: stub_v4_s1, f"{rej_base}/extra.txt": "x"}, ""),
        ("tflock", {rej_state: stub_v4_s1, f"{rej_base}/default.tflock": "{}"}, ""),
        ("wrong_filename", {f"{rej_base}/other.tfstate": stub_v4_s1}, ""),
        ("cat_403", {rej_state: stub_v4_s1}, "ERROR: (gcloud.storage.cat) PERMISSION_DENIED: 403"),
    ]
    for label, gcs_map, cat_err in bad_cases:
        if rej_own.exists():
            shutil.rmtree(rej_own)
        harness.update(
            outputs={"runtime": {}, "support-portal": {}},
            gcs_objects=gcs_map,
            gcs_cat_error=cat_err,
        )
        proc, cmds = harness.run(
            "demo/infra/portal-deploy.sh",
            "--reserve-ownership",
            "--skip-build",
            env=rej_env,
            cwd=harness.caller,
        )
        assert proc.returncode == 1, (label, proc.returncode, proc.stderr)
        _assert_no_mutations(cmds)
        assert not rej_own.exists(), f"ownership record created on rejected case {label}"


def test_workflow_portal_iap_cloud_run_iam_paths() -> None:
    """Workflow test: portal destroy accepts canonical iap_web paths for web and dashboard; rejects others."""
    plan_mod = _load_mod("retcon_deploy_plan_iap_test", INFRA_DIR / "deploy_plan.py")
    pfx = "m14p-iap"
    record = {
        "schema_version": 1,
        "stack": "support-portal",
        "project": PROJECT,
        "instance": INSTANCE,
        "region": REGION,
        "root": "demo/infra/terraform/live/support-portal",
        "bucket": BUCKET,
        "state_prefix": "verify/m14-iap/portal",
        "name_prefix": pfx,
        "databases": [
            {"id": f"{pfx}-db", "project": PROJECT, "instance": INSTANCE, "database": f"{pfx}-db"}
        ],
        "extras": {"queue_name": f"{pfx}-work"},
        "status": "active",
        "timestamps": {
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:00:00Z",
            "activated_at": "2026-01-01T00:00:00Z",
            "destroying_at": None,
        },
    }

    def _destroy_plan(entries: list[tuple[str, str, str, Any]]) -> dict[str, Any]:
        return {
            "format_version": "1.2",
            "resource_changes": [
                {
                    "address": addr,
                    "module_address": mod,
                    "mode": "managed",
                    "type": rtype,
                    "name": "iap",
                    "change": {
                        "actions": ["delete"],
                        "before": {
                            "project": PROJECT,
                            "location": REGION,
                            "cloud_run_service_name": sn,
                        },
                        "after": None,
                        "after_unknown": {},
                    },
                }
                for addr, mod, rtype, sn in entries
            ],
        }

    # Exact canonical provider 8.x state paths for both portal web and dashboard IAM bindings/members.
    for rtype in (
        "google_iap_web_cloud_run_service_iam_member",
        "google_iap_web_cloud_run_service_iam_binding",
    ):
        for web_sn, dash_sn in (
            (
                f"projects/{PROJECT}/iap_web/cloud_run-{REGION}/services/{pfx}-web",
                f"projects/{PROJECT}/iap_web/cloud_run-{REGION}/services/{pfx}-dashboard",
            ),
            (
                f"projects/{PROJECT}/locations/{REGION}/services/{pfx}-web",
                f"projects/{PROJECT}/locations/{REGION}/services/{pfx}-dashboard",
            ),
            (f"{pfx}-web", f"{pfx}-dashboard"),
        ):
            plan = _destroy_plan(
                [
                    (f'{rtype}.web_staff["user:op@example.com"]', "", rtype, web_sn),
                    (
                        f'module.retcon.{rtype}.dashboard_users["user:op@example.com"]',
                        "module.retcon",
                        rtype,
                        dash_sn,
                    ),
                ]
            )
            assert plan_mod.validate_ownership_plan(plan, record, mode="destroy") == [], (
                rtype,
                web_sn,
                dash_sn,
            )

    bad_names: list[tuple[str, Any]] = [
        ("wrong_prefix_web", f"projects/{PROJECT}/iap_web/cloud_run-{REGION}/services/other-web"),
        (
            "foreign_runtime_dash",
            f"projects/{PROJECT}/iap_web/cloud_run-{REGION}/services/m14r-iap-dashboard",
        ),
        ("wrong_project", f"projects/other-proj/iap_web/cloud_run-{REGION}/services/{pfx}-web"),
        ("wrong_region", f"projects/{PROJECT}/iap_web/cloud_run-us-central1/services/{pfx}-web"),
        ("compute_backend", f"projects/{PROJECT}/iap_web/compute/services/{pfx}-web"),
        ("appengine_backend", f"projects/{PROJECT}/iap_web/appengine/services/{pfx}-web"),
        (
            "extra_segment",
            f"projects/{PROJECT}/iap_web/cloud_run-{REGION}/services/{pfx}-web/extra",
        ),
        ("non_string", 42),
    ]
    for label, bad_sn in bad_names:
        plan = _destroy_plan(
            [
                (
                    'google_iap_web_cloud_run_service_iam_member.web_staff["user:op@example.com"]',
                    "",
                    "google_iap_web_cloud_run_service_iam_member",
                    bad_sn,
                )
            ]
        )
        assert plan_mod.validate_ownership_plan(plan, record, mode="destroy"), (
            f"portal destroy should reject {label}: {bad_sn!r}"
        )
