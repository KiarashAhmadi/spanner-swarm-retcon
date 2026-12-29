"""Opt-in deployed smoke test for the isolated Cloud Support Portal stack (M10).

Requires an explicit isolated deployment configured via environment variables:
  - ``PORTAL_CONTROLLER_URL``  (HTTPS URL of portal-controller)
  - ``PORTAL_COORDINATOR_URL`` (HTTPS URL of portal-coordinator)
  - ``PORTAL_WEB_URL``         (HTTPS URL of portal-web, optional for IAP check)
  - ``PORTAL_DATABASE_ID``     (default: support-portal)
  - ``PORTAL_IMPERSONATE_SA``  (optional `<prefix>-web` SA email for desk API calls)
  - ``PORTAL_SCHEDULER_IMPERSONATE_SA`` (optional `<prefix>-scheduler` SA for `/internal/reconcile`)
  - ``PORTAL_SEED_IMPERSONATE_SA``      (optional seed caller SA for `/internal/seed`)
  - ``PORTAL_TEST_ALLOW_PAID`` (set to ``true`` to run paid Gemini tests)

Never targets the default Retcon stack or creates/drops databases.
"""

from __future__ import annotations

import os
import subprocess
import time
import uuid
from typing import Any

import httpx
import pytest


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def _require(name: str) -> str:
    val = _env(name)
    if not val:
        pytest.fail(f"Missing required environment variable {name} for portal_deployed smoke test")
    return val


def _id_token(audience: str, *, impersonate_sa: str | None = None) -> str:
    """Fetch a Google OIDC ID token via gcloud (or impersonated SA if configured)."""
    imp = _env("PORTAL_IMPERSONATE_SA") if impersonate_sa is None else impersonate_sa.strip()
    project = _env("RETCON_SPANNER_PROJECT") or _env("CLOUDSDK_CORE_PROJECT")
    cmd = ["gcloud"]
    if project:
        cmd.append(f"--project={project}")
    cmd.extend(["auth", "print-identity-token"])
    if imp:
        cmd.extend(
            [
                f"--audiences={audience}",
                f"--impersonate-service-account={imp}",
                "--include-email",
            ]
        )
    out = subprocess.check_output(cmd, text=True).strip()
    assert out, f"Empty identity token for {audience}"
    return out


def _headers(
    audience: str,
    *,
    user: str = "",
    role: str = "",
    idk: str = "",
    impersonate_sa: str | None = None,
) -> dict[str, str]:
    h = {"Authorization": f"Bearer {_id_token(audience, impersonate_sa=impersonate_sa)}"}
    if user:
        h["X-Retcon-Portal-User"] = user
    if role:
        h["X-Retcon-Portal-Role"] = role
    if idk:
        h["Idempotency-Key"] = idk
    return h


@pytest.mark.portal_deployed
def test_m10_deployed_health_and_unauthenticated_rejection() -> None:
    """Verify public unauthenticated callers cannot hit controller, coordinator, or web APIs without auth."""
    ctrl = _require("PORTAL_CONTROLLER_URL").rstrip("/")
    coord = _require("PORTAL_COORDINATOR_URL").rstrip("/")

    # Unauthenticated calls must be rejected (401/403).
    r_ctrl = httpx.get(f"{ctrl}/api/desk/overview", timeout=15.0, follow_redirects=False)
    assert r_ctrl.status_code in (401, 403), r_ctrl.text

    for internal_path in ("/internal/seed", "/internal/reconcile"):
        r_int = httpx.post(f"{ctrl}{internal_path}", timeout=15.0, follow_redirects=False)
        assert r_int.status_code in (401, 403), f"{internal_path}: {r_int.status_code} {r_int.text}"

    r_coord = httpx.get(f"{coord}/v1/databases", timeout=15.0, follow_redirects=False)
    assert r_coord.status_code in (401, 403), r_coord.text

    web = _env("PORTAL_WEB_URL").rstrip("/")
    if web:
        r_web = httpx.get(f"{web}/api/me", timeout=15.0, follow_redirects=False)
        assert r_web.status_code in (302, 401, 403), r_web.text


@pytest.mark.portal_deployed
def test_m13_3_deployed_i1_i8_i13_internal_reconcile_and_seed_auth() -> None:
    """I1, I8, I13: Web SA cannot call internal seed/reconcile; scheduler/seed callers succeed."""
    ctrl = _require("PORTAL_CONTROLLER_URL").rstrip("/")
    web_sa = _env("PORTAL_IMPERSONATE_SA")
    sched_sa = _env("PORTAL_SCHEDULER_IMPERSONATE_SA")
    seed_sa = _env("PORTAL_SEED_IMPERSONATE_SA")
    check_seed = _env("PORTAL_TEST_CHECK_SEED").lower() == "true"

    if not (web_sa or sched_sa or seed_sa or check_seed):
        pytest.skip(
            "Set PORTAL_IMPERSONATE_SA, PORTAL_SCHEDULER_IMPERSONATE_SA, "
            "PORTAL_SEED_IMPERSONATE_SA, or PORTAL_TEST_CHECK_SEED=true"
        )

    if web_sa:
        web_headers = _headers(ctrl, impersonate_sa=web_sa)
        for internal_path in ("/internal/seed", "/internal/reconcile"):
            r_forbid = httpx.post(f"{ctrl}{internal_path}", headers=web_headers, timeout=20.0)
            assert r_forbid.status_code in (401, 403), (
                f"Expected web SA forbidden on {internal_path}, got {r_forbid.status_code}: "
                f"{r_forbid.text}"
            )

    if sched_sa:
        r_rec = httpx.post(
            f"{ctrl}/internal/reconcile",
            headers=_headers(ctrl, impersonate_sa=sched_sa),
            timeout=60.0,
        )
        assert r_rec.status_code == 200, f"reconcile failed: {r_rec.status_code} {r_rec.text}"
        rec_body = r_rec.json()
        assert "pending_ops" in rec_body, rec_body
        assert "dispatched_outbox" in rec_body, rec_body

    if seed_sa or check_seed:
        r_seed = httpx.post(
            f"{ctrl}/internal/seed",
            headers=_headers(ctrl, impersonate_sa=seed_sa if seed_sa else ""),
            json={"enable_intake": False},
            timeout=60.0,
        )
        assert r_seed.status_code == 200, f"seed failed: {r_seed.status_code} {r_seed.text}"
        seed_body = r_seed.json()
        assert seed_body.get("seeded") is True, seed_body
        assert seed_body.get("already_seeded") is True, seed_body


@pytest.mark.portal_deployed
def test_m10_deployed_i1_i2_i3_i13_vertical_slice_real_gemini() -> None:
    """Create one on-demand case, let Cloud Tasks + Gemini worker + MCP execute it end-to-end."""
    if _env("PORTAL_TEST_ALLOW_PAID").lower() != "true":
        pytest.skip("Set PORTAL_TEST_ALLOW_PAID=true to run paid Gemini deployed test")

    ctrl = _require("PORTAL_CONTROLLER_URL").rstrip("/")
    h = _headers(ctrl, user="smoke-staff@example.test", role="staff")

    # Staff cannot start a rush (403).
    r_forbid = httpx.post(
        f"{ctrl}/api/desk/runs",
        headers={**h, "Idempotency-Key": f"forbid-{uuid.uuid4().hex}"},
        json={"mode": "rush", "duration_seconds": 60},
        timeout=20.0,
    )
    assert r_forbid.status_code == 403, r_forbid.text

    orders = httpx.get(f"{ctrl}/api/desk/orders", headers=h, timeout=20.0)
    assert orders.status_code == 200, orders.text
    order_id = orders.json()["orders"][0]["order_id"]

    case_idk = f"smoke-case-{uuid.uuid4().hex}"
    case_payload = {
        "order_id": order_id,
        "issue": "partial_delivery",
        "body": "My box showed up sealed, but only the charging cable was inside.",
    }
    created = httpx.post(
        f"{ctrl}/api/desk/cases",
        headers={**h, "Idempotency-Key": case_idk},
        json=case_payload,
        timeout=30.0,
    )
    assert created.status_code == 201, created.text
    created_json = created.json()
    tid = created_json["ticket_id"]

    # Idempotent intake replay returns the same ticket/work without duplicating; mismatch -> 409.
    replayed = httpx.post(
        f"{ctrl}/api/desk/cases",
        headers={**h, "Idempotency-Key": case_idk},
        json=case_payload,
        timeout=30.0,
    )
    assert replayed.status_code in (200, 201), replayed.text
    assert replayed.json()["ticket_id"] == tid
    assert replayed.json()["work_id"] == created_json["work_id"]

    mismatched = httpx.post(
        f"{ctrl}/api/desk/cases",
        headers={**h, "Idempotency-Key": case_idk},
        json={**case_payload, "body": "Different body for same idempotency key."},
        timeout=30.0,
    )
    assert mismatched.status_code == 409, mismatched.text

    # Wait up to 90s for real Gemini triage + any specialist handoff to finish via Cloud Tasks + MCP.
    deadline = time.monotonic() + 90.0
    detail: dict[str, Any] = {}
    while time.monotonic() < deadline:
        resp = httpx.get(f"{ctrl}/api/desk/cases/{tid}", headers=h, timeout=20.0)
        assert resp.status_code == 200, resp.text
        detail = resp.json()
        completed = [w for w in detail["work_items"] if w["status"] == "COMPLETED"]
        failed = [w for w in detail["work_items"] if w["status"] == "FAILED"]
        assert not failed, f"Worker failed on {tid}: {failed}"
        if completed and all(
            w["status"] in ("COMPLETED", "QUARANTINED", "CANCELLED") for w in detail["work_items"]
        ):
            break
        time.sleep(2.5)
    else:
        pytest.fail(f"Timed out waiting for agent turn on {tid}: {detail.get('work_items')}")

    agent_msgs = [m for m in detail["messages"] if m["author_kind"] == "AGENT"]
    assert len(agent_msgs) >= 1, f"Expected >=1 Gemini agent message, got {detail['messages']}"
    assert all(m["step_id"] for m in agent_msgs)

    # Human note and resolve through controller -> retcon-mcp, with Idempotency-Key replay/conflict.
    cur_version = int(detail["control"]["version"])
    note_idk = f"smoke-note-{uuid.uuid4().hex}"
    note_payload = {"version": cur_version, "body": "Smoke human note via MCP controller."}
    note_resp = httpx.post(
        f"{ctrl}/api/desk/cases/{tid}/notes",
        headers={**h, "Idempotency-Key": note_idk},
        json=note_payload,
        timeout=30.0,
    )
    assert note_resp.status_code == 201, note_resp.text
    note_json = note_resp.json()
    assert note_json["step_id"]
    assert int(note_json["version"]) > cur_version

    note_replay = httpx.post(
        f"{ctrl}/api/desk/cases/{tid}/notes",
        headers={**h, "Idempotency-Key": note_idk},
        json=note_payload,
        timeout=30.0,
    )
    assert note_replay.status_code in (200, 201), note_replay.text
    assert note_replay.json()["step_id"] == note_json["step_id"]

    note_mismatch = httpx.post(
        f"{ctrl}/api/desk/cases/{tid}/notes",
        headers={**h, "Idempotency-Key": note_idk},
        json={**note_payload, "body": "Conflicting note body."},
        timeout=30.0,
    )
    assert note_mismatch.status_code == 409, note_mismatch.text

    res_idk = f"smoke-resolve-{uuid.uuid4().hex}"
    res_payload = {
        "version": int(note_json["version"]),
        "resolution": "Resolved during deployed smoke test.",
    }
    res_resp = httpx.post(
        f"{ctrl}/api/desk/cases/{tid}/resolve",
        headers={**h, "Idempotency-Key": res_idk},
        json=res_payload,
        timeout=30.0,
    )
    assert res_resp.status_code == 200, res_resp.text
    res_json = res_resp.json()
    assert res_json["status"] == "RESOLVED"
    assert res_json["step_id"]

    res_replay = httpx.post(
        f"{ctrl}/api/desk/cases/{tid}/resolve",
        headers={**h, "Idempotency-Key": res_idk},
        json=res_payload,
        timeout=30.0,
    )
    assert res_replay.status_code == 200, res_replay.text
    assert res_replay.json()["step_id"] == res_json["step_id"]

    res_mismatch = httpx.post(
        f"{ctrl}/api/desk/cases/{tid}/resolve",
        headers={**h, "Idempotency-Key": res_idk},
        json={**res_payload, "resolution": "Conflicting resolution text."},
        timeout=30.0,
    )
    assert res_mismatch.status_code == 409, res_mismatch.text

    sched_sa = _env("PORTAL_SCHEDULER_IMPERSONATE_SA")
    if sched_sa:
        r_rec = httpx.post(
            f"{ctrl}/internal/reconcile",
            headers=_headers(ctrl, impersonate_sa=sched_sa),
            timeout=60.0,
        )
        assert r_rec.status_code == 200, r_rec.text
