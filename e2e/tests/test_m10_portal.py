"""Opt-in deployed smoke test for the isolated Cloud Support Portal stack (M10).

Requires an explicit isolated deployment configured via environment variables:
  - ``PORTAL_CONTROLLER_URL``  (HTTPS URL of portal-controller)
  - ``PORTAL_COORDINATOR_URL`` (HTTPS URL of portal-coordinator)
  - ``PORTAL_SINK_URL``        (HTTPS URL of portal-sink)
  - ``PORTAL_WEB_URL``         (HTTPS URL of portal-web, optional for IAP check)
  - ``PORTAL_DATABASE_ID``     (default: support-portal)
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


def _id_token(audience: str) -> str:
    """Fetch a Google OIDC ID token via gcloud (or impersonated SA if configured)."""
    imp = _env("PORTAL_IMPERSONATE_SA")
    if imp:
        cmd = [
            "gcloud",
            "auth",
            "print-identity-token",
            f"--audiences={audience}",
            f"--impersonate-service-account={imp}",
            "--include-email",
        ]
    else:
        cmd = ["gcloud", "auth", "print-identity-token"]
    out = subprocess.check_output(cmd, text=True).strip()
    assert out, f"Empty identity token for {audience}"
    return out


def _headers(audience: str, *, user: str = "", role: str = "", idk: str = "") -> dict[str, str]:
    h = {"Authorization": f"Bearer {_id_token(audience)}"}
    if user:
        h["X-Retcon-Portal-User"] = user
    if role:
        h["X-Retcon-Portal-Role"] = role
    if idk:
        h["Idempotency-Key"] = idk
    return h


@pytest.mark.portal_deployed
def test_m10_deployed_health_and_unauthenticated_rejection() -> None:
    """Verify public unauthenticated callers cannot hit controller or web APIs without auth."""
    ctrl = _require("PORTAL_CONTROLLER_URL").rstrip("/")
    coord = _require("PORTAL_COORDINATOR_URL").rstrip("/")
    sink = _require("PORTAL_SINK_URL").rstrip("/")

    # Unauthenticated calls must be rejected (401/403).
    r_ctrl = httpx.get(f"{ctrl}/api/desk/overview", timeout=15.0, follow_redirects=False)
    assert r_ctrl.status_code in (401, 403), r_ctrl.text

    r_coord = httpx.get(f"{coord}/v1/databases", timeout=15.0, follow_redirects=False)
    assert r_coord.status_code in (401, 403), r_coord.text

    r_sink = httpx.post(f"{sink}/refunds", json={}, timeout=15.0, follow_redirects=False)
    assert r_sink.status_code in (401, 403), r_sink.text

    web = _env("PORTAL_WEB_URL").rstrip("/")
    if web:
        r_web = httpx.get(f"{web}/api/me", timeout=15.0, follow_redirects=False)
        assert r_web.status_code in (302, 401, 403), r_web.text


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

    created = httpx.post(
        f"{ctrl}/api/desk/cases",
        headers={**h, "Idempotency-Key": f"smoke-case-{uuid.uuid4().hex}"},
        json={
            "order_id": order_id,
            "issue": "partial_delivery",
            "body": "My box showed up sealed, but only the charging cable was inside.",
        },
        timeout=30.0,
    )
    assert created.status_code == 201, created.text
    tid = created.json()["ticket_id"]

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
