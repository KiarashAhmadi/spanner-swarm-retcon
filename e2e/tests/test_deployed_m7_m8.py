"""Deployed Cloud Run + Cloud Spanner M7 & M8 end-to-end smoke test suite.

Excluded from `make check`, `make check-integration`, and `make check-demo`.
Run via `make smoke-deployed` against the Terraform-deployed stack. Starts NO
local binaries and NEVER creates or drops a Spanner database. Every test uses
unique per-run ID prefixes so repeated executions remain isolated.

Agreed environment variables (with Terraform live/runtime outputs):
  - RETCON_COORDINATOR_URL
  - RETCON_ID_TOKEN
  - RETCON_SPANNER_PROJECT
  - RETCON_SPANNER_INSTANCE
  - RETCON_REGION
  - RETCON_DATABASE                         (default DB, e.g. support-swarm)
  - RETCON_DATABASE_B                       (secondary DB, e.g. brownfield-db)
  - RETCON_MCP_URL                          (Cloud Run retcon-mcp service URL)
  - RETCON_SMOKE_SINK_URL                   (Cloud Run retcon-smoke-sink service URL)
  - RETCON_ACTIONS_SUBSCRIPTION             (default: retcon-actions-smoke)
  - RETCON_COMPENSATIONS_SUBSCRIPTION       (default: retcon-compensations-smoke)
  - RETCON_QUARANTINE_EVENTS_SUBSCRIPTION   (default: retcon-quarantine-events-smoke)
  - RETCON_GUARD_JOB                        (default: retcon-guard-brownfield-db)
  - RETCON_SINK_SECRET                      (default: retcon-sink-token)
  - RETCON_WORKFLOW_NAME                    (default: retcon-action-sink)
  - RETCON_MCP_ID_TOKEN                     (optional override for test_deployed_m8_1 MCP token)
  - RETCON_SMOKE_AGENT_EMAIL                (optional; default: retcon-smoke-agent@<project>.iam.gserviceaccount.com)
  - RETCON_SMOKE_AGENT_ID_TOKEN             (optional; impersonated ID token override for RETCON_SMOKE_AGENT_EMAIL)
  - RETCON_OPERATOR_MCP_ID_TOKEN            (optional; unbound operator ID token for RETCON_MCP_URL; falls back to RETCON_ID_TOKEN)
  - RETCON_SMOKE_SINK_ID_TOKEN              (optional; minted for RETCON_SMOKE_SINK_URL if unset)
"""

from __future__ import annotations

import base64
import json
import logging
import os
import subprocess
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from urllib.parse import quote

import httpx
import pytest

_LOG = logging.getLogger(__name__)


def _require_env(name: str) -> str:
    val = os.environ.get(name, "").strip()
    if not val:
        pytest.fail(f"Missing required environment variable {name} for deployed M7/M8 smoke test.")
    return val


def _env_or_default(name: str, default: str) -> str:
    val = os.environ.get(name, "").strip()
    return val or default


def _unique_run_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


def _encode_row_key(parts: tuple[str, ...]) -> str:
    return json.dumps(list(parts), separators=(",", ":"), ensure_ascii=False)


def _mint_id_token(audience: str, env_var: str | None = None) -> str:
    if env_var:
        explicit = os.environ.get(env_var, "").strip()
        if explicit:
            return explicit

    try:
        from google.auth.exceptions import GoogleAuthError
        from google.auth.transport.requests import Request
        from google.oauth2 import id_token

        tok = id_token.fetch_id_token(Request(), audience)
        if tok:
            return str(tok)
    except (GoogleAuthError, OSError, ValueError) as exc:
        _LOG.debug("google.oauth2.id_token unavailable for %s: %s", audience, exc)

    try:
        proc = subprocess.run(
            ["gcloud", "auth", "print-identity-token", f"--audiences={audience}"],
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        )
        tok = proc.stdout.strip()
        if tok:
            return tok
    except (subprocess.SubprocessError, OSError) as exc:
        _LOG.debug("gcloud print-identity-token failed for %s: %s", audience, exc)

    fallback = os.environ.get("RETCON_ID_TOKEN", "").strip()
    if fallback:
        return fallback
    pytest.fail(f"Unable to obtain OIDC ID token for audience {audience!r} (set {env_var}).")


def _smoke_agent_email(project: str) -> str:
    return _env_or_default(
        "RETCON_SMOKE_AGENT_EMAIL",
        f"retcon-smoke-agent@{project}.iam.gserviceaccount.com",
    )


def _impersonated_access_credentials(target_sa: str) -> Any:
    import google.auth
    from google.auth import impersonated_credentials

    source_creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    return impersonated_credentials.Credentials(
        source_credentials=source_creds,
        target_principal=target_sa,
        target_scopes=[
            "https://www.googleapis.com/auth/spanner.data",
            "https://www.googleapis.com/auth/cloud-platform",
        ],
        lifetime=300,
    )


def _mint_impersonated_id_token(audience: str, target_sa: str, env_var: str | None = None) -> str:
    if env_var:
        explicit = os.environ.get(env_var, "").strip()
        if explicit:
            return explicit

    try:
        from google.auth import impersonated_credentials
        from google.auth.exceptions import GoogleAuthError
        from google.auth.transport.requests import Request

        target_creds = _impersonated_access_credentials(target_sa)
        id_creds = impersonated_credentials.IDTokenCredentials(
            target_creds,
            target_audience=audience,
            include_email=True,
        )
        id_creds.refresh(Request())
        if id_creds.token:
            return str(id_creds.token)
    except (GoogleAuthError, OSError, ValueError) as exc:
        _LOG.debug(
            "impersonated IDTokenCredentials unavailable for %s (%s): %s",
            target_sa,
            audience,
            exc,
        )

    try:
        proc = subprocess.run(
            [
                "gcloud",
                "auth",
                "print-identity-token",
                f"--impersonate-service-account={target_sa}",
                f"--audiences={audience}",
                "--include-email",
            ],
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        )
        tok = proc.stdout.strip()
        if tok:
            return tok
    except (subprocess.SubprocessError, OSError) as exc:
        _LOG.debug(
            "gcloud impersonated print-identity-token failed for %s (%s): %s",
            target_sa,
            audience,
            exc,
        )

    pytest.fail(
        f"Unable to mint impersonated OIDC ID token for {target_sa!r} "
        f"(audience {audience!r}; set {env_var or 'RETCON_SMOKE_AGENT_ID_TOKEN'})."
    )


def _build_unsigned_jwt(claims: dict[str, Any]) -> str:
    def _b64url(obj: dict[str, Any]) -> str:
        raw = json.dumps(obj, separators=(",", ":")).encode("utf-8")
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")

    header = {"alg": "RS256", "typ": "JWT"}
    return f"{_b64url(header)}.{_b64url(claims)}.SIGNATURE_REMOVED_BY_GOOGLE"


def _gcp_access_token() -> str:
    import google.auth
    from google.auth.transport.requests import Request

    creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    creds.refresh(Request())
    if not creds.token:
        pytest.fail("Failed to obtain Google Cloud OAuth2 access token from ADC.")
    return str(creds.token)


def _pull_pubsub_matching(
    project: str,
    subscription: str,
    predicate: Callable[[dict[str, Any], Any], bool],
    timeout: float = 90.0,
) -> tuple[dict[str, Any], Any]:
    """Pull messages from a Pub/Sub subscription via REST until predicate matches."""
    sub_path = (
        subscription
        if subscription.startswith("projects/")
        else f"projects/{project}/subscriptions/{subscription}"
    )
    pull_url = f"https://pubsub.googleapis.com/v1/{sub_path}:pull"
    ack_url = f"https://pubsub.googleapis.com/v1/{sub_path}:acknowledge"

    token = _gcp_access_token()
    headers = {"Authorization": f"Bearer {token}"}
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:
        resp = httpx.post(
            pull_url,
            headers=headers,
            json={"maxMessages": 50},
            timeout=20.0,
        )
        assert resp.status_code == 200, (
            f"Pub/Sub pull failed on {sub_path}: {resp.status_code} {resp.text}"
        )
        received = resp.json().get("receivedMessages") or []
        for item in received:
            ack_id = item.get("ackId", "")
            msg = item.get("message") or {}
            attrs = dict(msg.get("attributes") or {})
            raw_b64 = msg.get("data", "")
            decoded: Any = {}
            if raw_b64:
                raw_bytes = base64.b64decode(raw_b64)
                try:
                    decoded = json.loads(raw_bytes.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    decoded = raw_bytes.decode("utf-8", errors="replace")
            if predicate(attrs, decoded):
                if ack_id:
                    httpx.post(
                        ack_url,
                        headers=headers,
                        json={"ackIds": [ack_id]},
                        timeout=15.0,
                    )
                return attrs, decoded
        time.sleep(1.5)

    raise TimeoutError(
        f"Timed out after {timeout}s waiting for matching Pub/Sub message on {sub_path}"
    )


def _execute_cloud_run_job(
    project: str,
    region: str,
    job_name: str,
    timeout: float = 180.0,
) -> None:
    """Trigger one execution of a Cloud Run v2 Job and wait for completion."""
    job_path = (
        job_name
        if job_name.startswith("projects/")
        else f"projects/{project}/locations/{region}/jobs/{job_name}"
    )
    run_url = f"https://run.googleapis.com/v2/{job_path}:run"
    token = _gcp_access_token()
    headers = {"Authorization": f"Bearer {token}"}

    resp = httpx.post(run_url, headers=headers, json={}, timeout=30.0)
    assert resp.status_code == 200, (
        f"Cloud Run job :run failed for {job_path}: {resp.status_code} {resp.text}"
    )
    op = resp.json()
    op_name = op.get("name")
    assert op_name, f"Cloud Run job :run returned no operation name: {op}"

    op_url = f"https://run.googleapis.com/v2/{op_name}"
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        poll = httpx.get(op_url, headers=headers, timeout=20.0)
        assert poll.status_code == 200, (
            f"Cloud Run job operation poll failed: {poll.status_code} {poll.text}"
        )
        body = poll.json()
        if body.get("done"):
            assert "error" not in body, f"Cloud Run job {job_path} failed: {body['error']}"
            return
        time.sleep(2.0)

    raise TimeoutError(f"Cloud Run job {job_path} operation {op_name} did not finish in {timeout}s")


def _wait_for_action_status(
    database: Any,
    action_id: str,
    want_status: str,
    timeout: float = 60.0,
) -> tuple[str, Any, Any]:
    from google.cloud import spanner

    deadline = time.monotonic() + timeout
    last_row: tuple[str, Any, Any] | None = None
    while time.monotonic() < deadline:
        with database.snapshot() as snap:
            rows = list(
                snap.execute_sql(
                    "SELECT Status, SentAt, CompensationSentAt FROM retcon.Actions "
                    "WHERE ActionId = @aid",
                    params={"aid": action_id},
                    param_types={"aid": spanner.param_types.STRING},
                )
            )
        if rows:
            last_row = (str(rows[0][0]), rows[0][1], rows[0][2])
            if last_row[0] == want_status:
                return last_row
        time.sleep(1.0)
    raise TimeoutError(
        f"Action {action_id} did not reach status {want_status!r} within {timeout}s (last={last_row})"
    )


class _McpStreamableHttpClient:
    """Minimal MCP Streamable HTTP JSON-RPC 2.0 client using httpx."""

    def __init__(
        self,
        base_url: str,
        id_token: str,
        *,
        auth_header: str = "Authorization",
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        self._endpoint = f"{base_url.rstrip('/')}/mcp"
        self._id_token = id_token
        self._auth_header = auth_header
        self._extra_headers = dict(extra_headers) if extra_headers else {}
        self._session_id: str | None = None
        self._req_id = 0

    def _headers(self) -> dict[str, str]:
        hdrs = {
            self._auth_header: f"Bearer {self._id_token}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        hdrs.update(self._extra_headers)
        if self._session_id:
            hdrs["Mcp-Session-Id"] = self._session_id
        return hdrs

    def _rpc(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        self._req_id += 1
        payload: dict[str, Any] = {"jsonrpc": "2.0", "id": self._req_id, "method": method}
        if params is not None:
            payload["params"] = params
        resp = httpx.post(self._endpoint, headers=self._headers(), json=payload, timeout=30.0)
        assert resp.status_code == 200, (
            f"MCP {method} failed with HTTP {resp.status_code}: {resp.text}"
        )
        sid = resp.headers.get("mcp-session-id")
        if sid:
            self._session_id = sid

        ctype = resp.headers.get("content-type", "")
        if "text/event-stream" in ctype:
            parsed: dict[str, Any] | None = None
            for line in resp.text.splitlines():
                if line.startswith("data:"):
                    chunk = line[len("data:") :].strip()
                    if not chunk:
                        continue
                    obj = json.loads(chunk)
                    if obj.get("id") == self._req_id or "result" in obj or "error" in obj:
                        parsed = obj
            assert parsed is not None, f"No JSON-RPC payload in SSE stream: {resp.text}"
            return parsed
        return dict(resp.json())

    def initialize(self) -> dict[str, Any]:
        res = self._rpc(
            "initialize",
            {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "retcon-deployed-smoke", "version": "1.0"},
            },
        )
        # Send notifications/initialized (202/200 accepted).
        httpx.post(
            self._endpoint,
            headers=self._headers(),
            json={"jsonrpc": "2.0", "method": "notifications/initialized"},
            timeout=15.0,
        )
        return res

    def list_tools(self) -> list[str]:
        res = self._rpc("tools/list", {})
        tools = (res.get("result") or {}).get("tools") or []
        return [str(t["name"]) for t in tools]

    def call_tool(self, name: str, arguments: dict[str, Any]) -> tuple[bool, dict[str, Any]]:
        res = self._rpc("tools/call", {"name": name, "arguments": arguments})
        assert "error" not in res, f"MCP protocol error calling {name}: {res['error']}"
        result = res.get("result") or {}
        is_error = bool(result.get("isError", False))
        content = result.get("content") or []
        text = ""
        for item in content:
            if isinstance(item, dict) and item.get("type") == "text":
                text = str(item.get("text", ""))
                break
        parsed = json.loads(text) if text else {}
        return is_error, parsed


@pytest.mark.deployed
def test_deployed_m8_3_i6_i12_multi_database_isolation() -> None:
    """I6, I12: Incidents on support-swarm are invisible through every brownfield-db endpoint and vice versa."""
    import retcon

    coord_url = _require_env("RETCON_COORDINATOR_URL").rstrip("/")
    id_token = _require_env("RETCON_ID_TOKEN")
    project = _require_env("RETCON_SPANNER_PROJECT")
    instance = _require_env("RETCON_SPANNER_INSTANCE")
    db_a = _require_env("RETCON_DATABASE")
    db_b = _require_env("RETCON_DATABASE_B")

    headers = {"Authorization": f"Bearer {id_token}"}

    # 1. Verify /v1/databases lists both databases and unknown ID returns 404.
    dbs_resp = httpx.get(f"{coord_url}/v1/databases", headers=headers, timeout=20.0)
    assert dbs_resp.status_code == 200, f"GET /v1/databases failed: {dbs_resp.text}"
    entries = dbs_resp.json().get("databases") or []
    db_ids = [d["id"] for d in entries]
    assert db_a in db_ids and db_b in db_ids, f"Expected {db_a} and {db_b} in {entries}"
    assert sum(1 for d in entries if d.get("default")) == 1

    unknown_resp = httpx.get(
        f"{coord_url}/v1/db/nonexistent-db-{uuid.uuid4().hex[:6]}/overview",
        headers=headers,
        timeout=20.0,
    )
    assert unknown_resp.status_code == 404

    run_id = _unique_run_id("m8-3-iso")
    client_a = retcon.Client(project, instance, db_a)
    client_b = retcon.Client(project, instance, db_b)

    # Seed one isolated step on each database.
    cust_id = f"c-{run_id}"
    turn_a = client_a.agent("smoke-multidb-a", run_id=run_id).turn()
    turn_a.insert(
        "Customers",
        {
            "CustomerId": cust_id,
            "Name": "MultiDB Smoke A",
            "Email": f"{cust_id}@example.com",
            "Tier": "STANDARD",
            "Notes": "smoke",
        },
    )
    res_a = turn_a.commit()

    acct_id = str(uuid.uuid4())
    turn_b = client_b.agent("smoke-multidb-b", run_id=run_id).turn()
    turn_b.insert(
        "Accounts",
        {
            "AccountId": acct_id,
            "HolderName": f"MultiDB Smoke B {run_id}",
            "Status": "ACTIVE",
            "Balance": Decimal("100.00"),
            "RiskNote": "smoke",
        },
    )
    res_b = turn_b.commit()

    inc_a_id: str | None = None
    inc_b_id: str | None = None
    try:
        # Flag on DB A and DB B.
        fa = httpx.post(
            f"{coord_url}/v1/db/{quote(db_a, safe='')}/incidents",
            headers=headers,
            json={"step_id": res_a.step_id, "reason": "m8.3 smoke A", "flagged_by": "smoke-test"},
            timeout=30.0,
        )
        assert fa.status_code == 200, f"Flag on {db_a} failed: {fa.status_code} {fa.text}"
        inc_a_id = fa.json()["incident_id"]

        fb = httpx.post(
            f"{coord_url}/v1/db/{quote(db_b, safe='')}/incidents",
            headers=headers,
            json={"step_id": res_b.step_id, "reason": "m8.3 smoke B", "flagged_by": "smoke-test"},
            timeout=30.0,
        )
        assert fb.status_code == 200, f"Flag on {db_b} failed: {fb.status_code} {fb.text}"
        inc_b_id = fb.json()["incident_id"]

        # Assert DB A's incident & step are invisible on every DB B endpoint (I6, I12).
        for path in (
            f"/v1/db/{quote(db_b, safe='')}/incidents/{inc_a_id}",
            f"/v1/db/{quote(db_b, safe='')}/steps/{res_a.step_id}",
            f"/v1/db/{quote(db_b, safe='')}/lineage/{res_a.step_id}",
        ):
            r = httpx.get(f"{coord_url}{path}", headers=headers, timeout=20.0)
            assert r.status_code == 404, f"Expected 404 on cross-DB {path}, got {r.status_code}"

        prev_ab = httpx.post(
            f"{coord_url}/v1/db/{quote(db_b, safe='')}/preview",
            headers=headers,
            json={"step_id": res_a.step_id},
            timeout=20.0,
        )
        assert prev_ab.status_code == 404

        list_b = httpx.get(
            f"{coord_url}/v1/db/{quote(db_b, safe='')}/incidents?limit=200",
            headers=headers,
            timeout=20.0,
        )
        assert list_b.status_code == 200
        b_inc_ids = {i["incident_id"] for i in (list_b.json().get("incidents") or [])}
        assert inc_b_id in b_inc_ids and inc_a_id not in b_inc_ids

        # Assert the reverse: DB B's incident & step are invisible on every DB A endpoint.
        for path in (
            f"/v1/db/{quote(db_a, safe='')}/incidents/{inc_b_id}",
            f"/v1/db/{quote(db_a, safe='')}/steps/{res_b.step_id}",
            f"/v1/db/{quote(db_a, safe='')}/lineage/{res_b.step_id}",
        ):
            r = httpx.get(f"{coord_url}{path}", headers=headers, timeout=20.0)
            assert r.status_code == 404, f"Expected 404 on cross-DB {path}, got {r.status_code}"

        prev_ba = httpx.post(
            f"{coord_url}/v1/db/{quote(db_a, safe='')}/preview",
            headers=headers,
            json={"step_id": res_b.step_id},
            timeout=20.0,
        )
        assert prev_ba.status_code == 404

        list_a = httpx.get(
            f"{coord_url}/v1/db/{quote(db_a, safe='')}/incidents?limit=200",
            headers=headers,
            timeout=20.0,
        )
        assert list_a.status_code == 200
        a_inc_ids = {i["incident_id"] for i in (list_a.json().get("incidents") or [])}
        assert inc_a_id in a_inc_ids and inc_b_id not in a_inc_ids
    finally:
        if inc_a_id:
            httpx.post(
                f"{coord_url}/v1/db/{quote(db_a, safe='')}/incidents/{inc_a_id}/resolve",
                headers=headers,
                timeout=60.0,
            )
        if inc_b_id:
            httpx.post(
                f"{coord_url}/v1/db/{quote(db_b, safe='')}/incidents/{inc_b_id}/resolve",
                headers=headers,
                timeout=60.0,
            )


@pytest.mark.deployed
def test_deployed_m7_1_i6_i7_i12_policies_ledger_reversal_and_balance_reconcile() -> None:
    """I6, I7, I12: APPEND_REVERSAL keeps poisoned ledger row intact; DELTA_RECONCILE preserves concurrent deposit."""
    import retcon
    from google.cloud import spanner

    coord_url = _require_env("RETCON_COORDINATOR_URL").rstrip("/")
    id_token = _require_env("RETCON_ID_TOKEN")
    project = _require_env("RETCON_SPANNER_PROJECT")
    instance = _require_env("RETCON_SPANNER_INSTANCE")
    db_b = _require_env("RETCON_DATABASE_B")

    headers = {"Authorization": f"Bearer {id_token}"}
    db_prefix = f"{coord_url}/v1/db/{quote(db_b, safe='')}"

    # Verify configured brownfield-db policies via GET /v1/db/{db_b}/policies.
    pol_resp = httpx.get(f"{db_prefix}/policies", headers=headers, timeout=20.0)
    assert pol_resp.status_code == 200, f"GET policies failed: {pol_resp.text}"
    policies = {p["table"]: p for p in (pol_resp.json().get("policies") or [])}
    assert policies.get("Accounts", {}).get("policy") == "DELTA_RECONCILE", (
        f"Expected Accounts DELTA_RECONCILE policy, got {policies}"
    )
    assert policies.get("ledger.LedgerEntries", {}).get("policy") == "APPEND_REVERSAL", (
        f"Expected ledger.LedgerEntries APPEND_REVERSAL policy, got {policies}"
    )

    run_id = _unique_run_id("m7-1-pol")
    client = retcon.Client(project, instance, db_b)
    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(db_b)

    acct_id = str(uuid.uuid4())
    entry_id = str(uuid.uuid4())
    posted_at = datetime.now(UTC)

    # 1. Seed initial account with Balance = 1000.00.
    t_seed = client.agent("brownfield-seed", run_id=run_id).turn()
    t_seed.insert(
        "Accounts",
        {
            "AccountId": acct_id,
            "HolderName": f"Policy Smoke {run_id}",
            "Status": "ACTIVE",
            "Balance": Decimal("1000.00"),
            "RiskNote": "clean",
        },
    )
    t_seed.commit()

    # 2. Poisoned turn debits Balance by -200.00 (to 800.00) and appends a LedgerEntries row.
    t_poison = client.agent("brownfield-poison", run_id=run_id).turn()
    acct_row = t_poison.get("Accounts", (acct_id,))
    assert acct_row is not None
    t_poison.update(
        "Accounts",
        {
            "AccountId": acct_id,
            "Balance": Decimal("800.00"),
        },
    )
    t_poison.insert(
        "ledger.LedgerEntries",
        {
            "AccountId": acct_id,
            "PostedAt": posted_at,
            "EntryId": entry_id,
            "Delta": Decimal("-200.00"),
            "Memo": f"poison-{run_id}",
        },
    )
    poison_res = t_poison.commit()

    # 3. Concurrent healthy deposit (+50.00 -> 850.00) lands on top without reading poisoned state.
    t_deposit = client.agent("brownfield-deposit", run_id=f"{run_id}-dep", kind="HUMAN").turn()
    t_deposit.update(
        "Accounts",
        {
            "AccountId": acct_id,
            "Balance": Decimal("850.00"),
        },
    )
    t_deposit.commit()

    # 4. Dry-run preview (I12) reports RECONCILE + REVERSE and changes nothing.
    prev_resp = httpx.post(
        f"{db_prefix}/preview",
        headers=headers,
        json={"step_id": poison_res.step_id},
        timeout=30.0,
    )
    assert prev_resp.status_code == 200, f"Preview failed: {prev_resp.text}"
    prev_rows = {r["table"]: r["action"] for r in (prev_resp.json().get("rows") or [])}
    assert prev_rows.get("Accounts") == "RECONCILE", f"Unexpected preview rows: {prev_rows}"
    assert prev_rows.get("ledger.LedgerEntries") == "REVERSE", (
        f"Unexpected preview rows: {prev_rows}"
    )

    # 5. Flag + resolve on brownfield-db.
    flag_resp = httpx.post(
        f"{db_prefix}/incidents",
        headers=headers,
        json={
            "step_id": poison_res.step_id,
            "reason": "m7.1 policy smoke",
            "flagged_by": "smoke-test",
        },
        timeout=30.0,
    )
    assert flag_resp.status_code == 200, f"Flag failed: {flag_resp.text}"
    inc_id = flag_resp.json()["incident_id"]

    res_resp = httpx.post(
        f"{db_prefix}/incidents/{inc_id}/resolve",
        headers=headers,
        timeout=60.0,
    )
    assert res_resp.status_code == 200, f"Resolve failed: {res_resp.text}"
    assert res_resp.json()["phase"] == "RESOLVED"

    # 6. Verify reconciled balance (850 - (-200) = 1050) and immutable ledger + reversal row.
    with database.snapshot(multi_use=True) as snap:
        bal_rows = list(
            snap.execute_sql(
                "SELECT Balance FROM Accounts WHERE AccountId = CAST(@aid AS UUID)",
                params={"aid": acct_id},
                param_types={"aid": spanner.param_types.STRING},
            )
        )
        ledger_rows = list(
            snap.execute_sql(
                "SELECT CAST(EntryId AS STRING), Delta, Memo "
                "FROM ledger.LedgerEntries WHERE AccountId = CAST(@aid AS UUID)",
                params={"aid": acct_id},
                param_types={"aid": spanner.param_types.STRING},
            )
        )

    assert len(bal_rows) == 1 and bal_rows[0][0] == Decimal("1050.00"), (
        f"Expected reconciled balance 1050.00, got {bal_rows}"
    )
    orig = [r for r in ledger_rows if r[0].lower() == entry_id.lower()]
    reversals = [r for r in ledger_rows if r[0].lower() != entry_id.lower()]
    assert len(orig) == 1, f"Original ledger row must remain intact: {ledger_rows}"
    assert orig[0][1] == Decimal("-200.00") and orig[0][2] == f"poison-{run_id}"
    assert len(reversals) == 1 and reversals[0][1] == Decimal("200.00"), (
        f"Expected compensating +200.00 reversal row, got {ledger_rows}"
    )


@pytest.mark.deployed
def test_deployed_m7_2_i6_i7_coexistence_drift_alerts_and_quarantine_events() -> None:
    """I6, I7: Trusted tag yields zero drift, untagged yields drift, quarantined external write alerts + Pub/Sub."""
    import retcon
    from google.cloud import spanner

    coord_url = _require_env("RETCON_COORDINATOR_URL").rstrip("/")
    id_token = _require_env("RETCON_ID_TOKEN")
    project = _require_env("RETCON_SPANNER_PROJECT")
    instance = _require_env("RETCON_SPANNER_INSTANCE")
    db_b = _require_env("RETCON_DATABASE_B")
    quarantine_sub = _env_or_default(
        "RETCON_QUARANTINE_EVENTS_SUBSCRIPTION", "retcon-quarantine-events-smoke"
    )

    headers = {"Authorization": f"Bearer {id_token}"}
    db_prefix = f"{coord_url}/v1/db/{quote(db_b, safe='')}"

    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(db_b)
    client = retcon.Client(project, instance, db_b)

    # Read a configured TRUSTED tag from retcon.DriftRules (fallback: erp-sync).
    with database.snapshot() as snap:
        tag_rows = list(
            snap.execute_sql(
                "SELECT TransactionTag FROM retcon.DriftRules "
                "WHERE Disposition = 'TRUSTED' AND (TableName = '*' OR TableName = 'Accounts') "
                "LIMIT 1"
            )
        )
    trusted_tag = str(tag_rows[0][0]).rstrip("*") if tag_rows else "erp-sync"

    run_id = _unique_run_id("m7-2-coex")
    trusted_acct_id = str(uuid.uuid4())
    rogue_acct_id = str(uuid.uuid4())
    quarantined_acct_id = str(uuid.uuid4())

    # 1. Direct write WITH trusted transaction_tag -> must produce zero DriftEvents.
    def _trusted_insert(txn: Any) -> None:
        txn.insert(
            table="Accounts",
            columns=("AccountId", "HolderName", "Status", "Balance", "RiskNote"),
            values=[(trusted_acct_id, f"Trusted {run_id}", "ACTIVE", Decimal("10.00"), "legacy")],
        )

    database.run_in_transaction(_trusted_insert, transaction_tag=trusted_tag)

    # 2. Direct write WITHOUT transaction_tag -> must produce a DriftEvents row.
    def _rogue_insert(txn: Any) -> None:
        txn.insert(
            table="Accounts",
            columns=("AccountId", "HolderName", "Status", "Balance", "RiskNote"),
            values=[(rogue_acct_id, f"Rogue {run_id}", "ACTIVE", Decimal("20.00"), "untagged")],
        )

    database.run_in_transaction(_rogue_insert)

    with database.snapshot() as snap:
        after_writes_ts = next(iter(snap.execute_sql("SELECT CURRENT_TIMESTAMP()")))[0]

    rogue_rk = _encode_row_key((rogue_acct_id,))
    trusted_rk = _encode_row_key((trusted_acct_id,))

    deadline = time.monotonic() + 75.0
    rogue_found = False
    trusted_found = False
    while time.monotonic() < deadline:
        with database.snapshot(multi_use=True) as snap:
            drift_rows = list(
                snap.execute_sql(
                    "SELECT TableName, RowKey FROM retcon.DriftEvents "
                    "WHERE TableName = 'Accounts' AND RowKey IN UNNEST(@rks)",
                    params={"rks": [rogue_rk, trusted_rk]},
                    param_types={"rks": spanner.param_types.Array(spanner.param_types.STRING)},
                )
            )
            parts = list(
                snap.execute_sql(
                    "SELECT Watermark FROM retcon.StreamPartitions WHERE State = 'RUNNING'"
                )
            )
        keys = {str(r[1]) for r in drift_rows}
        rogue_found = rogue_rk in keys
        trusted_found = trusted_rk in keys
        caught_up = bool(parts) and all(p[0] >= after_writes_ts for p in parts)
        if rogue_found and caught_up:
            break
        time.sleep(1.5)

    assert rogue_found, f"Untagged write {rogue_rk} was not recorded in retcon.DriftEvents"
    assert not trusted_found, (
        f"Trusted-tag ({trusted_tag!r}) write {trusted_rk} falsely recorded in retcon.DriftEvents"
    )

    # 3. Quarantine a row, verify Pub/Sub retcon-quarantine-events, mutate externally, verify alert.
    t_q = client.agent("coex-poison", run_id=run_id).turn()
    t_q.insert(
        "Accounts",
        {
            "AccountId": quarantined_acct_id,
            "HolderName": f"Quarantined {run_id}",
            "Status": "ACTIVE",
            "Balance": Decimal("300.00"),
            "RiskNote": "poison",
        },
    )
    q_res = t_q.commit()
    q_rk = _encode_row_key((quarantined_acct_id,))

    inc_id: str | None = None
    try:
        flag_resp = httpx.post(
            f"{db_prefix}/incidents",
            headers=headers,
            json={
                "step_id": q_res.step_id,
                "reason": "m7.2 quarantine alert smoke",
                "flagged_by": "smoke-test",
            },
            timeout=30.0,
        )
        assert flag_resp.status_code == 200, f"Flag failed: {flag_resp.text}"
        inc_id = flag_resp.json()["incident_id"]

        # Verify quarantine notification arrived on retcon-quarantine-events.
        _attrs, q_msg = _pull_pubsub_matching(
            project,
            quarantine_sub,
            lambda _a, data: (
                isinstance(data, dict)
                and data.get("table") == "Accounts"
                and data.get("row_key") == q_rk
                and data.get("incident_id") == inc_id
            ),
            timeout=75.0,
        )
        assert q_msg.get("incident_id") == inc_id

        # External write to the currently quarantined row -> triggers QUARANTINED_ROW_MUTATED_EXTERNALLY alert.
        def _ext_update(txn: Any) -> None:
            txn.update(
                table="Accounts",
                columns=("AccountId", "RiskNote"),
                values=[(quarantined_acct_id, f"mutated-while-quarantined-{run_id}")],
            )

        database.run_in_transaction(_ext_update, transaction_tag=trusted_tag)

        alert_deadline = time.monotonic() + 75.0
        matched_alert: dict[str, Any] | None = None
        while time.monotonic() < alert_deadline:
            a_resp = httpx.get(
                f"{db_prefix}/alerts?kind=QUARANTINED_ROW_MUTATED_EXTERNALLY&limit=50",
                headers=headers,
                timeout=20.0,
            )
            assert a_resp.status_code == 200, f"GET /v1/alerts failed: {a_resp.text}"
            for alert in a_resp.json().get("alerts") or []:
                if alert.get("table") == "Accounts" and alert.get("row_key") == q_rk:
                    matched_alert = alert
                    break
            if matched_alert is not None:
                break
            time.sleep(1.5)

        assert matched_alert is not None, (
            f"Expected QUARANTINED_ROW_MUTATED_EXTERNALLY alert for ({q_rk})"
        )
        assert matched_alert.get("severity") == "HIGH"
    finally:
        if inc_id:
            httpx.post(
                f"{db_prefix}/incidents/{inc_id}/resolve",
                headers=headers,
                timeout=60.0,
            )


@pytest.mark.deployed
def test_deployed_m7_3_i9_escrow_multi_sink_approval_and_compensation() -> None:
    """I9: Pub/Sub + HTTP OIDC routing, approval-gated hold, and single compensation delivery on post-send quarantine."""
    import retcon
    from google.cloud import spanner

    coord_url = _require_env("RETCON_COORDINATOR_URL").rstrip("/")
    id_token = _require_env("RETCON_ID_TOKEN")
    project = _require_env("RETCON_SPANNER_PROJECT")
    instance = _require_env("RETCON_SPANNER_INSTANCE")
    db_b = _require_env("RETCON_DATABASE_B")
    smoke_sink_url = _require_env("RETCON_SMOKE_SINK_URL").rstrip("/")
    actions_sub = _env_or_default("RETCON_ACTIONS_SUBSCRIPTION", "retcon-actions-smoke")
    comp_sub = _env_or_default("RETCON_COMPENSATIONS_SUBSCRIPTION", "retcon-compensations-smoke")

    headers = {"Authorization": f"Bearer {id_token}"}
    sink_token = _mint_id_token(smoke_sink_url, "RETCON_SMOKE_SINK_ID_TOKEN")
    sink_headers = {"Authorization": f"Bearer {sink_token}"}
    db_prefix = f"{coord_url}/v1/db/{quote(db_b, safe='')}"

    run_id = _unique_run_id("m7-3-escrow")
    client = retcon.Client(project, instance, db_b)
    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(db_b)

    # Verify smoke-sink health.
    sink_health = httpx.get(f"{smoke_sink_url}/health", headers=sink_headers, timeout=20.0)
    assert sink_health.status_code == 200, (
        f"smoke-sink /health failed: {sink_health.status_code} {sink_health.text}"
    )

    # 1. Pub/Sub action type (`refund.issue`, amount < 1000 -> fast dispatch) + post-send compensation.
    t_pubsub = client.agent("escrow-pubsub", run_id=f"{run_id}-ps").turn()
    pubsub_action_id = t_pubsub.action(
        "refund.issue",
        {"amount": 25, "currency": "USD", "smoke_run": run_id},
    )
    ps_res = t_pubsub.commit()

    _wait_for_action_status(database, pubsub_action_id, "SENT", timeout=60.0)
    ps_attrs, _ps_data = _pull_pubsub_matching(
        project,
        actions_sub,
        lambda attrs, data: (
            attrs.get("action_id") == pubsub_action_id
            or (isinstance(data, dict) and data.get("action_id") == pubsub_action_id)
        ),
        timeout=60.0,
    )
    assert ps_attrs.get("idempotency_key") == pubsub_action_id

    # Quarantine step AFTER dispatch -> must deliver exactly one compensation event.
    inc_id: str | None = None
    try:
        flag_resp = httpx.post(
            f"{db_prefix}/incidents",
            headers=headers,
            json={
                "step_id": ps_res.step_id,
                "reason": "m7.3 compensation smoke",
                "flagged_by": "smoke-test",
            },
            timeout=30.0,
        )
        assert flag_resp.status_code == 200, f"Flag failed: {flag_resp.text}"
        inc_id = flag_resp.json()["incident_id"]

        comp_attrs, comp_data = _pull_pubsub_matching(
            project,
            comp_sub,
            lambda attrs, data: (
                attrs.get("idempotency_key") == f"{pubsub_action_id}:compensation"
                or (isinstance(data, dict) and data.get("action_id") == pubsub_action_id)
            ),
            timeout=75.0,
        )
        assert comp_attrs.get("idempotency_key") == f"{pubsub_action_id}:compensation"
        assert isinstance(comp_data, dict) and comp_data.get("action_id") == pubsub_action_id

        # Confirm CompensationSentAt is recorded on retcon.Actions.
        comp_deadline = time.monotonic() + 30.0
        comp_sent_at = None
        while time.monotonic() < comp_deadline:
            status, sent_at, comp_sent_at = _wait_for_action_status(
                database, pubsub_action_id, "COMPENSATION_REQUIRED", timeout=15.0
            )
            assert status == "COMPENSATION_REQUIRED" and sent_at is not None
            if comp_sent_at is not None:
                break
            time.sleep(1.0)
        assert comp_sent_at is not None, "CompensationSentAt was not stamped after delivery"
    finally:
        if inc_id:
            httpx.post(f"{db_prefix}/incidents/{inc_id}/resolve", headers=headers, timeout=60.0)

    # 2. HTTP OIDC action type (`smoke.http_oidc` -> retcon-smoke-sink with valid OIDC token).
    t_http = client.agent("escrow-http", run_id=f"{run_id}-http").turn()
    http_action_id = t_http.action(
        "smoke.http_oidc",
        {"amount": 15, "smoke_run": run_id},
    )
    t_http.commit()

    _wait_for_action_status(database, http_action_id, "SENT", timeout=60.0)
    sink_resp = httpx.get(
        f"{smoke_sink_url}/requests",
        params={"idempotency_key": http_action_id},
        headers=sink_headers,
        timeout=20.0,
    )
    assert sink_resp.status_code == 200, f"smoke-sink /requests failed: {sink_resp.text}"
    recorded = sink_resp.json().get("requests") or []
    assert len(recorded) >= 1, (
        f"Expected HTTP OIDC delivery for {http_action_id} at {smoke_sink_url}, got {recorded}"
    )
    assert recorded[0].get("authorization_present") is True, (
        f"Expected valid OIDC Bearer header on smoke-sink delivery: {recorded[0]}"
    )

    # 3. Over-threshold action (`refund.issue`, amount >= 1000) waits for approval (I9).
    t_gated = client.agent("escrow-gated", run_id=f"{run_id}-gated").turn()
    gated_action_id = t_gated.action(
        "refund.issue",
        {"amount": 2500, "currency": "USD", "smoke_run": run_id},
    )
    t_gated.commit()

    list_resp = httpx.get(
        f"{db_prefix}/actions?approval_status=REQUIRED&limit=100",
        headers=headers,
        timeout=20.0,
    )
    assert list_resp.status_code == 200, f"GET /v1/actions failed: {list_resp.text}"
    gated_matches = [
        a for a in (list_resp.json().get("actions") or []) if a.get("action_id") == gated_action_id
    ]
    assert len(gated_matches) == 1, f"Expected gated action {gated_action_id} in REQUIRED list"
    assert gated_matches[0]["status"] == "PENDING"
    assert gated_matches[0]["approval_status"] == "REQUIRED"

    # Verify it was NOT placed in retcon_ActionQueue before approval (I9).
    with database.snapshot() as snap:
        q_rows = list(
            snap.execute_sql(
                "SELECT ActionId FROM retcon_ActionQueue WHERE ActionId = @aid",
                params={"aid": gated_action_id},
                param_types={"aid": spanner.param_types.STRING},
            )
        )
    assert q_rows == [], "Approval-gated action must not enter retcon_ActionQueue before approval"

    # Clean up by rejecting via the approval endpoint and verifying state transition.
    rej_resp = httpx.post(
        f"{db_prefix}/actions/{gated_action_id}/approval",
        headers=headers,
        json={"decision": "reject", "decided_by": "smoke-test"},
        timeout=20.0,
    )
    assert rej_resp.status_code == 200, f"Reject action failed: {rej_resp.text}"
    assert rej_resp.json()["approval_status"] == "REJECTED"
    assert rej_resp.json()["status"] == "CANCELLED"


@pytest.mark.deployed
def test_deployed_m7_4_i4_i5_guard_rule_contained_once_across_two_executions() -> None:
    """I4, I5: A seeded SQL GuardRule breach is contained exactly once across two Cloud Run Job runs."""
    import retcon
    from google.cloud import spanner

    coord_url = _require_env("RETCON_COORDINATOR_URL").rstrip("/")
    id_token = _require_env("RETCON_ID_TOKEN")
    project = _require_env("RETCON_SPANNER_PROJECT")
    instance = _require_env("RETCON_SPANNER_INSTANCE")
    region = _require_env("RETCON_REGION")
    db_b = _require_env("RETCON_DATABASE_B")
    guard_job = _env_or_default("RETCON_GUARD_JOB", "retcon-guard-brownfield-db")

    headers = {"Authorization": f"Bearer {id_token}"}
    db_prefix = f"{coord_url}/v1/db/{quote(db_b, safe='')}"

    run_id = _unique_run_id("m7-4-guard")
    rule_name = f"smoke-guard-{run_id}"
    acct_id = str(uuid.uuid4())

    client = retcon.Client(project, instance, db_b)
    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(db_b)

    # Seed a 2-step causal chain writing a breaching account row.
    agent = client.agent("guard-smoke-agent", run_id=run_id)
    t1 = agent.turn()
    t1.insert(
        "Accounts",
        {
            "AccountId": acct_id,
            "HolderName": f"Guard Smoke {run_id}",
            "Status": "ACTIVE",
            "Balance": Decimal("-50.00"),
            "RiskNote": "breach",
        },
    )
    res1 = t1.commit()

    t2 = agent.turn()
    _ = t2.get("Accounts", (acct_id,))
    res2 = t2.commit()

    def _insert_rule(txn: Any) -> None:
        txn.insert(
            table="retcon.GuardRules",
            columns=("RuleName", "Query", "IntervalSeconds", "Mode", "AlertChannels", "Enabled"),
            values=[
                (
                    rule_name,
                    (
                        "SELECT RetconStepId AS StepId FROM Accounts "
                        f"WHERE AccountId = CAST('{acct_id}' AS UUID)"
                    ),
                    0,
                    "CONTAIN",
                    [],
                    True,
                )
            ],
        )

    def _delete_rule(txn: Any) -> None:
        txn.delete("retcon.GuardRules", spanner.KeySet(keys=[[rule_name]]))

    database.run_in_transaction(_insert_rule)
    incident_id: str | None = None
    try:
        # Execute the deployed Cloud Run guard job twice in a row.
        _execute_cloud_run_job(project, region, guard_job)
        _execute_cloud_run_job(project, region, guard_job)

        with database.snapshot(multi_use=True) as snap:
            step_rows = dict(
                snap.execute_sql(
                    "SELECT StepId, Status FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids)",
                    params={"ids": [res1.step_id, res2.step_id]},
                    param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
                )
            )
            inc_rows = list(
                snap.execute_sql(
                    "SELECT IncidentId, Phase FROM retcon.Incidents WHERE FlaggedStepId = @sid",
                    params={"sid": res1.step_id},
                    param_types={"sid": spanner.param_types.STRING},
                )
            )
            trig_rows = list(
                snap.execute_sql(
                    "SELECT DedupeKey, IncidentId FROM retcon.GuardTriggers WHERE Source = @src",
                    params={"src": rule_name},
                    param_types={"src": spanner.param_types.STRING},
                )
            )
            alert_rows = list(
                snap.execute_sql(
                    "SELECT AlertId FROM retcon.Alerts WHERE Source = @src AND Kind = 'GUARD_BREACH'",
                    params={"src": rule_name},
                    param_types={"src": spanner.param_types.STRING},
                )
            )

        assert step_rows.get(res1.step_id) == "QUARANTINED"
        assert step_rows.get(res2.step_id) == "QUARANTINED"
        assert len(inc_rows) == 1 and inc_rows[0][1] == "CONTAINED", (
            f"Expected exactly 1 CONTAINED incident, got {inc_rows}"
        )
        incident_id = str(inc_rows[0][0])
        assert len(trig_rows) == 1 and str(trig_rows[0][1]) == incident_id, (
            f"Expected exactly 1 GuardTriggers row across 2 runs, got {trig_rows}"
        )
        assert len(alert_rows) == 1, (
            f"Expected exactly 1 GUARD_BREACH alert across 2 runs, got {alert_rows}"
        )
    finally:
        database.run_in_transaction(_delete_rule)
        if incident_id:
            httpx.post(
                f"{db_prefix}/incidents/{incident_id}/resolve",
                headers=headers,
                timeout=60.0,
            )


@pytest.mark.deployed
def test_deployed_m8_1_i1_i2_i6_mcp_multi_turn_quarantine_and_undo() -> None:
    """I1, I2, I6, I10: MCP session writes lineage, rejects mid-thought commit after quarantine, and undo removes write."""
    from google.cloud import spanner

    coord_url = _require_env("RETCON_COORDINATOR_URL").rstrip("/")
    coord_token = _require_env("RETCON_ID_TOKEN")
    project = _require_env("RETCON_SPANNER_PROJECT")
    instance = _require_env("RETCON_SPANNER_INSTANCE")
    db_a = _require_env("RETCON_DATABASE")
    db_b = _require_env("RETCON_DATABASE_B")
    mcp_url = _require_env("RETCON_MCP_URL").rstrip("/")

    explicit_mcp_token = os.environ.get("RETCON_MCP_ID_TOKEN", "").strip()
    if explicit_mcp_token:
        mcp_token = explicit_mcp_token
    else:
        smoke_agent_email = _smoke_agent_email(project)
        mcp_token = _mint_impersonated_id_token(
            mcp_url, smoke_agent_email, "RETCON_SMOKE_AGENT_ID_TOKEN"
        )
    coord_headers = {"Authorization": f"Bearer {coord_token}"}

    # Verify MCP health with ID token.
    health = httpx.get(
        f"{mcp_url}/health",
        headers={"Authorization": f"Bearer {mcp_token}"},
        timeout=20.0,
    )
    assert health.status_code == 200, f"MCP /health failed: {health.status_code} {health.text}"

    mcp = _McpStreamableHttpClient(mcp_url, mcp_token)
    mcp.initialize()
    tools = set(mcp.list_tools())

    run_id = _unique_run_id("m8-1-mcp")
    sp_client = spanner.Client(project=project)

    # Adapt cleanly to whichever database retcon-mcp is attached to (support-swarm or brownfield-db).
    if "insert_Customers" in tools:
        mcp_db_id = db_a
        table = "Customers"
        row_id = f"c-{run_id}"
        pk_key = {"CustomerId": row_id}
        insert_row = {
            "CustomerId": row_id,
            "Name": f"MCP Smoke {run_id}",
            "Email": f"{row_id}@example.com",
            "Tier": "STANDARD",
            "Notes": "mcp-initial",
        }
        update_row = {"CustomerId": row_id, "Notes": "mcp-should-be-rejected"}
        select_sql = "SELECT CustomerId FROM Customers WHERE CustomerId = @id"
    elif "insert_Accounts" in tools:
        mcp_db_id = db_b
        table = "Accounts"
        row_id = str(uuid.uuid4())
        pk_key = {"AccountId": row_id}
        insert_row = {
            "AccountId": row_id,
            "HolderName": f"MCP Smoke {run_id}",
            "Status": "ACTIVE",
            "Balance": "100.00",
            "RiskNote": "mcp-initial",
        }
        update_row = {"AccountId": row_id, "RiskNote": "mcp-should-be-rejected"}
        select_sql = "SELECT AccountId FROM Accounts WHERE AccountId = CAST(@id AS UUID)"
    else:
        pytest.fail(f"Unexpected MCP tool set (neither Customers nor Accounts): {sorted(tools)}")

    database = sp_client.instance(instance).database(mcp_db_id)
    coord_db_prefix = f"{coord_url}/v1/db/{quote(mcp_db_id, safe='')}"

    # Turn 1: begin_turn -> insert -> commit_turn (I1, I10).
    err, t1 = mcp.call_tool("begin_turn", {"agent_id": "mcp-smoke-agent", "run_id": run_id})
    assert not err, f"begin_turn #1 failed: {t1}"
    turn1_id = t1["turn_id"]

    err, ins_res = mcp.call_tool(f"insert_{table}", {"turn_id": turn1_id, "row": insert_row})
    assert not err and ins_res.get("staged") is True, f"insert_{table} failed: {ins_res}"

    err, commit1 = mcp.call_tool("commit_turn", {"turn_id": turn1_id})
    assert not err, f"commit_turn #1 failed: {commit1}"
    step1_id = commit1["step_id"]

    # Confirm lineage rows were recorded in Spanner (I1, I10).
    with database.snapshot() as snap:
        rw = list(
            snap.execute_sql(
                "SELECT TableName, Op FROM retcon.RowWrites WHERE StepId = @sid",
                params={"sid": step1_id},
                param_types={"sid": spanner.param_types.STRING},
            )
        )
    assert any(r[0] == table and r[1] == "INSERT" for r in rw), (
        f"Expected RowWrites lineage for MCP step {step1_id}, got {rw}"
    )

    # Turn 2: read Turn 1's row, then quarantine Turn 1 before Turn 2 commits (I2).
    err, t2 = mcp.call_tool("begin_turn", {"agent_id": "mcp-smoke-reader", "run_id": f"{run_id}-2"})
    assert not err, f"begin_turn #2 failed: {t2}"
    turn2_id = t2["turn_id"]

    err, got = mcp.call_tool(f"get_{table}", {"turn_id": turn2_id, "key": pk_key})
    assert not err and got.get("found") is True, f"get_{table} failed: {got}"

    inc_id: str | None = None
    try:
        flag_resp = httpx.post(
            f"{coord_db_prefix}/incidents",
            headers=coord_headers,
            json={
                "step_id": step1_id,
                "reason": "m8.1 mcp quarantine smoke",
                "flagged_by": "smoke-test",
            },
            timeout=30.0,
        )
        assert flag_resp.status_code == 200, f"Flag MCP step failed: {flag_resp.text}"
        inc_id = flag_resp.json()["incident_id"]

        # Stage an update and attempt commit_turn -> must be rejected with structured QUARANTINED error (I2).
        err, _ = mcp.call_tool(f"update_{table}", {"turn_id": turn2_id, "row": update_row})
        assert not err

        commit_err, commit_body = mcp.call_tool("commit_turn", {"turn_id": turn2_id})
        assert commit_err is True, (
            f"Expected commit_turn to fail after quarantine, got {commit_body}"
        )
        assert commit_body.get("error") == "QUARANTINED"
        assert commit_body.get("retryable") is False
        assert commit_body.get("stop") is True

        # Resolve Turn 1's incident and verify the inserted row is undone (I6).
        res_resp = httpx.post(
            f"{coord_db_prefix}/incidents/{inc_id}/resolve",
            headers=coord_headers,
            timeout=60.0,
        )
        assert res_resp.status_code == 200, f"Resolve MCP incident failed: {res_resp.text}"
        inc_id = None  # resolved

        with database.snapshot() as snap:
            remaining = list(
                snap.execute_sql(
                    select_sql,
                    params={"id": row_id},
                    param_types={"id": spanner.param_types.STRING},
                )
            )
        assert remaining == [], f"Expected MCP inserted row {row_id} to be undone, got {remaining}"
    finally:
        if inc_id:
            httpx.post(
                f"{coord_db_prefix}/incidents/{inc_id}/resolve",
                headers=coord_headers,
                timeout=60.0,
            )


@pytest.mark.deployed
def test_deployed_m9_4_i13_i1_i2_mcp_identity_isolation_and_named_queries() -> None:
    """I13, I1, I2: MCP caller binding, header spoofing, Spanner IAM isolation (D29), and named queries (D32)."""
    from google.api_core.exceptions import PermissionDenied
    from google.cloud import spanner

    project = _require_env("RETCON_SPANNER_PROJECT")
    instance = _require_env("RETCON_SPANNER_INSTANCE")
    db_a = _require_env("RETCON_DATABASE")
    db_b = os.environ.get("RETCON_DATABASE_B", "").strip()
    mcp_url = _require_env("RETCON_MCP_URL").rstrip("/")
    smoke_agent_email = _smoke_agent_email(project)

    smoke_token = _mint_impersonated_id_token(
        mcp_url, smoke_agent_email, "RETCON_SMOKE_AGENT_ID_TOKEN"
    )
    operator_token = (
        os.environ.get("RETCON_OPERATOR_MCP_ID_TOKEN", "").strip()
        or os.environ.get("RETCON_ID_TOKEN", "").strip()
        or _mint_id_token(mcp_url)
    )

    run_id = _unique_run_id("m9-4-mcp")

    smoke_mcp = _McpStreamableHttpClient(mcp_url, smoke_token)
    smoke_mcp.initialize()
    tools = set(smoke_mcp.list_tools())

    if "insert_Customers" in tools:
        mcp_db_id = db_a
    elif db_b and "insert_Accounts" in tools:
        mcp_db_id = db_b
    else:
        mcp_db_id = db_a

    # 1. Out-of-binding agent ID refused (I13).
    err, body = smoke_mcp.call_tool(
        "begin_turn",
        {"agent_id": "unauthorized-agent", "run_id": f"{run_id}-unauth"},
    )
    assert err is True, f"Expected unauthorized-agent to be refused, got {body}"
    assert body.get("error") == "FORBIDDEN_AGENT", body
    assert body.get("stop") is True, body

    # 2. Unbound invoker refused (I13).
    # Assumes the operator principal invoking the smoke test is not bound in mcp_agent_bindings.
    operator_mcp = _McpStreamableHttpClient(mcp_url, operator_token)
    operator_mcp.initialize()
    op_err, op_body = operator_mcp.call_tool(
        "begin_turn",
        {"agent_id": "mcp-smoke-agent", "run_id": f"{run_id}-unbound"},
    )
    assert op_err is True, (
        "Expected unbound operator invoker to be refused (ensure the operator principal is not "
        f"listed in mcp_agent_bindings), got {op_body}"
    )
    assert op_body.get("error") == "FORBIDDEN_AGENT", op_body
    assert op_body.get("stop") is True, op_body

    # 3. Header spoofing rejected (I13): X-Serverless-Authorization takes precedence over Authorization.
    forged_jwt = _build_unsigned_jwt({"email": smoke_agent_email, "email_verified": True})
    spoof_mcp = _McpStreamableHttpClient(
        mcp_url,
        operator_token,
        auth_header="X-Serverless-Authorization",
        extra_headers={"Authorization": f"Bearer {forged_jwt}"},
    )
    spoof_mcp.initialize()
    spoof_err, spoof_body = spoof_mcp.call_tool(
        "begin_turn",
        {"agent_id": "mcp-smoke-agent", "run_id": f"{run_id}-spoof"},
    )
    assert spoof_err is True, (
        f"Expected spoofed Authorization header to be refused, got {spoof_body}"
    )
    assert spoof_body.get("error") == "FORBIDDEN_AGENT", spoof_body
    assert spoof_body.get("stop") is True, spoof_body

    # 4. Direct Spanner read denied for the Spanner-less smoke agent (D29).
    smoke_creds = _impersonated_access_credentials(smoke_agent_email)
    smoke_sp_client = spanner.Client(project=project, credentials=smoke_creds)
    try:
        smoke_db = smoke_sp_client.instance(instance).database(mcp_db_id)
        with pytest.raises(PermissionDenied), smoke_db.snapshot() as snap:
            list(snap.execute_sql("SELECT 1"))
    finally:
        smoke_sp_client.close()

    # 5. Named query returns rows and records lineage (I1, I2, D32).
    assert "run_customer_links" in tools, (
        "Expected named query tool 'run_customer_links' in MCP tools "
        f"(apply retcon.yaml queries: to {mcp_db_id}); got {sorted(tools)}"
    )
    assert "insert_Customers" in tools and "insert_CustomerLinks" in tools, (
        f"Expected Customers and CustomerLinks insert tools on {mcp_db_id}; got {sorted(tools)}"
    )

    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(mcp_db_id)
    src_cust_id = f"c-{run_id}-src"
    dst_cust_id = f"c-{run_id}-dst"
    src_rk = _encode_row_key((src_cust_id,))
    dst_rk = _encode_row_key((dst_cust_id,))
    link_rk = _encode_row_key((src_cust_id, dst_cust_id))

    try:
        err, seed_turn = smoke_mcp.call_tool(
            "begin_turn",
            {"agent_id": "mcp-smoke-seed", "run_id": f"{run_id}-seed"},
        )
        assert not err, f"begin_turn (seed) failed: {seed_turn}"
        seed_turn_id = seed_turn["turn_id"]

        for cid, tier in ((src_cust_id, "GOLD"), (dst_cust_id, "STANDARD")):
            err, ins = smoke_mcp.call_tool(
                "insert_Customers",
                {
                    "turn_id": seed_turn_id,
                    "row": {
                        "CustomerId": cid,
                        "Name": f"MCP Query Smoke {cid}",
                        "Email": f"{cid}@example.com",
                        "Tier": tier,
                        "Notes": "m9.4 smoke",
                    },
                },
            )
            assert not err and ins.get("staged") is True, f"insert_Customers failed: {ins}"

        err, link_ins = smoke_mcp.call_tool(
            "insert_CustomerLinks",
            {
                "turn_id": seed_turn_id,
                "row": {
                    "CustomerId": src_cust_id,
                    "LinkedCustomerId": dst_cust_id,
                    "Relation": "household",
                },
            },
        )
        assert not err and link_ins.get("staged") is True, (
            f"insert_CustomerLinks failed: {link_ins}"
        )

        err, seed_commit = smoke_mcp.call_tool("commit_turn", {"turn_id": seed_turn_id})
        assert not err, f"commit_turn (seed) failed: {seed_commit}"
        seed_step_id = seed_commit["step_id"]

        err, q_turn = smoke_mcp.call_tool(
            "begin_turn",
            {"agent_id": "mcp-smoke-query", "run_id": f"{run_id}-query"},
        )
        assert not err, f"begin_turn (query) failed: {q_turn}"
        q_turn_id = q_turn["turn_id"]

        err, q_body = smoke_mcp.call_tool(
            "run_customer_links",
            {"turn_id": q_turn_id, "params": {"cid": src_cust_id}},
        )
        assert not err, f"run_customer_links failed: {q_body}"
        rows = q_body.get("rows") or []
        assert len(rows) == 1, f"Expected 1 linked customer row for {src_cust_id}, got {rows}"
        row = rows[0]
        assert (
            isinstance(row, dict) and src_cust_id in row.values() and dst_cust_id in row.values()
        ), f"Expected returned row to contain {src_cust_id} and {dst_cust_id}, got {row}"

        err, q_commit = smoke_mcp.call_tool("commit_turn", {"turn_id": q_turn_id})
        assert not err, f"commit_turn (query) failed: {q_commit}"
        q_step_id = q_commit["step_id"]

        with database.snapshot(multi_use=True) as snap:
            inputs = list(
                snap.execute_sql(
                    "SELECT SourceStepId, TableName, RowKey FROM retcon.StepInputs "
                    "WHERE StepId = @sid AND Kind = 'READ'",
                    params={"sid": q_step_id},
                    param_types={"sid": spanner.param_types.STRING},
                )
            )
            scopes = list(
                snap.execute_sql(
                    "SELECT Kind FROM retcon.StepScopes WHERE StepId = @sid",
                    params={"sid": q_step_id},
                    param_types={"sid": spanner.param_types.STRING},
                )
            )

        input_tuples = {(str(r[0]), str(r[1]), str(r[2])) for r in inputs}
        assert (seed_step_id, "Customers", src_rk) in input_tuples, (
            f"Expected READ StepInput for source customer {src_rk}, got {input_tuples}"
        )
        assert (seed_step_id, "Customers", dst_rk) in input_tuples, (
            f"Expected READ StepInput for destination customer {dst_rk}, got {input_tuples}"
        )
        if any(tbl == "CustomerLinks" for _sid, tbl, _rk in input_tuples):
            assert (seed_step_id, "CustomerLinks", link_rk) in input_tuples, (
                f"Expected READ StepInput for CustomerLinks {link_rk}, got {input_tuples}"
            )
        scope_kinds = {str(r[0]) for r in scopes}
        assert "SQL" in scope_kinds, (
            f"Expected SQL StepScopes row for named query step {q_step_id}, got {scope_kinds}"
        )
    finally:
        trusted_tag: str | None = None
        try:
            with database.snapshot() as snap:
                tag_rows = list(
                    snap.execute_sql(
                        "SELECT TransactionTag FROM retcon.DriftRules "
                        "WHERE Disposition = 'TRUSTED' AND TableName = '*' LIMIT 1"
                    )
                )
            if tag_rows:
                trusted_tag = str(tag_rows[0][0]).rstrip("*")
        except Exception as exc:  # noqa: BLE001
            _LOG.debug("Skipping trusted tag lookup during cleanup: %s", exc)

        def _cleanup(txn: Any) -> None:
            txn.delete("CustomerLinks", spanner.KeySet(keys=[[src_cust_id, dst_cust_id]]))
            txn.delete("Customers", spanner.KeySet(keys=[[src_cust_id], [dst_cust_id]]))

        if trusted_tag:
            database.run_in_transaction(_cleanup, transaction_tag=trusted_tag)
        else:
            database.run_in_transaction(_cleanup)
