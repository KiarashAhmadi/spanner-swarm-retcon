"""Deployed Cloud Run + Cloud Spanner M7 & M8 end-to-end smoke test suite.

Excluded from `make check` and `make check-integration`.
Run via `make smoke-deployed` against the Terraform-deployed stack. Starts NO
local binaries and NEVER creates or drops a Spanner database. Every test uses
unique per-run ID prefixes so repeated executions remain isolated.

Agreed environment variables (with Terraform live/runtime outputs):
  - RETCON_COORDINATOR_URL
  - RETCON_ID_TOKEN
  - RETCON_SPANNER_PROJECT
  - RETCON_SPANNER_INSTANCE
  - RETCON_REGION
  - RETCON_DATABASE                         (default DB, e.g. primary-db)
  - RETCON_DATABASE_B                       (secondary DB, e.g. brownfield-db)
  - RETCON_MCP_URL                          (primary Cloud Run retcon-mcp URL for DB A)
  - RETCON_MCP_URL_B                        (secondary Cloud Run retcon-mcp URL for DB B)
  - RETCON_MCP_AUDIENCE                     (optional; defaults to RETCON_MCP_URL base URL)
  - RETCON_MCP_AUDIENCE_B                   (optional; defaults to RETCON_MCP_URL_B base URL)
  - RETCON_GUARD_JOB                        (default: retcon-guard-brownfield-db)
  - RETCON_MCP_ID_TOKEN                     (optional override for test_deployed_m8_1 MCP token)
  - RETCON_SMOKE_AGENT_EMAIL                (optional; default: retcon-smoke-agent@<project>.iam.gserviceaccount.com)
  - RETCON_SMOKE_AGENT_ID_TOKEN             (optional; impersonated ID token override for RETCON_SMOKE_AGENT_EMAIL)
  - RETCON_SMOKE_BF_EMAIL                   (optional; default: retcon-smoke-bf@<project>.iam.gserviceaccount.com)
  - RETCON_SMOKE_BF_ID_TOKEN                (optional; impersonated ID token override for smoke-bf on RETCON_MCP_URL)
  - RETCON_SMOKE_BF_ID_TOKEN_B              (optional; impersonated ID token override for smoke-bf on RETCON_MCP_URL_B)
  - RETCON_OPERATOR_MCP_ID_TOKEN            (optional; unbound operator ID token for RETCON_MCP_URL; falls back to RETCON_ID_TOKEN)
  - RETCON_OPERATOR_MCP_ID_TOKEN_B          (optional; unbound operator ID token for RETCON_MCP_URL_B; falls back to RETCON_ID_TOKEN)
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
from contextlib import suppress
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from urllib.parse import quote

import httpx
import pytest

from retcon_e2e.mcp_client import (
    AUTH_MODE_CLOUD_RUN,
    MCPAuthError,
    MCPClientError,
    MCPQuarantinedError,
    SyncOIDCTokenProvider,
    SyncStreamableHTTPMCPClient,
)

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
        _LOG.debug("google.oauth2.id_token unavailable for %s: %s", audience, type(exc).__name__)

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
        _LOG.debug("gcloud print-identity-token failed for %s: %s", audience, type(exc).__name__)

    fallback = os.environ.get("RETCON_ID_TOKEN", "").strip()
    if fallback:
        return fallback
    pytest.fail(f"Unable to obtain OIDC ID token for audience {audience!r} (set {env_var}).")


def _smoke_agent_email(project: str) -> str:
    return _env_or_default(
        "RETCON_SMOKE_AGENT_EMAIL",
        f"retcon-smoke-agent@{project}.iam.gserviceaccount.com",
    )


def _smoke_bf_email(project: str) -> str:
    return _env_or_default(
        "RETCON_SMOKE_BF_EMAIL",
        f"retcon-smoke-bf@{project}.iam.gserviceaccount.com",
    )


def _mcp_base_url(env_var: str) -> str:
    return _require_env(env_var).rstrip("/").removesuffix("/mcp")


def _mcp_audience(env_var: str) -> str | None:
    return os.environ.get(env_var, "").strip() or None


def _require_distinct_mcp_urls() -> tuple[str, str]:
    mcp_a = _mcp_base_url("RETCON_MCP_URL")
    mcp_b = _mcp_base_url("RETCON_MCP_URL_B")
    assert mcp_a != mcp_b, (
        f"RETCON_MCP_URL ({mcp_a!r}) and RETCON_MCP_URL_B ({mcp_b!r}) must be distinct services."
    )
    return mcp_a, mcp_b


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
            type(exc).__name__,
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
            type(exc).__name__,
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


def _make_mcp_client(
    base_url: str,
    *,
    audience: str | None = None,
    target_sa: str | None = None,
    token_env_var: str | None = None,
    static_token: str | None = None,
    auth_header: str = "Authorization",
    extra_headers: dict[str, str] | None = None,
) -> SyncStreamableHTTPMCPClient:
    if static_token is not None:
        tok = static_token
        provider = SyncOIDCTokenProvider(
            auth_mode=AUTH_MODE_CLOUD_RUN,
            token_fetcher=lambda _aud: tok,
        )
    elif target_sa is not None:
        sa = target_sa
        env_var = token_env_var
        provider = SyncOIDCTokenProvider(
            auth_mode=AUTH_MODE_CLOUD_RUN,
            token_fetcher=lambda aud: _mint_impersonated_id_token(aud, sa, env_var),
        )
    else:
        raise ValueError("Provide either static_token or target_sa for _make_mcp_client")
    return SyncStreamableHTTPMCPClient(
        base_url,
        auth_mode=AUTH_MODE_CLOUD_RUN,
        audience=audience,
        auth_header=auth_header,
        extra_headers=extra_headers,
        token_provider=provider,
        client_name="retcon-deployed-smoke",
    )


def _run_mcp_turn(
    mcp: SyncStreamableHTTPMCPClient,
    *,
    agent_id: str,
    run_id: str,
    kind: str = "AGENT",
    body: Callable[[str], None],
) -> dict[str, Any]:
    """Execute one MCP turn, aborting only on failures strictly prior to commit_turn."""
    turn_id = mcp.begin_turn(agent_id=agent_id, run_id=run_id, kind=kind)["turn_id"]
    try:
        body(turn_id)
    except BaseException:
        with suppress(MCPClientError):
            mcp.abort_turn(turn_id)
        raise
    return mcp.commit_turn(turn_id)


@pytest.mark.deployed
def test_deployed_m8_3_i6_i12_multi_database_isolation() -> None:
    """I6, I12: Incidents on DB A are invisible through every DB B endpoint and vice versa."""
    coord_url = _require_env("RETCON_COORDINATOR_URL").rstrip("/")
    id_token = _require_env("RETCON_ID_TOKEN")
    project = _require_env("RETCON_SPANNER_PROJECT")
    db_a = _require_env("RETCON_DATABASE")
    db_b = _require_env("RETCON_DATABASE_B")
    mcp_a_url, mcp_b_url = _require_distinct_mcp_urls()
    mcp_a_aud = _mcp_audience("RETCON_MCP_AUDIENCE")
    mcp_b_aud = _mcp_audience("RETCON_MCP_AUDIENCE_B")
    bf_email = _smoke_bf_email(project)

    headers = {"Authorization": f"Bearer {id_token}"}

    # Verify secondary MCP service refuses unauthenticated requests.
    unauth_b = httpx.get(f"{mcp_b_url}/health", timeout=20.0)
    assert unauth_b.status_code in (401, 403), (
        f"Expected unauthenticated secondary MCP /health 401/403, got {unauth_b.status_code}"
    )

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
    entity_id = f"e-{run_id}"
    acct_id = str(uuid.uuid4())

    with (
        _make_mcp_client(
            mcp_a_url,
            audience=mcp_a_aud,
            target_sa=bf_email,
            token_env_var="RETCON_SMOKE_BF_ID_TOKEN",
        ) as mcp_a,
        _make_mcp_client(
            mcp_b_url,
            audience=mcp_b_aud,
            target_sa=bf_email,
            token_env_var="RETCON_SMOKE_BF_ID_TOKEN_B",
        ) as mcp_b,
    ):
        tools_a = {t["name"] for t in mcp_a.list_tools()}
        tools_b = {t["name"] for t in mcp_b.list_tools()}
        assert "insert_Entities" in tools_a and "insert_Accounts" not in tools_a, sorted(tools_a)
        assert "insert_Accounts" in tools_b and "insert_Entities" not in tools_b, sorted(tools_b)

        # Seed one isolated step on each database via its dedicated MCP service.
        step_a = _run_mcp_turn(
            mcp_a,
            agent_id="smoke-multidb-a",
            run_id=run_id,
            body=lambda tid: mcp_a.insert_row(
                tid,
                "Entities",
                {
                    "EntityId": entity_id,
                    "Label": "MultiDB Smoke A",
                    "AttrA": f"{entity_id}@example.test",
                    "AttrB": "ALPHA",
                    "Notes": "smoke",
                },
            ),
        )["step_id"]

        step_b = _run_mcp_turn(
            mcp_b,
            agent_id="smoke-multidb-b",
            run_id=run_id,
            body=lambda tid: mcp_b.insert_row(
                tid,
                "Accounts",
                {
                    "AccountId": acct_id,
                    "HolderName": f"MultiDB Smoke B {run_id}",
                    "Status": "ACTIVE",
                    "Balance": Decimal("100.00"),
                    "RiskNote": "smoke",
                },
            ),
        )["step_id"]

    inc_a_id: str | None = None
    inc_b_id: str | None = None
    try:
        # Flag on DB A and DB B.
        fa = httpx.post(
            f"{coord_url}/v1/db/{quote(db_a, safe='')}/incidents",
            headers=headers,
            json={"step_id": step_a, "reason": "m8.3 smoke A", "flagged_by": "smoke-test"},
            timeout=30.0,
        )
        assert fa.status_code == 200, f"Flag on {db_a} failed: {fa.status_code} {fa.text}"
        inc_a_id = fa.json()["incident_id"]

        fb = httpx.post(
            f"{coord_url}/v1/db/{quote(db_b, safe='')}/incidents",
            headers=headers,
            json={"step_id": step_b, "reason": "m8.3 smoke B", "flagged_by": "smoke-test"},
            timeout=30.0,
        )
        assert fb.status_code == 200, f"Flag on {db_b} failed: {fb.status_code} {fb.text}"
        inc_b_id = fb.json()["incident_id"]

        # Assert DB A's incident & step are invisible on every DB B endpoint (I6, I12).
        for path in (
            f"/v1/db/{quote(db_b, safe='')}/incidents/{inc_a_id}",
            f"/v1/db/{quote(db_b, safe='')}/steps/{step_a}",
            f"/v1/db/{quote(db_b, safe='')}/lineage/{step_a}",
        ):
            r = httpx.get(f"{coord_url}{path}", headers=headers, timeout=20.0)
            assert r.status_code == 404, f"Expected 404 on cross-DB {path}, got {r.status_code}"

        prev_ab = httpx.post(
            f"{coord_url}/v1/db/{quote(db_b, safe='')}/preview",
            headers=headers,
            json={"step_id": step_a},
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
            f"/v1/db/{quote(db_a, safe='')}/steps/{step_b}",
            f"/v1/db/{quote(db_a, safe='')}/lineage/{step_b}",
        ):
            r = httpx.get(f"{coord_url}{path}", headers=headers, timeout=20.0)
            assert r.status_code == 404, f"Expected 404 on cross-DB {path}, got {r.status_code}"

        prev_ba = httpx.post(
            f"{coord_url}/v1/db/{quote(db_a, safe='')}/preview",
            headers=headers,
            json={"step_id": step_b},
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
    from google.cloud import spanner

    coord_url = _require_env("RETCON_COORDINATOR_URL").rstrip("/")
    id_token = _require_env("RETCON_ID_TOKEN")
    project = _require_env("RETCON_SPANNER_PROJECT")
    instance = _require_env("RETCON_SPANNER_INSTANCE")
    db_b = _require_env("RETCON_DATABASE_B")
    mcp_b_url = _mcp_base_url("RETCON_MCP_URL_B")
    mcp_b_aud = _mcp_audience("RETCON_MCP_AUDIENCE_B")
    bf_email = _smoke_bf_email(project)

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
    acct_id = str(uuid.uuid4())
    entry_id = str(uuid.uuid4())
    posted_at = datetime.now(UTC)

    with _make_mcp_client(
        mcp_b_url,
        audience=mcp_b_aud,
        target_sa=bf_email,
        token_env_var="RETCON_SMOKE_BF_ID_TOKEN_B",
    ) as mcp_b:
        # 1. Seed initial account with Balance = 1000.00.
        _run_mcp_turn(
            mcp_b,
            agent_id="brownfield-seed",
            run_id=run_id,
            body=lambda tid: mcp_b.insert_row(
                tid,
                "Accounts",
                {
                    "AccountId": acct_id,
                    "HolderName": f"Policy Smoke {run_id}",
                    "Status": "ACTIVE",
                    "Balance": Decimal("1000.00"),
                    "RiskNote": "clean",
                },
            ),
        )

        # 2. Poisoned turn debits Balance by -200.00 (to 800.00) and appends a LedgerEntries row.
        def _stage_poison(tid: str) -> None:
            acct_row = mcp_b.get_row(tid, "Accounts", {"AccountId": acct_id})
            assert acct_row is not None
            mcp_b.update_row(
                tid,
                "Accounts",
                {"AccountId": acct_id, "Balance": Decimal("800.00")},
            )
            mcp_b.insert_row(
                tid,
                "ledger.LedgerEntries",
                {
                    "AccountId": acct_id,
                    "PostedAt": posted_at,
                    "EntryId": entry_id,
                    "Delta": Decimal("-200.00"),
                    "Memo": f"poison-{run_id}",
                },
            )

        poison_step_id = _run_mcp_turn(
            mcp_b,
            agent_id="brownfield-poison",
            run_id=run_id,
            body=_stage_poison,
        )["step_id"]

        # 3. Concurrent healthy deposit (+50.00 -> 850.00) lands on top without reading poison.
        _run_mcp_turn(
            mcp_b,
            agent_id="brownfield-deposit",
            run_id=f"{run_id}-dep",
            kind="HUMAN",
            body=lambda tid: mcp_b.update_row(
                tid,
                "Accounts",
                {"AccountId": acct_id, "Balance": Decimal("850.00")},
            ),
        )

    # 4. Dry-run preview (I12) reports RECONCILE + REVERSE and changes nothing.
    prev_resp = httpx.post(
        f"{db_prefix}/preview",
        headers=headers,
        json={"step_id": poison_step_id},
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
            "step_id": poison_step_id,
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
    sp_client = spanner.Client(project=project)
    try:
        database = sp_client.instance(instance).database(db_b)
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
    finally:
        sp_client.close()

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
def test_deployed_m7_2_i6_i7_i12_clean_views_and_direct_edits_during_quarantine() -> None:
    """I6, I7, I12: Accounts_Clean hides quarantined rows and direct edits during quarantine reconcile cleanly without a detector."""
    from google.cloud import spanner

    coord_url = _require_env("RETCON_COORDINATOR_URL").rstrip("/")
    id_token = _require_env("RETCON_ID_TOKEN")
    project = _require_env("RETCON_SPANNER_PROJECT")
    instance = _require_env("RETCON_SPANNER_INSTANCE")
    db_b = _require_env("RETCON_DATABASE_B")
    mcp_b_url = _mcp_base_url("RETCON_MCP_URL_B")
    mcp_b_aud = _mcp_audience("RETCON_MCP_AUDIENCE_B")
    bf_email = _smoke_bf_email(project)

    headers = {"Authorization": f"Bearer {id_token}"}
    db_prefix = f"{coord_url}/v1/db/{quote(db_b, safe='')}"

    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(db_b)

    run_id = _unique_run_id("m7-2-clean")
    acct_disjoint = str(uuid.uuid4())
    acct_overlap = str(uuid.uuid4())
    disjoint_rk = _encode_row_key((acct_disjoint,))
    overlap_rk = _encode_row_key((acct_overlap,))
    uuid_arr_type = spanner.param_types.Array(spanner.param_types.UUID)

    def _visible_clean_ids() -> set[str]:
        with database.snapshot() as snap:
            rows = list(
                snap.execute_sql(
                    "SELECT CAST(AccountId AS STRING) FROM Accounts_Clean "
                    "WHERE AccountId IN UNNEST(@ids)",
                    params={"ids": [acct_disjoint, acct_overlap]},
                    param_types={"ids": uuid_arr_type},
                )
            )
        return {str(r[0]).lower() for r in rows}

    inc_id: str | None = None
    inc_resolved = False
    review_resolved = False
    direct_note = f"direct-kyc-{run_id}"
    try:
        # 1. Seed two isolated Accounts rows (Accounts uses DELTA_RECONCILE on Balance;
        #    Status and RiskNote follow MVCC overlap rules when Balance is untouched).
        with _make_mcp_client(
            mcp_b_url,
            audience=mcp_b_aud,
            target_sa=bf_email,
            token_env_var="RETCON_SMOKE_BF_ID_TOKEN_B",
        ) as mcp_b:

            def _seed_rows(tid: str) -> None:
                for acct_id, label in ((acct_disjoint, "Disjoint"), (acct_overlap, "Overlap")):
                    mcp_b.insert_row(
                        tid,
                        "Accounts",
                        {
                            "AccountId": acct_id,
                            "HolderName": f"CleanView {label} {run_id}",
                            "Status": "ACTIVE",
                            "Balance": Decimal("100.00"),
                            "RiskNote": "base",
                        },
                    )

            _run_mcp_turn(
                mcp_b,
                agent_id="clean-view-seed",
                run_id=f"{run_id}-seed",
                kind="IMPORT",
                body=_seed_rows,
            )

            assert _visible_clean_ids() == {acct_disjoint.lower(), acct_overlap.lower()}

            # 2. Poisoned turn updates Status = FROZEN on both rows.
            def _poison_rows(tid: str) -> None:
                for acct_id in (acct_disjoint, acct_overlap):
                    mcp_b.update_row(tid, "Accounts", {"AccountId": acct_id, "Status": "FROZEN"})

            poison_step_id = _run_mcp_turn(
                mcp_b,
                agent_id="clean-view-poison",
                run_id=run_id,
                body=_poison_rows,
            )["step_id"]

        # 3. Flag & contain -> both rows disappear from Accounts_Clean (I12).
        flag_resp = httpx.post(
            f"{db_prefix}/incidents",
            headers=headers,
            json={
                "step_id": poison_step_id,
                "reason": "m7.2 clean view + direct edits smoke",
                "flagged_by": "smoke-test",
            },
            timeout=30.0,
        )
        assert flag_resp.status_code == 200, f"Flag failed: {flag_resp.text}"
        flag_json = flag_resp.json()
        inc_id = flag_json["incident_id"]
        assert flag_json["phase"] == "CONTAINED"

        assert _visible_clean_ids() == set(), (
            f"Quarantined accounts still visible in Accounts_Clean: {_visible_clean_ids()}"
        )

        # 4. Direct raw Spanner updates during quarantine (bypassing SDK).
        def _direct_updates(txn: Any) -> None:
            txn.update(
                table="Accounts",
                columns=("AccountId", "RiskNote"),
                values=[(acct_disjoint, direct_note)],
            )
            txn.update(
                table="Accounts",
                columns=("AccountId", "Status"),
                values=[(acct_overlap, "MANUAL_OVERRIDE")],
            )

        database.run_in_transaction(_direct_updates)

        # 5. Resolve -> disjoint row merges and reappears; overlap row stays hidden with OPEN OVERLAP review (I6, I7).
        res_resp = httpx.post(
            f"{db_prefix}/incidents/{inc_id}/resolve",
            headers=headers,
            timeout=60.0,
        )
        assert res_resp.status_code == 200, f"Resolve failed: {res_resp.text}"
        inc_resolved = True

        with database.snapshot(multi_use=True) as snap:
            clean_after = list(
                snap.execute_sql(
                    "SELECT CAST(AccountId AS STRING), Status, RiskNote FROM Accounts_Clean "
                    "WHERE AccountId IN UNNEST(@ids)",
                    params={"ids": [acct_disjoint, acct_overlap]},
                    param_types={"ids": uuid_arr_type},
                )
            )
            overlap_acct = list(
                snap.execute_sql(
                    "SELECT Status FROM Accounts WHERE AccountId = CAST(@aid AS UUID)",
                    params={"aid": acct_overlap},
                    param_types={"aid": spanner.param_types.STRING},
                )
            )
            reviews = list(
                snap.execute_sql(
                    "SELECT TableName, RowKey, Reason, Status FROM retcon.ReviewItems "
                    "WHERE IncidentId = @id",
                    params={"id": inc_id},
                    param_types={"id": spanner.param_types.STRING},
                )
            )

        assert len(clean_after) == 1, (
            f"Expected only disjoint row in Accounts_Clean, got {clean_after}"
        )
        assert str(clean_after[0][0]).lower() == acct_disjoint.lower()
        assert clean_after[0][1] == "ACTIVE"
        assert clean_after[0][2] == direct_note
        assert overlap_acct == [["MANUAL_OVERRIDE"]], overlap_acct
        assert reviews == [["Accounts", overlap_rk, "OVERLAP", "OPEN"]], reviews

        alerts_resp = httpx.get(
            f"{db_prefix}/alerts?kind=QUARANTINED_ROW_MUTATED_EXTERNALLY&limit=100",
            headers=headers,
            timeout=20.0,
        )
        assert alerts_resp.status_code == 200, f"GET /v1/alerts failed: {alerts_resp.text}"
        matched_alerts = [
            alert
            for alert in (alerts_resp.json().get("alerts") or [])
            if alert.get("table") == "Accounts"
            and alert.get("row_key") in {disjoint_rk, overlap_rk}
        ]
        assert matched_alerts == [], (
            f"Unexpected QUARANTINED_ROW_MUTATED_EXTERNALLY alerts without detector: {matched_alerts}"
        )

        # 6. Resolve the overlap review -> incident reaches RESOLVED and acct_overlap reappears in Accounts_Clean.
        rev_resp = httpx.post(
            f"{db_prefix}/incidents/{inc_id}/reviews",
            headers=headers,
            json={
                "table": "Accounts",
                "row_key": overlap_rk,
                "choice": "keep_current",
                "resolved_by": "smoke-test",
            },
            timeout=30.0,
        )
        assert rev_resp.status_code == 200, f"Resolve review failed: {rev_resp.text}"
        assert rev_resp.json()["incident_phase"] == "RESOLVED"
        review_resolved = True

        assert _visible_clean_ids() == {acct_disjoint.lower(), acct_overlap.lower()}
    finally:
        if inc_id:
            if not inc_resolved:
                httpx.post(
                    f"{db_prefix}/incidents/{inc_id}/resolve",
                    headers=headers,
                    timeout=60.0,
                )
            if not review_resolved:
                httpx.post(
                    f"{db_prefix}/incidents/{inc_id}/reviews",
                    headers=headers,
                    json={
                        "table": "Accounts",
                        "row_key": overlap_rk,
                        "choice": "keep_current",
                        "resolved_by": "smoke-test",
                    },
                    timeout=30.0,
                )
        sp_client.close()


@pytest.mark.deployed
def test_deployed_m7_4_i4_i5_guard_rule_contained_once_across_two_executions() -> None:
    """I4, I5: A seeded SQL GuardRule breach is contained exactly once across two Cloud Run Job runs."""
    from google.cloud import spanner

    coord_url = _require_env("RETCON_COORDINATOR_URL").rstrip("/")
    id_token = _require_env("RETCON_ID_TOKEN")
    project = _require_env("RETCON_SPANNER_PROJECT")
    instance = _require_env("RETCON_SPANNER_INSTANCE")
    region = _require_env("RETCON_REGION")
    db_b = _require_env("RETCON_DATABASE_B")
    guard_job = _env_or_default("RETCON_GUARD_JOB", "retcon-guard-brownfield-db")
    mcp_b_url = _mcp_base_url("RETCON_MCP_URL_B")
    mcp_b_aud = _mcp_audience("RETCON_MCP_AUDIENCE_B")
    bf_email = _smoke_bf_email(project)

    headers = {"Authorization": f"Bearer {id_token}"}
    db_prefix = f"{coord_url}/v1/db/{quote(db_b, safe='')}"

    run_id = _unique_run_id("m7-4-guard")
    rule_name = f"smoke-guard-{run_id}"
    acct_id = str(uuid.uuid4())

    # Seed a 2-step causal chain writing a breaching account row via DB B MCP.
    with _make_mcp_client(
        mcp_b_url,
        audience=mcp_b_aud,
        target_sa=bf_email,
        token_env_var="RETCON_SMOKE_BF_ID_TOKEN_B",
    ) as mcp_b:
        step1_id = _run_mcp_turn(
            mcp_b,
            agent_id="guard-smoke-agent",
            run_id=run_id,
            body=lambda tid: mcp_b.insert_row(
                tid,
                "Accounts",
                {
                    "AccountId": acct_id,
                    "HolderName": f"Guard Smoke {run_id}",
                    "Status": "ACTIVE",
                    "Balance": Decimal("-50.00"),
                    "RiskNote": "breach",
                },
            ),
        )["step_id"]

        step2_id = _run_mcp_turn(
            mcp_b,
            agent_id="guard-smoke-agent",
            run_id=run_id,
            body=lambda tid: mcp_b.get_row(tid, "Accounts", {"AccountId": acct_id}),
        )["step_id"]

    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(db_b)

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
                    params={"ids": [step1_id, step2_id]},
                    param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
                )
            )
            inc_rows = list(
                snap.execute_sql(
                    "SELECT IncidentId, Phase FROM retcon.Incidents WHERE FlaggedStepId = @sid",
                    params={"sid": step1_id},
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

        assert step_rows.get(step1_id) == "QUARANTINED"
        assert step_rows.get(step2_id) == "QUARANTINED"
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
        sp_client.close()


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
    mcp_url = _mcp_base_url("RETCON_MCP_URL")
    mcp_aud = _mcp_audience("RETCON_MCP_AUDIENCE")

    explicit_mcp_token = os.environ.get("RETCON_MCP_ID_TOKEN", "").strip()
    if explicit_mcp_token:
        mcp_token = explicit_mcp_token
    else:
        smoke_agent_email = _smoke_agent_email(project)
        mcp_token = _mint_impersonated_id_token(
            mcp_aud or mcp_url, smoke_agent_email, "RETCON_SMOKE_AGENT_ID_TOKEN"
        )
    coord_headers = {"Authorization": f"Bearer {coord_token}"}

    # Verify MCP health with ID token.
    health = httpx.get(
        f"{mcp_url}/health",
        headers={"Authorization": f"Bearer {mcp_token}"},
        timeout=20.0,
    )
    assert health.status_code == 200, f"MCP /health failed: {health.status_code} {health.text}"

    run_id = _unique_run_id("m8-1-mcp")
    sp_client = spanner.Client(project=project)
    try:
        with _make_mcp_client(mcp_url, audience=mcp_aud, static_token=mcp_token) as mcp:
            mcp.initialize()
            tools = {t["name"] for t in mcp.list_tools()}

            # Adapt cleanly to whichever database retcon-mcp is attached to.
            if "insert_Entities" in tools:
                mcp_db_id = db_a
                table = "Entities"
                row_id = f"e-{run_id}"
                pk_key = {"EntityId": row_id}
                insert_row = {
                    "EntityId": row_id,
                    "Label": f"MCP Smoke {run_id}",
                    "AttrA": f"{row_id}@example.test",
                    "AttrB": "ALPHA",
                    "Notes": "mcp-initial",
                }
                update_row = {"EntityId": row_id, "Notes": "mcp-should-be-rejected"}
                select_sql = "SELECT EntityId FROM Entities WHERE EntityId = @id"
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
                pytest.fail(
                    f"Unexpected MCP tool set (neither Entities nor Accounts): {sorted(tools)}"
                )

            database = sp_client.instance(instance).database(mcp_db_id)
            coord_db_prefix = f"{coord_url}/v1/db/{quote(mcp_db_id, safe='')}"

            # Turn 1: begin_turn -> insert -> commit_turn (I1, I10).
            step1_id = _run_mcp_turn(
                mcp,
                agent_id="mcp-smoke-agent",
                run_id=run_id,
                body=lambda tid: mcp.insert_row(tid, table, insert_row),
            )["step_id"]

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
            turn2_id = mcp.begin_turn(
                agent_id="mcp-smoke-reader",
                run_id=f"{run_id}-2",
            )["turn_id"]
            got = mcp.get_row(turn2_id, table, pk_key)
            assert got is not None, f"get_{table} returned None for {pk_key}"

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

                # Stage update and commit -> must reject with structured QUARANTINED error (I2).
                mcp.update_row(turn2_id, table, update_row)
                with pytest.raises(MCPQuarantinedError) as q_exc:
                    mcp.commit_turn(turn2_id)
                assert q_exc.value.code == "QUARANTINED"
                assert q_exc.value.retryable is False
                assert q_exc.value.stop is True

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
                assert remaining == [], (
                    f"Expected MCP inserted row {row_id} to be undone, got {remaining}"
                )
            finally:
                if inc_id:
                    httpx.post(
                        f"{coord_db_prefix}/incidents/{inc_id}/resolve",
                        headers=coord_headers,
                        timeout=60.0,
                    )
    finally:
        sp_client.close()


@pytest.mark.deployed
def test_deployed_m9_4_i13_i1_i2_mcp_identity_isolation_and_named_queries() -> None:
    """I13, I1, I2: MCP caller binding, header spoofing, Spanner IAM isolation (D29/D38), and named queries (D32)."""
    from google.api_core.exceptions import PermissionDenied
    from google.cloud import spanner

    project = _require_env("RETCON_SPANNER_PROJECT")
    instance = _require_env("RETCON_SPANNER_INSTANCE")
    db_a = _require_env("RETCON_DATABASE")
    db_b = _require_env("RETCON_DATABASE_B")
    mcp_url, mcp_b_url = _require_distinct_mcp_urls()
    mcp_aud = _mcp_audience("RETCON_MCP_AUDIENCE")
    mcp_b_aud = _mcp_audience("RETCON_MCP_AUDIENCE_B")
    smoke_agent_email = _smoke_agent_email(project)
    bf_email = _smoke_bf_email(project)

    smoke_token = _mint_impersonated_id_token(
        mcp_aud or mcp_url, smoke_agent_email, "RETCON_SMOKE_AGENT_ID_TOKEN"
    )
    operator_token = (
        os.environ.get("RETCON_OPERATOR_MCP_ID_TOKEN", "").strip()
        or os.environ.get("RETCON_ID_TOKEN", "").strip()
        or _mint_id_token(mcp_aud or mcp_url)
    )
    operator_token_b = _mint_id_token(mcp_b_aud or mcp_b_url, "RETCON_OPERATOR_MCP_ID_TOKEN_B")

    run_id = _unique_run_id("m9-4-mcp")

    with (
        _make_mcp_client(mcp_url, audience=mcp_aud, static_token=smoke_token) as smoke_mcp,
        _make_mcp_client(mcp_url, audience=mcp_aud, static_token=operator_token) as operator_mcp,
        _make_mcp_client(
            mcp_b_url,
            audience=mcp_b_aud,
            static_token=operator_token_b,
        ) as operator_mcp_b,
        _make_mcp_client(
            mcp_url,
            audience=mcp_aud,
            target_sa=bf_email,
            token_env_var="RETCON_SMOKE_BF_ID_TOKEN",
        ) as bf_mcp_a,
    ):
        smoke_mcp.initialize()
        tools = {t["name"] for t in smoke_mcp.list_tools()}
        mcp_db_id = db_a if "insert_Entities" in tools else db_b

        # 1. Out-of-binding agent ID and non-AGENT kind refused (I13).
        with pytest.raises(MCPAuthError) as unauth_exc:
            smoke_mcp.begin_turn(agent_id="unauthorized-agent", run_id=f"{run_id}-unauth")
        assert unauth_exc.value.code == "FORBIDDEN_AGENT"
        assert unauth_exc.value.stop is True

        with pytest.raises(MCPAuthError) as kind_exc:
            smoke_mcp.begin_turn(
                agent_id="mcp-smoke-agent",
                run_id=f"{run_id}-kind",
                kind="IMPORT",
            )
        assert kind_exc.value.code == "FORBIDDEN_AGENT"
        assert kind_exc.value.stop is True

        # 1b. smoke-bf is restricted to smoke-multidb-a on primary DB A (not DB B patterns).
        with pytest.raises(MCPAuthError) as bf_a_exc:
            bf_mcp_a.begin_turn(agent_id="brownfield-seed", run_id=f"{run_id}-bf-a")
        assert bf_a_exc.value.code == "FORBIDDEN_AGENT"
        assert bf_a_exc.value.stop is True

        # 2. Unbound invoker refused on BOTH primary and secondary MCP services (I13).
        with pytest.raises(MCPAuthError) as op_exc:
            operator_mcp.begin_turn(agent_id="mcp-smoke-agent", run_id=f"{run_id}-unbound")
        assert op_exc.value.code == "FORBIDDEN_AGENT"
        assert op_exc.value.stop is True

        with pytest.raises(MCPAuthError) as op_b_exc:
            operator_mcp_b.begin_turn(agent_id="smoke-multidb-b", run_id=f"{run_id}-unbound-b")
        assert op_b_exc.value.code == "FORBIDDEN_AGENT"
        assert op_b_exc.value.stop is True

        # 3. Header spoofing rejected (I13): X-Serverless-Authorization beats Authorization.
        forged_jwt = _build_unsigned_jwt({"email": smoke_agent_email, "email_verified": True})
        with _make_mcp_client(
            mcp_url,
            audience=mcp_aud,
            static_token=operator_token,
            auth_header="X-Serverless-Authorization",
            extra_headers={"Authorization": f"Bearer {forged_jwt}"},
        ) as spoof_mcp:
            with pytest.raises(MCPAuthError) as spoof_exc:
                spoof_mcp.begin_turn(agent_id="mcp-smoke-agent", run_id=f"{run_id}-spoof")
            assert spoof_exc.value.code == "FORBIDDEN_AGENT"
            assert spoof_exc.value.stop is True

        # 4. Direct Spanner read denied for Spanner-less smoke SAs (D29/D38).
        for sa_email, target_db in (
            (smoke_agent_email, mcp_db_id),
            (bf_email, db_a),
            (bf_email, db_b),
        ):
            sa_creds = _impersonated_access_credentials(sa_email)
            sa_sp_client = spanner.Client(project=project, credentials=sa_creds)
            try:
                sa_db = sa_sp_client.instance(instance).database(target_db)
                with pytest.raises(PermissionDenied), sa_db.snapshot() as snap:
                    list(snap.execute_sql("SELECT 1"))
            finally:
                sa_sp_client.close()

        # 5. Named query returns rows and records lineage (I1, I2, D32).
        assert "run_entity_links" in tools, (
            "Expected named query tool 'run_entity_links' in MCP tools "
            f"(apply e2e/schemas/runtime_smoke.example.yaml queries: to {mcp_db_id}); "
            f"got {sorted(tools)}"
        )
        assert "insert_Entities" in tools and "insert_EntityLinks" in tools, (
            f"Expected Entities and EntityLinks insert tools on {mcp_db_id}; got {sorted(tools)}"
        )

        sp_client = spanner.Client(project=project)
        database = sp_client.instance(instance).database(mcp_db_id)
        src_entity_id = f"e-{run_id}-src"
        dst_entity_id = f"e-{run_id}-dst"
        src_rk = _encode_row_key((src_entity_id,))
        dst_rk = _encode_row_key((dst_entity_id,))
        link_rk = _encode_row_key((src_entity_id, dst_entity_id))

        try:

            def _seed_links(tid: str) -> None:
                for eid, attr_b in ((src_entity_id, "PRIMARY"), (dst_entity_id, "SECONDARY")):
                    smoke_mcp.insert_row(
                        tid,
                        "Entities",
                        {
                            "EntityId": eid,
                            "Label": f"MCP Query Smoke {eid}",
                            "AttrA": f"{eid}@example.test",
                            "AttrB": attr_b,
                            "Notes": "m9.4 smoke",
                        },
                    )
                smoke_mcp.insert_row(
                    tid,
                    "EntityLinks",
                    {
                        "EntityId": src_entity_id,
                        "LinkedEntityId": dst_entity_id,
                        "Relation": "peer",
                    },
                )

            seed_step_id = _run_mcp_turn(
                smoke_mcp,
                agent_id="mcp-smoke-seed",
                run_id=f"{run_id}-seed",
                body=_seed_links,
            )["step_id"]

            rows_box: list[list[dict[str, Any]]] = []

            def _run_query(tid: str) -> None:
                rows_box.append(
                    smoke_mcp.run_named_query(tid, "entity_links", params={"eid": src_entity_id})
                )

            q_step_id = _run_mcp_turn(
                smoke_mcp,
                agent_id="mcp-smoke-query",
                run_id=f"{run_id}-query",
                body=_run_query,
            )["step_id"]

            rows = rows_box[0]
            assert len(rows) == 1, f"Expected 1 linked entity row for {src_entity_id}, got {rows}"
            row = rows[0]
            assert (
                isinstance(row, dict)
                and src_entity_id in row.values()
                and dst_entity_id in row.values()
            ), f"Expected returned row to contain {src_entity_id} and {dst_entity_id}, got {row}"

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
            assert (seed_step_id, "Entities", src_rk) in input_tuples, (
                f"Expected READ StepInput for source entity {src_rk}, got {input_tuples}"
            )
            assert (seed_step_id, "Entities", dst_rk) in input_tuples, (
                f"Expected READ StepInput for destination entity {dst_rk}, got {input_tuples}"
            )
            if any(tbl == "EntityLinks" for _sid, tbl, _rk in input_tuples):
                assert (seed_step_id, "EntityLinks", link_rk) in input_tuples, (
                    f"Expected READ StepInput for EntityLinks {link_rk}, got {input_tuples}"
                )
            scope_kinds = {str(r[0]) for r in scopes}
            assert "SQL" in scope_kinds, (
                f"Expected SQL StepScopes row for named query step {q_step_id}, got {scope_kinds}"
            )
        finally:

            def _cleanup(txn: Any) -> None:
                txn.delete("EntityLinks", spanner.KeySet(keys=[[src_entity_id, dst_entity_id]]))
                txn.delete("Entities", spanner.KeySet(keys=[[src_entity_id], [dst_entity_id]]))

            database.run_in_transaction(_cleanup)
            sp_client.close()
