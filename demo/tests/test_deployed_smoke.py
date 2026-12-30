"""Deployed Cloud Run + Cloud Spanner end-to-end swarm smoke tests (M14.4).

The deployed tests are excluded from ``make check``, ``make check-integration``,
and ``make check-demo``. They start NO local binaries and NEVER create or drop a
Spanner database. All tracked reads, writes, and handoffs execute over
``retcon-mcp`` using the Spanner-less ``<prefix>-smoke-demo`` service account
from the isolated ``demo/infra/terraform/live/swarm-smoke`` stack; direct
Spanner access is limited to read-only inspection and the intentional untracked
edits in Check 5.

- ``test_deployed_cloud_run_spanner_smoke_scripted`` (``@pytest.mark.deployed``,
  ``make smoke-demo-scripted``): required demo-side smoke using
  ``ScriptedLLMClient`` for model decisions only, with Gemini calls blocked.
- ``test_deployed_cloud_run_spanner_smoke_gemini`` (``@pytest.mark.deployed_gemini``,
  ``make smoke-demo-gemini``): distinct opt-in real-Gemini smoke requiring
  ``RETCON_DEMO_ALLOW_PAID=true``; never falls back to scripted mode on failure.
- ``test_offline_scripted_smoke_blocks_gemini_and_gemini_requires_opt_in``:
  offline contract test (runs in ``make check``).

Environment variables (deployed tests):
  - RETCON_COORDINATOR_URL       (required; deployed coordinator URL)
  - RETCON_ID_TOKEN              (required; OIDC ID token for coordinator)
  - RETCON_MCP_URL               (required; deployed retcon-mcp URL)
  - RETCON_SPANNER_PROJECT       (required; GCP project ID)
  - RETCON_SPANNER_INSTANCE      (required; Cloud Spanner instance ID)
  - RETCON_DATABASE              (required; swarm Spanner database ID)
  - RETCON_SMOKE_DEMO_EMAIL      (required; ``<prefix>-smoke-demo@<project>.iam.gserviceaccount.com``)
  - RETCON_MCP_AUDIENCE          (optional; defaults to RETCON_MCP_URL base URL)
  - RETCON_SMOKE_DEMO_ID_TOKEN   (optional; impersonated OIDC ID token override)
  - RETCON_DEMO_ALLOW_PAID       (required ``true`` for ``deployed_gemini`` test)
  - RETCON_GEMINI_MODEL          (optional; defaults to DEFAULT_GEMINI_MODEL)
"""

from __future__ import annotations

import importlib
import json
import logging
import os
import subprocess
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from typing import Any

import httpx
import pytest

import retcon_demo
import retcon_demo.llm as retcon_demo_llm
from retcon_demo import (
    DEFAULT_GEMINI_MODEL,
    DOWNSTREAM_AGENT_COUNT,
    EXPECTED_DERIVED_ROWS,
    GeminiLLMClient,
    HealthyTrafficRunner,
    ScenarioIds,
    ScriptedLLMClient,
    run_human_overlapping_edit,
    run_poisoned_path,
    seed_scenario,
)
from retcon_demo.portal.mcp_client import (
    AUTH_MODE_CLOUD_RUN,
    SyncOIDCTokenProvider,
    SyncStreamableHTTPMCPClient,
)
from retcon_demo.scenario import run_human_refund_note_edit
from retcon_demo.seed import SEEDED_REFUND_AMOUNT_CENTS, SEEDED_REFUND_STATUS

_LOG = logging.getLogger(__name__)

PK_COLS: dict[str, tuple[str, ...]] = {
    "Customers": ("CustomerId",),
    "CustomerLinks": ("CustomerId", "LinkedCustomerId"),
    "Tickets": ("TicketId",),
    "Orders": ("OrderId",),
    "Refunds": ("RefundId",),
    "AgentMemory": ("MemoryId",),
}


def _require_deployed_env(name: str) -> str:
    val = os.environ.get(name, "").strip()
    if not val:
        pytest.fail(f"Missing required environment variable {name} for deployed smoke test.")
    return val


def _smoke_demo_email() -> str:
    return _require_deployed_env("RETCON_SMOKE_DEMO_EMAIL")


@contextmanager
def _block_gemini_calls() -> Iterator[None]:
    """Fail loudly if any Gemini client, factory, generation, or embedding call is attempted."""

    def _deny(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError(
            "Unexpected Gemini/Vertex AI call during scripted deployed smoke test "
            f"(args={args!r}, kwargs={sorted(kwargs)!r})."
        )

    orig_build = retcon_demo_llm.build_llm_client

    def _guarded_build(
        mode: str,
        *,
        project: str | None = None,
        model: str | None = None,
    ) -> Any:
        if mode.strip().lower() != "scripted":
            raise AssertionError(
                f"build_llm_client({mode!r}) is forbidden during scripted deployed smoke test."
            )
        return orig_build(mode, project=project, model=model)

    orig_cls = retcon_demo_llm.GeminiLLMClient
    patches: list[tuple[Any, str, Any]] = []

    def _patch(obj: Any, attr: str, replacement: Any) -> None:
        if hasattr(obj, attr):
            patches.append((obj, attr, getattr(obj, attr)))
            setattr(obj, attr, replacement)

    try:
        for method in ("__init__", "extract_tier", "decide_refund", "decide_propagation", "embed"):
            _patch(orig_cls, method, _deny)
        _patch(retcon_demo_llm, "GeminiLLMClient", _deny)
        _patch(retcon_demo, "GeminiLLMClient", _deny)
        _patch(retcon_demo_llm, "build_llm_client", _guarded_build)
        _patch(retcon_demo, "build_llm_client", _guarded_build)

        genai = importlib.import_module("google.genai")
        _patch(genai, "Client", _deny)
        genai_models = importlib.import_module("google.genai.models")
        if hasattr(genai_models, "Models"):
            _patch(genai_models.Models, "generate_content", _deny)
            _patch(genai_models.Models, "embed_content", _deny)
        if hasattr(genai_models, "AsyncModels"):
            _patch(genai_models.AsyncModels, "generate_content", _deny)
            _patch(genai_models.AsyncModels, "embed_content", _deny)

        orig_local_cls = globals()["GeminiLLMClient"]
        globals()["GeminiLLMClient"] = _deny
        try:
            yield
        finally:
            globals()["GeminiLLMClient"] = orig_local_cls
    finally:
        for obj, attr, prev in reversed(patches):
            setattr(obj, attr, prev)


def _mint_impersonated_id_token(audience: str, target_sa: str) -> str:
    explicit = os.environ.get("RETCON_SMOKE_DEMO_ID_TOKEN", "").strip()
    if explicit:
        return explicit

    try:
        import google.auth
        from google.auth import impersonated_credentials
        from google.auth.exceptions import GoogleAuthError
        from google.auth.transport.requests import Request

        source_creds, _ = google.auth.default(
            scopes=["https://www.googleapis.com/auth/cloud-platform"]
        )
        target_creds = impersonated_credentials.Credentials(
            source_credentials=source_creds,
            target_principal=target_sa,
            target_scopes=["https://www.googleapis.com/auth/cloud-platform"],
            lifetime=300,
        )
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

    raise RuntimeError(
        f"Unable to mint impersonated OIDC ID token for {target_sa!r} "
        f"(audience {audience!r}; set RETCON_SMOKE_DEMO_ID_TOKEN)."
    )


def _encode_row_key(parts: tuple[str, ...]) -> str:
    return json.dumps(list(parts), separators=(",", ":"), ensure_ascii=False)


def _fetch_row_dict(
    database: Any,
    table: str,
    pk_cols: tuple[str, ...],
    key: tuple[str, ...],
) -> dict[str, Any] | None:
    from google.cloud import spanner

    where = " AND ".join(f"{col} = @p{i}" for i, col in enumerate(pk_cols))
    params = {f"p{i}": val for i, val in enumerate(key)}
    ptypes = {f"p{i}": spanner.param_types.STRING for i in range(len(key))}
    with database.snapshot() as snap:
        res = snap.execute_sql(
            f"SELECT * FROM {table} WHERE {where}", params=params, param_types=ptypes
        )
        rows = list(res)
        if not rows:
            return None
        col_names = [f.name for f in res.fields]
        return dict(zip(col_names, rows[0]))


def _run_deployed_smoke(llm: Any, *, expected_mode: str) -> None:
    """Shared smoke flow against deployed Cloud Run coordinator, MCP, and Spanner (I1, I2, I4, I5, I6, I7)."""
    from google.cloud import spanner

    assert llm.mode == expected_mode, f"Expected llm.mode={expected_mode!r}, got {llm.mode!r}"

    coordinator_url = _require_deployed_env("RETCON_COORDINATOR_URL").rstrip("/")
    id_token = _require_deployed_env("RETCON_ID_TOKEN")
    mcp_url = _require_deployed_env("RETCON_MCP_URL").rstrip("/")
    mcp_base = mcp_url.removesuffix("/mcp")
    mcp_audience = os.environ.get("RETCON_MCP_AUDIENCE", "").strip() or None
    project = _require_deployed_env("RETCON_SPANNER_PROJECT")
    instance = _require_deployed_env("RETCON_SPANNER_INSTANCE")
    database_id = _require_deployed_env("RETCON_DATABASE")
    smoke_demo_email = _smoke_demo_email()

    auth_headers = {"Authorization": f"Bearer {id_token}"}

    # 1. Verify unauthenticated requests to coordinator and MCP are refused, and auth succeeds.
    unauth_resp = httpx.get(f"{coordinator_url}/health", timeout=20.0)
    assert unauth_resp.status_code in (401, 403), (
        f"Expected unauthenticated request to be refused (401/403), got {unauth_resp.status_code}"
    )
    unauth_mcp = httpx.get(f"{mcp_base}/health", timeout=20.0)
    assert unauth_mcp.status_code in (401, 403), (
        f"Expected unauthenticated MCP /health 401/403, got {unauth_mcp.status_code}"
    )
    auth_health = httpx.get(f"{coordinator_url}/health", headers=auth_headers, timeout=20.0)
    assert auth_health.status_code == 200, (
        f"Authenticated /health failed: {auth_health.status_code} {auth_health.text}"
    )

    token_provider = SyncOIDCTokenProvider(
        auth_mode=AUTH_MODE_CLOUD_RUN,
        token_fetcher=lambda aud: _mint_impersonated_id_token(aud, smoke_demo_email),
    )

    def _new_mcp_client() -> SyncStreamableHTTPMCPClient:
        return SyncStreamableHTTPMCPClient(
            mcp_base,
            auth_mode=AUTH_MODE_CLOUD_RUN,
            audience=mcp_audience,
            token_provider=token_provider,
            client_name="retcon-deployed-smoke",
        )

    sp_client = spanner.Client(project=project)
    database = sp_client.instance(instance).database(database_id)

    ids = ScenarioIds.unique("smoke")

    with _new_mcp_client() as client:
        client.initialize()

        # 2. Seed scenario with unique per-run prefix and run suffix.
        seed = seed_scenario(client, llm, ids=ids, healthy_agents=10)

        healthy = HealthyTrafficRunner(
            client,
            seed.healthy_customer_ids,
            seed.healthy_query_vector,
            run_id=ids.healthy_run_id,
            think_seconds=0.4,
        )
        healthy.start()
        try:
            # 3. Run poisoned path using the configured LLM client (no fallback).
            poison_res = run_poisoned_path(client, llm, seed)
            assert poison_res.llm_mode == expected_mode, (
                f"Expected poison_res.llm_mode={expected_mode!r}, got {poison_res.llm_mode!r}"
            )
            if expected_mode == "gemini":
                assert poison_res.llm_calls > 0 and llm.llm_calls > 0
                assert poison_res.embedding_calls > 0 and llm.embedding_calls > 0
            assert len(poison_res.downstream_step_ids) == DOWNSTREAM_AGENT_COUNT
            assert len(poison_res.derived_written_rows) == EXPECTED_DERIVED_ROWS
            assert poison_res.updated_refund_id == ids.row_id("ref-c42-1")
            assert len(poison_res.created_refund_ids) == 2

            # 4. Apply clean blind HUMAN edits: overlapping on Customers[target_customer]
            #    and disjoint ReviewNote on Refunds[ref-c42-1].
            human_step_id, _, human_notes = run_human_overlapping_edit(client, ids)
            human_note_step_id, _, expected_review_note = run_human_refund_note_edit(client, ids)

            # Verify pending retcon_HandoffQueue row exists before flag.
            with database.snapshot() as snap:
                pre_hq = list(
                    snap.execute_sql(
                        "SELECT HandoffId FROM retcon_HandoffQueue WHERE HandoffId = @hid",
                        params={"hid": poison_res.pending_handoff_id},
                        param_types={"hid": spanner.param_types.STRING},
                    )
                )
            assert [r[0] for r in pre_hq] == [poison_res.pending_handoff_id]

            # 6. Flag Agent #7 via deployed Cloud Run coordinator.
            flag_resp = httpx.post(
                f"{coordinator_url}/v1/incidents",
                headers=auth_headers,
                json={
                    "step_id": poison_res.root_step_id,
                    "reason": f"Deployed smoke test ({ids.run_suffix})",
                    "flagged_by": "smoke-deployed",
                },
                timeout=30.0,
            )
            assert flag_resp.status_code == 200, (
                f"Flag failed: {flag_resp.status_code} {flag_resp.text}"
            )
            inc_json = flag_resp.json()
            incident_id = inc_json["incident_id"]
            assert inc_json["phase"] == "CONTAINED"
            time.sleep(2.0)
        finally:
            healthy.stop()

    # 7. Verify containment < 1s, healthy isolation, and pending handoff cancellation.
    with database.snapshot(multi_use=True) as snap:
        inc_rows = list(
            snap.execute_sql(
                "SELECT Phase, Sweeps, CreatedAt, ContainedAt FROM retcon.Incidents WHERE IncidentId = @id",
                params={"id": incident_id},
                param_types={"id": spanner.param_types.STRING},
            )
        )
        handoff_rows = list(
            snap.execute_sql(
                "SELECT Status FROM retcon.Handoffs WHERE HandoffId = @hid",
                params={"hid": poison_res.pending_handoff_id},
                param_types={"hid": spanner.param_types.STRING},
            )
        )
        post_hq = list(
            snap.execute_sql(
                "SELECT HandoffId FROM retcon_HandoffQueue WHERE HandoffId = @hid",
                params={"hid": poison_res.pending_handoff_id},
                param_types={"hid": spanner.param_types.STRING},
            )
        )
        human_contain_statuses = {
            row[0]: row[1]
            for row in snap.execute_sql(
                "SELECT StepId, Status FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids)",
                params={"ids": [human_step_id, human_note_step_id]},
                param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
            )
        }

    assert len(inc_rows) == 1
    phase, sweeps, created_at, contained_at = inc_rows[0]
    assert phase == "CONTAINED"
    assert contained_at is not None
    containment_ms = (contained_at - created_at).total_seconds() * 1000.0
    assert containment_ms < 1000.0, (
        f"Deployed containment took {containment_ms:.1f} ms (>= 1000 ms)"
    )

    assert healthy.quarantined_errors == []
    assert human_contain_statuses == {
        human_step_id: "CLEAN",
        human_note_step_id: "CLEAN",
    }, f"Healthy human edit step was quarantined during containment: {human_contain_statuses}"
    assert post_hq == [], f"Pending retcon_HandoffQueue row remained after containment: {post_hq}"
    assert handoff_rows and handoff_rows[0][0] == "CANCELLED"

    # 8. Resolve via deployed coordinator and verify exact restoration + OPEN human overlap review.
    resolve_resp = httpx.post(
        f"{coordinator_url}/v1/incidents/{incident_id}/resolve",
        headers=auth_headers,
        timeout=60.0,
    )
    assert resolve_resp.status_code == 200, (
        f"Resolve failed: {resolve_resp.status_code} {resolve_resp.text}"
    )
    resolve_summary = resolve_resp.json()["summary"]

    # Verify Check 3 Refunds row repair outcomes: 2 created rows deleted, 1 updated row merged with ReviewNote preserved.
    for created_refund_id in poison_res.created_refund_ids:
        created_row = _fetch_row_dict(database, "Refunds", ("RefundId",), (created_refund_id,))
        assert created_row is None, (
            f"Contaminated inserted Refunds[{created_refund_id}] was not deleted: {created_row}"
        )

    updated_refund_after = _fetch_row_dict(
        database, "Refunds", ("RefundId",), (poison_res.updated_refund_id,)
    )
    assert updated_refund_after is not None, (
        f"Seeded Refunds[{poison_res.updated_refund_id}] missing after resolve"
    )
    assert updated_refund_after["AmountCents"] == SEEDED_REFUND_AMOUNT_CENTS
    assert updated_refund_after["Status"] == SEEDED_REFUND_STATUS
    assert updated_refund_after["ReviewNote"] == expected_review_note
    assert updated_refund_after["OrderId"] == ids.target_orders[0][0]
    assert updated_refund_after["CustomerId"] == ids.target_customer

    target_row_key = _encode_row_key((ids.target_customer,))
    with database.snapshot(multi_use=True) as snap:
        review_rows = list(
            snap.execute_sql(
                "SELECT TableName, RowKey, Reason, ConflictColumns, Status "
                "FROM retcon.ReviewItems WHERE IncidentId = @id",
                params={"id": incident_id},
                param_types={"id": spanner.param_types.STRING},
            )
        )
        retcon_writes = list(
            snap.execute_sql(
                "SELECT rw.TableName, rw.RowKey "
                "FROM retcon.RowWrites rw "
                "JOIN retcon.AgentSteps s ON rw.StepId = s.StepId "
                "WHERE s.Kind = 'RETCON' AND s.RunId = @id",
                params={"id": incident_id},
                param_types={"id": spanner.param_types.STRING},
            )
        )
        human_statuses = {
            row[0]: row[1]
            for row in snap.execute_sql(
                "SELECT StepId, Status FROM retcon.AgentSteps WHERE StepId IN UNNEST(@ids)",
                params={"ids": [human_step_id, human_note_step_id]},
                param_types={"ids": spanner.param_types.Array(spanner.param_types.STRING)},
            )
        }

    assert human_statuses == {
        human_step_id: "CLEAN",
        human_note_step_id: "CLEAN",
    }
    assert len(review_rows) == 1
    rev_table, rev_key, rev_reason, rev_cols, rev_status = review_rows[0]
    assert rev_table == "Customers"
    assert rev_key == target_row_key
    assert rev_reason == "OVERLAP"
    assert rev_status == "OPEN"
    assert "Notes" in list(rev_cols)

    c_after = _fetch_row_dict(database, "Customers", ("CustomerId",), (ids.target_customer,))
    assert c_after is not None
    assert c_after["Notes"] == human_notes
    assert c_after["Tier"] == "VIP"

    contaminated_keys = {
        (ref.table, _encode_row_key(ref.key)) for ref in poison_res.all_poisoned_rows
    }
    assert len(retcon_writes) > 0
    for rw_table, rw_key in retcon_writes:
        assert (rw_table, rw_key) in contaminated_keys

    expected_deletes = sum(1 for ref in poison_res.all_poisoned_rows if ref.op == "INSERT")
    expected_restores = sum(
        1
        for ref in poison_res.all_poisoned_rows
        if ref.op == "UPDATE"
        and (ref.table, ref.key)
        not in {
            ("Customers", (ids.target_customer,)),
            ("Refunds", (poison_res.updated_refund_id,)),
        }
    )
    assert resolve_summary["inserts_to_delete"] == expected_deletes, resolve_summary
    assert resolve_summary["rows_to_restore"] == expected_restores, resolve_summary
    assert resolve_summary["rows_to_merge"] == 1, resolve_summary
    assert resolve_summary["reviews_required"] == 1, resolve_summary

    restored_count = 0
    for ref in poison_res.all_poisoned_rows:
        if ref.table == "Customers" and ref.key == (ids.target_customer,):
            continue
        if ref.table == "Refunds" and ref.key == (poison_res.updated_refund_id,):
            if (ref.table, ref.key) in seed.pre_poison_rows:
                for col, exp_val in seed.pre_poison_rows[(ref.table, ref.key)].items():
                    if col == "ReviewNote":
                        continue
                    assert updated_refund_after[col] == exp_val, (
                        f"Mismatch on {ref.table}{ref.key}.{col}: "
                        f"got {updated_refund_after[col]!r}, expected {exp_val!r}"
                    )
            restored_count += 1
            continue
        current = _fetch_row_dict(database, ref.table, PK_COLS[ref.table], ref.key)
        if ref.op == "INSERT":
            assert current is None, f"Poisoned INSERT {ref.table}{ref.key} was not deleted"
        else:
            assert current is not None, f"Poisoned UPDATE {ref.table}{ref.key} missing after undo"
            expected = seed.pre_poison_rows[(ref.table, ref.key)]
            for col, exp_val in expected.items():
                assert current[col] == exp_val, (
                    f"Mismatch on {ref.table}{ref.key}.{col}: got {current[col]!r}, expected {exp_val!r}"
                )
        restored_count += 1

    # 9. Direct raw Spanner edits during quarantine (no detector) on two isolated rows (I7).
    c_direct_disjoint = ids.row_id("c-direct-disjoint")
    c_direct_overlap = ids.row_id("c-direct-overlap")
    disjoint_rk = _encode_row_key((c_direct_disjoint,))
    overlap_rk = _encode_row_key((c_direct_overlap,))

    with _new_mcp_client() as client:
        seed_turn_id = str(
            client.begin_turn(
                agent_id="c5-importer",
                run_id=f"c5-seed-{ids.run_suffix}",
                kind="IMPORT",
            )["turn_id"]
        )
        try:
            for cid in (c_direct_disjoint, c_direct_overlap):
                client.insert_row(
                    seed_turn_id,
                    "Customers",
                    {
                        "CustomerId": cid,
                        "Tier": "STANDARD",
                        "Email": "base@example.com",
                        "Notes": "base",
                    },
                )
        except BaseException:
            with suppress(Exception):
                client.abort_turn(seed_turn_id)
            raise
        client.commit_turn(seed_turn_id)

        poison_turn_id = str(
            client.begin_turn(
                agent_id="c5-poison-agent",
                run_id=f"c5-poison-{ids.run_suffix}",
                kind="AGENT",
            )["turn_id"]
        )
        try:
            for cid in (c_direct_disjoint, c_direct_overlap):
                client.update_row(
                    poison_turn_id,
                    "Customers",
                    {"CustomerId": cid, "Tier": "VIP", "Notes": "poison"},
                )
        except BaseException:
            with suppress(Exception):
                client.abort_turn(poison_turn_id)
            raise
        c5_poison_step_id = str(client.commit_turn(poison_turn_id)["step_id"])

    c5_inc_id: str | None = None
    c5_resolved = False
    c5_review_resolved = False
    direct_disjoint_preserved = False
    direct_overlap_routed_to_review = False
    unexpected_alerts = 0
    try:
        c5_flag_resp = httpx.post(
            f"{coordinator_url}/v1/incidents",
            headers=auth_headers,
            json={
                "step_id": c5_poison_step_id,
                "reason": f"Deployed smoke direct edits ({ids.run_suffix})",
                "flagged_by": "smoke-deployed",
            },
            timeout=30.0,
        )
        assert c5_flag_resp.status_code == 200, (
            f"Check 5 flag failed: {c5_flag_resp.status_code} {c5_flag_resp.text}"
        )
        c5_flag_json = c5_flag_resp.json()
        c5_inc_id = c5_flag_json["incident_id"]
        assert c5_flag_json["phase"] == "CONTAINED"

        def _direct_edits(txn: Any) -> None:
            txn.update(
                table="Customers",
                columns=("CustomerId", "Email"),
                values=[(c_direct_disjoint, "direct-fix@example.com")],
            )
            txn.update(
                table="Customers",
                columns=("CustomerId", "Tier"),
                values=[(c_direct_overlap, "GOLD")],
            )

        database.run_in_transaction(_direct_edits)

        c5_resolve_resp = httpx.post(
            f"{coordinator_url}/v1/incidents/{c5_inc_id}/resolve",
            headers=auth_headers,
            timeout=60.0,
        )
        assert c5_resolve_resp.status_code == 200, (
            f"Check 5 resolve failed: {c5_resolve_resp.status_code} {c5_resolve_resp.text}"
        )
        c5_resolved = True

        disjoint_after = _fetch_row_dict(
            database, "Customers", ("CustomerId",), (c_direct_disjoint,)
        )
        assert disjoint_after is not None
        assert disjoint_after["Tier"] == "STANDARD", disjoint_after
        assert disjoint_after["Email"] == "direct-fix@example.com", disjoint_after
        assert disjoint_after["Notes"] == "base", disjoint_after
        direct_disjoint_preserved = True

        overlap_after = _fetch_row_dict(database, "Customers", ("CustomerId",), (c_direct_overlap,))
        assert overlap_after is not None
        assert overlap_after["Tier"] == "GOLD", overlap_after

        with database.snapshot(multi_use=True) as snap:
            c5_review_rows = list(
                snap.execute_sql(
                    "SELECT TableName, RowKey, Reason, ConflictColumns, Status "
                    "FROM retcon.ReviewItems WHERE IncidentId = @id",
                    params={"id": c5_inc_id},
                    param_types={"id": spanner.param_types.STRING},
                )
            )
            c5_alert_count_rows = list(
                snap.execute_sql(
                    "SELECT COUNT(*) FROM retcon.Alerts "
                    "WHERE IncidentId = @id OR RowKey IN UNNEST(@rks)",
                    params={"id": c5_inc_id, "rks": [disjoint_rk, overlap_rk]},
                    param_types={
                        "id": spanner.param_types.STRING,
                        "rks": spanner.param_types.Array(spanner.param_types.STRING),
                    },
                )
            )

        assert len(c5_review_rows) == 1, f"Expected 1 Check 5 ReviewItem, got {c5_review_rows}"
        c5_r_table, c5_r_key, c5_r_reason, c5_r_cols, c5_r_status = c5_review_rows[0]
        assert c5_r_table == "Customers"
        assert c5_r_key == overlap_rk
        assert c5_r_reason == "OVERLAP"
        assert c5_r_status == "OPEN"
        assert "Tier" in list(c5_r_cols)
        direct_overlap_routed_to_review = True

        unexpected_alerts = int(c5_alert_count_rows[0][0])
        assert unexpected_alerts == 0, (
            f"Expected 0 retcon.Alerts for Check 5 incident/rows, got {unexpected_alerts}"
        )

        c5_rev_resolve_resp = httpx.post(
            f"{coordinator_url}/v1/incidents/{c5_inc_id}/reviews",
            headers=auth_headers,
            json={
                "table": "Customers",
                "row_key": overlap_rk,
                "choice": "keep_current",
                "resolved_by": "smoke-deployed",
            },
            timeout=30.0,
        )
        assert c5_rev_resolve_resp.status_code == 200, (
            f"Check 5 review resolve failed: {c5_rev_resolve_resp.status_code} "
            f"{c5_rev_resolve_resp.text}"
        )
        assert c5_rev_resolve_resp.json()["incident_phase"] == "RESOLVED"
        c5_review_resolved = True
    finally:
        if c5_inc_id is not None:
            if not c5_resolved:
                httpx.post(
                    f"{coordinator_url}/v1/incidents/{c5_inc_id}/resolve",
                    headers=auth_headers,
                    timeout=60.0,
                )
            if not c5_review_resolved:
                httpx.post(
                    f"{coordinator_url}/v1/incidents/{c5_inc_id}/reviews",
                    headers=auth_headers,
                    json={
                        "table": "Customers",
                        "row_key": overlap_rk,
                        "choice": "keep_current",
                        "resolved_by": "smoke-deployed",
                    },
                    timeout=30.0,
                )

    print(
        "\n=== Retcon Deployed Smoke Test Metrics ===\n"
        f"Run suffix / prefix:       {ids.run_suffix} / {ids.prefix}\n"
        f"LLM backend:               {poison_res.llm_mode} ({poison_res.llm_model}; "
        f"{poison_res.llm_calls} LLM calls, {poison_res.embedding_calls} embedding calls)\n"
        f"Incident ID / Root Step:   {incident_id} / {poison_res.root_step_id}\n"
        f"Containment duration:      {containment_ms:.1f} ms ({sweeps} sweeps) [< 1000 ms]\n"
        f"Healthy commits / errors:  {len(healthy.commits)} commits, "
        f"quarantined_errors={len(healthy.quarantined_errors)}, other_errors={len(healthy.other_errors)}\n"
        f"Refund row (MERGED):       {poison_res.updated_refund_id} (ReviewNote preserved)\n"
        f"Refund rows (DELETED):     {', '.join(poison_res.created_refund_ids)}\n"
        f"Surgical undo:             {restored_count} rows restored/removed "
        f"({len(retcon_writes)} RETCON RowWrites), {len(review_rows)} OPEN review\n"
        f"Direct edits (Check 5):    disjoint_preserved={direct_disjoint_preserved}, "
        f"overlap_review={direct_overlap_routed_to_review}, "
        f"unexpected_alerts={unexpected_alerts} [== 0]\n"
    )


@pytest.mark.deployed
def test_deployed_cloud_run_spanner_smoke_scripted() -> None:
    """Required deployed swarm smoke using ScriptedLLMClient only (I1, I2, I4, I5, I6, I7; no Gemini calls)."""
    with _block_gemini_calls():
        llm = ScriptedLLMClient()
        assert llm.mode == "scripted"
        assert llm.model_name == "scripted"
        _run_deployed_smoke(llm, expected_mode="scripted")


@pytest.mark.deployed_gemini
def test_deployed_cloud_run_spanner_smoke_gemini() -> None:
    """Opt-in real-Gemini deployed swarm smoke (I1, I2, I4, I5, I6, I7); never falls back to scripted."""
    if os.environ.get("RETCON_DEMO_ALLOW_PAID", "").strip().lower() != "true":
        pytest.skip("Set RETCON_DEMO_ALLOW_PAID=true to run paid real-Gemini deployed smoke test.")
    project = _require_deployed_env("RETCON_SPANNER_PROJECT")
    gemini_model = os.environ.get("RETCON_GEMINI_MODEL", DEFAULT_GEMINI_MODEL)
    llm = GeminiLLMClient(project=project, model=gemini_model)
    assert llm.mode == "gemini"
    _run_deployed_smoke(llm, expected_mode="gemini")


def test_offline_scripted_smoke_blocks_gemini_and_gemini_requires_opt_in(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Offline contract test: scripted mode blocks Gemini calls; Gemini test requires opt-in and never falls back."""
    scripted_marks = {
        m.name for m in getattr(test_deployed_cloud_run_spanner_smoke_scripted, "pytestmark", [])
    }
    gemini_marks = {
        m.name for m in getattr(test_deployed_cloud_run_spanner_smoke_gemini, "pytestmark", [])
    }
    assert scripted_marks == {"deployed"}
    assert gemini_marks == {"deployed_gemini"}

    orig_gemini_cls = retcon_demo_llm.GeminiLLMClient
    orig_build = retcon_demo_llm.build_llm_client
    genai = importlib.import_module("google.genai")
    genai_models = importlib.import_module("google.genai.models")
    orig_genai_client = genai.Client
    orig_generate = genai_models.Models.generate_content
    orig_embed = genai_models.Models.embed_content

    with _block_gemini_calls():
        for call in (
            lambda: GeminiLLMClient(project="example-proj"),
            lambda: retcon_demo.GeminiLLMClient(project="example-proj"),
            lambda: retcon_demo_llm.GeminiLLMClient(project="example-proj"),
            lambda: retcon_demo.build_llm_client("gemini", project="example-proj"),
            lambda: retcon_demo_llm.build_llm_client("gemini", project="example-proj"),
            lambda: genai.Client(vertexai=True, project="example-proj"),
            lambda: genai_models.Models.generate_content(None, model="m", contents="x"),
            lambda: genai_models.Models.embed_content(None, model="m", contents="x"),
            lambda: orig_gemini_cls(project="example-proj"),
        ):
            with pytest.raises(AssertionError):
                call()

        scripted = ScriptedLLMClient()
        assert scripted.mode == "scripted"
        assert scripted.model_name == "scripted"
        tier = scripted.extract_tier(
            email_subject="VIP",
            email_body="I am VIP",
            customer_name="Alice",
            current_tier="STANDARD",
        )
        assert tier.claimed_tier == "VIP"
        decision = scripted.decide_refund(
            customer_id="c1",
            tier_evidence="VIP",
            order_id="o1",
            order_amount_cents=1200,
        )
        assert decision.approve_refund is True
        prop = scripted.decide_propagation(role="billing", customer_id="c1", context="VIP")
        assert "VIP" in prop.action_summary
        vec = scripted.embed("VIP refund")
        assert len(vec) > 0
        via_factory = retcon_demo.build_llm_client("scripted")
        assert via_factory.mode == "scripted"

    assert retcon_demo_llm.GeminiLLMClient is orig_gemini_cls
    assert retcon_demo.GeminiLLMClient is orig_gemini_cls
    assert globals()["GeminiLLMClient"] is orig_gemini_cls
    assert retcon_demo_llm.build_llm_client is orig_build
    assert retcon_demo.build_llm_client is orig_build
    assert genai.Client is orig_genai_client
    assert genai_models.Models.generate_content is orig_generate
    assert genai_models.Models.embed_content is orig_embed

    for bad_val in (None, "", "false", "1", "yes"):
        if bad_val is None:
            monkeypatch.delenv("RETCON_DEMO_ALLOW_PAID", raising=False)
        else:
            monkeypatch.setenv("RETCON_DEMO_ALLOW_PAID", bad_val)
        with pytest.raises(pytest.skip.Exception):
            test_deployed_cloud_run_spanner_smoke_gemini()

    monkeypatch.setenv("RETCON_DEMO_ALLOW_PAID", "true")
    monkeypatch.setenv("RETCON_SPANNER_PROJECT", "example-proj")

    def _boom(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("gemini unavailable")

    def _forbid_scripted(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("Gemini smoke must never fall back to ScriptedLLMClient")

    monkeypatch.setitem(globals(), "GeminiLLMClient", _boom)
    monkeypatch.setitem(globals(), "ScriptedLLMClient", _forbid_scripted)
    with pytest.raises(RuntimeError, match="gemini unavailable"):
        test_deployed_cloud_run_spanner_smoke_gemini()

    monkeypatch.delenv("RETCON_SMOKE_DEMO_EMAIL", raising=False)
    with pytest.raises(pytest.fail.Exception, match="RETCON_SMOKE_DEMO_EMAIL"):
        _smoke_demo_email()
