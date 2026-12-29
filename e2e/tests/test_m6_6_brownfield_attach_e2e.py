"""M6.6 Multi-domain proof: brownfield attach E2E verification.

Proves Retcon attaches to and recovers a pure brownfield database from an unrelated domain
(with zero changes to controlplane/ or dashboard/ and zero demo domain
imports) covering all 7 Spanner PK types, named schema `ledger.*`, colliding
default-schema `Actions`, non-opted-in `LegacyAudit`, `HIDDEN` inline tracking
columns, zero-touch `SIDECAR` mode (`retcon.RowHeads`), interleaved `ON DELETE
CASCADE` protection (`REFERENTIAL_CONFLICT`), FK deletion ordering, 3-way merge,
`OVERLAP` review, handoff cancellation, mid-thought commit gate,
and the read-only dashboard API.

Invariants covered: I1, I2, I3, I4, I5, I6, I7, I10, I12.
"""

from __future__ import annotations

import base64
import datetime
import decimal
import json
import os
import subprocess
import threading
import uuid
from contextlib import ExitStack
from pathlib import Path
from typing import Any

import httpx
import pytest
from google.api_core import datetime_helpers
from retcon_demo.portal.mcp_client import (
    AUTH_MODE_NONE,
    MCPQuarantinedError,
    SyncStreamableHTTPMCPClient,
)

from retcon_e2e import (
    ControlPlaneStack,
    ManagedMCPServer,
    default_rowkey_vectors_path,
    encode_row_key,
    encode_row_key_typed,
    format_timestamp_rfc3339_utc,
)


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _require_env(name: str) -> str:
    val = os.environ.get(name, "").strip()
    if not val:
        pytest.fail(f"Missing required environment variable {name} for M6.6 E2E test.")
    return val


def _run_cmd(
    args: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    timeout: float = 300.0,
) -> subprocess.CompletedProcess[str]:
    res = subprocess.run(
        args,
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    if res.returncode != 0:
        raise AssertionError(
            f"Command failed (rc={res.returncode}): {' '.join(args)}\n"
            f"--- stdout ---\n{res.stdout}\n--- stderr ---\n{res.stderr}"
        )
    return res


def _b64_key(prefix: bytes) -> bytes:
    """Return a canonical padded base64 bytes value encoding exactly 16 raw bytes."""
    raw = (prefix + uuid.uuid4().bytes)[:16]
    return base64.b64encode(raw)


def _query_all(
    database: Any,
    sql: str,
    params: dict[str, Any] | None = None,
    param_types: dict[str, Any] | None = None,
) -> list[list[Any]]:
    with database.snapshot() as snap:
        return list(snap.execute_sql(sql, params=params, param_types=param_types))


def test_m13_4_i1_rowkey_helper_matches_golden_vectors() -> None:
    """I1: Local row-key and timestamp helpers match ``schema/rowkey_vectors.json`` (offline)."""
    vectors = json.loads(default_rowkey_vectors_path().read_text(encoding="utf-8"))
    assert len(vectors) >= 20
    for vec in vectors:
        if "types" in vec:
            assert encode_row_key_typed(vec["parts"], vec["types"]) == vec["encoded"], vec["name"]
        else:
            assert encode_row_key(vec["parts"]) == vec["encoded"], vec["name"]

    # Verify typed Python objects (UUID, DatetimeWithNanoseconds, non-UTC, DATE, base64 BYTES).
    ts_zero = datetime_helpers.DatetimeWithNanoseconds(
        2026, 12, 26, 12, 0, 0, nanosecond=0, tzinfo=datetime.UTC
    )
    assert format_timestamp_rfc3339_utc(ts_zero) == "2026-12-26T12:00:00Z"
    ts_nano = datetime_helpers.DatetimeWithNanoseconds(
        2026,
        12,
        26,
        14,
        0,
        0,
        nanosecond=123456780,
        tzinfo=datetime.timezone(datetime.timedelta(hours=2)),
    )
    assert format_timestamp_rfc3339_utc(ts_nano) == "2026-12-26T12:00:00.12345678Z"

    uid = uuid.UUID("550E8400-E29B-41D4-A716-446655440000")
    assert encode_row_key_typed(
        [uid, ts_nano, datetime.date(2026, 12, 26), b"3q2+7w==", True, -42, "ok"],
        ["UUID", "TIMESTAMP", "DATE", "BYTES(16)", "BOOL", "INT64", "STRING(64)"],
    ) == (
        '["550e8400-e29b-41d4-a716-446655440000","2026-12-26T12:00:00.12345678Z",'
        '"2026-12-26","3q2+7w==","true","-42","ok"]'
    )

    with pytest.raises(ValueError, match="Naive datetime"):
        format_timestamp_rfc3339_utc(datetime.datetime(2026, 12, 26, 12, 0, 0))
    with pytest.raises(ValueError, match="Expected 2"):
        encode_row_key_typed(["only-one"], ["STRING", "INT64"])
    with pytest.raises(ValueError, match="base64"):
        encode_row_key_typed([b"\xff\xfe"], ["BYTES"])
    with pytest.raises(TypeError, match="bool"):
        encode_row_key_typed([True], ["INT64"])


@pytest.mark.integration
def test_m6_6_i1_to_i12_brownfield_attach_and_recovery(tmp_path: Path) -> None:
    """M6.6: Brownfield attach + live causal recovery (I1, I2, I3, I4, I5, I6, I7, I10, I12)."""
    from google.cloud import spanner
    from google.cloud.spanner_v1 import param_types

    project = _require_env("RETCON_SPANNER_PROJECT")
    instance = _require_env("RETCON_SPANNER_INSTANCE")
    database_id = f"rt_brownfield_{uuid.uuid4().hex[:12]}"
    assert len(database_id) <= 30

    repo_root = _repo_root()
    controlplane_dir = repo_root / "controlplane"
    base_env = dict(os.environ)
    base_env["RETCON_SPANNER_PROJECT"] = project
    base_env["RETCON_SPANNER_INSTANCE"] = instance

    # Build `retcon` CLI once into tmp_path.
    retcon_bin = tmp_path / "retcon"
    _run_cmd(
        ["go", "build", "-o", str(retcon_bin), "./cmd/retcon"], cwd=controlplane_dir, env=base_env
    )

    # Create fresh throwaway DB containing ONLY e2e/schemas/brownfield_fixture.sql.
    db_created = False
    try:
        _run_cmd(
            [
                "go",
                "run",
                "./cmd/migrate",
                "create",
                f"--database={database_id}",
                "--dir=../e2e/schemas",
            ],
            cwd=controlplane_dir,
            env=base_env,
        )
        db_created = True

        sp_client = spanner.Client(project=project)
        try:
            database = sp_client.instance(instance).database(database_id)

            # ------------------------------------------------------------------
            # Step 1: Seed brownfield DB BEFORE Retcon exists
            # ------------------------------------------------------------------
            acct_existing = uuid.uuid4()
            acct_overlap = uuid.uuid4()
            acct_counterparty = uuid.uuid4()
            hold_seed = uuid.uuid4()
            entry_seed = uuid.uuid4()
            entry_seed_ts = datetime_helpers.DatetimeWithNanoseconds(
                2026, 12, 20, 9, 0, 0, nanosecond=0, tzinfo=datetime.UTC
            )
            tag_seed_key = _b64_key(b"\x01\x02\x03\x04")
            tag_seed_date = datetime.date(2026, 12, 1)
            cust_action_id = "cust-act-001"
            audit_id = 1001

            def _seed_brownfield(txn: spanner.transaction.Transaction) -> None:
                txn.insert(
                    "Accounts",
                    columns=["AccountId", "HolderName", "Status", "Balance", "RiskNote"],
                    values=[
                        [
                            acct_existing,
                            "Alice Meyer",
                            "ACTIVE",
                            decimal.Decimal("1000.00"),
                            "Standard",
                        ],
                        [
                            acct_overlap,
                            "Bob Ortiz",
                            "ACTIVE",
                            decimal.Decimal("500.00"),
                            "Standard",
                        ],
                        [
                            acct_counterparty,
                            "Clearing Pool",
                            "ACTIVE",
                            decimal.Decimal("25000.00"),
                            "Internal",
                        ],
                    ],
                )
                txn.insert(
                    "AccountHolds",
                    columns=["AccountId", "HoldId", "Amount", "Reason"],
                    values=[[acct_existing, hold_seed, decimal.Decimal("25.00"), "Card pre-auth"]],
                )
                txn.insert(
                    "ledger.LedgerEntries",
                    columns=["AccountId", "PostedAt", "EntryId", "Delta", "Memo"],
                    values=[
                        [
                            acct_existing,
                            entry_seed_ts,
                            entry_seed,
                            decimal.Decimal("1000.00"),
                            "Opening deposit",
                        ]
                    ],
                )
                txn.insert(
                    "ledger.ComplianceTags",
                    columns=["TagKey", "EffectiveDate", "Active", "Label"],
                    values=[[tag_seed_key, tag_seed_date, True, "KYC_BASE"]],
                )
                txn.insert(
                    "Actions",
                    columns=["ActionId", "Description"],
                    values=[[cust_action_id, "Customer native action row"]],
                )
                txn.insert(
                    "LegacyAudit",
                    columns=["AuditId", "Payload"],
                    values=[[audit_id, "Legacy audit entry"]],
                )

            database.run_in_transaction(_seed_brownfield)

            # ------------------------------------------------------------------
            # Step 2: Inspect & attach via `retcon` CLI
            # ------------------------------------------------------------------
            inspect_res = _run_cmd(
                [str(retcon_bin), "inspect", f"--database={database_id}", "--json"],
                cwd=controlplane_dir,
                env=base_env,
            )
            report = json.loads(inspect_res.stdout)
            assert report["dialect"] == "GOOGLE_STANDARD_SQL"
            assert report["retcon"]["schema_exists"] is False

            tables_by_name = {t["name"]: t for t in report["tables"]}
            assert set(tables_by_name) == {
                "Accounts",
                "AccountHolds",
                "Transfers",
                "Actions",
                "LegacyAudit",
                "ledger.LedgerEntries",
                "ledger.ComplianceTags",
            }
            assert tables_by_name["AccountHolds"]["parent_table"] == "Accounts"
            assert tables_by_name["AccountHolds"]["on_delete_action"] == "CASCADE"

            xfer_fks = {
                fk["ConstraintName"]: fk["ReferencedTable"]
                for fk in tables_by_name["Transfers"]["foreign_keys"]
            }
            assert xfer_fks == {"FK_Transfers_From": "Accounts", "FK_Transfers_To": "Accounts"}

            seen_pk_types: set[str] = set()
            for tbl in report["tables"]:
                assert not tbl.get("unsupported_pks"), f"Unsupported PKs on {tbl['name']}: {tbl}"
                for pk in tbl["primary_keys"]:
                    assert pk["supported"] is True, f"Unsupported PK {pk} on {tbl['name']}"
                    seen_pk_types.add(pk["base_type"])
            assert seen_pk_types == {
                "UUID",
                "STRING",
                "INT64",
                "TIMESTAMP",
                "BYTES",
                "DATE",
                "BOOL",
            }

            inline_tables = "Accounts,AccountHolds,Transfers,ledger.LedgerEntries"
            dry_run = _run_cmd(
                [
                    str(retcon_bin),
                    "attach",
                    f"--database={database_id}",
                    f"--tables={inline_tables}",
                    "--dry-run",
                ],
                cwd=controlplane_dir,
                env=base_env,
            )
            assert "CREATE SCHEMA retcon" in dry_run.stdout
            assert "ADD COLUMN RetconStepId STRING(36) HIDDEN" in dry_run.stdout
            assert "CHANGE STREAM" not in dry_run.stdout

            # Apply inline attach with HIDDEN tracking columns.
            _run_cmd(
                [
                    str(retcon_bin),
                    "attach",
                    f"--database={database_id}",
                    f"--tables={inline_tables}",
                    "--apply",
                ],
                cwd=controlplane_dir,
                env=base_env,
            )

            # Additive zero-touch sidecar attach for ledger.ComplianceTags.
            _run_cmd(
                [
                    str(retcon_bin),
                    "attach",
                    f"--database={database_id}",
                    "--tables=ledger.ComplianceTags",
                    "--mode=sidecar",
                    "--apply",
                ],
                cwd=controlplane_dir,
                env=base_env,
            )

            # Verify no change streams were created by attach.
            assert (
                _query_all(
                    database,
                    "SELECT CHANGE_STREAM_NAME FROM INFORMATION_SCHEMA.CHANGE_STREAMS",
                )
                == []
            )

            # Verify pre-existing rows intact and SELECT * omits HIDDEN columns.
            with database.snapshot(multi_use=True) as snap:
                star_res = snap.execute_sql(
                    "SELECT * FROM Accounts WHERE AccountId = @id",
                    params={"id": acct_existing},
                    param_types={"id": param_types.UUID},
                )
                star_rows = list(star_res)
                star_fields = [f.name for f in star_res.fields]
                assert star_fields == ["AccountId", "HolderName", "Status", "Balance", "RiskNote"]
                assert len(star_rows) == 1
                assert star_rows[0][2] == "ACTIVE"
                assert star_rows[0][3] == decimal.Decimal("1000.00")

                col_rows = list(
                    snap.execute_sql(
                        "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME "
                        "FROM INFORMATION_SCHEMA.COLUMNS "
                        "WHERE COLUMN_NAME IN ('RetconStepId', 'RetconCommitTs') "
                        "  AND ((TABLE_SCHEMA = '' AND TABLE_NAME IN ('LegacyAudit', 'Actions')) "
                        "    OR (TABLE_SCHEMA = 'ledger' AND TABLE_NAME = 'ComplianceTags'))"
                    )
                )
                assert col_rows == [], (
                    f"Unexpected tracking columns on zero-touch tables: {col_rows}"
                )

            # Re-running attach --dry-run must be a noop for both inline and sidecar sets.
            noop_inline = _run_cmd(
                [
                    str(retcon_bin),
                    "attach",
                    f"--database={database_id}",
                    f"--tables={inline_tables}",
                    "--dry-run",
                ],
                cwd=controlplane_dir,
                env=base_env,
            )
            assert "-- No DDL changes required." in noop_inline.stdout
            assert "-- UPSERT retcon.TrackedTables:" not in noop_inline.stdout

            noop_sidecar = _run_cmd(
                [
                    str(retcon_bin),
                    "attach",
                    f"--database={database_id}",
                    "--tables=ledger.ComplianceTags",
                    "--mode=sidecar",
                    "--dry-run",
                ],
                cwd=controlplane_dir,
                env=base_env,
            )
            assert "-- No DDL changes required." in noop_sidecar.stdout
            assert "-- UPSERT retcon.TrackedTables:" not in noop_sidecar.stdout

            # ------------------------------------------------------------------
            # Step 3: Multi-agent workflow + live control plane
            # ------------------------------------------------------------------
            acct_poison_clean = uuid.uuid4()
            hold_poison_clean = uuid.uuid4()
            xfer_poison = uuid.uuid4()
            acct_poison_with_healthy_hold = uuid.uuid4()
            hold_healthy_child = uuid.uuid4()
            entry_poison = uuid.uuid4()
            entry_poison_ts = datetime_helpers.DatetimeWithNanoseconds(
                2026, 12, 26, 14, 0, 0, nanosecond=123456789, tzinfo=datetime.UTC
            )
            tag_poison_key = _b64_key(b"\xde\xad\xbe\xef")
            tag_poison_date = datetime.date(2026, 12, 26)
            tag_healthy_key = _b64_key(b"\x11\x22\x33\x44")
            tag_healthy_date = datetime.date(2026, 12, 25)

            acct_existing_rk = encode_row_key_typed([acct_existing], ["UUID"])
            acct_overlap_rk = encode_row_key_typed([acct_overlap], ["UUID"])
            acct_poison_with_healthy_hold_rk = encode_row_key_typed(
                [acct_poison_with_healthy_hold], ["UUID"]
            )
            tag_poison_rk = encode_row_key_typed(
                [tag_poison_key, tag_poison_date, True], ["BYTES", "DATE", "BOOL"]
            )
            tag_healthy_rk = encode_row_key_typed(
                [tag_healthy_key, tag_healthy_date, False], ["BYTES", "DATE", "BOOL"]
            )

            with (
                ControlPlaneStack(
                    project=project,
                    instance=instance,
                    database=database_id,
                ) as stack,
                ManagedMCPServer(
                    project=project,
                    instance=instance,
                    database=database_id,
                ) as mcp_server,
                SyncStreamableHTTPMCPClient(
                    mcp_server.base_url,
                    auth_mode=AUTH_MODE_NONE,
                    timeout=60.0,
                ) as client,
                ExitStack() as cleanup,
            ):
                coord_url = stack.start_coordinator()

                # Independent healthy sidecar row (also used for Step 5 step_id= dashboard filter).
                t_healthy_tag = client.begin_turn(
                    agent_id="compliance-bot", run_id="run-healthy-tag"
                )
                client.insert_row(
                    t_healthy_tag["turn_id"],
                    "ledger.ComplianceTags",
                    {
                        "TagKey": tag_healthy_key,
                        "EffectiveDate": tag_healthy_date,
                        "Active": False,
                        "Label": "CLEAN_AUDIT_TAG",
                    },
                )
                tag_healthy_step_id = client.commit_turn(t_healthy_tag["turn_id"])["step_id"]

                # Root poisoned agent turn (I1, I10).
                t_root = client.begin_turn(agent_id="risk-agent-07", run_id="run-poison")
                tid_root = t_root["turn_id"]
                existing_row = client.get_row(tid_root, "Accounts", {"AccountId": acct_existing})
                assert existing_row is not None and existing_row["Status"] == "ACTIVE"

                client.update_row(
                    tid_root, "Accounts", {"AccountId": acct_existing, "Status": "FROZEN_BAD"}
                )
                client.update_row(
                    tid_root, "Accounts", {"AccountId": acct_overlap, "Status": "BAD_STATUS"}
                )

                client.insert_row(
                    tid_root,
                    "Accounts",
                    {
                        "AccountId": acct_poison_clean,
                        "HolderName": "Shell Co",
                        "Status": "ACTIVE",
                        "Balance": decimal.Decimal("0.00"),
                        "RiskNote": "Created by poisoned agent",
                    },
                )
                client.insert_row(
                    tid_root,
                    "AccountHolds",
                    {
                        "AccountId": acct_poison_clean,
                        "HoldId": hold_poison_clean,
                        "Amount": decimal.Decimal("100.00"),
                        "Reason": "Poison hold",
                    },
                )
                client.insert_row(
                    tid_root,
                    "Transfers",
                    {
                        "TransferId": xfer_poison,
                        "FromAccountId": acct_poison_clean,
                        "ToAccountId": acct_counterparty,
                        "Amount": decimal.Decimal("100.00"),
                        "Status": "PENDING",
                    },
                )
                client.insert_row(
                    tid_root,
                    "Accounts",
                    {
                        "AccountId": acct_poison_with_healthy_hold,
                        "HolderName": "Contested Co",
                        "Status": "ACTIVE",
                        "Balance": decimal.Decimal("200.00"),
                        "RiskNote": "Poisoned parent",
                    },
                )
                client.insert_row(
                    tid_root,
                    "ledger.LedgerEntries",
                    {
                        "AccountId": acct_poison_with_healthy_hold,
                        "PostedAt": entry_poison_ts,
                        "EntryId": entry_poison,
                        "Delta": decimal.Decimal("200.00"),
                        "Memo": "Poison credit",
                    },
                )
                client.insert_row(
                    tid_root,
                    "ledger.ComplianceTags",
                    {
                        "TagKey": tag_poison_key,
                        "EffectiveDate": tag_poison_date,
                        "Active": True,
                        "Label": "POISON_TAG",
                    },
                )
                handoff_id = client.send_handoff(
                    tid_root,
                    to_agent="downstream-worker",
                    payload={"account_id": str(acct_poison_clean)},
                )["handoff_id"]
                root_res = client.commit_turn(tid_root)
                root_step_id = root_res["step_id"]

                # Healthy independent blind writes (do NOT read poisoned state -> remain CLEAN).
                t_kyc = client.begin_turn(agent_id="human-kyc", run_id="run-kyc", kind="HUMAN")
                client.update_row(
                    t_kyc["turn_id"],
                    "Accounts",
                    {"AccountId": acct_existing, "RiskNote": "Verified KYC"},
                )
                client.commit_turn(t_kyc["turn_id"])

                t_override = client.begin_turn(
                    agent_id="human-override", run_id="run-override", kind="HUMAN"
                )
                client.update_row(
                    t_override["turn_id"],
                    "Accounts",
                    {"AccountId": acct_overlap, "Status": "HUMAN_OVERRIDE"},
                )
                client.commit_turn(t_override["turn_id"])

                t_hold = client.begin_turn(agent_id="human-hold", run_id="run-hold", kind="HUMAN")
                client.insert_row(
                    t_hold["turn_id"],
                    "AccountHolds",
                    {
                        "AccountId": acct_poison_with_healthy_hold,
                        "HoldId": hold_healthy_child,
                        "Amount": decimal.Decimal("50.00"),
                        "Reason": "Valid regulatory hold",
                    },
                )
                client.commit_turn(t_hold["turn_id"])

                # Mid-thought agent reads poisoned acct_existing and pauses before commit_turn (I3).
                mid_in_think = threading.Event()
                mid_release = threading.Event()
                mid_outcome: dict[str, Any] = {}

                def _mid_worker() -> None:
                    try:
                        turn = client.begin_turn(agent_id="mid-agent", run_id="run-mid")
                        tid_mid = turn["turn_id"]
                        row = client.get_row(tid_mid, "Accounts", {"AccountId": acct_existing})
                        assert row is not None and row["Status"] == "FROZEN_BAD"

                        mid_in_think.set()
                        assert mid_release.wait(timeout=45.0)

                        client.update_row(
                            tid_mid,
                            "Accounts",
                            {"AccountId": acct_existing, "RiskNote": "Stale"},
                        )
                        mid_outcome["committed"] = client.commit_turn(tid_mid)["step_id"]
                    except Exception as exc:  # noqa: BLE001
                        mid_outcome["error"] = exc

                mid_thread = threading.Thread(target=_mid_worker, daemon=True)

                def _stop_mid() -> None:
                    mid_release.set()
                    if mid_thread.is_alive():
                        mid_thread.join(timeout=10.0)

                cleanup.callback(_stop_mid)
                mid_thread.start()
                assert mid_in_think.wait(timeout=20.0)

                # Dry-run preview (I12: must mutate zero rows).
                preview_resp = httpx.post(
                    f"{coord_url}/v1/preview",
                    json={"step_id": root_step_id},
                    timeout=30.0,
                )
                assert preview_resp.status_code == 200, (
                    f"Preview failed: {preview_resp.text}\n{stack.dump_logs()}"
                )
                preview = preview_resp.json()
                assert preview["step_id"] == root_step_id
                assert root_step_id in preview["steps"]
                assert len(preview["rows"]) == 8
                assert len(preview["handoffs"]) == 1
                assert _query_all(database, "SELECT COUNT(*) FROM retcon.Incidents") == [[0]]

                # Contain root (I4, I5).
                flag_resp = httpx.post(
                    f"{coord_url}/v1/incidents",
                    json={
                        "step_id": root_step_id,
                        "reason": "M6.6 poisoned brownfield agent",
                        "flagged_by": "test-m6-6",
                    },
                    timeout=30.0,
                )
                assert flag_resp.status_code == 200, (
                    f"Flag failed: {flag_resp.text}\n{stack.dump_logs()}\n{mcp_server.dump_logs()}"
                )
                inc = flag_resp.json()
                incident_id = inc["incident_id"]
                assert inc["phase"] == "CONTAINED"

                # Release mid-thought agent -> MUST be rejected with MCPQuarantinedError (I2).
                mid_release.set()
                mid_thread.join(timeout=20.0)
                assert not mid_thread.is_alive()
                assert "committed" not in mid_outcome
                mid_err = mid_outcome.get("error")
                assert isinstance(mid_err, MCPQuarantinedError), (
                    f"Expected MCPQuarantinedError for mid-thought agent, got {mid_outcome!r}"
                )
                assert mid_err.code == "QUARANTINED"
                assert mid_err.retryable is False
                assert mid_err.stop is True

                # Verify handoff CANCELLED and handoff queue drained (I4).
                with database.snapshot(multi_use=True) as snap:
                    h_rows = list(
                        snap.execute_sql(
                            "SELECT Status FROM retcon.Handoffs WHERE HandoffId = @id",
                            params={"id": handoff_id},
                            param_types={"id": param_types.STRING},
                        )
                    )
                    hq_rows = list(snap.execute_sql("SELECT COUNT(*) FROM retcon_HandoffQueue"))
                assert h_rows == [["CANCELLED"]]
                assert hq_rows == [[0]]

                # Resolve incident (I6, I7).
                resolve_resp = httpx.post(
                    f"{coord_url}/v1/incidents/{incident_id}/resolve",
                    timeout=60.0,
                )
                assert resolve_resp.status_code == 200, (
                    f"Resolve failed: {resolve_resp.text}\n{stack.dump_logs()}"
                )
                res_json = resolve_resp.json()
                assert res_json["open_reviews"] == 2

                with database.snapshot(multi_use=True) as snap:
                    # Clean poisoned inserts deleted in safe FK/interleave order + sidecar RowHead deleted.
                    assert (
                        list(
                            snap.execute_sql(
                                "SELECT TransferId FROM Transfers WHERE TransferId = @id",
                                params={"id": xfer_poison},
                                param_types={"id": param_types.UUID},
                            )
                        )
                        == []
                    )
                    assert (
                        list(
                            snap.execute_sql(
                                "SELECT HoldId FROM AccountHolds WHERE AccountId = @a AND HoldId = @h",
                                params={"a": acct_poison_clean, "h": hold_poison_clean},
                                param_types={"a": param_types.UUID, "h": param_types.UUID},
                            )
                        )
                        == []
                    )
                    assert (
                        list(
                            snap.execute_sql(
                                "SELECT AccountId FROM Accounts WHERE AccountId = @id",
                                params={"id": acct_poison_clean},
                                param_types={"id": param_types.UUID},
                            )
                        )
                        == []
                    )
                    assert (
                        list(
                            snap.execute_sql(
                                "SELECT EntryId FROM ledger.LedgerEntries WHERE EntryId = @id",
                                params={"id": entry_poison},
                                param_types={"id": param_types.UUID},
                            )
                        )
                        == []
                    )
                    assert (
                        list(
                            snap.execute_sql(
                                "SELECT Label FROM ledger.ComplianceTags "
                                "WHERE TagKey = @k AND EffectiveDate = @d AND Active = @a",
                                params={"k": tag_poison_key, "d": tag_poison_date, "a": True},
                                param_types={
                                    "k": param_types.BYTES,
                                    "d": param_types.DATE,
                                    "a": param_types.BOOL,
                                },
                            )
                        )
                        == []
                    )
                    assert (
                        list(
                            snap.execute_sql(
                                "SELECT LastStepId FROM retcon.RowHeads "
                                "WHERE TableName = 'ledger.ComplianceTags' AND RowKey = @rk",
                                params={"rk": tag_poison_rk},
                                param_types={"rk": param_types.STRING},
                            )
                        )
                        == []
                    )

                    # 3-way merge on acct_existing (I7).
                    ex_after = list(
                        snap.execute_sql(
                            "SELECT Status, Balance, RiskNote FROM Accounts WHERE AccountId = @id",
                            params={"id": acct_existing},
                            param_types={"id": param_types.UUID},
                        )
                    )
                    assert ex_after == [["ACTIVE", decimal.Decimal("1000.00"), "Verified KYC"]]

                    # Overlap on acct_overlap preserved for human review (I7).
                    ov_after = list(
                        snap.execute_sql(
                            "SELECT Status FROM Accounts WHERE AccountId = @id",
                            params={"id": acct_overlap},
                            param_types={"id": param_types.UUID},
                        )
                    )
                    assert ov_after == [["HUMAN_OVERRIDE"]]

                    # ON DELETE CASCADE protection: parent stays alive & healthy child survives (I6, I7).
                    parent_after = list(
                        snap.execute_sql(
                            "SELECT Status FROM Accounts WHERE AccountId = @id",
                            params={"id": acct_poison_with_healthy_hold},
                            param_types={"id": param_types.UUID},
                        )
                    )
                    assert parent_after == [["ACTIVE"]]
                    child_after = list(
                        snap.execute_sql(
                            "SELECT Amount, Reason FROM AccountHolds "
                            "WHERE AccountId = @a AND HoldId = @h",
                            params={
                                "a": acct_poison_with_healthy_hold,
                                "h": hold_healthy_child,
                            },
                            param_types={"a": param_types.UUID, "h": param_types.UUID},
                        )
                    )
                    assert child_after == [[decimal.Decimal("50.00"), "Valid regulatory hold"]]

                    # Verify exact OPEN ReviewItems.
                    reviews = {
                        (r[0], r[1]): (r[2], r[3])
                        for r in snap.execute_sql(
                            "SELECT TableName, RowKey, Reason, Status "
                            "FROM retcon.ReviewItems WHERE IncidentId = @id",
                            params={"id": incident_id},
                            param_types={"id": param_types.STRING},
                        )
                    }
                    assert reviews == {
                        ("Accounts", acct_overlap_rk): ("OVERLAP", "OPEN"),
                        ("Accounts", acct_poison_with_healthy_hold_rk): (
                            "REFERENTIAL_CONFLICT",
                            "OPEN",
                        ),
                    }

                    # Verify untouched counterparty, customer Actions, and LegacyAudit (I6).
                    assert list(
                        snap.execute_sql(
                            "SELECT Status, Balance FROM Accounts WHERE AccountId = @id",
                            params={"id": acct_counterparty},
                            param_types={"id": param_types.UUID},
                        )
                    ) == [["ACTIVE", decimal.Decimal("25000.00")]]
                    assert list(
                        snap.execute_sql(
                            "SELECT Description FROM Actions WHERE ActionId = @id",
                            params={"id": cust_action_id},
                            param_types={"id": param_types.STRING},
                        )
                    ) == [["Customer native action row"]]
                    assert list(
                        snap.execute_sql(
                            "SELECT Payload FROM LegacyAudit WHERE AuditId = @id",
                            params={"id": audit_id},
                            param_types={"id": param_types.INT64},
                        )
                    ) == [["Legacy audit entry"]]

                # --------------------------------------------------------------
                # Step 4: Review resolution and alert silence (no detector) (I7)
                # --------------------------------------------------------------
                resolve_review_resp = httpx.post(
                    f"{coord_url}/v1/incidents/{incident_id}/reviews",
                    json={
                        "table": "Accounts",
                        "row_key": acct_overlap_rk,
                        "choice": "keep_current",
                        "resolved_by": "test-m6-6",
                    },
                    timeout=30.0,
                )
                assert resolve_review_resp.status_code == 200, (
                    f"Resolve review failed: {resolve_review_resp.text}\n{stack.dump_logs()}"
                )
                assert resolve_review_resp.json()["incident_phase"] == "REVIEW"

                assert _query_all(
                    database,
                    "SELECT Status FROM Accounts WHERE AccountId = @id",
                    params={"id": acct_overlap},
                    param_types={"id": param_types.UUID},
                ) == [["HUMAN_OVERRIDE"]]
                assert _query_all(database, "SELECT COUNT(*) FROM retcon.Alerts") == [[0]]

                # --------------------------------------------------------------
                # Step 5: Read-only dashboard API (I6, I12)
                # --------------------------------------------------------------
                overview_resp = httpx.get(f"{coord_url}/v1/overview", timeout=20.0)
                assert overview_resp.status_code == 200, overview_resp.text
                overview = overview_resp.json()
                assert overview["open_reviews"] == 1
                assert (
                    "total_drift_events" not in overview
                    and "recent_drift" not in overview
                    and "partitions" not in overview
                )
                assert overview["quarantined_steps"] >= 1

                tables_resp = httpx.get(f"{coord_url}/v1/tables", timeout=20.0)
                assert tables_resp.status_code == 200, tables_resp.text
                dash_tables = {t["name"]: t for t in tables_resp.json()["tables"]}
                assert set(dash_tables) == {
                    "Accounts",
                    "AccountHolds",
                    "Transfers",
                    "ledger.LedgerEntries",
                    "ledger.ComplianceTags",
                }
                assert dash_tables["Accounts"]["tracking_mode"] == "INLINE"
                assert dash_tables["ledger.LedgerEntries"]["tracking_mode"] == "INLINE"
                assert dash_tables["ledger.ComplianceTags"]["tracking_mode"] == "SIDECAR"
                assert "Actions" not in dash_tables
                assert "LegacyAudit" not in dash_tables

                entry_seed_rk = encode_row_key_typed(
                    [acct_existing, format_timestamp_rfc3339_utc(entry_seed_ts), entry_seed],
                    ["UUID", "TIMESTAMP", "UUID"],
                )
                ledger_rows_resp = httpx.get(
                    f"{coord_url}/v1/tables/ledger.LedgerEntries/rows", timeout=20.0
                )
                assert ledger_rows_resp.status_code == 200, ledger_rows_resp.text
                ledger_rows = ledger_rows_resp.json()["rows"]
                assert entry_seed_rk in {r["row_key"] for r in ledger_rows}

                tags_rows_resp = httpx.get(
                    f"{coord_url}/v1/tables/ledger.ComplianceTags/rows",
                    params={"step_id": tag_healthy_step_id},
                    timeout=20.0,
                )
                assert tags_rows_resp.status_code == 200, tags_rows_resp.text
                tags_rows = tags_rows_resp.json()["rows"]
                assert len(tags_rows) == 1
                assert tags_rows[0]["row_key"] == tag_healthy_rk
                assert tags_rows[0]["retcon_step_id"] == tag_healthy_step_id

                diff_resp = httpx.get(
                    f"{coord_url}/v1/tables/Accounts/diff",
                    params={
                        "row_key": acct_existing_rk,
                        "commit_ts": format_timestamp_rfc3339_utc(root_res["commit_ts"]),
                    },
                    timeout=20.0,
                )
                assert diff_resp.status_code == 200, diff_resp.text
                diff = diff_resp.json()
                assert diff["table"] == "Accounts"
                assert diff["row_key"] == acct_existing_rk
                assert "Status" in diff["changed_columns"]
                assert diff["before"]["Status"] == "ACTIVE"
                assert diff["after"]["Status"] == "FROZEN_BAD"

                lineage_resp = httpx.get(f"{coord_url}/v1/lineage/{root_step_id}", timeout=20.0)
                assert lineage_resp.status_code == 200, lineage_resp.text
                lineage_body = lineage_resp.json()
                assert lineage_body["root_step_id"] == root_step_id
                assert root_step_id in {n["step_id"] for n in lineage_body["nodes"]}
                assert len(lineage_body["rows"]) == 8
                assert len(lineage_body["handoffs"]) == 1
        finally:
            sp_client.close()
    finally:
        if db_created:
            drop_res = subprocess.run(
                ["go", "run", "./cmd/migrate", "drop", f"--database={database_id}"],
                cwd=controlplane_dir,
                env=base_env,
                capture_output=True,
                text=True,
                timeout=180.0,
                check=False,
            )
            if drop_res.returncode != 0:
                print(
                    f"WARNING: failed to drop temporary database {database_id}: "
                    f"{drop_res.stdout}\n{drop_res.stderr}"
                )
