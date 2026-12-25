"""Real Cloud Spanner integration tests for the Retcon Python SDK (M1.1–M1.3).

Covers invariants I1, I2, I3, I10, I11, early quarantine check (D8), carried taint,
late commits after undo, agent turn chaining (M1.3), and exactly-once handoffs.
"""

from __future__ import annotations

import datetime
import uuid
from collections.abc import Iterator
from typing import Any

import pytest
from google.cloud import spanner
from google.cloud.spanner_v1 import param_types
from google.cloud.spanner_v1.types import ExecuteSqlRequest

import retcon
from retcon import (
    Client,
    HandoffConsumedError,
    QuarantinedError,
    RowSource,
    TransactionStateError,
    UnboundedQueryError,
    encode_row_key,
)
from retcon.committer import QUARANTINED_ROWS_GATE_SQL
from retcon.reader import EARLY_QUARANTINED_ROWS_BRANCH_SQL


def _uid(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


@pytest.fixture(scope="module")
def retcon_client(spanner_config: Any) -> Iterator[Client]:
    client = Client(
        spanner_config.project,
        spanner_config.instance,
        spanner_config.database,
    )
    try:
        yield client
    finally:
        client.close()


def _quarantine_step_and_rows(
    db: spanner.database.Database,
    *,
    step_id: str,
    incident_id: str,
    rows: list[tuple[str, str, datetime.datetime]],
    restored_ts: datetime.datetime | object | None = None,
) -> datetime.datetime:
    """Helper simulating coordinator quarantine/restore writes on Spanner."""
    last_txn: list[object] = [None]

    def _txn(txn: spanner.transaction.Transaction) -> None:
        last_txn[0] = txn
        txn.update(
            "AgentSteps",
            columns=["StepId", "Status", "IncidentId", "QuarantinedAt"],
            values=[[step_id, "QUARANTINED", incident_id, spanner.COMMIT_TIMESTAMP]],
        )
        if rows:
            txn.insert_or_update(
                "QuarantinedRows",
                columns=["TableName", "RowKey", "IncidentId", "PoisonTs", "RestoredTs"],
                values=[
                    [table, rk, incident_id, poison_ts, restored_ts]
                    for table, rk, poison_ts in rows
                ],
            )

    db.run_in_transaction(_txn)
    return last_txn[0].committed


@pytest.mark.integration
def test_I1_I10_atomic_lineage_and_business_writes(retcon_client: Client) -> None:
    """I1 & I10: Business writes, lineage rows, handoffs, and escrowed actions commit atomically
    with IDs/scopes/timestamps only in lineage."""
    db = retcon_client.database
    cid = _uid("cust")
    oid = _uid("ord")
    action_type_custom = _uid("refund")
    action_type_unknown = _uid("wire")
    secret_notes = "PRIVATE_NOTES_DO_NOT_COPY_TO_LINEAGE"

    # Seed an escrow policy for custom action type.
    def _seed_policy(txn: spanner.transaction.Transaction) -> None:
        txn.insert_or_update(
            "EscrowPolicies",
            columns=["ActionType", "RiskTier", "HoldSeconds"],
            values=[[action_type_custom, "MEDIUM", 120]],
        )

    db.run_in_transaction(_seed_policy)

    # Turn 1: insert Customer + Order, send handoff + two actions (custom & unknown policy).
    agent = retcon_client.agent(_uid("agent"))
    t1 = agent.turn()
    t1.insert(
        "Customers",
        {
            "CustomerId": cid,
            "Name": "Ada Lovelace",
            "Email": "ada@example.com",
            "Tier": "STANDARD",
            "Notes": secret_notes,
        },
    )
    t1.insert(
        "Orders",
        {
            "OrderId": oid,
            "CustomerId": cid,
            "AmountCents": 4200,
            "DiscountPct": 0,
            "Status": "PLACED",
        },
    )
    hid = t1.handoff("billing-agent", {"order_id": oid, "secret": secret_notes})
    aid_custom = t1.action(action_type_custom, {"order_id": oid, "cents": 4200})
    aid_unknown = t1.action(action_type_unknown, {"order_id": oid, "cents": 9999})
    res1 = t1.commit()

    # Seed an untracked row directly (bypassing SDK) so we also verify SourceStepId='untracked'.
    rogue_cid = _uid("rogue")

    def _seed_untracked(txn: spanner.transaction.Transaction) -> None:
        txn.insert(
            "Customers",
            columns=["CustomerId", "Name", "Tier"],
            values=[[rogue_cid, "DirectWrite", "STANDARD"]],
        )

    db.run_in_transaction(_seed_untracked)

    # Turn 2: read Customer + untracked Customer, update one and delete the Order.
    t2 = agent.turn()
    cust = t2.get("Customers", cid)
    assert cust is not None
    assert cust["RetconStepId"] == res1.step_id
    rogue = t2.get("Customers", rogue_cid)
    assert rogue is not None and rogue["RetconStepId"] is None
    t2.update("Customers", {"CustomerId": cid, "Tier": "GOLD"})
    t2.delete("Orders", oid)
    res2 = t2.commit()

    with db.snapshot(multi_use=True) as snap:
        step2 = list(
            snap.execute_sql(
                "SELECT Status, PrevStepId, SnapshotTs, CommitTs FROM AgentSteps WHERE StepId = @s",
                params={"s": res2.step_id},
                param_types={"s": param_types.STRING},
            )
        )
        assert len(step2) == 1
        assert step2[0][0] == "CLEAN"
        assert step2[0][1] == res1.step_id
        assert step2[0][2] == t2.snapshot_ts

        writes1 = list(
            snap.execute_sql(
                "SELECT TableName, RowKey, Op FROM RowWrites WHERE StepId = @s ORDER BY TableName",
                params={"s": res1.step_id},
                param_types={"s": param_types.STRING},
            )
        )
        assert writes1 == [
            ["Customers", encode_row_key([cid]), "INSERT"],
            ["Orders", encode_row_key([oid]), "INSERT"],
        ]

        writes2 = list(
            snap.execute_sql(
                "SELECT TableName, RowKey, Op FROM RowWrites WHERE StepId = @s ORDER BY TableName",
                params={"s": res2.step_id},
                param_types={"s": param_types.STRING},
            )
        )
        assert writes2 == [
            ["Customers", encode_row_key([cid]), "UPDATE"],
            ["Orders", encode_row_key([oid]), "DELETE"],
        ]

        deleted_order = list(
            snap.execute_sql(
                "SELECT OrderId FROM Orders WHERE OrderId = @o",
                params={"o": oid},
                param_types={"o": param_types.STRING},
            )
        )
        assert deleted_order == []

        inputs2 = list(
            snap.execute_sql(
                "SELECT SourceStepId, Kind, TableName, RowKey FROM StepInputs "
                "WHERE StepId = @s ORDER BY Kind, SourceStepId",
                params={"s": res2.step_id},
                param_types={"s": param_types.STRING},
            )
        )
        assert inputs2 == sorted(
            [
                [res1.step_id, "READ", "Customers", encode_row_key([cid])],
                ["untracked", "READ", "Customers", encode_row_key([rogue_cid])],
                [res1.step_id, "TURN", "", res2.step_id],
            ],
            key=lambda x: (x[1], x[0]),
        )

        scopes2 = list(
            snap.execute_sql(
                "SELECT TableName, Kind, TO_JSON_STRING(Filters), RowLimit FROM StepScopes "
                "WHERE StepId = @s ORDER BY ScopeSeq",
                params={"s": res2.step_id},
                param_types={"s": param_types.STRING},
            )
        )
        assert len(scopes2) == 2
        assert scopes2[0][0] == "Customers"
        assert scopes2[0][1] == "GET"
        assert all(secret_notes not in s[2] for s in scopes2)  # I10: no payload copies in lineage

        actions = {
            r[0]: (r[1], r[2], r[3])
            for r in snap.execute_sql(
                "SELECT ActionId, Status, HoldUntil, CreatedAt FROM Actions "
                "WHERE ActionId IN UNNEST(@ids)",
                params={"ids": [aid_custom, aid_unknown]},
                param_types={"ids": param_types.Array(param_types.STRING)},
            )
        }
        assert actions[aid_custom][0] == "PENDING"
        assert actions[aid_unknown][0] == "PENDING"
        # HoldUntil respects EscrowPolicies (120s) and default (900s)
        delta_custom = (actions[aid_custom][1] - actions[aid_custom][2]).total_seconds()
        delta_unknown = (actions[aid_unknown][1] - actions[aid_unknown][2]).total_seconds()
        assert 100 <= delta_custom <= 140
        assert 880 <= delta_unknown <= 920

        handoff_rows = list(
            snap.execute_sql(
                "SELECT Status, ToAgent FROM Handoffs WHERE HandoffId = @h",
                params={"h": hid},
                param_types={"h": param_types.STRING},
            )
        )
        assert handoff_rows == [["QUEUED", "billing-agent"]]


@pytest.mark.integration
def test_I3_single_snapshot_consistency_and_think_outside_txn(retcon_client: Client) -> None:
    """I3: All reads in a turn pin the first read's SnapshotTs; concurrent writes after SnapshotTs
    are invisible to later reads in the same turn; think() runs outside any transaction."""
    cid = _uid("cust")
    oid = _uid("ord")

    seed_turn = retcon_client.agent(_uid("seed")).turn()
    seed_turn.insert(
        "Customers",
        {"CustomerId": cid, "Name": "Initial", "Email": "i@example.com", "Tier": "STANDARD"},
    )
    seed_turn.commit()

    reader_turn = retcon_client.agent(_uid("reader")).turn()
    first_read = reader_turn.get("Customers", cid)
    assert first_read is not None and first_read["Name"] == "Initial"
    snap_ts = reader_turn.snapshot_ts
    assert snap_ts is not None

    # Concurrent writer commits AFTER reader_turn captured snap_ts.
    writer_turn = retcon_client.agent(_uid("writer")).turn()
    writer_turn.update("Customers", {"CustomerId": cid, "Name": "MutatedAfterSnap"})
    writer_turn.insert(
        "Orders",
        {
            "OrderId": oid,
            "CustomerId": cid,
            "AmountCents": 1000,
            "DiscountPct": 0,
            "Status": "NEW",
        },
    )
    writer_turn.commit()

    # Subsequent reads in reader_turn must still see the consistent snapshot at snap_ts.
    second_read = reader_turn.get("Customers", cid)
    assert second_read is not None and second_read["Name"] == "Initial"
    orders = reader_turn.query("Orders", where={"CustomerId": cid})
    assert orders == []
    assert reader_turn.snapshot_ts == snap_ts

    # think() runs outside any Spanner transaction (I3).
    assert reader_turn.think(lambda x: x.upper(), second_read["Name"]) == "INITIAL"

    reader_turn._in_commit = True
    try:
        with pytest.raises(TransactionStateError):
            reader_turn.think(lambda: "blocked")
    finally:
        reader_turn._in_commit = False


@pytest.mark.integration
def test_I11_aggregate_sql_gql_and_vector_search(retcon_client: Client) -> None:
    """I11 & I10: Unbounded aggregates/SQL rejected; filtered aggregate, GQL SupportGraph query,
    and COSINE_DISTANCE vector_search all capture exact row lineage and scopes."""
    c1 = _uid("cust")
    c2 = _uid("cust")
    o1 = _uid("ord")
    o2 = _uid("ord")
    m1 = _uid("mem")
    m2 = _uid("mem")

    vec_target = [1.0] + [0.0] * 767
    vec_far = [0.0, 1.0] + [0.0] * 766

    setup = retcon_client.agent(_uid("setup")).turn()
    setup.insert("Customers", {"CustomerId": c1, "Name": "Alice", "Tier": "STANDARD"})
    setup.insert("Customers", {"CustomerId": c2, "Name": "Bob", "Tier": "VIP"})
    setup.insert(
        "CustomerLinks",
        {"CustomerId": c1, "LinkedCustomerId": c2, "Relation": "HOUSEHOLD"},
    )
    setup.insert(
        "Orders",
        {"OrderId": o1, "CustomerId": c1, "AmountCents": 1500, "DiscountPct": 0, "Status": "PAID"},
    )
    setup.insert(
        "Orders",
        {"OrderId": o2, "CustomerId": c1, "AmountCents": 2500, "DiscountPct": 0, "Status": "PAID"},
    )
    setup.insert(
        "AgentMemory",
        {
            "MemoryId": m1,
            "CustomerId": c1,
            "AgentId": "mem-agent",
            "Content": "close match",
            "Embedding": vec_target,
        },
    )
    setup.insert(
        "AgentMemory",
        {
            "MemoryId": m2,
            "CustomerId": c1,
            "AgentId": "mem-agent",
            "Content": "far match",
            "Embedding": vec_far,
        },
    )
    setup_res = setup.commit()

    turn = retcon_client.agent(_uid("analyst")).turn()

    # I11: Reject unbounded aggregate and aggregate SQL.
    with pytest.raises(UnboundedQueryError):
        turn.aggregate("Orders", "COUNT")
    with pytest.raises(UnboundedQueryError):
        turn.sql(
            "SELECT COUNT(*) AS cnt FROM Orders",
            sources=[RowSource("Orders", key=["OrderId"])],
        )

    # Filtered aggregate computes locally and records every row.
    total = turn.aggregate("Orders", "SUM", column="AmountCents", where={"CustomerId": c1})
    assert total == 4000

    # GQL query over SupportGraph via turn.sql().
    gql_rows = turn.sql(
        "GRAPH SupportGraph "
        "MATCH (c:Customer {CustomerId: @cid})-[e:LinkedTo]->(linked:Customer) "
        "RETURN linked.CustomerId AS CustomerId, linked.RetconStepId AS RetconStepId",
        params={"cid": c1},
        param_types={"cid": param_types.STRING},
        sources=[RowSource("Customers", key=["CustomerId"], step="RetconStepId")],
    )
    assert len(gql_rows) == 1
    assert gql_rows[0]["CustomerId"] == c2

    # Exact KNN vector_search using COSINE_DISTANCE.
    vec_rows = turn.vector_search(
        "AgentMemory", "Embedding", vec_target, k=1, where={"CustomerId": c1}
    )
    assert len(vec_rows) == 1
    assert vec_rows[0]["MemoryId"] == m1

    res = turn.commit()

    with retcon_client.database.snapshot(multi_use=True) as snap:
        inputs = {
            (r[0], r[1], r[2])
            for r in snap.execute_sql(
                "SELECT SourceStepId, TableName, RowKey FROM StepInputs "
                "WHERE StepId = @s AND Kind = 'READ'",
                params={"s": res.step_id},
                param_types={"s": param_types.STRING},
            )
        }
        assert (setup_res.step_id, "Orders", encode_row_key([o1])) in inputs
        assert (setup_res.step_id, "Orders", encode_row_key([o2])) in inputs
        assert (setup_res.step_id, "Customers", encode_row_key([c2])) in inputs
        assert (setup_res.step_id, "AgentMemory", encode_row_key([m1])) in inputs

        scope_kinds = [
            r[0]
            for r in snap.execute_sql(
                "SELECT Kind FROM StepScopes WHERE StepId = @s ORDER BY ScopeSeq",
                params={"s": res.step_id},
                param_types={"s": param_types.STRING},
            )
        ]
        assert scope_kinds == ["AGGREGATE", "SQL", "VECTOR"]


@pytest.mark.integration
def test_I2_D8_commit_gate_and_early_read_rejection(retcon_client: Client) -> None:
    """I2 & D8: Commit fails if a read source step is quarantined before commit; subsequent reads
    fail early with QuarantinedError."""
    cid = _uid("cust")
    poison_turn = retcon_client.agent(_uid("poison")).turn()
    poison_turn.insert("Customers", {"CustomerId": cid, "Name": "Evil", "Tier": "VIP"})
    poison_res = poison_turn.commit()

    # Downstream agent reads before quarantine, then pauses in think().
    downstream = retcon_client.agent(_uid("downstream")).turn()
    row = downstream.get("Customers", cid)
    assert row is not None and row["Tier"] == "VIP"

    # Quarantine the poison step while downstream is thinking.
    _quarantine_step_and_rows(
        retcon_client.database,
        step_id=poison_res.step_id,
        incident_id=_uid("inc"),
        rows=[("Customers", encode_row_key([cid]), poison_res.commit_ts)],
    )

    # I2: Commit gate rejects downstream inside transaction; business write does not land.
    downstream.update("Customers", {"CustomerId": cid, "Notes": "acted on fake VIP"})
    with pytest.raises(QuarantinedError):
        downstream.commit()

    # D8: Fresh reader fails early on read.
    fresh_turn = retcon_client.agent(_uid("fresh")).turn()
    with pytest.raises(QuarantinedError):
        fresh_turn.get("Customers", cid)


@pytest.mark.integration
def test_I2_carried_taint_clean_partial_update_over_poison(retcon_client: Client) -> None:
    """I2: Clean partial update overwriting RetconStepId does not clear carried taint in
    QuarantinedRows for [PoisonTs, RestoredTs)."""
    cid = _uid("cust")

    # Poison step inserts fake VIP row.
    poison_turn = retcon_client.agent(_uid("poison")).turn()
    poison_turn.insert(
        "Customers",
        {"CustomerId": cid, "Name": "Mallory", "Tier": "VIP", "Notes": "original"},
    )
    poison_res = poison_turn.commit()

    # Clean blind partial update overwrites RetconStepId with a CLEAN step ID!
    clean_turn = retcon_client.agent(_uid("clean-human"), kind="HUMAN").turn()
    clean_turn.update("Customers", {"CustomerId": cid, "Notes": "verified email"})
    clean_res = clean_turn.commit()

    # Reader reads after clean partial update: row now shows RetconStepId == clean_res.step_id.
    reader_turn = retcon_client.agent(_uid("reader")).turn()
    row = reader_turn.get("Customers", cid)
    assert row is not None
    assert row["RetconStepId"] == clean_res.step_id

    # Quarantine poison step (NOT clean_res) and record QuarantinedRows with PoisonTs=poison_res.commit_ts.
    _quarantine_step_and_rows(
        retcon_client.database,
        step_id=poison_res.step_id,
        incident_id=_uid("inc"),
        rows=[("Customers", encode_row_key([cid]), poison_res.commit_ts)],
    )

    # I2: Reader must STILL be rejected at commit because SnapshotTs >= PoisonTs and RestoredTs IS NULL.
    reader_turn.update("Customers", {"CustomerId": cid, "Name": "Mallory VIP"})
    with pytest.raises(QuarantinedError):
        reader_turn.commit()


@pytest.mark.integration
def test_I2_late_commit_after_undo_vs_clean_version_readers(retcon_client: Client) -> None:
    """I2: Late commit with SnapshotTs in [PoisonTs, RestoredTs) is rejected even after undo;
    pre-poison (SnapshotTs < PoisonTs) and post-restore (SnapshotTs >= RestoredTs) readers succeed."""
    cid = _uid("cust")
    oid_pre = _uid("ord-pre")
    oid_post = _uid("ord-post")

    # 1. Clean base version V0.
    base_turn = retcon_client.agent(_uid("base")).turn()
    base_turn.insert("Customers", {"CustomerId": cid, "Name": "CleanBase", "Tier": "STANDARD"})
    base_turn.commit()

    # 2. Pre-poison clean reader captures SnapshotTs_pre < PoisonTs.
    pre_reader = retcon_client.agent(_uid("pre-reader")).turn()
    pre_row = pre_reader.get("Customers", cid)
    assert pre_row is not None and pre_row["Tier"] == "STANDARD"

    # 3. Poison step updates Tier to VIP at PoisonTs.
    poison_turn = retcon_client.agent(_uid("poison")).turn()
    poison_turn.update("Customers", {"CustomerId": cid, "Tier": "VIP"})
    poison_res = poison_turn.commit()

    # 4. Poisoned reader reads at SnapshotTs_poison >= PoisonTs, then pauses in think().
    poison_reader = retcon_client.agent(_uid("poison-reader")).turn()
    p_row = poison_reader.get("Customers", cid)
    assert p_row is not None and p_row["Tier"] == "VIP"

    # 5. Quarantine + surgical undo sets RestoredTs = PENDING_COMMIT_TIMESTAMP() and restores row.
    inc_id = _uid("inc")
    _quarantine_step_and_rows(
        retcon_client.database,
        step_id=poison_res.step_id,
        incident_id=inc_id,
        rows=[("Customers", encode_row_key([cid]), poison_res.commit_ts)],
        restored_ts=spanner.COMMIT_TIMESTAMP,
    )
    restore_turn = retcon_client.agent("retcon", kind="RETCON").turn()
    restore_turn.update("Customers", {"CustomerId": cid, "Tier": "STANDARD"})
    restore_turn.commit()

    # 6. Late commit after undo (SnapshotTs_poison < RestoredTs) -> REJECTED!
    poison_reader.insert(
        "Orders",
        {
            "OrderId": _uid("ord-bad"),
            "CustomerId": cid,
            "AmountCents": 0,
            "DiscountPct": 100,
            "Status": "FREE",
        },
    )
    with pytest.raises(QuarantinedError):
        poison_reader.commit()

    # 7. Pre-poison clean reader (SnapshotTs_pre < PoisonTs) -> ALLOWED!
    pre_reader.insert(
        "Orders",
        {
            "OrderId": oid_pre,
            "CustomerId": cid,
            "AmountCents": 2000,
            "DiscountPct": 0,
            "Status": "PLACED",
        },
    )
    pre_res = pre_reader.commit()
    assert pre_res.step_id

    # 8. Post-restore clean reader (SnapshotTs_post >= RestoredTs) -> ALLOWED!
    post_reader = retcon_client.agent(_uid("post-reader")).turn()
    post_row = post_reader.get("Customers", cid)
    assert post_row is not None and post_row["Tier"] == "STANDARD"
    post_reader.insert(
        "Orders",
        {
            "OrderId": oid_post,
            "CustomerId": cid,
            "AmountCents": 3000,
            "DiscountPct": 0,
            "Status": "PLACED",
        },
    )
    post_res = post_reader.commit()
    assert post_res.step_id


@pytest.mark.integration
def test_M1_3_agent_turn_chaining_blocks_later_turns(retcon_client: Client) -> None:
    """M1.3: Conversation turns chain PrevStepId + StepInputs(TURN); resuming via run_id continues
    the chain, and quarantining an earlier turn blocks subsequent turns."""
    agent_id = _uid("chat-agent")
    run_id = _uid("run")

    a1 = retcon_client.agent(agent_id, run_id=run_id)
    r0 = a1.turn().commit()
    r1 = a1.turn().commit()

    # Resume conversation with a fresh Agent handle.
    a2 = retcon_client.agent(agent_id, run_id=run_id)
    assert a2.last_step_id == r1.step_id
    assert a2.next_turn_seq == 2
    r2 = a2.turn().commit()

    # Verify causal chain in RetconGraph / StepInputs: r0 -> r1 -> r2.
    with retcon_client.database.snapshot() as snap:
        reached = [
            row[0]
            for row in snap.execute_sql(
                "GRAPH RetconGraph "
                "MATCH (a:Step {StepId: @root})-[e:Fed]->{1,5}(b:Step) "
                "RETURN DISTINCT b.StepId",
                params={"root": r0.step_id},
                param_types={"root": param_types.STRING},
            )
        ]
        assert set(reached) == {r1.step_id, r2.step_id}

    # Quarantine r2 -> next turn from a2 is rejected at commit (I2 + M1.3).
    _quarantine_step_and_rows(
        retcon_client.database,
        step_id=r2.step_id,
        incident_id=_uid("inc"),
        rows=[],
    )
    t3 = a2.turn()
    with pytest.raises(QuarantinedError):
        t3.commit()


@pytest.mark.integration
def test_I2_handoff_receive_and_exactly_once_consume(retcon_client: Client) -> None:
    """I2: Handoffs sent on commit are received via RECEIVE_HandoffQueue, consumed atomically
    exactly once (HandoffConsumedError on double consume), and cancelled handoffs raise QuarantinedError."""
    target_agent = _uid("worker")
    sender = retcon_client.agent(_uid("sender")).turn()
    h1_id = sender.handoff(target_agent, {"task": "process-1"})
    h2_id = sender.handoff(target_agent, {"task": "process-2"})
    sender_res = sender.commit()

    received: dict[str, retcon.Handoff] = {}
    for h in retcon_client.receive_handoffs(max_duration="3s", to_agent=target_agent):
        received[h.handoff_id] = h
        if h1_id in received and h2_id in received:
            break

    assert h1_id in received
    assert received[h1_id].step_id == sender_res.step_id
    assert received[h1_id].payload == {"task": "process-1"}

    # First consumer succeeds and acks HandoffQueue + marks Handoffs CONSUMED.
    consumer1 = retcon_client.agent(target_agent).turn(handoff=received[h1_id])
    c1_res = consumer1.commit()

    # Second consumer trying to consume the same handoff fails with HandoffConsumedError.
    consumer2 = retcon_client.agent(target_agent).turn(handoff=received[h1_id])
    with pytest.raises(HandoffConsumedError):
        consumer2.commit()

    # Verify HANDOFF edge in StepInputs and CONSUMED status.
    with retcon_client.database.snapshot() as snap:
        h_row = list(
            snap.execute_sql(
                "SELECT Status, ConsumedByStepId FROM Handoffs WHERE HandoffId = @h",
                params={"h": h1_id},
                param_types={"h": param_types.STRING},
            )
        )
        assert h_row == [["CONSUMED", c1_res.step_id]]

    # Cancel h2 and verify consumer is rejected with QuarantinedError.
    def _cancel(txn: spanner.transaction.Transaction) -> None:
        txn.update(
            "Handoffs",
            columns=["HandoffId", "Status"],
            values=[[h2_id, "CANCELLED"]],
        )
        txn.ack("HandoffQueue", key=[h2_id], ignore_not_found=True)

    retcon_client.database.run_in_transaction(_cancel)
    h2 = received.get(h2_id) or retcon.Handoff(
        handoff_id=h2_id, step_id=sender_res.step_id, to_agent=target_agent, payload={}
    )
    consumer_cancelled = retcon_client.agent(target_agent).turn(handoff=h2)
    with pytest.raises(QuarantinedError):
        consumer_cancelled.commit()


def _quarantined_rows_scan_nodes(plan_nodes: list[Any]) -> list[Any]:
    return [
        node
        for node in plan_nodes
        if node.metadata and dict(node.metadata).get("scan_target") == "QuarantinedRows"
    ]


@pytest.mark.integration
def test_I2_quarantined_rows_gate_query_plan_no_full_scan(retcon_client: Client) -> None:
    """I2: Verify via Spanner PLAN and PROFILE that both commit-gate and early-read
    QuarantinedRows queries seek by primary key (APPLY_JOIN) with no full table scan."""
    db = retcon_client.database
    now = datetime.datetime.now(datetime.UTC)
    inc_id = _uid("inc-plan")
    missing_key = encode_row_key([_uid("clean-row")])

    # Seed unrelated quarantined rows so PROFILE proves zero unrelated rows are scanned.
    def _seed(txn: spanner.transaction.Transaction) -> None:
        txn.insert(
            "QuarantinedRows",
            columns=["TableName", "RowKey", "IncidentId", "PoisonTs", "RestoredTs"],
            values=[
                ["Customers", encode_row_key([_uid(f"other-{i}")]), inc_id, now, None]
                for i in range(25)
            ],
        )

    db.run_in_transaction(_seed)

    # Sanity check: a genuine full scan IS flagged with Full scan='true' in Spanner PLAN.
    with db.snapshot() as snap:
        baseline = snap.execute_sql(
            "SELECT TableName, RowKey FROM QuarantinedRows WHERE PoisonTs <= @snapshot_ts",
            params={"snapshot_ts": now},
            param_types={"snapshot_ts": param_types.TIMESTAMP},
            query_mode=ExecuteSqlRequest.QueryMode.PLAN,
        )
        list(baseline)
        baseline_scans = _quarantined_rows_scan_nodes(baseline.stats.query_plan.plan_nodes)
        assert baseline_scans
        assert any(dict(n.metadata).get("Full scan") == "true" for n in baseline_scans)

    # 1. Commit-gate query (committer.QUARANTINED_ROWS_GATE_SQL)
    commit_params = {
        "tables": ["Customers"],
        "keys": [missing_key],
        "snapshot_ts": now,
    }
    commit_ptypes = {
        "tables": param_types.Array(param_types.STRING),
        "keys": param_types.Array(param_types.STRING),
        "snapshot_ts": param_types.TIMESTAMP,
    }
    for mode in (ExecuteSqlRequest.QueryMode.PLAN, ExecuteSqlRequest.QueryMode.PROFILE):
        with db.snapshot() as snap:
            res = snap.execute_sql(
                QUARANTINED_ROWS_GATE_SQL,
                params=commit_params,
                param_types=commit_ptypes,
                query_mode=mode,
            )
            assert list(res) == []
            plan_nodes = res.stats.query_plan.plan_nodes
            display_names = {n.display_name for n in plan_nodes}
            assert "Distributed Cross Apply" in display_names
            assert "KeyRangeAccumulator" in display_names
            scans = _quarantined_rows_scan_nodes(plan_nodes)
            assert scans
            for scan in scans:
                meta = dict(scan.metadata)
                assert meta.get("Full scan") != "true", f"Unexpected full scan in plan: {meta}"
                if mode == ExecuteSqlRequest.QueryMode.PROFILE:
                    scanned = dict(scan.execution_stats.get("scanned_rows", {}))
                    assert scanned.get("total") == "0", f"Scanned unrelated rows: {scanned}"

    # 2. Early-read combined query (reader.EARLY_QUARANTINED_ROWS_BRANCH_SQL + AgentSteps branch)
    early_sql = (
        "SELECT 'STEP' AS Kind, StepId AS Id "
        "FROM AgentSteps "
        "WHERE StepId IN UNNEST(@q_step_ids) AND Status = @q_status "
        "UNION ALL "
        f"{EARLY_QUARANTINED_ROWS_BRANCH_SQL} "
        "LIMIT 1"
    )
    early_params = {
        "q_step_ids": [_uid("clean-step")],
        "q_status": "QUARANTINED",
        "q_tables": ["Customers"],
        "q_keys": [missing_key],
        "q_snapshot_ts": now,
    }
    early_ptypes = {
        "q_step_ids": param_types.Array(param_types.STRING),
        "q_status": param_types.STRING,
        "q_tables": param_types.Array(param_types.STRING),
        "q_keys": param_types.Array(param_types.STRING),
        "q_snapshot_ts": param_types.TIMESTAMP,
    }
    for mode in (ExecuteSqlRequest.QueryMode.PLAN, ExecuteSqlRequest.QueryMode.PROFILE):
        with db.snapshot() as snap:
            res = snap.execute_sql(
                early_sql,
                params=early_params,
                param_types=early_ptypes,
                query_mode=mode,
            )
            assert list(res) == []
            plan_nodes = res.stats.query_plan.plan_nodes
            display_names = {n.display_name for n in plan_nodes}
            assert "Distributed Cross Apply" in display_names
            assert "KeyRangeAccumulator" in display_names
            scans = _quarantined_rows_scan_nodes(plan_nodes)
            assert scans
            for scan in scans:
                meta = dict(scan.metadata)
                assert meta.get("Full scan") != "true", f"Unexpected full scan in plan: {meta}"
                if mode == ExecuteSqlRequest.QueryMode.PROFILE:
                    scanned = dict(scan.execution_stats.get("scanned_rows", {}))
                    assert scanned.get("total") == "0", f"Scanned unrelated rows: {scanned}"
