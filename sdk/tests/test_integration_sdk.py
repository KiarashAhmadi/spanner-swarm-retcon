"""Real Cloud Spanner integration tests for the Retcon Python SDK (M1.1–M1.3).

Covers invariants I1, I2, I3, I10, I11, early quarantine check (D8), carried taint,
late commits after undo, agent turn chaining (M1.3), and exactly-once handoffs.
"""

from __future__ import annotations

import base64
import datetime
import decimal
import json
import uuid
from collections.abc import Iterator
from typing import Any

import pytest
from google.api_core import datetime_helpers
from google.cloud import spanner
from google.cloud.spanner_v1 import param_types
from google.cloud.spanner_v1.types import ExecuteSqlRequest

import retcon
from retcon import (
    POLICY_READ_ONLY_TRACKED,
    Client,
    HandoffConsumedError,
    QuarantinedError,
    ReadOnlyTableError,
    RowSource,
    TransactionStateError,
    UnboundedQueryError,
    encode_row_key,
)
from retcon.committer import QUARANTINED_ROWS_GATE_SQL
from retcon.reader import EARLY_QUARANTINED_ROWS_BRANCH_SQL
from retcon.rowkey import encode_row_key_typed
from retcon.types import (
    GRAPH_RETCON,
    QUEUE_HANDOFF,
    TABLE_ACTIONS,
    TABLE_AGENT_STEPS,
    TABLE_ESCROW_POLICIES,
    TABLE_HANDOFFS,
    TABLE_QUARANTINED_ROWS,
    TABLE_REVIEW_ITEMS,
    TABLE_ROW_HEADS,
    TABLE_ROW_WRITES,
    TABLE_STEP_INPUTS,
    TABLE_STEP_SCOPES,
    TABLE_TABLE_POLICIES,
    TABLE_TRACKED_TABLES,
    TRACKING_MODE_INLINE,
    TRACKING_MODE_SIDECAR,
)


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
            TABLE_AGENT_STEPS,
            columns=["StepId", "Status", "IncidentId", "QuarantinedAt"],
            values=[[step_id, "QUARANTINED", incident_id, spanner.COMMIT_TIMESTAMP]],
        )
        if rows:
            txn.insert_or_update(
                TABLE_QUARANTINED_ROWS,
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
    eid = _uid("ent")
    rid = _uid("rec")
    action_type_custom = _uid("notify")
    action_type_unknown = _uid("dispatch")
    secret_notes = "PRIVATE_NOTES_DO_NOT_COPY_TO_LINEAGE"

    # Seed an escrow policy for custom action type.
    def _seed_policy(txn: spanner.transaction.Transaction) -> None:
        txn.insert_or_update(
            TABLE_ESCROW_POLICIES,
            columns=["ActionType", "RiskTier", "HoldSeconds"],
            values=[[action_type_custom, "MEDIUM", 120]],
        )

    db.run_in_transaction(_seed_policy)

    # Turn 1: insert Entity + Record, send handoff + two actions (custom & unknown policy).
    agent = retcon_client.agent(_uid("agent"))
    t1 = agent.turn()
    t1.insert(
        "Entities",
        {
            "EntityId": eid,
            "Label": "Ada Lovelace",
            "AttrA": "ada@example.com",
            "AttrB": "NORMAL",
            "Notes": secret_notes,
        },
    )
    t1.insert(
        "Records",
        {
            "RecordId": rid,
            "EntityId": eid,
            "Amount": 4200,
            "Score": 0,
            "State": "CREATED",
        },
    )
    hid = t1.handoff("worker-agent", {"record_id": rid, "secret": secret_notes})
    aid_custom = t1.action(action_type_custom, {"record_id": rid, "amount": 4200})
    aid_unknown = t1.action(action_type_unknown, {"record_id": rid, "amount": 9999})
    res1 = t1.commit()

    # Seed an untracked row directly (bypassing SDK) so we also verify SourceStepId='untracked'.
    rogue_eid = _uid("rogue")

    def _seed_untracked(txn: spanner.transaction.Transaction) -> None:
        txn.insert(
            "Entities",
            columns=["EntityId", "Label", "AttrB"],
            values=[[rogue_eid, "DirectWrite", "NORMAL"]],
        )

    db.run_in_transaction(_seed_untracked)

    # Turn 2: read Entity + untracked Entity, update one and delete the Record.
    t2 = agent.turn()
    entity = t2.get("Entities", eid)
    assert entity is not None
    assert entity["RetconStepId"] == res1.step_id
    rogue = t2.get("Entities", rogue_eid)
    assert rogue is not None and rogue["RetconStepId"] is None
    t2.update("Entities", {"EntityId": eid, "AttrB": "HIGH"})
    t2.delete("Records", rid)
    res2 = t2.commit()

    with db.snapshot(multi_use=True) as snap:
        step2 = list(
            snap.execute_sql(
                f"SELECT Status, PrevStepId, SnapshotTs, CommitTs FROM {TABLE_AGENT_STEPS} "
                "WHERE StepId = @s",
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
                f"SELECT TableName, RowKey, Op FROM {TABLE_ROW_WRITES} "
                "WHERE StepId = @s ORDER BY TableName",
                params={"s": res1.step_id},
                param_types={"s": param_types.STRING},
            )
        )
        assert writes1 == [
            ["Entities", encode_row_key([eid]), "INSERT"],
            ["Records", encode_row_key([rid]), "INSERT"],
        ]

        writes2 = list(
            snap.execute_sql(
                f"SELECT TableName, RowKey, Op FROM {TABLE_ROW_WRITES} "
                "WHERE StepId = @s ORDER BY TableName",
                params={"s": res2.step_id},
                param_types={"s": param_types.STRING},
            )
        )
        assert writes2 == [
            ["Entities", encode_row_key([eid]), "UPDATE"],
            ["Records", encode_row_key([rid]), "DELETE"],
        ]

        deleted_record = list(
            snap.execute_sql(
                "SELECT RecordId FROM Records WHERE RecordId = @r",
                params={"r": rid},
                param_types={"r": param_types.STRING},
            )
        )
        assert deleted_record == []

        inputs2 = list(
            snap.execute_sql(
                f"SELECT SourceStepId, Kind, TableName, RowKey FROM {TABLE_STEP_INPUTS} "
                "WHERE StepId = @s ORDER BY Kind, SourceStepId",
                params={"s": res2.step_id},
                param_types={"s": param_types.STRING},
            )
        )
        assert inputs2 == sorted(
            [
                [res1.step_id, "READ", "Entities", encode_row_key([eid])],
                ["untracked", "READ", "Entities", encode_row_key([rogue_eid])],
                [res1.step_id, "TURN", "", res2.step_id],
            ],
            key=lambda x: (x[1], x[0]),
        )

        scopes2 = list(
            snap.execute_sql(
                f"SELECT TableName, Kind, TO_JSON_STRING(Filters), RowLimit FROM {TABLE_STEP_SCOPES} "
                "WHERE StepId = @s ORDER BY ScopeSeq",
                params={"s": res2.step_id},
                param_types={"s": param_types.STRING},
            )
        )
        assert len(scopes2) == 2
        assert scopes2[0][0] == "Entities"
        assert scopes2[0][1] == "GET"
        assert all(secret_notes not in s[2] for s in scopes2)  # I10: no payload copies in lineage

        actions = {
            r[0]: (r[1], r[2], r[3])
            for r in snap.execute_sql(
                f"SELECT ActionId, Status, HoldUntil, CreatedAt FROM {TABLE_ACTIONS} "
                "WHERE ActionId IN UNNEST(@ids)",
                params={"ids": [aid_custom, aid_unknown]},
                param_types={"ids": param_types.Array(param_types.STRING)},
            )
        }
        assert actions[aid_custom][0] == "PENDING"
        assert actions[aid_unknown][0] == "PENDING"
        # HoldUntil respects retcon.EscrowPolicies (120s) and default (900s)
        delta_custom = (actions[aid_custom][1] - actions[aid_custom][2]).total_seconds()
        delta_unknown = (actions[aid_unknown][1] - actions[aid_unknown][2]).total_seconds()
        assert 100 <= delta_custom <= 140
        assert 880 <= delta_unknown <= 920

        handoff_rows = list(
            snap.execute_sql(
                f"SELECT Status, ToAgent FROM {TABLE_HANDOFFS} WHERE HandoffId = @h",
                params={"h": hid},
                param_types={"h": param_types.STRING},
            )
        )
        assert handoff_rows == [["QUEUED", "worker-agent"]]


@pytest.mark.integration
def test_I3_single_snapshot_consistency_and_think_outside_txn(retcon_client: Client) -> None:
    """I3: All reads in a turn pin the first read's SnapshotTs; concurrent writes after SnapshotTs
    are invisible to later reads in the same turn; think() runs outside any transaction."""
    eid = _uid("ent")
    rid = _uid("rec")

    seed_turn = retcon_client.agent(_uid("seed")).turn()
    seed_turn.insert(
        "Entities",
        {"EntityId": eid, "Label": "Initial", "AttrA": "i@example.com", "AttrB": "NORMAL"},
    )
    seed_turn.commit()

    reader_turn = retcon_client.agent(_uid("reader")).turn()
    first_read = reader_turn.get("Entities", eid)
    assert first_read is not None and first_read["Label"] == "Initial"
    snap_ts = reader_turn.snapshot_ts
    assert snap_ts is not None

    # Concurrent writer commits AFTER reader_turn captured snap_ts.
    writer_turn = retcon_client.agent(_uid("writer")).turn()
    writer_turn.update("Entities", {"EntityId": eid, "Label": "MutatedAfterSnap"})
    writer_turn.insert(
        "Records",
        {
            "RecordId": rid,
            "EntityId": eid,
            "Amount": 1000,
            "Score": 0,
            "State": "NEW",
        },
    )
    writer_turn.commit()

    # Subsequent reads in reader_turn must still see the consistent snapshot at snap_ts.
    second_read = reader_turn.get("Entities", eid)
    assert second_read is not None and second_read["Label"] == "Initial"
    records = reader_turn.query("Records", where={"EntityId": eid})
    assert records == []
    assert reader_turn.snapshot_ts == snap_ts

    # think() runs outside any Spanner transaction (I3).
    assert reader_turn.think(lambda x: x.upper(), second_read["Label"]) == "INITIAL"

    reader_turn._in_commit = True
    try:
        with pytest.raises(TransactionStateError):
            reader_turn.think(lambda: "blocked")
    finally:
        reader_turn._in_commit = False


@pytest.mark.integration
def test_I11_aggregate_sql_gql_and_vector_search(retcon_client: Client) -> None:
    """I11 & I10: Unbounded aggregates/SQL rejected; filtered aggregate, GQL EntityGraph query,
    and COSINE_DISTANCE vector_search all capture exact row lineage and scopes."""
    e1 = _uid("ent")
    e2 = _uid("ent")
    r1 = _uid("rec")
    r2 = _uid("rec")
    m1 = _uid("emb")
    m2 = _uid("emb")

    vec_target = [1.0] + [0.0] * 767
    vec_far = [0.0, 1.0] + [0.0] * 766

    setup = retcon_client.agent(_uid("setup")).turn()
    setup.insert("Entities", {"EntityId": e1, "Label": "Alice", "AttrB": "NORMAL"})
    setup.insert("Entities", {"EntityId": e2, "Label": "Bob", "AttrB": "HIGH"})
    setup.insert(
        "EntityLinks",
        {"EntityId": e1, "LinkedEntityId": e2, "Relation": "GROUP"},
    )
    setup.insert(
        "Records",
        {"RecordId": r1, "EntityId": e1, "Amount": 1500, "Score": 0, "State": "DONE"},
    )
    setup.insert(
        "Records",
        {"RecordId": r2, "EntityId": e1, "Amount": 2500, "Score": 0, "State": "DONE"},
    )
    setup.insert(
        "Embeddings",
        {
            "EmbeddingId": m1,
            "EntityId": e1,
            "OwnerId": "emb-agent",
            "Content": "close match",
            "Embedding": vec_target,
        },
    )
    setup.insert(
        "Embeddings",
        {
            "EmbeddingId": m2,
            "EntityId": e1,
            "OwnerId": "emb-agent",
            "Content": "far match",
            "Embedding": vec_far,
        },
    )
    setup_res = setup.commit()

    turn = retcon_client.agent(_uid("analyst")).turn()

    # I11: Reject unbounded aggregate and aggregate SQL.
    with pytest.raises(UnboundedQueryError):
        turn.aggregate("Records", "COUNT")
    with pytest.raises(UnboundedQueryError):
        turn.sql(
            "SELECT COUNT(*) AS cnt FROM Records",
            sources=[RowSource("Records", key=["RecordId"])],
        )

    # Filtered aggregate computes locally and records every row.
    total = turn.aggregate("Records", "SUM", column="Amount", where={"EntityId": e1})
    assert total == 4000

    # GQL query over EntityGraph via turn.sql().
    gql_rows = turn.sql(
        "GRAPH EntityGraph "
        "MATCH (e:Entity {EntityId: @eid})-[l:LinkedTo]->(linked:Entity) "
        "RETURN linked.EntityId AS EntityId, linked.RetconStepId AS RetconStepId",
        params={"eid": e1},
        param_types={"eid": param_types.STRING},
        sources=[RowSource("Entities", key=["EntityId"], step="RetconStepId")],
    )
    assert len(gql_rows) == 1
    assert gql_rows[0]["EntityId"] == e2

    # Exact KNN vector_search using COSINE_DISTANCE.
    vec_rows = turn.vector_search(
        "Embeddings", "Embedding", vec_target, k=1, where={"EntityId": e1}
    )
    assert len(vec_rows) == 1
    assert vec_rows[0]["EmbeddingId"] == m1

    res = turn.commit()

    with retcon_client.database.snapshot(multi_use=True) as snap:
        inputs = {
            (r[0], r[1], r[2])
            for r in snap.execute_sql(
                f"SELECT SourceStepId, TableName, RowKey FROM {TABLE_STEP_INPUTS} "
                "WHERE StepId = @s AND Kind = 'READ'",
                params={"s": res.step_id},
                param_types={"s": param_types.STRING},
            )
        }
        assert (setup_res.step_id, "Records", encode_row_key([r1])) in inputs
        assert (setup_res.step_id, "Records", encode_row_key([r2])) in inputs
        assert (setup_res.step_id, "Entities", encode_row_key([e2])) in inputs
        assert (setup_res.step_id, "Embeddings", encode_row_key([m1])) in inputs

        scope_kinds = [
            r[0]
            for r in snap.execute_sql(
                f"SELECT Kind FROM {TABLE_STEP_SCOPES} WHERE StepId = @s ORDER BY ScopeSeq",
                params={"s": res.step_id},
                param_types={"s": param_types.STRING},
            )
        ]
        assert scope_kinds == ["AGGREGATE", "SQL", "VECTOR"]


@pytest.mark.integration
def test_I2_D8_commit_gate_and_early_read_rejection(retcon_client: Client) -> None:
    """I2 & D8: Commit fails if a read source step is quarantined before commit; subsequent reads
    fail early with QuarantinedError."""
    eid = _uid("ent")
    poison_turn = retcon_client.agent(_uid("poison")).turn()
    poison_turn.insert("Entities", {"EntityId": eid, "Label": "Evil", "AttrB": "ELEVATED"})
    poison_res = poison_turn.commit()

    # Downstream agent reads before quarantine, then pauses in think().
    downstream = retcon_client.agent(_uid("downstream")).turn()
    row = downstream.get("Entities", eid)
    assert row is not None and row["AttrB"] == "ELEVATED"

    # Quarantine the poison step while downstream is thinking.
    _quarantine_step_and_rows(
        retcon_client.database,
        step_id=poison_res.step_id,
        incident_id=_uid("inc"),
        rows=[("Entities", encode_row_key([eid]), poison_res.commit_ts)],
    )

    # I2: Commit gate rejects downstream inside transaction; business write does not land.
    downstream.update("Entities", {"EntityId": eid, "Notes": "acted on poisoned flag"})
    with pytest.raises(QuarantinedError):
        downstream.commit()

    # D8: Fresh reader fails early on read.
    fresh_turn = retcon_client.agent(_uid("fresh")).turn()
    with pytest.raises(QuarantinedError):
        fresh_turn.get("Entities", eid)


@pytest.mark.integration
def test_I2_carried_taint_clean_partial_update_over_poison(retcon_client: Client) -> None:
    """I2: Clean partial update overwriting RetconStepId does not clear carried taint in
    retcon.QuarantinedRows for [PoisonTs, RestoredTs)."""
    eid = _uid("ent")

    # Poison step inserts fake ELEVATED row.
    poison_turn = retcon_client.agent(_uid("poison")).turn()
    poison_turn.insert(
        "Entities",
        {"EntityId": eid, "Label": "Mallory", "AttrB": "ELEVATED", "Notes": "original"},
    )
    poison_res = poison_turn.commit()

    # Clean blind partial update overwrites RetconStepId with a CLEAN step ID!
    clean_turn = retcon_client.agent(_uid("clean-human"), kind="HUMAN").turn()
    clean_turn.update("Entities", {"EntityId": eid, "Notes": "verified field"})
    clean_res = clean_turn.commit()

    # Reader reads after clean partial update: row now shows RetconStepId == clean_res.step_id.
    reader_turn = retcon_client.agent(_uid("reader")).turn()
    row = reader_turn.get("Entities", eid)
    assert row is not None
    assert row["RetconStepId"] == clean_res.step_id

    # Quarantine poison step (NOT clean_res) and record retcon.QuarantinedRows with PoisonTs=poison_res.commit_ts.
    _quarantine_step_and_rows(
        retcon_client.database,
        step_id=poison_res.step_id,
        incident_id=_uid("inc"),
        rows=[("Entities", encode_row_key([eid]), poison_res.commit_ts)],
    )

    # I2: Reader must STILL be rejected at commit because SnapshotTs >= PoisonTs and RestoredTs IS NULL.
    reader_turn.update("Entities", {"EntityId": eid, "Label": "Mallory Elevated"})
    with pytest.raises(QuarantinedError):
        reader_turn.commit()


@pytest.mark.integration
def test_I2_late_commit_after_undo_vs_clean_version_readers(retcon_client: Client) -> None:
    """I2: Late commit with SnapshotTs in [PoisonTs, RestoredTs) is rejected even after undo;
    pre-poison (SnapshotTs < PoisonTs) and post-restore (SnapshotTs >= RestoredTs) readers succeed."""
    eid = _uid("ent")
    rid_pre = _uid("rec-pre")
    rid_post = _uid("rec-post")

    # 1. Clean base version V0.
    base_turn = retcon_client.agent(_uid("base")).turn()
    base_turn.insert("Entities", {"EntityId": eid, "Label": "CleanBase", "AttrB": "NORMAL"})
    base_turn.commit()

    # 2. Pre-poison clean reader captures SnapshotTs_pre < PoisonTs.
    pre_reader = retcon_client.agent(_uid("pre-reader")).turn()
    pre_row = pre_reader.get("Entities", eid)
    assert pre_row is not None and pre_row["AttrB"] == "NORMAL"

    # 3. Poison step updates AttrB to ELEVATED at PoisonTs.
    poison_turn = retcon_client.agent(_uid("poison")).turn()
    poison_turn.update("Entities", {"EntityId": eid, "AttrB": "ELEVATED"})
    poison_res = poison_turn.commit()

    # 4. Poisoned reader reads at SnapshotTs_poison >= PoisonTs, then pauses in think().
    poison_reader = retcon_client.agent(_uid("poison-reader")).turn()
    p_row = poison_reader.get("Entities", eid)
    assert p_row is not None and p_row["AttrB"] == "ELEVATED"

    # 5. Quarantine + surgical undo sets RestoredTs = PENDING_COMMIT_TIMESTAMP() and restores row.
    inc_id = _uid("inc")
    _quarantine_step_and_rows(
        retcon_client.database,
        step_id=poison_res.step_id,
        incident_id=inc_id,
        rows=[("Entities", encode_row_key([eid]), poison_res.commit_ts)],
        restored_ts=spanner.COMMIT_TIMESTAMP,
    )
    restore_turn = retcon_client.agent("retcon", kind="RETCON").turn()
    restore_turn.update("Entities", {"EntityId": eid, "AttrB": "NORMAL"})
    restore_turn.commit()

    # 6. Late commit after undo (SnapshotTs_poison < RestoredTs) -> REJECTED!
    poison_reader.insert(
        "Records",
        {
            "RecordId": _uid("rec-bad"),
            "EntityId": eid,
            "Amount": 0,
            "Score": 100,
            "State": "REJECTED",
        },
    )
    with pytest.raises(QuarantinedError):
        poison_reader.commit()

    # 7. Pre-poison clean reader (SnapshotTs_pre < PoisonTs) -> ALLOWED!
    pre_reader.insert(
        "Records",
        {
            "RecordId": rid_pre,
            "EntityId": eid,
            "Amount": 2000,
            "Score": 0,
            "State": "CREATED",
        },
    )
    pre_res = pre_reader.commit()
    assert pre_res.step_id

    # 8. Post-restore clean reader (SnapshotTs_post >= RestoredTs) -> ALLOWED!
    post_reader = retcon_client.agent(_uid("post-reader")).turn()
    post_row = post_reader.get("Entities", eid)
    assert post_row is not None and post_row["AttrB"] == "NORMAL"
    post_reader.insert(
        "Records",
        {
            "RecordId": rid_post,
            "EntityId": eid,
            "Amount": 3000,
            "Score": 0,
            "State": "CREATED",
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

    # Verify causal chain in retcon.RetconGraph / retcon.StepInputs: r0 -> r1 -> r2.
    with retcon_client.database.snapshot() as snap:
        reached = [
            row[0]
            for row in snap.execute_sql(
                f"GRAPH {GRAPH_RETCON} "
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
    """I2: Handoffs sent on commit are received via RECEIVE_retcon_HandoffQueue, consumed atomically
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

    # First consumer succeeds and acks retcon_HandoffQueue + marks retcon.Handoffs CONSUMED.
    consumer1 = retcon_client.agent(target_agent).turn(handoff=received[h1_id])
    c1_res = consumer1.commit()

    # Second consumer trying to consume the same handoff fails with HandoffConsumedError.
    consumer2 = retcon_client.agent(target_agent).turn(handoff=received[h1_id])
    with pytest.raises(HandoffConsumedError):
        consumer2.commit()

    # Verify HANDOFF edge in retcon.StepInputs and CONSUMED status.
    with retcon_client.database.snapshot() as snap:
        h_row = list(
            snap.execute_sql(
                f"SELECT Status, ConsumedByStepId FROM {TABLE_HANDOFFS} WHERE HandoffId = @h",
                params={"h": h1_id},
                param_types={"h": param_types.STRING},
            )
        )
        assert h_row == [["CONSUMED", c1_res.step_id]]

    # Cancel h2 and verify consumer is rejected with QuarantinedError.
    def _cancel(txn: spanner.transaction.Transaction) -> None:
        txn.update(
            TABLE_HANDOFFS,
            columns=["HandoffId", "Status"],
            values=[[h2_id, "CANCELLED"]],
        )
        txn.ack(QUEUE_HANDOFF, key=[h2_id], ignore_not_found=True)

    retcon_client.database.run_in_transaction(_cancel)
    h2 = received.get(h2_id) or retcon.Handoff(
        handoff_id=h2_id, step_id=sender_res.step_id, to_agent=target_agent, payload={}
    )
    consumer_cancelled = retcon_client.agent(target_agent).turn(handoff=h2)
    with pytest.raises(QuarantinedError):
        consumer_cancelled.commit()


@pytest.mark.integration
def test_I1_I2_named_schema_table_and_catalog_exclusions(retcon_client: Client) -> None:
    """I1 & I2: Named-schema app.Assets supports read/query/aggregate/sql/commit with canonical
    names in lineage; untracked default-schema Actions/UntrackedNotes and retcon.* are excluded."""
    db = retcon_client.database
    catalog = retcon_client.refresh_catalog()

    for expected in ("Entities", "EntityLinks", "Records", "Embeddings", "app.Assets"):
        assert expected in catalog
    for excluded in (
        "Actions",
        "UntrackedNotes",
        TABLE_AGENT_STEPS,
        TABLE_ACTIONS,
        TABLE_REVIEW_ITEMS,
        TABLE_TRACKED_TABLES,
        QUEUE_HANDOFF,
        "retcon_ActionQueue",
    ):
        assert excluded not in catalog

    assets_meta = catalog.get_table("app.Assets")
    assert assets_meta.name == "app.Assets"
    assert assets_meta.schema == "app"
    assert assets_meta.raw_name == "Assets"
    assert assets_meta.tracking_mode == TRACKING_MODE_INLINE

    entities_meta = catalog.get_table("Entities")
    assert entities_meta.schema == ""
    assert entities_meta.raw_name == "Entities"
    assert entities_meta.tracking_mode == TRACKING_MODE_INLINE

    # Default-schema Actions table coexists cleanly with retcon.Actions without colliding.
    cust_action_id = _uid("cust-act")

    def _insert_untracked_action(txn: spanner.transaction.Transaction) -> None:
        txn.insert("Actions", columns=["ActionId", "Note"], values=[[cust_action_id, "customer"]])

    db.run_in_transaction(_insert_untracked_action)

    owner_id = _uid("owner")
    a1 = _uid("asset")
    a2 = _uid("asset")
    t1 = retcon_client.agent(_uid("asset-writer")).turn()
    t1.insert(
        "app.Assets",
        {"AssetId": a1, "OwnerEntityId": owner_id, "Status": "ACTIVE", "Value": 10},
    )
    t1.insert(
        "app.Assets",
        {"AssetId": a2, "OwnerEntityId": owner_id, "Status": "ACTIVE", "Value": 25},
    )
    res1 = t1.commit()

    t2 = retcon_client.agent(_uid("asset-reader")).turn()
    got = t2.get("app.Assets", a1)
    assert got is not None and got["Value"] == 10 and got["RetconStepId"] == res1.step_id
    queried = t2.query("app.Assets", where={"OwnerEntityId": owner_id}, order_by="AssetId ASC")
    assert [r["AssetId"] for r in queried] == sorted([a1, a2])
    assert (
        t2.aggregate("app.Assets", "SUM", column="Value", where={"OwnerEntityId": owner_id}) == 35
    )
    sql_rows = t2.sql(
        "SELECT AssetId, RetconStepId FROM `app`.`Assets` WHERE AssetId = @aid",
        params={"aid": a1},
        param_types={"aid": param_types.STRING},
        sources=[RowSource("app.Assets", key=["AssetId"])],
    )
    assert len(sql_rows) == 1
    t2.update("app.Assets", {"AssetId": a1, "Value": 15})
    t2.delete("app.Assets", a2)
    res2 = t2.commit()

    with db.snapshot(multi_use=True) as snap:
        writes2 = list(
            snap.execute_sql(
                f"SELECT TableName, RowKey, Op FROM {TABLE_ROW_WRITES} "
                "WHERE StepId = @s ORDER BY RowKey",
                params={"s": res2.step_id},
                param_types={"s": param_types.STRING},
            )
        )
        assert writes2 == sorted(
            [
                ["app.Assets", encode_row_key([a1]), "UPDATE"],
                ["app.Assets", encode_row_key([a2]), "DELETE"],
            ],
            key=lambda r: r[1],
        )
        inputs2 = {
            (r[0], r[1], r[2])
            for r in snap.execute_sql(
                f"SELECT SourceStepId, TableName, RowKey FROM {TABLE_STEP_INPUTS} "
                "WHERE StepId = @s AND Kind = 'READ'",
                params={"s": res2.step_id},
                param_types={"s": param_types.STRING},
            )
        }
        assert (res1.step_id, "app.Assets", encode_row_key([a1])) in inputs2
        assert (res1.step_id, "app.Assets", encode_row_key([a2])) in inputs2
        retcon_action_rows = list(
            snap.execute_sql(
                f"SELECT ActionId FROM {TABLE_ACTIONS} WHERE ActionId = @aid",
                params={"aid": cust_action_id},
                param_types={"aid": param_types.STRING},
            )
        )
        assert retcon_action_rows == []

    # Quarantining res2 blocks reads of app.Assets[a1] (D8/I2).
    _quarantine_step_and_rows(
        db,
        step_id=res2.step_id,
        incident_id=_uid("inc-asset"),
        rows=[("app.Assets", encode_row_key([a1]), res2.commit_ts)],
    )
    with pytest.raises(QuarantinedError):
        retcon_client.agent(_uid("asset-blocked")).turn().get("app.Assets", a1)


@pytest.mark.integration
def test_I1_I2_universal_pk_types_roundtrip_and_quarantine(retcon_client: Client) -> None:
    """I1 & I2 (M6.2): TypedItems (all 7 PK types + NUMERIC) and BinaryKeys round-trip through
    insert, get, query, sql, update, commit, and quarantine rejection with canonical RowKeys."""
    db = retcon_client.database
    catalog = retcon_client.refresh_catalog()
    assert "TypedItems" in catalog
    assert "BinaryKeys" in catalog

    plus2 = datetime.timezone(datetime.timedelta(hours=2))
    key_uuid = uuid.uuid4()
    key_ts_plus2 = datetime_helpers.DatetimeWithNanoseconds(
        2026, 12, 26, 14, 0, 0, nanosecond=123456789, tzinfo=plus2
    )
    key_ts_utc = datetime_helpers.DatetimeWithNanoseconds(
        2026, 12, 26, 12, 0, 0, nanosecond=123456789, tzinfo=datetime.UTC
    )
    key_date = datetime.date(2026, 12, 26)
    key_bytes = b"3q2+7w=="
    key_bool = True
    key_int = 9007199254740993
    key_str = _uid("row")
    pk_types = ["UUID", "TIMESTAMP", "DATE", "BYTES", "BOOL", "INT64", "STRING"]
    expected_rk = encode_row_key_typed(
        [
            str(key_uuid),
            "2026-12-26T12:00:00.123456789Z",
            "2026-12-26",
            "3q2+7w==",
            True,
            key_int,
            key_str,
        ],
        pk_types,
    )
    unique_bin_key = base64.b64encode(b"\xde\xad\xbe\xef" + uuid.uuid4().bytes[:12])

    # Raw non-base64 bytes are rejected before touching Spanner.
    with pytest.raises(ValueError):
        retcon_client.agent(_uid("bad-bytes")).turn().get("BinaryKeys", b"\xde\xad\xbe\xef")

    # Turn 1: insert TypedItems (using uppercase UUID + +02:00 timestamp + base64 str) & BinaryKeys.
    t1 = retcon_client.agent(_uid("typed-writer")).turn()
    t1.insert(
        "TypedItems",
        {
            "KeyUuid": str(key_uuid).upper(),
            "KeyTs": key_ts_plus2,
            "KeyDate": key_date,
            "KeyBytes": "3q2+7w==",
            "KeyBool": key_bool,
            "KeyInt": key_int,
            "KeyStr": key_str,
            "Payload": "initial",
            "Amount": decimal.Decimal("12345.6789"),
        },
    )
    t1.insert("BinaryKeys", {"KeyBytes": unique_bin_key, "Label": "bin-row"})
    res1 = t1.commit()

    # Turn 2: get, query, sql, and update using native Python values.
    composite_key = (key_uuid, key_ts_utc, key_date, key_bytes, key_bool, key_int, key_str)
    t2 = retcon_client.agent(_uid("typed-reader")).turn()
    got = t2.get("TypedItems", composite_key)
    assert got is not None
    assert got["KeyUuid"] == key_uuid
    assert got["KeyTs"].tzinfo == datetime.UTC and got["KeyTs"].nanosecond == 123456789
    assert got["KeyDate"] == key_date
    assert got["KeyBytes"] == key_bytes  # base64 bytes, NOT double-encoded
    assert got["KeyBool"] is True
    assert got["KeyInt"] == key_int
    assert got["KeyStr"] == key_str
    assert got["Payload"] == "initial"
    assert got["Amount"] == decimal.Decimal("12345.6789")
    assert got["RetconStepId"] == res1.step_id

    # BinaryKeys single-column BYTES lookup works with both base64 bytes and base64 str.
    got_bin = t2.get("BinaryKeys", unique_bin_key)
    assert got_bin is not None and got_bin["KeyBytes"] == unique_bin_key
    got_bin_str = t2.get("BinaryKeys", unique_bin_key.decode("ascii"))
    assert got_bin_str is not None and got_bin_str["Label"] == "bin-row"

    queried = t2.query(
        "TypedItems",
        where={
            "KeyUuid": str(key_uuid).upper(),
            "KeyTs": key_ts_plus2,
            "KeyDate": key_date,
            "KeyBytes": key_bytes,
            "KeyBool": True,
            "KeyInt": key_int,
            "KeyStr": key_str,
        },
    )
    assert len(queried) == 1

    sql_rows = t2.sql(
        "SELECT KeyUuid, KeyTs, KeyDate, KeyBytes, KeyBool, KeyInt, KeyStr, RetconStepId "
        "FROM TypedItems WHERE KeyUuid = @u",
        params={"u": key_uuid},
        param_types={"u": param_types.UUID},
        sources=[
            RowSource(
                "TypedItems",
                key=["KeyUuid", "KeyTs", "KeyDate", "KeyBytes", "KeyBool", "KeyInt", "KeyStr"],
            )
        ],
    )
    assert len(sql_rows) == 1

    t2.update(
        "TypedItems",
        {
            "KeyUuid": key_uuid,
            "KeyTs": key_ts_utc,
            "KeyDate": key_date,
            "KeyBytes": key_bytes,
            "KeyBool": key_bool,
            "KeyInt": key_int,
            "KeyStr": key_str,
            "Payload": "updated",
            "Amount": decimal.Decimal("-0.05"),
        },
    )
    res2 = t2.commit()

    with db.snapshot(multi_use=True) as snap:
        rw1 = list(
            snap.execute_sql(
                f"SELECT TableName, RowKey, Op FROM {TABLE_ROW_WRITES} "
                "WHERE StepId = @s AND TableName = 'TypedItems'",
                params={"s": res1.step_id},
                param_types={"s": param_types.STRING},
            )
        )
        assert rw1 == [["TypedItems", expected_rk, "INSERT"]]

        # get, query, and sql all produced the exact same deduplicated RowKey in retcon.StepInputs.
        reads2 = list(
            snap.execute_sql(
                f"SELECT SourceStepId, RowKey FROM {TABLE_STEP_INPUTS} "
                "WHERE StepId = @s AND Kind = 'READ' AND TableName = 'TypedItems'",
                params={"s": res2.step_id},
                param_types={"s": param_types.STRING},
            )
        )
        assert reads2 == [[res1.step_id, expected_rk]]

        scopes2 = list(
            snap.execute_sql(
                f"SELECT TO_JSON_STRING(Filters) FROM {TABLE_STEP_SCOPES} "
                "WHERE StepId = @s AND TableName = 'TypedItems' AND Kind = 'GET' "
                "ORDER BY ScopeSeq LIMIT 1",
                params={"s": res2.step_id},
                param_types={"s": param_types.STRING},
            )
        )
        assert len(scopes2) == 1
        get_filters = json.loads(scopes2[0][0])
        assert get_filters["KeyBytes"] == "3q2+7w=="
        assert get_filters["KeyTs"] == "2026-12-26T12:00:00.123456789Z"

        updated_row = list(
            snap.execute_sql(
                "SELECT Payload, Amount FROM TypedItems WHERE KeyUuid = @u",
                params={"u": key_uuid},
                param_types={"u": param_types.UUID},
            )
        )
        assert updated_row == [["updated", decimal.Decimal("-0.05")]]

    # Quarantine res2 and verify early read rejection with composite 7-type key (I2/D8).
    _quarantine_step_and_rows(
        db,
        step_id=res2.step_id,
        incident_id=_uid("inc-typed"),
        rows=[("TypedItems", expected_rk, res2.commit_ts)],
    )
    with pytest.raises(QuarantinedError):
        retcon_client.agent(_uid("typed-blocked")).turn().get("TypedItems", composite_key)


@pytest.mark.integration
def test_I1_I2_I10_sidecar_zero_touch_table(retcon_client: Client) -> None:
    """I1, I2 & I10 (M6.5): SidecarItems has zero tracking columns; writes atomically upsert/delete
    retcon.RowHeads, reads resolve LastStepId at snapshot_ts, and quarantining blocks reads/commits."""
    db = retcon_client.database

    def _register_sidecar(txn: spanner.transaction.Transaction) -> None:
        txn.insert_or_update(
            TABLE_TRACKED_TABLES,
            columns=["TableName", "TrackingMode", "AttachedAt"],
            values=[["SidecarItems", TRACKING_MODE_SIDECAR, spanner.COMMIT_TIMESTAMP]],
        )

    db.run_in_transaction(_register_sidecar)
    catalog = retcon_client.refresh_catalog()
    assert "SidecarItems" in catalog
    assert catalog.get_table("SidecarItems").tracking_mode == TRACKING_MODE_SIDECAR

    # Confirm zero Retcon tracking columns exist in INFORMATION_SCHEMA on SidecarItems.
    with db.snapshot() as snap:
        col_names = {
            r[0]
            for r in snap.execute_sql(
                "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA = '' AND TABLE_NAME = 'SidecarItems'"
            )
        }
    assert "RetconStepId" not in col_names
    assert "RetconCommitTs" not in col_names

    tag = _uid("stag")
    s1 = _uid("sc")
    s2 = _uid("sc")
    s_rogue = _uid("sc-rogue")
    secret_title = "SECRET_SIDECAR_PAYLOAD_DO_NOT_COPY"

    # Turn 1: insert s1 and s2 -> verify retcon.RowHeads populated atomically.
    t1 = retcon_client.agent(_uid("sc-writer")).turn()
    t1.insert("SidecarItems", {"ItemId": s1, "Title": secret_title, "Tag": tag, "Value": 10})
    t1.insert("SidecarItems", {"ItemId": s2, "Title": "Second", "Tag": tag, "Value": 25})
    res1 = t1.commit()

    # Direct untracked insert bypassing SDK (no retcon.RowHeads row) -> 'untracked' attribution.
    def _seed_rogue(txn: spanner.transaction.Transaction) -> None:
        txn.insert(
            "SidecarItems",
            columns=["ItemId", "Title", "Tag", "Value"],
            values=[[s_rogue, "Direct", tag, 5]],
        )

    db.run_in_transaction(_seed_rogue)

    # Turn 2: get, query, aggregate, sql(step=None), update s1, delete s2.
    t2 = retcon_client.agent(_uid("sc-reader")).turn()
    got1 = t2.get("SidecarItems", s1)
    assert got1 == {"ItemId": s1, "Title": secret_title, "Tag": tag, "Value": 10}
    got_rogue = t2.get("SidecarItems", s_rogue)
    assert got_rogue == {"ItemId": s_rogue, "Title": "Direct", "Tag": tag, "Value": 5}

    queried = t2.query("SidecarItems", where={"Tag": tag}, order_by="ItemId ASC")
    assert {r["ItemId"] for r in queried} == {s1, s2, s_rogue}
    assert t2.aggregate("SidecarItems", "SUM", column="Value", where={"Tag": tag}) == 40

    sql_rows = t2.sql(
        "SELECT ItemId, Title FROM SidecarItems WHERE Tag = @tag ORDER BY ItemId",
        params={"tag": tag},
        param_types={"tag": param_types.STRING},
        sources=[RowSource("SidecarItems", key=["ItemId"], step=None)],
    )
    assert len(sql_rows) == 3

    # Default RowSource.step (RetconStepId) also resolves via RowHeads when omitted from SELECT.
    sql_default_rows = t2.sql(
        "SELECT ItemId FROM SidecarItems WHERE ItemId = @id",
        params={"id": s1},
        param_types={"id": param_types.STRING},
        sources=[RowSource("SidecarItems", key=["ItemId"])],
    )
    assert sql_default_rows == [{"ItemId": s1}]

    t2.update("SidecarItems", {"ItemId": s1, "Value": 99})
    t2.delete("SidecarItems", s2)
    res2 = t2.commit()

    with db.snapshot(multi_use=True) as snap:
        reads2 = {
            (r[0], r[1])
            for r in snap.execute_sql(
                f"SELECT SourceStepId, RowKey FROM {TABLE_STEP_INPUTS} "
                "WHERE StepId = @s AND Kind = 'READ' AND TableName = 'SidecarItems'",
                params={"s": res2.step_id},
                param_types={"s": param_types.STRING},
            )
        }
        assert reads2 == {
            (res1.step_id, encode_row_key([s1])),
            (res1.step_id, encode_row_key([s2])),
            ("untracked", encode_row_key([s_rogue])),
        }

        scopes2 = [
            r[0]
            for r in snap.execute_sql(
                f"SELECT TO_JSON_STRING(Filters) FROM {TABLE_STEP_SCOPES} WHERE StepId = @s",
                params={"s": res2.step_id},
                param_types={"s": param_types.STRING},
            )
        ]
        assert all(secret_title not in f for f in scopes2)  # I10: no payload copies

        heads = {
            r[0]: r[1]
            for r in snap.execute_sql(
                f"SELECT RowKey, LastStepId FROM {TABLE_ROW_HEADS} "
                "WHERE TableName = 'SidecarItems' AND RowKey IN UNNEST(@ks)",
                params={"ks": [encode_row_key([s1]), encode_row_key([s2])]},
                param_types={"ks": param_types.Array(param_types.STRING)},
            )
        }
        assert heads == {encode_row_key([s1]): res2.step_id}

    # Mid-thought read before quarantine; quarantine res2 ONLY (rows=[]) to verify RowHeads path.
    mid_turn = retcon_client.agent(_uid("sc-mid")).turn()
    mid_row = mid_turn.get("SidecarItems", s1)
    assert mid_row is not None and mid_row["Value"] == 99

    _quarantine_step_and_rows(
        db,
        step_id=res2.step_id,
        incident_id=_uid("inc-sc"),
        rows=[],
    )

    mid_turn.update("SidecarItems", {"ItemId": s1, "Value": 777})
    with pytest.raises(QuarantinedError):
        mid_turn.commit()

    # Fresh read fails early via RowHeads -> retcon.AgentSteps check (D8/I2).
    with pytest.raises(QuarantinedError):
        retcon_client.agent(_uid("sc-blocked")).turn().get("SidecarItems", s1)

    # Confirm rejected update never mutated SidecarItems or retcon.RowHeads.
    with db.snapshot(multi_use=True) as snap:
        val_rows = list(
            snap.execute_sql(
                "SELECT Value FROM SidecarItems WHERE ItemId = @id",
                params={"id": s1},
                param_types={"id": param_types.STRING},
            )
        )
        head_rows = list(
            snap.execute_sql(
                f"SELECT LastStepId FROM {TABLE_ROW_HEADS} "
                "WHERE TableName = 'SidecarItems' AND RowKey = @rk",
                params={"rk": encode_row_key([s1])},
                param_types={"rk": param_types.STRING},
            )
        )
    assert val_rows == [[99]]
    assert head_rows == [[res2.step_id]]


def _quarantined_rows_scan_nodes(plan_nodes: list[Any]) -> list[Any]:
    return [
        node
        for node in plan_nodes
        if node.metadata and dict(node.metadata).get("scan_target") == TABLE_QUARANTINED_ROWS
    ]


@pytest.mark.integration
def test_I2_quarantined_rows_gate_query_plan_no_full_scan(retcon_client: Client) -> None:
    """I2: Verify via Spanner PLAN and PROFILE that both commit-gate and early-read
    retcon.QuarantinedRows queries seek by primary key (APPLY_JOIN) with no full table scan."""
    db = retcon_client.database
    now = datetime.datetime.now(datetime.UTC)
    inc_id = _uid("inc-plan")
    missing_key = encode_row_key([_uid("clean-row")])

    # Seed unrelated quarantined rows so PROFILE proves zero unrelated rows are scanned.
    def _seed(txn: spanner.transaction.Transaction) -> None:
        txn.insert(
            TABLE_QUARANTINED_ROWS,
            columns=["TableName", "RowKey", "IncidentId", "PoisonTs", "RestoredTs"],
            values=[
                ["Entities", encode_row_key([_uid(f"other-{i}")]), inc_id, now, None]
                for i in range(25)
            ],
        )

    db.run_in_transaction(_seed)

    # Sanity check: a genuine full scan IS flagged with Full scan='true' in Spanner PLAN.
    with db.snapshot() as snap:
        baseline = snap.execute_sql(
            f"SELECT TableName, RowKey FROM {TABLE_QUARANTINED_ROWS} "
            "WHERE PoisonTs <= @snapshot_ts",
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
        "tables": ["Entities"],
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

    # 2. Early-read combined query (reader.EARLY_QUARANTINED_ROWS_BRANCH_SQL + retcon.AgentSteps)
    early_sql = (
        "SELECT 'STEP' AS Kind, StepId AS Id "
        f"FROM {TABLE_AGENT_STEPS} "
        "WHERE StepId IN UNNEST(@q_step_ids) AND Status = @q_status "
        "UNION ALL "
        f"{EARLY_QUARANTINED_ROWS_BRANCH_SQL} "
        "LIMIT 1"
    )
    early_params = {
        "q_step_ids": [_uid("clean-step")],
        "q_status": "QUARANTINED",
        "q_tables": ["Entities"],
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


@pytest.mark.integration
def test_M7_1_I6_read_only_tracked_sdk_write_rejection(retcon_client: Client) -> None:
    """M7.1 / I6: READ_ONLY_TRACKED tables allow reads with lineage but reject insert/update/delete
    both from cached catalog and via in-transaction retcon.TablePolicies re-check."""
    db = retcon_client.database
    asset_id = _uid("ro-asset")

    # Seed one readable row in app.Assets before marking it READ_ONLY_TRACKED.
    seed_turn = retcon_client.agent(_uid("seed-ro")).turn()
    seed_turn.insert(
        "app.Assets",
        {"AssetId": asset_id, "OwnerEntityId": _uid("owner"), "Status": "ACTIVE", "Value": 10},
    )
    seed_turn.commit()

    # Keep a stale client whose cached catalog still thinks app.Assets is MVCC_RESTORE.
    stale_client = Client(
        retcon_client.project,
        retcon_client.instance_id,
        retcon_client.database_id,
        spanner_database=db,
        catalog=retcon_client.catalog,
    )

    with db.batch() as batch:
        batch.insert_or_update(
            TABLE_TABLE_POLICIES,
            columns=("TableName", "Policy", "UpdatedAt"),
            values=[("app.Assets", POLICY_READ_ONLY_TRACKED, spanner.COMMIT_TIMESTAMP)],
        )

    try:
        # 1. Refreshed catalog sees READ_ONLY_TRACKED: reads still work, writes raise immediately.
        retcon_client.refresh_catalog()
        assert retcon_client.catalog.get_table("app.Assets").policy == POLICY_READ_ONLY_TRACKED

        ro_turn = retcon_client.agent(_uid("ro-reader")).turn()
        got = ro_turn.get("app.Assets", asset_id)
        assert got is not None and got["Value"] == 10

        with pytest.raises(ReadOnlyTableError):
            ro_turn.insert(
                "app.Assets",
                {"AssetId": _uid("ro-new"), "OwnerEntityId": "o", "Status": "X", "Value": 1},
            )
        with pytest.raises(ReadOnlyTableError):
            ro_turn.update("app.Assets", {"AssetId": asset_id, "Value": 99})
        with pytest.raises(ReadOnlyTableError):
            ro_turn.delete("app.Assets", asset_id)

        # Read-only turn still commits cleanly with read lineage.
        ro_res = ro_turn.commit()
        assert ro_res.step_id

        # 2. Stale catalog stages a write, but committer re-reads TablePolicies inside txn and rejects!
        stale_turn = stale_client.agent(_uid("stale-writer")).turn()
        stale_turn.update("app.Assets", {"AssetId": asset_id, "Value": 777})
        with pytest.raises(ReadOnlyTableError):
            stale_turn.commit()

        # Verify row value was never mutated.
        check_turn = retcon_client.agent(_uid("verify-ro")).turn()
        after = check_turn.get("app.Assets", asset_id)
        assert after is not None and after["Value"] == 10
    finally:
        with db.batch() as batch:
            batch.delete(TABLE_TABLE_POLICIES, spanner.KeySet(keys=[["app.Assets"]]))
        retcon_client.refresh_catalog()
