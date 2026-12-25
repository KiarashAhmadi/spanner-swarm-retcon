"""Offline unit tests for M1.1 SnapshotReader covering invariants I3, I10, I11, and D8."""

from __future__ import annotations

import datetime
from dataclasses import dataclass
from typing import Any, Self

import pytest

from retcon.catalog import Catalog
from retcon.client import Client
from retcon.errors import QuarantinedError, TransactionStateError, UnboundedQueryError
from retcon.reader import SnapshotReader, check_sql_allowed
from retcon.types import RowSource, normalize_timestamp


@dataclass
class _FakeField:
    name: str


@dataclass
class _FakeTxnMeta:
    read_timestamp: datetime.datetime


@dataclass
class _FakeMetadata:
    transaction: _FakeTxnMeta


class _FakeResultSet:
    def __init__(
        self,
        rows: list[list[Any]],
        field_names: list[str],
        read_ts: datetime.datetime,
    ) -> None:
        self._rows = rows
        self.fields = [_FakeField(name=n) for n in field_names]
        self.metadata = _FakeMetadata(transaction=_FakeTxnMeta(read_timestamp=read_ts))

    def __iter__(self):
        return iter(self._rows)


class _FakeSnapshot:
    def __init__(self, db: _FakeDatabase, read_timestamp: datetime.datetime | None) -> None:
        self._db = db
        self.read_timestamp = read_timestamp
        self.closed = False

    def __enter__(self) -> Self:
        self._db.open_snapshots += 1
        return self

    def __exit__(self, *args: object) -> None:
        self.closed = True
        self._db.open_snapshots -= 1

    def read(self, table: str, columns: list[str], keyset: Any) -> _FakeResultSet:
        self._db.calls.append(("read", self.read_timestamp, table, columns, keyset.keys))
        rows = self._db.on_read(table, columns, keyset.keys)
        return _FakeResultSet(rows, columns, self._db.first_read_ts)

    def execute_sql(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        param_types: dict[str, Any] | None = None,
    ) -> _FakeResultSet:
        self._db.calls.append(("sql", self.read_timestamp, sql, params, param_types))
        rows, fields = self._db.on_sql(sql, params or {}, self.read_timestamp)
        return _FakeResultSet(rows, fields, self._db.first_read_ts)


class _FakeDatabase:
    def __init__(self, first_read_ts: datetime.datetime) -> None:
        self.first_read_ts = first_read_ts
        self.open_snapshots = 0
        self.calls: list[tuple[Any, ...]] = []
        self._read_handler: Any = lambda t, c, k: []
        self._sql_handler: Any = lambda s, p, ts: ([], [])

    def on_read(self, table: str, columns: list[str], keys: list[Any]) -> list[list[Any]]:
        return self._read_handler(table, columns, keys)

    def on_sql(
        self,
        sql: str,
        params: dict[str, Any],
        read_timestamp: datetime.datetime | None,
    ) -> tuple[list[list[Any]], list[str]]:
        return self._sql_handler(sql, params, read_timestamp)

    def snapshot(self, read_timestamp: datetime.datetime | None = None) -> _FakeSnapshot:
        return _FakeSnapshot(self, read_timestamp)


def _sample_catalog() -> Catalog:
    col_rows = [
        ("Customers", "CustomerId", "STRING(64)", "NO", "NEVER"),
        ("Customers", "Name", "STRING(256)", "YES", "NEVER"),
        ("Customers", "Tier", "STRING(32)", "YES", "NEVER"),
        ("Customers", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("Customers", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        ("Orders", "OrderId", "STRING(64)", "NO", "NEVER"),
        ("Orders", "CustomerId", "STRING(64)", "NO", "NEVER"),
        ("Orders", "AmountCents", "INT64", "NO", "NEVER"),
        ("Orders", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("Orders", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        ("AgentMemory", "MemoryId", "STRING(64)", "NO", "NEVER"),
        ("AgentMemory", "CustomerId", "STRING(64)", "YES", "NEVER"),
        ("AgentMemory", "Content", "STRING(MAX)", "YES", "NEVER"),
        ("AgentMemory", "Embedding", "ARRAY<FLOAT32>(vector_length=>3)", "YES", "NEVER"),
        ("AgentMemory", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("AgentMemory", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
    ]
    pk_rows = [
        ("Customers", "CustomerId", 1),
        ("Orders", "OrderId", 1),
        ("AgentMemory", "MemoryId", 1),
    ]
    return Catalog.from_rows(col_rows, pk_rows)


def test_I3_single_snapshot_and_no_open_txn_during_think() -> None:
    """I3: First read captures SnapshotTs via strong single-use read; subsequent reads pin exact
    read_timestamp; no snapshot/transaction remains open during turn.think()."""
    snap_ts = normalize_timestamp(
        datetime.datetime(2026, 6, 1, 12, 0, 0, 123456, tzinfo=datetime.UTC)
    )
    db = _FakeDatabase(snap_ts)
    catalog = _sample_catalog()

    def handle_read(table: str, columns: list[str], keys: list[Any]) -> list[list[Any]]:
        assert table == "Customers"
        return [["c1", "Ada", "STANDARD", "step-0", snap_ts]]

    def handle_sql(
        sql: str, params: dict[str, Any], read_ts: datetime.datetime | None
    ) -> tuple[list[list[Any]], list[str]]:
        if "QuarantinedRows" in sql or "AgentSteps" in sql:
            # Early quarantine check MUST be a strong read (read_timestamp is None).
            assert read_ts is None
            return [], ["Kind", "Id"]
        if "FROM `Orders`" in sql:
            # Subsequent data read MUST pin the exact SnapshotTs from the first read.
            assert read_ts == snap_ts
            return [["o1", "c1", 5000, "step-1", snap_ts]], [
                "OrderId",
                "CustomerId",
                "AmountCents",
                "RetconStepId",
                "RetconCommitTs",
            ]
        raise AssertionError(f"Unexpected SQL: {sql}")

    db._read_handler = handle_read
    db._sql_handler = handle_sql

    client = Client("p", "i", "d", spanner_database=db, catalog=catalog)
    agent = client.agent("agent-1")
    turn = agent.turn()

    cust = turn.get("Customers", "c1")
    assert cust is not None and cust["Name"] == "Ada"
    assert turn.snapshot_ts == snap_ts
    assert db.open_snapshots == 0

    orders = turn.query("Orders", where={"CustomerId": "c1"}, limit=10)
    assert len(orders) == 1
    assert db.open_snapshots == 0

    # Verify first data read was strong (read_timestamp=None) and second pinned snap_ts.
    data_calls = [c for c in db.calls if c[0] == "read" or "FROM `Orders`" in str(c[2])]
    assert data_calls[0][1] is None
    assert data_calls[1][1] == snap_ts

    # Verify think() executes with zero open snapshots/transactions (I3).
    def llm_call(name: str) -> str:
        assert db.open_snapshots == 0
        return f"greet {name}"

    assert turn.think(llm_call, cust["Name"]) == "greet Ada"

    # Verify think() raises TransactionStateError if a commit is active (I3).
    turn._in_commit = True
    try:
        with pytest.raises(TransactionStateError):
            turn.think(lambda: "should fail")
    finally:
        turn._in_commit = False


def test_I10_lineage_records_hold_ids_scopes_and_timestamps_only() -> None:
    """I10: ReadRecord and ScopeRecord never store row payloads or vector embeddings."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    db = _FakeDatabase(snap_ts)
    catalog = _sample_catalog()

    secret_content = "SUPER_SECRET_CUSTOMER_PAYLOAD_DO_NOT_COPY"
    embedding = [0.1, 0.2, 0.9]

    def handle_sql(
        sql: str, params: dict[str, Any], read_ts: datetime.datetime | None
    ) -> tuple[list[list[Any]], list[str]]:
        if "QuarantinedRows" in sql or "AgentSteps" in sql:
            return [], ["Kind", "Id"]
        if "COSINE_DISTANCE" in sql:
            return [["m1", "c1", secret_content, embedding, "step-mem", snap_ts, 0.01]], [
                "MemoryId",
                "CustomerId",
                "Content",
                "Embedding",
                "RetconStepId",
                "RetconCommitTs",
                "__retcon_distance",
            ]
        raise AssertionError(f"Unexpected SQL: {sql}")

    db._sql_handler = handle_sql
    reader = SnapshotReader(db, catalog)
    rows = reader.vector_search(
        "AgentMemory", "Embedding", embedding, k=3, where={"CustomerId": "c1"}
    )
    assert len(rows) == 1
    assert rows[0]["Content"] == secret_content
    assert "__retcon_distance" not in rows[0]

    # Verify ReadRecord and ScopeRecord contain only IDs/scope/timestamps, never payload or vector.
    assert len(reader.reads) == 1
    read_rec = reader.reads[0]
    assert read_rec.table == "AgentMemory"
    assert read_rec.row_key == '["m1"]'
    assert read_rec.source_step_id == "step-mem"
    assert read_rec.snapshot_ts == snap_ts
    assert secret_content not in repr(read_rec)

    assert len(reader.scopes) == 1
    scope_rec = reader.scopes[0]
    assert scope_rec.table == "AgentMemory"
    assert scope_rec.kind == "VECTOR"
    assert scope_rec.filters == {"CustomerId": "c1"}
    assert scope_rec.row_limit == 3
    assert secret_content not in repr(scope_rec)
    assert "0.9" not in repr(scope_rec)


def test_I11_aggregate_requires_filter_and_computes_locally() -> None:
    """I11: Unbounded aggregates are rejected; filtered aggregates read rows and record lineage."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    db = _FakeDatabase(snap_ts)
    catalog = _sample_catalog()
    reader = SnapshotReader(db, catalog)

    # Missing or empty where -> UnboundedQueryError (I11).
    with pytest.raises(UnboundedQueryError):
        reader.aggregate("Orders", "COUNT")
    with pytest.raises(UnboundedQueryError):
        reader.aggregate("Orders", "SUM", column="AmountCents", where={})

    # Filtered aggregate reads rows locally and records every row in StepInputs + AGGREGATE scope.
    def handle_sql(
        sql: str, params: dict[str, Any], read_ts: datetime.datetime | None
    ) -> tuple[list[list[Any]], list[str]]:
        if "QuarantinedRows" in sql or "AgentSteps" in sql:
            return [], ["Kind", "Id"]
        if "`AmountCents`" in sql:
            return [
                ["o1", "step-1", 100],
                ["o2", "step-2", 250],
                ["o3", None, 150],
            ], ["OrderId", "RetconStepId", "AmountCents"]
        return [
            ["o1", "step-1"],
            ["o2", "step-2"],
            ["o3", None],
        ], ["OrderId", "RetconStepId"]

    db._sql_handler = handle_sql
    total = reader.aggregate("Orders", "SUM", column="AmountCents", where={"CustomerId": "c1"})
    assert total == 500
    assert [(r.row_key, r.source_step_id) for r in reader.reads] == [
        ('["o1"]', "step-1"),
        ('["o2"]', "step-2"),
        ('["o3"]', "untracked"),
    ]
    assert reader.scopes[0].kind == "AGGREGATE"
    assert reader.scopes[0].filters == {"CustomerId": "c1"}
    assert reader.scopes[0].row_limit == 1000

    assert reader.aggregate("Orders", "COUNT", where={"CustomerId": "c1"}) == 3
    assert (
        reader.aggregate("Orders", "MIN", column="AmountCents", where={"CustomerId": "c1"}) == 100
    )
    assert (
        reader.aggregate("Orders", "MAX", column="AmountCents", where={"CustomerId": "c1"}) == 250
    )
    assert reader.aggregate(
        "Orders", "AVG", column="AmountCents", where={"CustomerId": "c1"}
    ) == pytest.approx(500 / 3)

    # Exceeding 1000-row cap raises UnboundedQueryError (I11).
    db._sql_handler = lambda sql, params, ts: (
        [[f"o{i}", "step-1", 10] for i in range(1001)],
        ["OrderId", "RetconStepId", "AmountCents"],
    )
    with pytest.raises(UnboundedQueryError):
        reader.aggregate("Orders", "SUM", column="AmountCents", where={"CustomerId": "c1"})


@pytest.mark.parametrize(
    "bad_sql",
    [
        "SELECT COUNT(*) FROM Orders",
        "SELECT CustomerId, SUM(AmountCents) FROM Orders GROUP BY CustomerId",
        "SELECT CustomerId, AVG(AmountCents) FROM Orders GROUP BY CustomerId HAVING AVG(AmountCents) > 10",
        "SELECT MIN(AmountCents) FROM Orders",
        "SELECT MAX(AmountCents) FROM Orders",
        "SELECT ARRAY_AGG(OrderId) FROM Orders",
        "GRAPH SupportGraph MATCH (c:Customers) RETURN COUNT(c)",
    ],
)
def test_I11_sql_rejects_aggregates_and_group_by(bad_sql: str) -> None:
    """I11: turn.sql() rejects aggregates, GROUP BY, and HAVING in SQL and GQL."""
    with pytest.raises(UnboundedQueryError):
        check_sql_allowed(bad_sql)


def test_I11_sql_allows_safe_queries_and_requires_row_sources() -> None:
    """I11: String literals/comments with aggregate words are allowed; keys+step must be returned."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    db = _FakeDatabase(snap_ts)
    catalog = _sample_catalog()

    safe_sql = (
        "-- count(*) in comment is fine\n"
        "SELECT CustomerId, Name, RetconStepId FROM Customers "
        "WHERE Name != 'sum(x) group by y'"
    )
    check_sql_allowed(safe_sql)

    def handle_sql(
        sql: str, params: dict[str, Any], read_ts: datetime.datetime | None
    ) -> tuple[list[list[Any]], list[str]]:
        if "QuarantinedRows" in sql or "AgentSteps" in sql:
            return [], ["Kind", "Id"]
        if "MissingStep" in sql:
            return [["c1", "Ada"]], ["CustomerId", "Name"]
        return [["c1", "Ada", "step-1"]], ["CustomerId", "Name", "RetconStepId"]

    db._sql_handler = handle_sql
    reader = SnapshotReader(db, catalog)

    rows = reader.sql(safe_sql, sources=[RowSource("Customers", key=["CustomerId"])])
    assert rows == [{"CustomerId": "c1", "Name": "Ada", "RetconStepId": "step-1"}]
    assert reader.reads[0].row_key == '["c1"]'
    assert reader.reads[0].source_step_id == "step-1"
    assert reader.scopes[0].kind == "SQL"

    # Missing step column in result must fail loudly.
    with pytest.raises(ValueError, match="missing step column"):
        reader.sql(
            "SELECT CustomerId, Name FROM Customers /* MissingStep */",
            sources=[RowSource("Customers", key=["CustomerId"])],
        )


def test_D8_early_quarantine_check_raises_on_read() -> None:
    """D8: Reading a quarantined row/step fails early with QuarantinedError on strong check."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    db = _FakeDatabase(snap_ts)
    catalog = _sample_catalog()

    db._read_handler = lambda t, c, k: [["c1", "Ada", "VIP", "poison-step", snap_ts]]

    def handle_sql(
        sql: str, params: dict[str, Any], read_ts: datetime.datetime | None
    ) -> tuple[list[list[Any]], list[str]]:
        assert read_ts is None  # strong read
        return [["STEP", "poison-step"]], ["Kind", "Id"]

    db._sql_handler = handle_sql
    reader = SnapshotReader(db, catalog)

    with pytest.raises(QuarantinedError):
        reader.get("Customers", "c1")
    # Failed read should not record lineage.
    assert reader.reads == ()
    assert reader.scopes == ()
