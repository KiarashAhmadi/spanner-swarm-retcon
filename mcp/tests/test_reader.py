"""Offline unit tests for M1.1 SnapshotReader covering invariants I3, I10, I11, and D8."""

from __future__ import annotations

import datetime
import decimal
import uuid
from dataclasses import dataclass
from typing import Any, Self

import pytest
from google.api_core import datetime_helpers

from retcon_mcp._internal.catalog import Catalog
from retcon_mcp._internal.client import Client
from retcon_mcp._internal.errors import (
    QuarantinedError,
    TransactionStateError,
    UnboundedQueryError,
)
from retcon_mcp._internal.reader import SnapshotReader, _quote_table_name, check_sql_allowed
from retcon_mcp._internal.types import TRACKING_MODE_SIDECAR, RowSource, normalize_timestamp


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
        ("", "Entities", "EntityId", "STRING(64)", "NO", "NEVER"),
        ("", "Entities", "Label", "STRING(256)", "YES", "NEVER"),
        ("", "Entities", "AttrB", "STRING(64)", "YES", "NEVER"),
        ("", "Entities", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("", "Entities", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        ("", "Records", "RecordId", "STRING(64)", "NO", "NEVER"),
        ("", "Records", "EntityId", "STRING(64)", "YES", "NEVER"),
        ("", "Records", "Amount", "INT64", "YES", "NEVER"),
        ("", "Records", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("", "Records", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        ("", "Embeddings", "EmbeddingId", "STRING(64)", "NO", "NEVER"),
        ("", "Embeddings", "EntityId", "STRING(64)", "YES", "NEVER"),
        ("", "Embeddings", "Content", "STRING(MAX)", "YES", "NEVER"),
        ("", "Embeddings", "Embedding", "ARRAY<FLOAT32>(vector_length=>3)", "YES", "NEVER"),
        ("", "Embeddings", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("", "Embeddings", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        ("app", "Assets", "AssetId", "STRING(64)", "NO", "NEVER"),
        ("app", "Assets", "OwnerEntityId", "STRING(64)", "YES", "NEVER"),
        ("app", "Assets", "Status", "STRING(32)", "YES", "NEVER"),
        ("app", "Assets", "Value", "INT64", "YES", "NEVER"),
        ("app", "Assets", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("app", "Assets", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
    ]
    pk_rows = [
        ("", "Entities", "EntityId", 1),
        ("", "Records", "RecordId", 1),
        ("", "Embeddings", "EmbeddingId", 1),
        ("app", "Assets", "AssetId", 1),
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
        assert table == "Entities"
        return [["e1", "Ada", "NORMAL", "step-0", snap_ts]]

    def handle_sql(
        sql: str, params: dict[str, Any], read_ts: datetime.datetime | None
    ) -> tuple[list[list[Any]], list[str]]:
        if "retcon.QuarantinedRows" in sql or "retcon.AgentSteps" in sql:
            # Early quarantine check MUST be a strong read (read_timestamp is None).
            assert read_ts is None
            return [], ["Kind", "Id"]
        if "FROM `Records`" in sql:
            # Subsequent data read MUST pin the exact SnapshotTs from the first read.
            assert read_ts == snap_ts
            return [["r1", "e1", 5000, "step-1", snap_ts]], [
                "RecordId",
                "EntityId",
                "Amount",
                "RetconStepId",
                "RetconCommitTs",
            ]
        raise AssertionError(f"Unexpected SQL: {sql}")

    db._read_handler = handle_read
    db._sql_handler = handle_sql

    client = Client("p", "i", "d", spanner_database=db, catalog=catalog)
    agent = client.agent("agent-1")
    turn = agent.turn()

    entity = turn.get("Entities", "e1")
    assert entity is not None and entity["Label"] == "Ada"
    assert turn.snapshot_ts == snap_ts
    assert db.open_snapshots == 0

    records = turn.query("Records", where={"EntityId": "e1"}, limit=10)
    assert len(records) == 1
    assert db.open_snapshots == 0

    # Verify first data read was strong (read_timestamp=None) and second pinned snap_ts.
    data_calls = [c for c in db.calls if c[0] == "read" or "FROM `Records`" in str(c[2])]
    assert data_calls[0][1] is None
    assert data_calls[1][1] == snap_ts

    # Verify think() executes with zero open snapshots/transactions (I3).
    def llm_call(label: str) -> str:
        assert db.open_snapshots == 0
        return f"greet {label}"

    assert turn.think(llm_call, entity["Label"]) == "greet Ada"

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

    secret_content = "SUPER_SECRET_ENTITY_PAYLOAD_DO_NOT_COPY"
    embedding = [0.1, 0.2, 0.9]

    def handle_sql(
        sql: str, params: dict[str, Any], read_ts: datetime.datetime | None
    ) -> tuple[list[list[Any]], list[str]]:
        if "retcon.QuarantinedRows" in sql or "retcon.AgentSteps" in sql:
            return [], ["Kind", "Id"]
        if "COSINE_DISTANCE" in sql:
            return [["emb1", "e1", secret_content, embedding, "step-emb", snap_ts, 0.01]], [
                "EmbeddingId",
                "EntityId",
                "Content",
                "Embedding",
                "RetconStepId",
                "RetconCommitTs",
                "__retcon_distance",
            ]
        raise AssertionError(f"Unexpected SQL: {sql}")

    db._sql_handler = handle_sql
    reader = SnapshotReader(db, catalog)
    rows = reader.vector_search("Embeddings", "Embedding", embedding, k=3, where={"EntityId": "e1"})
    assert len(rows) == 1
    assert rows[0]["Content"] == secret_content
    assert "__retcon_distance" not in rows[0]

    # Verify ReadRecord and ScopeRecord contain only IDs/scope/timestamps, never payload or vector.
    assert len(reader.reads) == 1
    read_rec = reader.reads[0]
    assert read_rec.table == "Embeddings"
    assert read_rec.row_key == '["emb1"]'
    assert read_rec.source_step_id == "step-emb"
    assert read_rec.snapshot_ts == snap_ts
    assert secret_content not in repr(read_rec)

    assert len(reader.scopes) == 1
    scope_rec = reader.scopes[0]
    assert scope_rec.table == "Embeddings"
    assert scope_rec.kind == "VECTOR"
    assert scope_rec.filters == {"EntityId": "e1"}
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
        reader.aggregate("Records", "COUNT")
    with pytest.raises(UnboundedQueryError):
        reader.aggregate("Records", "SUM", column="Amount", where={})

    # Filtered aggregate reads rows locally and records every row in retcon.StepInputs + AGGREGATE scope.
    def handle_sql(
        sql: str, params: dict[str, Any], read_ts: datetime.datetime | None
    ) -> tuple[list[list[Any]], list[str]]:
        if "retcon.QuarantinedRows" in sql or "retcon.AgentSteps" in sql:
            return [], ["Kind", "Id"]
        if "`Amount`" in sql:
            return [
                ["r1", "step-1", 100],
                ["r2", "step-2", 250],
                ["r3", None, 150],
            ], ["RecordId", "RetconStepId", "Amount"]
        return [
            ["r1", "step-1"],
            ["r2", "step-2"],
            ["r3", None],
        ], ["RecordId", "RetconStepId"]

    db._sql_handler = handle_sql
    total = reader.aggregate("Records", "SUM", column="Amount", where={"EntityId": "e1"})
    assert total == 500
    assert [(r.row_key, r.source_step_id) for r in reader.reads] == [
        ('["r1"]', "step-1"),
        ('["r2"]', "step-2"),
        ('["r3"]', "untracked"),
    ]
    assert reader.scopes[0].kind == "AGGREGATE"
    assert reader.scopes[0].filters == {"EntityId": "e1"}
    assert reader.scopes[0].row_limit == 1000

    assert reader.aggregate("Records", "COUNT", where={"EntityId": "e1"}) == 3
    assert reader.aggregate("Records", "MIN", column="Amount", where={"EntityId": "e1"}) == 100
    assert reader.aggregate("Records", "MAX", column="Amount", where={"EntityId": "e1"}) == 250
    assert reader.aggregate(
        "Records", "AVG", column="Amount", where={"EntityId": "e1"}
    ) == pytest.approx(500 / 3)

    # Exceeding 1000-row cap raises UnboundedQueryError (I11).
    db._sql_handler = lambda sql, params, ts: (
        [[f"r{i}", "step-1", 10] for i in range(1001)],
        ["RecordId", "RetconStepId", "Amount"],
    )
    with pytest.raises(UnboundedQueryError):
        reader.aggregate("Records", "SUM", column="Amount", where={"EntityId": "e1"})


@pytest.mark.parametrize(
    "bad_sql",
    [
        "SELECT COUNT(*) FROM Records",
        "SELECT EntityId, SUM(Amount) FROM Records GROUP BY EntityId",
        "SELECT EntityId, AVG(Amount) FROM Records GROUP BY EntityId HAVING AVG(Amount) > 10",
        "SELECT MIN(Amount) FROM Records",
        "SELECT MAX(Amount) FROM Records",
        "SELECT ARRAY_AGG(RecordId) FROM Records",
        "GRAPH EntityGraph MATCH (e:Entity) RETURN COUNT(e)",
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
        "SELECT EntityId, Label, RetconStepId FROM Entities "
        "WHERE Label != 'sum(x) group by y'"
    )
    check_sql_allowed(safe_sql)

    def handle_sql(
        sql: str, params: dict[str, Any], read_ts: datetime.datetime | None
    ) -> tuple[list[list[Any]], list[str]]:
        if "retcon.QuarantinedRows" in sql or "retcon.AgentSteps" in sql:
            return [], ["Kind", "Id"]
        if "MissingStep" in sql:
            return [["e1", "Ada"]], ["EntityId", "Label"]
        return [["e1", "Ada", "step-1"]], ["EntityId", "Label", "RetconStepId"]

    db._sql_handler = handle_sql
    reader = SnapshotReader(db, catalog)

    rows = reader.sql(safe_sql, sources=[RowSource("Entities", key=["EntityId"])])
    assert rows == [{"EntityId": "e1", "Label": "Ada", "RetconStepId": "step-1"}]
    assert reader.reads[0].row_key == '["e1"]'
    assert reader.reads[0].source_step_id == "step-1"
    assert reader.scopes[0].kind == "SQL"

    # Missing step column in result must fail loudly.
    with pytest.raises(ValueError, match="missing step column"):
        reader.sql(
            "SELECT EntityId, Label FROM Entities /* MissingStep */",
            sources=[RowSource("Entities", key=["EntityId"])],
        )


def test_D8_early_quarantine_check_raises_on_read() -> None:
    """D8: Reading a quarantined row/step fails early with QuarantinedError on strong check."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    db = _FakeDatabase(snap_ts)
    catalog = _sample_catalog()

    db._read_handler = lambda t, c, k: [["e1", "Ada", "ELEVATED", "poison-step", snap_ts]]

    def handle_sql(
        sql: str, params: dict[str, Any], read_ts: datetime.datetime | None
    ) -> tuple[list[list[Any]], list[str]]:
        assert read_ts is None  # strong read
        assert "FROM retcon.AgentSteps " in sql
        assert "retcon.QuarantinedRows" in sql
        return [["STEP", "poison-step"]], ["Kind", "Id"]

    db._sql_handler = handle_sql
    reader = SnapshotReader(db, catalog)

    with pytest.raises(QuarantinedError):
        reader.get("Entities", "e1")
    # Failed read should not record lineage.
    assert reader.reads == ()
    assert reader.scopes == ()


def test_D8_early_quarantine_check_uses_retcon_handoffs() -> None:
    """D8: Early quarantine check queries retcon.Handoffs when consuming a handoff."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    db = _FakeDatabase(snap_ts)
    catalog = _sample_catalog()
    db._read_handler = lambda t, c, k: [["e1", "Ada", "NORMAL", "step-1", snap_ts]]

    def handle_sql(
        sql: str, params: dict[str, Any], read_ts: datetime.datetime | None
    ) -> tuple[list[list[Any]], list[str]]:
        assert read_ts is None
        assert "FROM retcon.Handoffs " in sql
        return [["HANDOFF", "h-cancelled"]], ["Kind", "Id"]

    db._sql_handler = handle_sql
    reader = SnapshotReader(
        db,
        catalog,
        consumed_handoff_id="h-cancelled",
        consumed_handoff_step_id="step-sender",
    )
    with pytest.raises(QuarantinedError):
        reader.get("Entities", "e1")


def test_named_schema_table_quoting_and_reads() -> None:
    """Named-schema tables pass 'app.Assets' to snap.read and quote as `app`.`Assets` in SQL."""
    assert _quote_table_name("Entities") == "`Entities`"
    assert _quote_table_name("app.Assets") == "`app`.`Assets`"
    for bad in ("", "app.", ".Assets", "a.b.c"):
        with pytest.raises(ValueError, match="Invalid canonical table name"):
            _quote_table_name(bad)

    snap_ts = normalize_timestamp(datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=datetime.UTC))
    db = _FakeDatabase(snap_ts)
    catalog = Catalog.from_rows(
        [
            ("app", "Assets", "AssetId", "STRING(64)", "NO", "NEVER"),
            ("app", "Assets", "OwnerEntityId", "STRING(64)", "YES", "NEVER"),
            ("app", "Assets", "Status", "STRING(32)", "YES", "NEVER"),
            ("app", "Assets", "Value", "INT64", "YES", "NEVER"),
            ("app", "Assets", "Vec", "ARRAY<FLOAT32>(vector_length=>2)", "YES", "NEVER"),
            ("app", "Assets", "RetconStepId", "STRING(36)", "YES", "NEVER"),
            ("app", "Assets", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        ],
        [("app", "Assets", "AssetId", 1)],
    )

    seen_data_sql: list[str] = []

    def handle_read(table: str, columns: list[str], keys: list[Any]) -> list[list[Any]]:
        assert table == "app.Assets"
        return [["a1", "e1", "ACTIVE", 10, [1.0, 0.0], "step-a", snap_ts]]

    def handle_sql(
        sql: str, params: dict[str, Any], read_ts: datetime.datetime | None
    ) -> tuple[list[list[Any]], list[str]]:
        if "retcon.QuarantinedRows" in sql or "retcon.AgentSteps" in sql:
            return [], ["Kind", "Id"]
        seen_data_sql.append(sql)
        if "COSINE_DISTANCE" in sql:
            return [["a1", "e1", "ACTIVE", 10, [1.0, 0.0], "step-a", snap_ts, 0.0]], [
                "AssetId",
                "OwnerEntityId",
                "Status",
                "Value",
                "Vec",
                "RetconStepId",
                "RetconCommitTs",
                "__retcon_distance",
            ]
        if "`Value`" in sql and "`Status`" not in sql:
            return [["a1", "step-a", 10]], ["AssetId", "RetconStepId", "Value"]
        if "/* custom */" in sql:
            return [["a1", "step-a"]], ["AssetId", "RetconStepId"]
        return [["a1", "e1", "ACTIVE", 10, [1.0, 0.0], "step-a", snap_ts]], [
            "AssetId",
            "OwnerEntityId",
            "Status",
            "Value",
            "Vec",
            "RetconStepId",
            "RetconCommitTs",
        ]

    db._read_handler = handle_read
    db._sql_handler = handle_sql
    reader = SnapshotReader(db, catalog)

    got = reader.get("app.Assets", "a1")
    assert got is not None and got["AssetId"] == "a1"
    assert len(reader.query("app.Assets", where={"OwnerEntityId": "e1"})) == 1
    assert (
        reader.aggregate("app.Assets", "SUM", column="Value", where={"OwnerEntityId": "e1"}) == 10
    )
    assert len(reader.vector_search("app.Assets", "Vec", [1.0, 0.0], k=1)) == 1
    assert (
        len(
            reader.sql(
                "SELECT AssetId, RetconStepId FROM `app`.`Assets` /* custom */",
                sources=[RowSource("app.Assets", key=["AssetId"])],
            )
        )
        == 1
    )

    assert all("FROM `app`.`Assets`" in s for s in seen_data_sql)
    assert all(r.table == "app.Assets" for r in reader.reads)
    assert all(s.table == "app.Assets" for s in reader.scopes)


def test_universal_pk_types_where_sql_and_scope_filters() -> None:
    """M6.2: where=, turn.sql(), and StepScopes.Filters normalize all 7 PK types + NUMERIC."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 12, 26, 12, 0, 0, tzinfo=datetime.UTC))
    plus2 = datetime.timezone(datetime.timedelta(hours=2))
    key_ts = datetime_helpers.DatetimeWithNanoseconds(
        2026, 12, 26, 14, 0, 0, nanosecond=123456789, tzinfo=plus2
    )
    key_uuid_str = "550e8400-e29b-41d4-a716-446655440000"
    key_date = datetime.date(2026, 12, 26)
    expected_rk = (
        f'["{key_uuid_str}","2026-12-26T12:00:00.123456789Z",'
        '"2026-12-26","3q2+7w==","false","42","k1"]'
    )

    catalog = Catalog.from_rows(
        [
            ("", "TypedItems", "KeyUuid", "UUID", "NO", "NEVER"),
            ("", "TypedItems", "KeyTs", "TIMESTAMP", "NO", "NEVER"),
            ("", "TypedItems", "KeyDate", "DATE", "NO", "NEVER"),
            ("", "TypedItems", "KeyBytes", "BYTES(16)", "NO", "NEVER"),
            ("", "TypedItems", "KeyBool", "BOOL", "NO", "NEVER"),
            ("", "TypedItems", "KeyInt", "INT64", "NO", "NEVER"),
            ("", "TypedItems", "KeyStr", "STRING(32)", "NO", "NEVER"),
            ("", "TypedItems", "Amount", "NUMERIC", "YES", "NEVER"),
            ("", "TypedItems", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ],
        [
            ("", "TypedItems", "KeyUuid", 1),
            ("", "TypedItems", "KeyTs", 2),
            ("", "TypedItems", "KeyDate", 3),
            ("", "TypedItems", "KeyBytes", 4),
            ("", "TypedItems", "KeyBool", 5),
            ("", "TypedItems", "KeyInt", 6),
            ("", "TypedItems", "KeyStr", 7),
        ],
    )
    db = _FakeDatabase(snap_ts)
    captured_params: dict[str, Any] = {}

    def handle_sql(
        sql: str, params: dict[str, Any], read_ts: datetime.datetime | None
    ) -> tuple[list[list[Any]], list[str]]:
        if "retcon.QuarantinedRows" in sql or "retcon.AgentSteps" in sql:
            return [], ["Kind", "Id"]
        if "/* typed_sql */" in sql:
            return [
                [
                    key_uuid_str.upper(),
                    key_ts,
                    key_date,
                    b"3q2+7w==",
                    False,
                    42,
                    "k1",
                    "step-sql",
                ]
            ], [
                "KeyUuid",
                "KeyTs",
                "KeyDate",
                "KeyBytes",
                "KeyBool",
                "KeyInt",
                "KeyStr",
                "RetconStepId",
            ]
        captured_params.update(params)
        return [
            [
                uuid.UUID(key_uuid_str),
                normalize_timestamp(key_ts),
                key_date,
                b"3q2+7w==",
                False,
                42,
                "k1",
                decimal.Decimal("12.34"),
                "step-q",
            ]
        ], [
            "KeyUuid",
            "KeyTs",
            "KeyDate",
            "KeyBytes",
            "KeyBool",
            "KeyInt",
            "KeyStr",
            "Amount",
            "RetconStepId",
        ]

    db._sql_handler = handle_sql
    reader = SnapshotReader(db, catalog)

    rows = reader.query(
        "TypedItems",
        where={
            "KeyUuid": key_uuid_str.upper(),
            "KeyTs": key_ts,
            "KeyDate": key_date,
            "KeyBytes": b"3q2+7w==",
            "KeyBool": False,
            "Amount": decimal.Decimal("12.34"),
        },
    )
    assert len(rows) == 1
    assert captured_params["w_0"] == key_uuid_str
    assert isinstance(captured_params["w_1"], datetime_helpers.DatetimeWithNanoseconds)
    assert captured_params["w_1"].tzinfo == datetime.UTC
    assert captured_params["w_1"].nanosecond == 123456789
    assert captured_params["w_2"] == key_date
    assert captured_params["w_3"] == b"3q2+7w=="
    assert captured_params["w_4"] is False
    assert captured_params["w_5"] == decimal.Decimal("12.34")
    assert reader.reads[0].row_key == expected_rk
    assert reader.scopes[0].filters["KeyBytes"] == "3q2+7w=="
    assert reader.scopes[0].filters["KeyTs"] == "2026-12-26T12:00:00.123456789Z"
    assert reader.scopes[0].filters["KeyDate"] == "2026-12-26"
    assert reader.scopes[0].filters["Amount"] == "12.34"

    # turn.sql() uses encode_row_key_typed (handles uppercase UUID string + base64 bytes + bool False).
    sql_rows = reader.sql(
        "SELECT KeyUuid, KeyTs, KeyDate, KeyBytes, KeyBool, KeyInt, KeyStr, RetconStepId "
        "FROM `TypedItems` /* typed_sql */",
        sources=[
            RowSource(
                "TypedItems",
                key=["KeyUuid", "KeyTs", "KeyDate", "KeyBytes", "KeyBool", "KeyInt", "KeyStr"],
            )
        ],
    )
    assert len(sql_rows) == 1
    assert reader.reads[1].row_key == expected_rk

    # Invalid raw non-base64 bytes and non-bool filter rejected.
    with pytest.raises(ValueError):
        reader.query("TypedItems", where={"KeyBytes": b"\xde\xad\xbe\xef"})
    with pytest.raises(TypeError):
        reader.query("TypedItems", where={"KeyBool": 1})


def test_M6_5_sidecar_reads_rowheads_at_snapshot_ts_and_early_quarantine() -> None:
    """M6.5 (I1, I2, I3, D8): SIDECAR reads omit RetconStepId/RetconCommitTs, batch-resolve
    LastStepId from retcon.RowHeads at the exact snapshot_ts, and support RowSource.step=None."""
    # RowSource validation: None allowed, empty string still rejected.
    assert RowSource("SidecarItems", key=["ItemId"], step=None).step is None
    with pytest.raises(ValueError, match="non-empty"):
        RowSource("SidecarItems", key=["ItemId"], step="")

    snap_ts = normalize_timestamp(datetime.datetime(2026, 12, 26, 12, 0, 0, tzinfo=datetime.UTC))
    catalog = Catalog.from_rows(
        [
            ("", "SidecarItems", "ItemId", "STRING(64)", "NO", "NEVER"),
            ("", "SidecarItems", "Title", "STRING(256)", "YES", "NEVER"),
            ("", "SidecarItems", "Tag", "STRING(64)", "YES", "NEVER"),
            ("", "SidecarItems", "Value", "INT64", "YES", "NEVER"),
            ("", "Entities", "EntityId", "STRING(64)", "NO", "NEVER"),
            ("", "Entities", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ],
        [
            ("", "SidecarItems", "ItemId", 1),
            ("", "Entities", "EntityId", 1),
        ],
        [("SidecarItems", TRACKING_MODE_SIDECAR)],
    )
    db = _FakeDatabase(snap_ts)
    row_heads: dict[str, str] = {'["s1"]': "step-s1"}
    row_head_lookups: list[tuple[datetime.datetime | None, str, list[str]]] = []
    quarantined_steps: set[str] = set()

    def handle_read(table: str, columns: list[str], keys: list[Any]) -> list[list[Any]]:
        assert table == "SidecarItems"
        assert "RetconStepId" not in columns
        assert "RetconCommitTs" not in columns
        if keys == [["s1"]]:
            return [["s1", "Alpha", "t1", 10]]
        if keys == [["s2"]]:
            return [["s2", "Beta", "t1", 20]]
        return []

    def handle_sql(
        sql: str, params: dict[str, Any], read_ts: datetime.datetime | None
    ) -> tuple[list[list[Any]], list[str]]:
        if "FROM retcon.RowHeads " in sql:
            # Must read at the exact turn snapshot_ts (NOT strong read / None)!
            assert read_ts == snap_ts
            row_head_lookups.append((read_ts, params["rh_table"], list(params["rh_keys"])))
            return [[k, row_heads[k]] for k in params["rh_keys"] if k in row_heads], [
                "RowKey",
                "LastStepId",
            ]
        if "retcon.QuarantinedRows" in sql or "retcon.AgentSteps" in sql:
            assert read_ts is None
            for sid in params.get("q_step_ids", []):
                if sid in quarantined_steps:
                    return [["STEP", sid]], ["Kind", "Id"]
            return [], ["Kind", "Id"]
        assert "RetconStepId" not in sql
        assert "RetconCommitTs" not in sql
        if "/* sidecar_sql */" in sql:
            return [["s1", "Alpha"], ["s2", "Beta"]], ["ItemId", "Title"]
        if "`Value`" in sql and "`Title`" not in sql:
            return [["s1", 10], ["s2", 20]], ["ItemId", "Value"]
        return [["s1", "Alpha", "t1", 10], ["s2", "Beta", "t1", 20]], [
            "ItemId",
            "Title",
            "Tag",
            "Value",
        ]

    db._read_handler = handle_read
    db._sql_handler = handle_sql
    reader = SnapshotReader(db, catalog)

    # get() on tracked row, untracked row (missing in RowHeads), and absent row.
    got1 = reader.get("SidecarItems", "s1")
    assert got1 == {"ItemId": "s1", "Title": "Alpha", "Tag": "t1", "Value": 10}
    assert reader.reads[0].source_step_id == "step-s1"

    got2 = reader.get("SidecarItems", "s2")
    assert got2 is not None
    assert reader.reads[1].source_step_id == "untracked"

    lookups_before_missing = len(row_head_lookups)
    assert reader.get("SidecarItems", "missing") is None
    assert len(row_head_lookups) == lookups_before_missing

    # query() and aggregate() omit RetconStepId and batch-lookup RowHeads at snap_ts.
    queried = reader.query("SidecarItems", where={"Tag": "t1"})
    assert len(queried) == 2
    assert row_head_lookups[-1] == (snap_ts, "SidecarItems", ['["s1"]', '["s2"]'])
    assert [(r.row_key, r.source_step_id) for r in reader.reads[2:4]] == [
        ('["s1"]', "step-s1"),
        ('["s2"]', "untracked"),
    ]

    assert reader.aggregate("SidecarItems", "SUM", column="Value", where={"Tag": "t1"}) == 30
    assert [(r.row_key, r.source_step_id) for r in reader.reads[4:6]] == [
        ('["s1"]', "step-s1"),
        ('["s2"]', "untracked"),
    ]

    # sql() accepts step=None AND default step="RetconStepId" when omitted from projection.
    sql_stmt = "SELECT ItemId, Title FROM `SidecarItems` /* sidecar_sql */"
    rows_none = reader.sql(sql_stmt, sources=[RowSource("SidecarItems", key=["ItemId"], step=None)])
    assert len(rows_none) == 2
    assert [(r.row_key, r.source_step_id) for r in reader.reads[6:8]] == [
        ('["s1"]', "step-s1"),
        ('["s2"]', "untracked"),
    ]
    rows_default = reader.sql(sql_stmt, sources=[RowSource("SidecarItems", key=["ItemId"])])
    assert len(rows_default) == 2
    assert [(r.row_key, r.source_step_id) for r in reader.reads[8:10]] == [
        ('["s1"]', "step-s1"),
        ('["s2"]', "untracked"),
    ]

    # Explicit unknown step alias on SIDECAR still fails loudly; INLINE still rejects step=None.
    with pytest.raises(ValueError, match="missing step column"):
        reader.sql(sql_stmt, sources=[RowSource("SidecarItems", key=["ItemId"], step="BogusStep")])
    with pytest.raises(ValueError, match="INLINE table"):
        reader.sql(
            "SELECT EntityId FROM `Entities`",
            sources=[RowSource("Entities", key=["EntityId"], step=None)],
        )

    # Early quarantine check rejects when LastStepId from RowHeads is quarantined (D8/I2).
    quarantined_steps.add("step-s1")
    reads_before = len(reader.reads)
    with pytest.raises(QuarantinedError):
        reader.get("SidecarItems", "s1")
    assert len(reader.reads) == reads_before


def test_M9_3_I11_sql_max_rows_enforcement() -> None:
    """M9.3 (I11): turn.sql(..., max_rows=...) enforces cap before snapshot/lineage mutation."""
    snap_ts = normalize_timestamp(datetime.datetime(2026, 12, 28, 12, 0, 0, tzinfo=datetime.UTC))
    catalog = _sample_catalog()
    yielded_count = 0

    class _CountingResultSet(_FakeResultSet):
        def __iter__(self):
            nonlocal yielded_count
            for row in self._rows:
                yielded_count += 1
                yield row

    class _CountingSnapshot(_FakeSnapshot):
        def execute_sql(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            param_types: dict[str, Any] | None = None,
        ) -> _FakeResultSet:
            self._db.calls.append(("sql", self.read_timestamp, sql, params, param_types))
            rows, fields = self._db.on_sql(sql, params or {}, self.read_timestamp)
            if "retcon.QuarantinedRows" in sql or "retcon.AgentSteps" in sql:
                return _FakeResultSet(rows, fields, self._db.first_read_ts)
            return _CountingResultSet(rows, fields, self._db.first_read_ts)

    class _CountingDatabase(_FakeDatabase):
        def snapshot(self, read_timestamp: datetime.datetime | None = None) -> _FakeSnapshot:
            return _CountingSnapshot(self, read_timestamp)

    db = _CountingDatabase(snap_ts)
    current_rows: list[list[Any]] = []

    def handle_sql(
        sql: str, params: dict[str, Any], read_ts: datetime.datetime | None
    ) -> tuple[list[list[Any]], list[str]]:
        if "retcon.QuarantinedRows" in sql or "retcon.AgentSteps" in sql:
            return [], ["Kind", "Id"]
        return list(current_rows), ["EntityId", "Label", "RetconStepId"]

    db._sql_handler = handle_sql
    client = Client("p", "i", "d", spanner_database=db, catalog=catalog)
    stmt = "SELECT EntityId, Label, RetconStepId FROM Entities"
    sources = [RowSource("Entities", key=["EntityId"])]

    # Invalid max_rows values raise ValueError without touching Spanner.
    turn_bad = client.agent("a-bad").turn()
    for bad in (0, -1, -100, True, False, 1.5, "10"):
        with pytest.raises(ValueError, match="max_rows must be a positive integer"):
            turn_bad.sql(stmt, sources=sources, max_rows=bad)  # type: ignore[arg-type]
    assert db.calls == []

    # Exceeding max_rows on first read raises UnboundedQueryError before capturing snapshot_ts
    # or recording reads, checked_rows, or scopes, and stops streaming at max_rows + 1.
    current_rows = [[f"e{i}", f"L{i}", "step-1"] for i in range(10)]
    turn_over = client.agent("a-over").turn()
    yielded_count = 0
    with pytest.raises(UnboundedQueryError, match="max_rows=3"):
        turn_over.sql(stmt, sources=sources, max_rows=3)
    assert yielded_count == 4
    assert turn_over.snapshot_ts is None
    assert turn_over._reader.reads == ()
    assert turn_over._reader.checked_rows == frozenset()
    assert turn_over._reader.scopes == ()
    assert db.open_snapshots == 0

    # At limit succeeds and records lineage and row_limit.
    current_rows = [[f"e{i}", f"L{i}", "step-1"] for i in range(3)]
    turn_ok = client.agent("a-ok").turn()
    rows_exact = turn_ok.sql(stmt, sources=sources, max_rows=3)
    assert len(rows_exact) == 3
    assert turn_ok.snapshot_ts == snap_ts
    assert len(turn_ok._reader.reads) == 3
    assert turn_ok._reader.scopes[0].row_limit == 3

    # Within limit succeeds.
    current_rows = [["e0", "L0", "step-1"], ["e1", "L1", "step-2"]]
    rows_under = turn_ok.sql(stmt, sources=sources, max_rows=5)
    assert len(rows_under) == 2
    assert turn_ok._reader.scopes[1].row_limit == 5
