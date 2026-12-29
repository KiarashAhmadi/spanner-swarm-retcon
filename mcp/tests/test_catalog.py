"""Offline unit tests for dynamic INFORMATION_SCHEMA catalog discovery (docs/contracts.md §2)."""

from __future__ import annotations

from typing import Any, Self

import pytest
from google.cloud.spanner_v1 import param_types

from retcon_mcp._internal.catalog import (
    _COLUMN_OPTIONS_SQL,
    _COLUMNS_SQL,
    _PK_SQL,
    _TABLE_POLICIES_SQL,
    _TRACKED_TABLES_SQL,
    Catalog,
    ColumnSchema,
    TableSchema,
    canonical_table_name,
    spanner_base_type,
    spanner_param_type,
)
from retcon_mcp._internal.types import (
    POLICY_APPEND_REVERSAL,
    POLICY_MVCC_RESTORE,
    POLICY_READ_ONLY_TRACKED,
    TRACKING_MODE_INLINE,
    TRACKING_MODE_SIDECAR,
)


def test_catalog_discovers_only_business_tables_and_skips_generated_cols() -> None:
    col_rows = [
        # System schemas -> always excluded, even if carrying RetconStepId
        ("retcon", "AgentSteps", "StepId", "STRING(36)", "NO", "NEVER"),
        ("retcon", "AgentSteps", "Status", "STRING(16)", "NO", "NEVER"),
        ("retcon", "Actions", "ActionId", "STRING(36)", "NO", "NEVER"),
        ("retcon", "Actions", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("INFORMATION_SCHEMA", "TABLES", "TABLE_NAME", "STRING(MAX)", "NO", "NEVER"),
        ("SPANNER_SYS", "LOCK_STATS_TOTAL", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        # Untracked default-schema tables (no RetconStepId, not in retcon.TrackedTables) -> excluded
        ("", "Actions", "ActionId", "STRING(64)", "NO", "NEVER"),
        ("", "Actions", "Note", "STRING(128)", "YES", "NEVER"),
        ("", "UntrackedNotes", "NoteId", "STRING(64)", "NO", "NEVER"),
        ("", "UntrackedNotes", "Body", "STRING(MAX)", "YES", "NEVER"),
        # Inline business table with generated column
        ("", "Entities", "EntityId", "STRING(64)", "NO", "NEVER"),
        ("", "Entities", "Label", "STRING(256)", "YES", "NEVER"),
        ("", "Entities", "LabelLower", "STRING(256)", "YES", "ALWAYS"),
        ("", "Entities", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("", "Entities", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        # Composite PK business table (PK rows intentionally given out of order below)
        ("", "EntityLinks", "EntityId", "STRING(64)", "NO", "NEVER"),
        ("", "EntityLinks", "LinkedEntityId", "STRING(64)", "NO", "NEVER"),
        ("", "EntityLinks", "Relation", "STRING(64)", "YES", "NEVER"),
        ("", "EntityLinks", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("", "EntityLinks", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        # Named-schema inline business table
        ("app", "Assets", "AssetId", "STRING(64)", "NO", "NEVER"),
        ("app", "Assets", "OwnerEntityId", "STRING(64)", "YES", "NEVER"),
        ("app", "Assets", "Value", "INT64", "YES", "NEVER"),
        ("app", "Assets", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("app", "Assets", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        # Named-schema sidecar table (no RetconStepId, included via retcon.TrackedTables)
        ("app", "ExternalDocs", "DocId", "STRING(64)", "NO", "NEVER"),
        ("app", "ExternalDocs", "Body", "STRING(MAX)", "YES", "NEVER"),
    ]
    pk_rows = [
        ("retcon", "AgentSteps", "StepId", 1),
        ("", "Actions", "ActionId", 1),
        ("", "UntrackedNotes", "NoteId", 1),
        ("", "Entities", "EntityId", 1),
        ("", "EntityLinks", "LinkedEntityId", 2),
        ("", "EntityLinks", "EntityId", 1),
        ("app", "Assets", "AssetId", 1),
        ("app", "ExternalDocs", "DocId", 1),
    ]
    tracked_rows = [
        ("app.ExternalDocs", TRACKING_MODE_SIDECAR),
        ("app.Assets", TRACKING_MODE_INLINE),
        # Non-existent table entry is ignored cleanly
        ("app.DroppedTable", TRACKING_MODE_SIDECAR),
    ]

    catalog = Catalog.from_rows(col_rows, pk_rows, tracked_rows)
    assert set(catalog.tables) == {"Entities", "EntityLinks", "app.Assets", "app.ExternalDocs"}
    assert "retcon.AgentSteps" not in catalog
    assert "AgentSteps" not in catalog
    assert "retcon.Actions" not in catalog
    assert "Actions" not in catalog
    assert "UntrackedNotes" not in catalog
    assert "app.DroppedTable" not in catalog

    entities = catalog.get_table("Entities")
    assert entities.schema == ""
    assert entities.raw_name == "Entities"
    assert entities.tracking_mode == TRACKING_MODE_INLINE
    assert entities.pk_column_names == ["EntityId"]
    assert entities.readable_column_names == [
        "EntityId",
        "Label",
        "RetconStepId",
        "RetconCommitTs",
    ]
    assert entities.column_map["LabelLower"].is_generated is True

    links = catalog.get_table("EntityLinks")
    assert links.pk_column_names == ["EntityId", "LinkedEntityId"]

    assets = catalog.get_table("app.Assets")
    assert assets.name == "app.Assets"
    assert assets.schema == "app"
    assert assets.raw_name == "Assets"
    assert assets.tracking_mode == TRACKING_MODE_INLINE
    assert assets.pk_column_names == ["AssetId"]

    docs = catalog.get_table("app.ExternalDocs")
    assert docs.name == "app.ExternalDocs"
    assert docs.schema == "app"
    assert docs.raw_name == "ExternalDocs"
    assert docs.tracking_mode == TRACKING_MODE_SIDECAR
    assert docs.pk_column_names == ["DocId"]

    with pytest.raises(KeyError):
        catalog.get_table("retcon.AgentSteps")
    with pytest.raises(KeyError):
        catalog.get_table("Actions")


def test_table_schema_defaults_schema_and_raw_name() -> None:
    assert canonical_table_name("", "Entities") == "Entities"
    assert canonical_table_name("app", "Assets") == "app.Assets"

    pk = (ColumnSchema("AssetId", "STRING(64)", False, False),)
    named = TableSchema(name="app.Assets", columns=pk, pk_columns=pk)
    assert named.schema == "app"
    assert named.raw_name == "Assets"
    assert named.tracking_mode == TRACKING_MODE_INLINE

    default_tbl = TableSchema(name="Entities", columns=pk, pk_columns=pk)
    assert default_tbl.schema == ""
    assert default_tbl.raw_name == "Entities"


def test_catalog_rejects_invalid_tracking_mode() -> None:
    col_rows = [("", "Entities", "EntityId", "STRING(64)", "NO", "NEVER")]
    pk_rows = [("", "Entities", "EntityId", 1)]
    with pytest.raises(ValueError, match="Invalid tracking mode"):
        Catalog.from_rows(col_rows, pk_rows, [("Entities", "UNKNOWN")])


def test_catalog_load_queries_base_tables_and_tracked_tables() -> None:
    executed: list[str] = []

    class _FakeSnap:
        def __enter__(self) -> Self:
            return self

        def __exit__(self, *args: object) -> None:
            pass

        def execute_sql(self, sql: str) -> list[Any]:
            executed.append(sql)
            if "INFORMATION_SCHEMA.COLUMNS" in sql:
                return [
                    ("", "Entities", "EntityId", "STRING(64)", "NO", "NEVER"),
                    ("", "Entities", "UpdatedAt", "TIMESTAMP", "YES", "NEVER"),
                    ("", "Entities", "RetconStepId", "STRING(36)", "YES", "NEVER"),
                    ("app", "Assets", "AssetId", "STRING(64)", "NO", "NEVER"),
                ]
            if "INFORMATION_SCHEMA.INDEX_COLUMNS" in sql:
                return [
                    ("", "Entities", "EntityId", 1),
                    ("app", "Assets", "AssetId", 1),
                ]
            if "FROM retcon.TrackedTables" in sql:
                return [("app.Assets", "SIDECAR")]
            if "FROM retcon.TablePolicies" in sql:
                return [("app.Assets", POLICY_READ_ONLY_TRACKED)]
            if "INFORMATION_SCHEMA.COLUMN_OPTIONS" in sql:
                return [("", "Entities", "UpdatedAt", "allow_commit_timestamp", "TRUE")]
            raise AssertionError(f"Unexpected SQL: {sql}")

    class _FakeDB:
        def __init__(self) -> None:
            self.multi_use_calls: list[bool] = []

        def snapshot(self, *, multi_use: bool = False) -> _FakeSnap:
            self.multi_use_calls.append(multi_use)
            return _FakeSnap()

    db = _FakeDB()
    catalog = Catalog.load(db)
    assert db.multi_use_calls == [True]
    assert executed == [
        _COLUMNS_SQL,
        _PK_SQL,
        _TRACKED_TABLES_SQL,
        _TABLE_POLICIES_SQL,
        _COLUMN_OPTIONS_SQL,
    ]
    assert "t.TABLE_TYPE = 'BASE TABLE'" in _COLUMNS_SQL
    assert "c.TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')" in _COLUMNS_SQL
    assert "t.TABLE_TYPE = 'BASE TABLE'" in _PK_SQL
    assert "ic.TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', 'retcon')" in _PK_SQL
    assert "FROM retcon.TrackedTables" in _TRACKED_TABLES_SQL
    assert "FROM retcon.TablePolicies" in _TABLE_POLICIES_SQL
    assert "INFORMATION_SCHEMA.COLUMN_OPTIONS" in _COLUMN_OPTIONS_SQL
    assert set(catalog.tables) == {"Entities", "app.Assets"}
    assert catalog.get_table("Entities").tracking_mode == TRACKING_MODE_INLINE
    assert catalog.get_table("Entities").policy == POLICY_MVCC_RESTORE
    assert catalog.get_table("Entities").column_map["UpdatedAt"].allow_commit_timestamp is True
    assert catalog.get_table("Entities").column_map["EntityId"].allow_commit_timestamp is False
    assert catalog.get_table("app.Assets").tracking_mode == TRACKING_MODE_SIDECAR
    assert catalog.get_table("app.Assets").policy == POLICY_READ_ONLY_TRACKED


def test_catalog_policy_validation() -> None:
    col_rows = [
        ("", "Entities", "EntityId", "STRING(64)", "NO", "NEVER"),
        ("", "Entities", "RetconStepId", "STRING(36)", "YES", "NEVER"),
    ]
    pk_rows = [("", "Entities", "EntityId", 1)]
    cat = Catalog.from_rows(col_rows, pk_rows, policy_rows=[("Entities", POLICY_APPEND_REVERSAL)])
    assert cat.get_table("Entities").policy == POLICY_APPEND_REVERSAL

    with pytest.raises(ValueError, match="Invalid table policy"):
        Catalog.from_rows(col_rows, pk_rows, policy_rows=[("Entities", "BOGUS_POLICY")])


def test_spanner_type_mapping() -> None:
    assert spanner_base_type("STRING(128)") == "STRING"
    assert spanner_base_type("INT64") == "INT64"
    assert spanner_base_type("ARRAY<FLOAT32>(vector_length=>768)") == "ARRAY"

    assert spanner_param_type("STRING(MAX)") == param_types.STRING
    assert spanner_param_type("INT64") == param_types.INT64
    assert spanner_param_type("TIMESTAMP") == param_types.TIMESTAMP
    assert spanner_param_type("JSON") == param_types.JSON
    assert spanner_param_type("ARRAY<FLOAT32>(vector_length=>768)") == param_types.Array(
        param_types.FLOAT32
    )
    assert spanner_param_type("ARRAY<STRING(128)>") == param_types.Array(param_types.STRING)


def test_m13_3_i1_catalog_allow_commit_timestamp_options() -> None:
    """I1/D38: Catalog.from_rows loads allow_commit_timestamp only for non-generated TIMESTAMP."""
    col_rows = [
        ("", "Events", "EventId", "STRING(64)", "NO", "NEVER"),
        ("", "Events", "TsUpper", "TIMESTAMP", "YES", "NEVER"),
        ("", "Events", "TsLower", "TIMESTAMP", "YES", "NEVER"),
        ("", "Events", "TsBool", "TIMESTAMP", "YES", "NEVER"),
        ("", "Events", "TsFalse", "TIMESTAMP", "YES", "NEVER"),
        ("", "Events", "TsOne", "TIMESTAMP", "YES", "NEVER"),
        ("", "Events", "TsNone", "TIMESTAMP", "YES", "NEVER"),
        ("", "Events", "TsPlain", "TIMESTAMP", "YES", "NEVER"),
        ("", "Events", "TsGen", "TIMESTAMP", "YES", "ALWAYS"),
        ("", "Events", "Label", "STRING(64)", "YES", "NEVER"),
        ("", "Events", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("app", "Logs", "LogId", "STRING(64)", "NO", "NEVER"),
        ("app", "Logs", "CreatedAt", "TIMESTAMP", "YES", "NEVER"),
        ("app", "Logs", "RetconStepId", "STRING(36)", "YES", "NEVER"),
    ]
    pk_rows = [("", "Events", "EventId", 1), ("app", "Logs", "LogId", 1)]
    opt_rows = [
        ("retcon", "AgentSteps", "CommitTs", "allow_commit_timestamp", "TRUE"),
        ("", "Events", "TsUpper", "allow_commit_timestamp", "TRUE"),
        ("", "Events", "TsLower", "allow_commit_timestamp", "true"),
        ("", "Events", "TsBool", "ALLOW_COMMIT_TIMESTAMP", True),
        ("", "Events", "TsFalse", "allow_commit_timestamp", "FALSE"),
        ("", "Events", "TsOne", "allow_commit_timestamp", "1"),
        ("", "Events", "TsNone", "allow_commit_timestamp", None),
        ("", "Events", "TsPlain", "other_option", "TRUE"),
        ("", "Events", "TsGen", "allow_commit_timestamp", "TRUE"),
        ("", "Events", "Label", "allow_commit_timestamp", "TRUE"),
        ("app", "Logs", "CreatedAt", "allow_commit_timestamp", "TRUE"),
    ]

    # Backwards-compatible call without column_option_rows defaults to False.
    plain_cat = Catalog.from_rows(col_rows, pk_rows)
    assert plain_cat.get_table("Events").column_map["TsUpper"].allow_commit_timestamp is False

    cat = Catalog.from_rows(col_rows, pk_rows, column_option_rows=opt_rows)
    ev_cols = cat.get_table("Events").column_map
    assert ev_cols["TsUpper"].allow_commit_timestamp is True
    assert ev_cols["TsLower"].allow_commit_timestamp is True
    assert ev_cols["TsBool"].allow_commit_timestamp is True
    for name in ("TsFalse", "TsOne", "TsNone", "TsPlain", "TsGen", "Label", "EventId"):
        assert ev_cols[name].allow_commit_timestamp is False, name
    assert cat.get_table("app.Logs").column_map["CreatedAt"].allow_commit_timestamp is True
