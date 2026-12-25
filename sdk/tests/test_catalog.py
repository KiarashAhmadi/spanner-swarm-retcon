"""Offline unit tests for dynamic INFORMATION_SCHEMA catalog discovery (docs/contracts.md §2)."""

from __future__ import annotations

import pytest
from google.cloud.spanner_v1 import param_types

from retcon.catalog import Catalog, spanner_base_type, spanner_param_type


def test_catalog_discovers_only_business_tables_and_skips_generated_cols() -> None:
    col_rows = [
        # System table (no RetconStepId) -> excluded
        ("AgentSteps", "StepId", "STRING(36)", "NO", "NEVER"),
        ("AgentSteps", "Status", "STRING(16)", "NO", "NEVER"),
        # Business table with generated column
        ("Customers", "CustomerId", "STRING(64)", "NO", "NEVER"),
        ("Customers", "Name", "STRING(256)", "YES", "NEVER"),
        ("Customers", "NameLower", "STRING(256)", "YES", "ALWAYS"),
        ("Customers", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("Customers", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        # Composite PK business table
        ("CustomerLinks", "CustomerId", "STRING(64)", "NO", "NEVER"),
        ("CustomerLinks", "LinkedCustomerId", "STRING(64)", "NO", "NEVER"),
        ("CustomerLinks", "Relation", "STRING(64)", "YES", "NEVER"),
        ("CustomerLinks", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("CustomerLinks", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
    ]
    pk_rows = [
        ("AgentSteps", "StepId", 1),
        ("Customers", "CustomerId", 1),
        ("CustomerLinks", "CustomerId", 1),
        ("CustomerLinks", "LinkedCustomerId", 2),
    ]

    catalog = Catalog.from_rows(col_rows, pk_rows)
    assert "AgentSteps" not in catalog
    assert "Customers" in catalog
    assert "CustomerLinks" in catalog

    customers = catalog.get_table("Customers")
    assert customers.pk_column_names == ["CustomerId"]
    assert customers.readable_column_names == [
        "CustomerId",
        "Name",
        "RetconStepId",
        "RetconCommitTs",
    ]
    assert customers.column_map["NameLower"].is_generated is True

    links = catalog.get_table("CustomerLinks")
    assert links.pk_column_names == ["CustomerId", "LinkedCustomerId"]

    with pytest.raises(KeyError):
        catalog.get_table("AgentSteps")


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
