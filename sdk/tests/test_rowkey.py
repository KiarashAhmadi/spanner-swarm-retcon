"""Offline unit tests for canonical RowKey encoding (docs/contracts.md §1)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from retcon.catalog import ColumnSchema, TableSchema
from retcon.rowkey import encode_row_key, extract_table_key, parse_row_key


def test_rowkey_basic_and_special_chars() -> None:
    assert encode_row_key(["c42"]) == '["c42"]'
    assert encode_row_key([42, "a"]) == '["42","a"]'
    assert encode_row_key(['a"b', "c\\d"]) == '["a\\"b","c\\\\d"]'
    # No HTML escaping (<&> preserved literally) and no ASCII escaping (é preserved).
    assert encode_row_key(["<&>", "café"]) == '["<&>","café"]'
    assert parse_row_key('["<&>","café"]') == ["<&>", "café"]


def test_rowkey_golden_vectors() -> None:
    """Verify RowKey encoding matches schema/rowkey_vectors.json."""
    vectors_path = Path(__file__).resolve().parents[2] / "schema" / "rowkey_vectors.json"
    assert vectors_path.exists(), f"Missing golden vectors file: {vectors_path}"

    vectors = json.loads(vectors_path.read_text(encoding="utf-8"))
    assert len(vectors) > 0
    for vec in vectors:
        parts = vec["parts"]
        expected = vec["encoded"]
        encoded = encode_row_key(parts)
        assert encoded == expected, (
            f"Mismatch for {vec.get('name')} parts={parts!r}: {encoded!r} != {expected!r}"
        )
        assert parse_row_key(encoded) == [str(p) for p in parts]


def test_rowkey_rejects_invalid_types_and_empty() -> None:
    with pytest.raises(ValueError):
        encode_row_key([])
    with pytest.raises(TypeError):
        encode_row_key("c42")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        encode_row_key([True])  # type: ignore[list-item]
    with pytest.raises(TypeError):
        encode_row_key([3.14])  # type: ignore[list-item]
    with pytest.raises(TypeError):
        encode_row_key([None])  # type: ignore[list-item]


def test_parse_rowkey_validation() -> None:
    with pytest.raises(ValueError):
        parse_row_key("not-json")
    with pytest.raises(ValueError):
        parse_row_key("[]")
    with pytest.raises(ValueError):
        parse_row_key("[1, 2]")
    with pytest.raises(ValueError):
        parse_row_key('{"a": "b"}')


def test_extract_table_key_scalar_tuple_and_dict() -> None:
    single_pk = TableSchema(
        name="Customers",
        columns=(
            ColumnSchema("CustomerId", "STRING(64)", False, False),
            ColumnSchema("Name", "STRING(256)", True, False),
            ColumnSchema("RetconStepId", "STRING(36)", True, False),
        ),
        pk_columns=(ColumnSchema("CustomerId", "STRING(64)", False, False),),
    )
    assert extract_table_key(single_pk, "c1") == ('["c1"]', ("c1",))
    assert extract_table_key(single_pk, ("c1",)) == ('["c1"]', ("c1",))
    assert extract_table_key(single_pk, {"CustomerId": "c1", "Name": "Ada"}) == (
        '["c1"]',
        ("c1",),
    )

    composite_pk = TableSchema(
        name="Items",
        columns=(
            ColumnSchema("OrgId", "INT64", False, False),
            ColumnSchema("Sku", "STRING(64)", False, False),
            ColumnSchema("RetconStepId", "STRING(36)", True, False),
        ),
        pk_columns=(
            ColumnSchema("OrgId", "INT64", False, False),
            ColumnSchema("Sku", "STRING(64)", False, False),
        ),
    )
    assert extract_table_key(composite_pk, (42, "sku-1")) == ('["42","sku-1"]', (42, "sku-1"))
    assert extract_table_key(composite_pk, {"Sku": "sku-1", "OrgId": 42}) == (
        '["42","sku-1"]',
        (42, "sku-1"),
    )

    with pytest.raises(ValueError):
        extract_table_key(composite_pk, 42)
    with pytest.raises(TypeError):
        extract_table_key(composite_pk, ("42", "sku-1"))
    with pytest.raises(TypeError):
        extract_table_key(composite_pk, (True, "sku-1"))
