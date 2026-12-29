"""Offline unit tests for canonical RowKey encoding (docs/contracts.md §1, M6.2)."""

from __future__ import annotations

import datetime
import json
import uuid
from pathlib import Path
from typing import Any

import pytest
from google.api_core import datetime_helpers

from retcon_mcp._internal.catalog import ColumnSchema, TableSchema
from retcon_mcp._internal.rowkey import (
    SUPPORTED_PK_TYPES,
    encode_row_key,
    encode_row_key_typed,
    extract_table_key,
    format_key_part,
    normalize_base64_bytes,
    parse_row_key,
    parse_row_key_typed,
)
from retcon_mcp._internal.types import (
    format_timestamp_rfc3339_utc,
    normalize_timestamp,
    parse_timestamp_rfc3339,
)

_PLUS2 = datetime.timezone(datetime.timedelta(hours=2))


def test_rowkey_basic_and_special_chars() -> None:
    assert encode_row_key(["c42"]) == '["c42"]'
    assert encode_row_key([42, "a"]) == '["42","a"]'
    assert encode_row_key(['a"b', "c\\d"]) == '["a\\"b","c\\\\d"]'
    # No HTML escaping (<&> preserved literally) and no ASCII escaping (é preserved).
    assert encode_row_key(["<&>", "café"]) == '["<&>","café"]'
    assert parse_row_key('["<&>","café"]') == ["<&>", "café"]


def test_rowkey_all_seven_native_types_untyped() -> None:
    assert SUPPORTED_PK_TYPES == frozenset(
        {"STRING", "INT64", "BOOL", "UUID", "DATE", "TIMESTAMP", "BYTES"}
    )
    u = uuid.UUID("550E8400-E29B-41D4-A716-446655440000")
    ts_whole = datetime_helpers.DatetimeWithNanoseconds(
        2026, 12, 26, 12, 0, 0, nanosecond=0, tzinfo=datetime.UTC
    )
    ts_nano_offset = datetime_helpers.DatetimeWithNanoseconds(
        2026, 12, 26, 14, 0, 0, nanosecond=123456789, tzinfo=_PLUS2
    )
    d = datetime.date(2026, 12, 26)

    # Confirm .000000Z from DatetimeWithNanoseconds.rfc3339() is stripped to Z.
    assert ts_whole.rfc3339() == "2026-12-26T12:00:00.000000Z"
    assert encode_row_key([ts_whole]) == '["2026-12-26T12:00:00Z"]'
    assert encode_row_key([ts_nano_offset]) == '["2026-12-26T12:00:00.123456789Z"]'

    # bool vs int distinction (bool is a subclass of int in Python).
    assert encode_row_key([True, False, 1, 0]) == '["true","false","1","0"]'

    # date vs datetime distinction (datetime is a subclass of date in Python).
    assert encode_row_key([d, ts_whole]) == '["2026-12-26","2026-12-26T12:00:00Z"]'

    # UUID, base64 BYTES (including empty), no double-encoding.
    assert encode_row_key([u, b"3q2+7w==", b""]) == (
        '["550e8400-e29b-41d4-a716-446655440000","3q2+7w==",""]'
    )


def _to_native_part(part: Any, base_type: str) -> Any:
    if base_type == "UUID":
        return uuid.UUID(part)
    if base_type == "TIMESTAMP":
        return parse_timestamp_rfc3339(part)
    if base_type == "DATE":
        return datetime.date.fromisoformat(part)
    if base_type == "BYTES":
        return part.encode("ascii")
    if base_type == "INT64":
        return int(part)
    return part


def test_rowkey_golden_vectors() -> None:
    """Verify untyped and typed RowKey encoding/decoding against schema/rowkey_vectors.json."""
    vectors_path = Path(__file__).resolve().parents[2] / "schema" / "rowkey_vectors.json"
    assert vectors_path.exists(), f"Missing golden vectors file: {vectors_path}"

    vectors = json.loads(vectors_path.read_text(encoding="utf-8"))
    untyped_count = 0
    typed_count = 0
    for vec in vectors:
        name = vec["name"]
        parts = vec["parts"]
        expected = vec["encoded"]
        pk_types = vec.get("types")
        if pk_types is None:
            untyped_count += 1
            encoded = encode_row_key(parts)
            assert encoded == expected, f"{name}: {encoded!r} != {expected!r}"
            assert parse_row_key(encoded) == [str(p) for p in parts]
        else:
            typed_count += 1
            # 1. Encode from raw wire JSON values.
            from_wire = encode_row_key_typed(parts, pk_types)
            assert from_wire == expected, f"{name} (wire): {from_wire!r} != {expected!r}"

            # 2. Encode from parsed native Python values (both typed and untyped).
            native_parts = [_to_native_part(p, t) for p, t in zip(parts, pk_types, strict=True)]
            from_native_typed = encode_row_key_typed(native_parts, pk_types)
            assert from_native_typed == expected, (
                f"{name} (native typed): {from_native_typed!r} != {expected!r}"
            )
            from_native_untyped = encode_row_key(native_parts)
            assert from_native_untyped == expected, (
                f"{name} (native untyped): {from_native_untyped!r} != {expected!r}"
            )

            # 3. Decode round-trip via parse_row_key_typed and verify re-encoding matches.
            decoded = parse_row_key_typed(expected, pk_types)
            assert len(decoded) == len(pk_types)
            for dec_val, bt in zip(decoded, pk_types, strict=True):
                if bt == "STRING":
                    assert isinstance(dec_val, str)
                elif bt == "INT64":
                    assert isinstance(dec_val, int) and not isinstance(dec_val, bool)
                elif bt == "BOOL":
                    assert isinstance(dec_val, bool)
                elif bt == "UUID":
                    assert isinstance(dec_val, uuid.UUID)
                elif bt == "DATE":
                    assert isinstance(dec_val, datetime.date) and not isinstance(
                        dec_val, datetime.datetime
                    )
                elif bt == "TIMESTAMP":
                    assert isinstance(dec_val, datetime_helpers.DatetimeWithNanoseconds)
                    assert dec_val.tzinfo == datetime.UTC
                elif bt == "BYTES":
                    assert isinstance(dec_val, bytes)
            assert encode_row_key(decoded) == expected, f"{name} (round-trip)"
            assert encode_row_key_typed(decoded, pk_types) == expected, f"{name} (typed round-trip)"

    assert untyped_count == 7
    assert typed_count >= 15


def test_timestamp_normalization_preserves_nanoseconds_across_timezones() -> None:
    """DatetimeWithNanoseconds.astimezone() resets .nanosecond; normalize_timestamp keeps it."""
    ts_offset = datetime_helpers.DatetimeWithNanoseconds(
        2026, 12, 26, 14, 0, 0, nanosecond=123456789, tzinfo=_PLUS2
    )
    norm = normalize_timestamp(ts_offset)
    assert type(norm) is datetime_helpers.DatetimeWithNanoseconds
    assert norm.tzinfo == datetime.UTC
    assert norm.hour == 12
    assert norm.nanosecond == 123456789
    assert format_timestamp_rfc3339_utc(ts_offset) == "2026-12-26T12:00:00.123456789Z"

    # Negative offset crossing midnight and whole-second trimming.
    parsed = parse_timestamp_rfc3339("2026-12-26T23:30:00.000000000-02:00")
    assert format_timestamp_rfc3339_utc(parsed) == "2026-12-27T01:30:00Z"

    # Pre-1000 year keeps 4-digit zero padding.
    early = datetime.datetime(1, 1, 1, 0, 0, 0, tzinfo=datetime.UTC)
    assert format_timestamp_rfc3339_utc(early) == "0001-01-01T00:00:00Z"

    for bad in ("2026-12-26T12:00:00", "2026-12-26", "2026-12-26T12:00:00.1234567890Z", "bad"):
        with pytest.raises(ValueError):
            parse_timestamp_rfc3339(bad)


def test_bytes_base64_validation_and_no_double_encoding() -> None:
    assert normalize_base64_bytes(b"") == b""
    assert normalize_base64_bytes("") == b""
    assert normalize_base64_bytes(b"3q2+7w==") == b"3q2+7w=="
    assert normalize_base64_bytes("3q2+7w==") == b"3q2+7w=="
    assert normalize_base64_bytes(normalize_base64_bytes(b"AQID")) == b"AQID"

    # Raw non-base64 bytes, unpadded base64, URL-safe base64, whitespace, and non-ASCII rejected.
    for bad in (b"\xde\xad\xbe\xef", b"3q2+7w", "3q2-7w==", "3q2+ 7w==", "not!base64", "café"):
        with pytest.raises(ValueError):
            normalize_base64_bytes(bad)
        with pytest.raises(ValueError):
            format_key_part(bad, "BYTES")
    with pytest.raises(TypeError):
        normalize_base64_bytes(123)  # type: ignore[arg-type]


def test_rowkey_rejects_invalid_types_and_empty() -> None:
    with pytest.raises(ValueError):
        encode_row_key([])
    with pytest.raises(TypeError):
        encode_row_key("c42")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        encode_row_key(b"AQID")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        encode_row_key([3.14])
    with pytest.raises(TypeError):
        encode_row_key([None])
    with pytest.raises(ValueError):
        encode_row_key([b"\xde\xad\xbe\xef"])
    with pytest.raises(ValueError):
        encode_row_key([1 << 63])

    # Typed length/type mismatches.
    with pytest.raises(ValueError):
        encode_row_key_typed([], [])
    with pytest.raises(ValueError):
        encode_row_key_typed(["a"], ["STRING", "INT64"])
    with pytest.raises(TypeError):
        format_key_part(True, "INT64")
    with pytest.raises(TypeError):
        format_key_part(1, "BOOL")
    with pytest.raises(ValueError):
        format_key_part("TRUE", "BOOL")
    with pytest.raises(TypeError):
        format_key_part(datetime.datetime(2026, 12, 26, tzinfo=datetime.UTC), "DATE")
    with pytest.raises(ValueError):
        format_key_part("20261226", "DATE")
    with pytest.raises(TypeError):
        format_key_part(datetime.date(2026, 12, 26), "TIMESTAMP")
    with pytest.raises(ValueError):
        format_key_part("not-a-uuid", "UUID")
    with pytest.raises(TypeError):
        format_key_part("1.23", "FLOAT64")


def test_parse_rowkey_validation() -> None:
    with pytest.raises(ValueError):
        parse_row_key("not-json")
    with pytest.raises(ValueError):
        parse_row_key("[]")
    with pytest.raises(ValueError):
        parse_row_key("[1, 2]")
    with pytest.raises(ValueError):
        parse_row_key('{"a": "b"}')
    with pytest.raises(ValueError):
        parse_row_key_typed('["1"]', ["INT64", "STRING"])


def test_extract_table_key_scalar_tuple_dict_and_all_seven_types() -> None:
    single_pk = TableSchema(
        name="Entities",
        columns=(
            ColumnSchema("EntityId", "STRING(64)", False, False),
            ColumnSchema("Label", "STRING(256)", True, False),
            ColumnSchema("RetconStepId", "STRING(36)", True, False),
        ),
        pk_columns=(ColumnSchema("EntityId", "STRING(64)", False, False),),
    )
    assert extract_table_key(single_pk, "e1") == ('["e1"]', ("e1",))
    assert extract_table_key(single_pk, ("e1",)) == ('["e1"]', ("e1",))
    assert extract_table_key(single_pk, {"EntityId": "e1", "Label": "Ada"}) == (
        '["e1"]',
        ("e1",),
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

    binary_pk = TableSchema(
        name="BinaryKeys",
        columns=(
            ColumnSchema("KeyBytes", "BYTES(16)", False, False),
            ColumnSchema("RetconStepId", "STRING(36)", True, False),
        ),
        pk_columns=(ColumnSchema("KeyBytes", "BYTES(16)", False, False),),
    )
    assert extract_table_key(binary_pk, b"3q2+7w==") == ('["3q2+7w=="]', (b"3q2+7w==",))
    assert extract_table_key(binary_pk, "3q2+7w==") == ('["3q2+7w=="]', (b"3q2+7w==",))

    typed_cols = (
        ColumnSchema("KeyUuid", "UUID", False, False),
        ColumnSchema("KeyTs", "TIMESTAMP", False, False),
        ColumnSchema("KeyDate", "DATE", False, False),
        ColumnSchema("KeyBytes", "BYTES(16)", False, False),
        ColumnSchema("KeyBool", "BOOL", False, False),
        ColumnSchema("KeyInt", "INT64", False, False),
        ColumnSchema("KeyStr", "STRING(32)", False, False),
    )
    typed_tbl = TableSchema(
        name="TypedItems",
        columns=(*typed_cols, ColumnSchema("RetconStepId", "STRING(36)", True, False)),
        pk_columns=typed_cols,
    )
    ts_offset = datetime_helpers.DatetimeWithNanoseconds(
        2026, 12, 26, 14, 0, 0, nanosecond=123456789, tzinfo=_PLUS2
    )
    rk, kvals = extract_table_key(
        typed_tbl,
        (
            "550E8400-E29B-41D4-A716-446655440000",
            ts_offset,
            datetime.date(2026, 12, 26),
            "3q2+7w==",
            True,
            9007199254740993,
            "row:1",
        ),
    )
    assert rk == (
        '["550e8400-e29b-41d4-a716-446655440000","2026-12-26T12:00:00.123456789Z",'
        '"2026-12-26","3q2+7w==","true","9007199254740993","row:1"]'
    )
    assert isinstance(kvals[0], uuid.UUID)
    assert isinstance(kvals[1], datetime_helpers.DatetimeWithNanoseconds)
    assert kvals[1].tzinfo == datetime.UTC and kvals[1].nanosecond == 123456789
    assert kvals[2] == datetime.date(2026, 12, 26)
    assert kvals[3] == b"3q2+7w=="
    assert kvals[4] is True
    assert kvals[5] == 9007199254740993
    assert kvals[6] == "row:1"

    # Reject string wire values for BOOL/DATE/TIMESTAMP in extract_table_key.
    with pytest.raises(TypeError):
        extract_table_key(
            typed_tbl,
            (kvals[0], kvals[1], kvals[2], kvals[3], "true", 1, "x"),
        )
