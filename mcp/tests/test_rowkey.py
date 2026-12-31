"""Offline golden-vector tests for canonical RowKey encoding (docs/contracts.md, "Row key encoding")."""

from __future__ import annotations

import datetime
import json
import uuid
from pathlib import Path
from typing import Any

from google.api_core import datetime_helpers

from retcon_mcp._internal.rowkey import (
    encode_row_key,
    encode_row_key_typed,
    parse_row_key,
    parse_row_key_typed,
)
from retcon_mcp._internal.types import parse_timestamp_rfc3339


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
