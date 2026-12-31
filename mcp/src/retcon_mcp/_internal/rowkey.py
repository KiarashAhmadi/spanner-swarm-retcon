"""Canonical RowKey encoding matching docs/contracts.md, "Row key encoding", and schema/rowkey_vectors.json.

Supports all 7 Cloud Spanner scalar primary-key types:
STRING, INT64, BOOL, UUID, DATE, TIMESTAMP, and BYTES.

BYTES convention: matches google-cloud-spanner, which accepts and returns standard
RFC 4648 padded base64-encoded ``bytes`` (e.g. ``b"3q2+7w=="``, ``b""``). Base64 ASCII
``str`` is also accepted by typed helpers; raw non-base64 bytes are rejected and values
are never double-encoded.
"""

from __future__ import annotations

import base64
import binascii
import datetime
import json
import re
import uuid
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from retcon_mcp._internal.types import (
    format_date_iso,
    format_timestamp_rfc3339_utc,
    normalize_timestamp,
    parse_date_iso,
    parse_timestamp_rfc3339,
)

if TYPE_CHECKING:
    from retcon_mcp._internal.catalog import TableSchema

SUPPORTED_PK_TYPES = frozenset({"STRING", "INT64", "BOOL", "UUID", "DATE", "TIMESTAMP", "BYTES"})

_INT64_MIN = -(1 << 63)
_INT64_MAX = (1 << 63) - 1
_INT64_STR_RE = re.compile(r"^[+-]?\d+$")


def _normalize_base_type(spanner_type: str) -> str:
    return spanner_type.strip().upper().split("(", 1)[0].strip()


def normalize_base64_bytes(value: bytes | str) -> bytes:
    """Validate standard padded RFC 4648 base64 bytes/ASCII str and return canonical base64 bytes.

    Matches google-cloud-spanner's BYTES wire convention without double-encoding.
    """
    if isinstance(value, str):
        try:
            raw_b64 = value.encode("ascii")
        except UnicodeEncodeError as exc:
            raise ValueError(f"BYTES base64 string must be ASCII: {value!r}") from exc
    elif isinstance(value, bytes):
        raw_b64 = value
    else:
        raise TypeError(
            f"BYTES expects base64-encoded bytes or ASCII str, got {type(value).__name__}"
        )

    try:
        decoded = base64.b64decode(raw_b64, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise ValueError(
            f"BYTES value must be valid padded standard base64 (RFC 4648): {value!r}"
        ) from exc
    return base64.b64encode(decoded)


def _check_int64_range(val: int) -> int:
    if val < _INT64_MIN or val > _INT64_MAX:
        raise ValueError(f"INT64 value out of range: {val}")
    return val


def coerce_key_part(
    part: Any,
    base_type: str,
    *,
    allow_wire_strings: bool = True,
) -> tuple[str, Any]:
    """Validate a single PK part against base_type, returning (canonical_str, spanner_value).

    Returned spanner_value types are ready for google-cloud-spanner KeySet/params/mutations:
    - STRING -> str
    - INT64 -> int
    - BOOL -> bool
    - UUID -> uuid.UUID
    - DATE -> datetime.date
    - TIMESTAMP -> google.api_core.datetime_helpers.DatetimeWithNanoseconds (UTC)
    - BYTES -> bytes (canonical padded RFC 4648 base64)
    """
    bt = _normalize_base_type(base_type)
    if bt not in SUPPORTED_PK_TYPES:
        raise TypeError(
            f"Unsupported primary-key type {base_type!r}; "
            f"supported types are {sorted(SUPPORTED_PK_TYPES)}"
        )

    if bt == "STRING":
        if not isinstance(part, str):
            raise TypeError(f"STRING key expects str, got {type(part).__name__}")
        return part, part

    if bt == "INT64":
        if isinstance(part, bool):
            raise TypeError("INT64 key expects int, got bool")
        if isinstance(part, int):
            _check_int64_range(part)
            return str(part), part
        if allow_wire_strings and isinstance(part, str):
            if not _INT64_STR_RE.match(part):
                raise ValueError(f"Invalid INT64 key string: {part!r}")
            val = _check_int64_range(int(part, 10))
            return str(val), val
        raise TypeError(f"INT64 key expects int, got {type(part).__name__}")

    if bt == "BOOL":
        if isinstance(part, bool):
            return ("true" if part else "false"), part
        if allow_wire_strings and isinstance(part, str):
            if part == "true":
                return "true", True
            if part == "false":
                return "false", False
            raise ValueError(f"Invalid BOOL key string (expected 'true' or 'false'): {part!r}")
        raise TypeError(f"BOOL key expects bool, got {type(part).__name__}")

    if bt == "UUID":
        if isinstance(part, uuid.UUID):
            return str(part), part
        if isinstance(part, str):
            parsed_uuid = uuid.UUID(part)
            return str(parsed_uuid), parsed_uuid
        raise TypeError(f"UUID key expects uuid.UUID or str, got {type(part).__name__}")

    if bt == "DATE":
        if isinstance(part, datetime.datetime):
            raise TypeError("DATE key expects datetime.date, not datetime")
        if isinstance(part, datetime.date):
            return format_date_iso(part), part
        if allow_wire_strings and isinstance(part, str):
            parsed_date = parse_date_iso(part)
            return format_date_iso(parsed_date), parsed_date
        raise TypeError(f"DATE key expects datetime.date, got {type(part).__name__}")

    if bt == "TIMESTAMP":
        if isinstance(part, datetime.datetime):
            norm_ts = normalize_timestamp(part)
            return format_timestamp_rfc3339_utc(norm_ts), norm_ts
        if allow_wire_strings and isinstance(part, str):
            norm_ts = parse_timestamp_rfc3339(part)
            return format_timestamp_rfc3339_utc(norm_ts), norm_ts
        raise TypeError(f"TIMESTAMP key expects datetime.datetime, got {type(part).__name__}")

    # BYTES
    b64_bytes = normalize_base64_bytes(part)
    return b64_bytes.decode("ascii"), b64_bytes


def format_key_part(part: Any, base_type: str) -> str:
    """Format a single native or wire PK value into its canonical RowKey string."""
    canonical, _ = coerce_key_part(part, base_type, allow_wire_strings=True)
    return canonical


def encode_row_key(parts: Sequence[Any]) -> str:
    """Encode native primary-key parts as a compact JSON array of strings with no HTML escaping.

    Supports str, int (non-bool), bool, uuid.UUID, datetime.date, datetime.datetime, and
    base64-encoded bytes.
    """
    if isinstance(parts, (str, bytes, bytearray)):
        raise TypeError("parts must be a sequence of key values, not a single str/bytes")
    if len(parts) == 0:
        raise ValueError("RowKey must contain at least one primary-key part")

    encoded: list[str] = []
    for part in parts:
        if isinstance(part, str):
            encoded.append(part)
        elif isinstance(part, bool):
            encoded.append("true" if part else "false")
        elif isinstance(part, int):
            _check_int64_range(part)
            encoded.append(str(part))
        elif isinstance(part, uuid.UUID):
            encoded.append(str(part))
        elif isinstance(part, datetime.datetime):
            encoded.append(format_timestamp_rfc3339_utc(part))
        elif isinstance(part, datetime.date):
            encoded.append(format_date_iso(part))
        elif isinstance(part, bytes):
            encoded.append(normalize_base64_bytes(part).decode("ascii"))
        else:
            raise TypeError(
                f"Unsupported primary-key part type {type(part).__name__}; "
                f"supported types are {sorted(SUPPORTED_PK_TYPES)}"
            )

    return json.dumps(encoded, separators=(",", ":"), ensure_ascii=False)


def encode_row_key_typed(parts: Sequence[Any], pk_types: Sequence[str]) -> str:
    """Encode primary-key parts (native or wire strings) according to their Spanner base types."""
    if isinstance(parts, (str, bytes, bytearray)):
        raise TypeError("parts must be a sequence of key values, not a single str/bytes")
    if len(parts) == 0:
        raise ValueError("RowKey must contain at least one primary-key part")
    if len(parts) != len(pk_types):
        raise ValueError(
            f"Expected {len(pk_types)} primary-key part(s) matching pk_types, got {len(parts)}"
        )

    encoded = [format_key_part(part, bt) for part, bt in zip(parts, pk_types, strict=True)]
    return json.dumps(encoded, separators=(",", ":"), ensure_ascii=False)


def parse_row_key(row_key: str) -> list[str]:
    """Decode a canonical RowKey string back into its list of string parts."""
    try:
        parsed = json.loads(row_key)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid RowKey JSON: {row_key!r}") from exc
    if not isinstance(parsed, list) or not all(isinstance(item, str) for item in parsed):
        raise ValueError(f"RowKey must be a JSON array of strings: {row_key!r}")
    if len(parsed) == 0:
        raise ValueError("RowKey cannot be empty")
    return parsed


def parse_row_key_typed(row_key: str, pk_types: Sequence[str]) -> list[Any]:
    """Decode a canonical RowKey string into native Python values matching pk_types."""
    raw_parts = parse_row_key(row_key)
    if len(raw_parts) != len(pk_types):
        raise ValueError(
            f"RowKey has {len(raw_parts)} part(s), expected {len(pk_types)} for {list(pk_types)!r}"
        )
    return [
        coerce_key_part(part, bt, allow_wire_strings=True)[1]
        for part, bt in zip(raw_parts, pk_types, strict=True)
    ]


def extract_table_key(table: TableSchema, key_or_row: Any) -> tuple[str, tuple[Any, ...]]:
    """Extract PK values in ordinal order and return (encoded_row_key, key_values).

    Accepts:
    - A mapping containing all PK columns (e.g. a row dict or key dict).
    - A sequence (list/tuple) of PK values in PK ordinal order.
    - A single scalar value when the table has a 1-column primary key.
    """
    pk_cols = table.pk_columns
    if not pk_cols:
        raise ValueError(f"Table {table.name!r} has no primary key columns")

    raw_values: list[Any]
    if isinstance(key_or_row, Mapping):
        missing = [col.name for col in pk_cols if col.name not in key_or_row]
        if missing:
            raise ValueError(f"Missing primary-key column(s) {missing} for table {table.name!r}")
        raw_values = [key_or_row[col.name] for col in pk_cols]
    elif isinstance(key_or_row, (list, tuple)):
        if len(key_or_row) != len(pk_cols):
            raise ValueError(
                f"Table {table.name!r} expects {len(pk_cols)} primary-key part(s), "
                f"got {len(key_or_row)}"
            )
        raw_values = list(key_or_row)
    else:
        if len(pk_cols) != 1:
            raise ValueError(
                f"Table {table.name!r} has a {len(pk_cols)}-column primary key; "
                "pass a tuple/list or dict"
            )
        raw_values = [key_or_row]

    canonical_parts: list[str] = []
    spanner_values: list[Any] = []
    for col, val in zip(pk_cols, raw_values, strict=True):
        try:
            canonical, spanner_val = coerce_key_part(val, col.base_type, allow_wire_strings=False)
        except (TypeError, ValueError) as exc:
            raise type(exc)(f"Primary-key column {table.name}.{col.name}: {exc}") from exc
        canonical_parts.append(canonical)
        spanner_values.append(spanner_val)

    return json.dumps(canonical_parts, separators=(",", ":"), ensure_ascii=False), tuple(
        spanner_values
    )
