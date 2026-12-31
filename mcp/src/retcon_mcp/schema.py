"""Spanner-to-JSON-Schema mapping, wire-value coercion, and JSON serialization for MCP tools."""

from __future__ import annotations

import datetime
import decimal
import json
import re
import uuid
from collections.abc import Collection, Mapping
from typing import Any

from google.cloud import spanner
from google.cloud.spanner_v1.data_types import JsonObject

from retcon_mcp._internal.catalog import ColumnSchema, TableSchema, spanner_base_type
from retcon_mcp._internal.rowkey import normalize_base64_bytes
from retcon_mcp._internal.types import (
    TRACKING_COLUMNS,
    format_date_iso,
    format_timestamp_rfc3339_utc,
    parse_date_iso,
    parse_timestamp_rfc3339,
)

_ARRAY_INNER_RE = re.compile(r"^ARRAY<\s*(.+?)\s*>(?:\(.*\))?$", re.IGNORECASE)
_VECTOR_TYPE_RE = re.compile(r"^ARRAY<\s*(?:FLOAT32|FLOAT64)\s*>(?:\(.*\))?$", re.IGNORECASE)

COMMIT_TIMESTAMP_MARKER_KEY = "$commit_timestamp"
COMMIT_TIMESTAMP_MARKER: dict[str, bool] = {COMMIT_TIMESTAMP_MARKER_KEY: True}


class _CommitTimestampSentinel:
    """Distinct internal sentinel for the write-only ``{"$commit_timestamp": true}`` marker."""

    def __repr__(self) -> str:
        return "COMMIT_TIMESTAMP_SENTINEL"


COMMIT_TIMESTAMP_SENTINEL = _CommitTimestampSentinel()


def is_commit_timestamp_marker(value: Any) -> bool:
    """Return True iff ``value`` is the exact single-key object ``{"$commit_timestamp": True}``."""
    return (
        isinstance(value, Mapping)
        and len(value) == 1
        and COMMIT_TIMESTAMP_MARKER_KEY in value
        and value[COMMIT_TIMESTAMP_MARKER_KEY] is True
    )


def is_commit_timestamp_writable(col: ColumnSchema, pk_names: Collection[str] = ()) -> bool:
    """Return True if ``col`` accepts the write-only ``$commit_timestamp`` marker (docs/contracts.md, "MCP server")."""
    return (
        col.base_type == "TIMESTAMP"
        and col.allow_commit_timestamp
        and not col.is_generated
        and col.name not in TRACKING_COLUMNS
        and col.name not in pk_names
    )


def resolve_commit_timestamps(row: Mapping[str, Any]) -> dict[str, Any]:
    """Decode ``COMMIT_TIMESTAMP_SENTINEL`` values to ``spanner.COMMIT_TIMESTAMP`` for mutation."""
    return {
        k: (spanner.COMMIT_TIMESTAMP if v is COMMIT_TIMESTAMP_SENTINEL else v)
        for k, v in row.items()
    }


def table_tool_suffix(table_name: str) -> str:
    """Convert canonical table name ('Entities' or 'app.Assets') to MCP tool suffix.

    Named-schema tables map '.' to '__' (e.g. 'app.Assets' -> 'app__Assets').
    """
    return table_name.replace(".", "__")


def is_vector_column(col: ColumnSchema) -> bool:
    """Return True if a Spanner column is ARRAY<FLOAT32> or ARRAY<FLOAT64>."""
    return bool(_VECTOR_TYPE_RE.match(col.spanner_type.strip()))


def data_columns(table: TableSchema) -> tuple[ColumnSchema, ...]:
    """Return non-generated business columns (excluding Retcon tracking columns)."""
    return tuple(
        col for col in table.columns if not col.is_generated and col.name not in TRACKING_COLUMNS
    )


def vector_columns(table: TableSchema) -> tuple[ColumnSchema, ...]:
    """Return vector-typed data columns on a table."""
    return tuple(col for col in data_columns(table) if is_vector_column(col))


def spanner_type_to_json_schema(
    spanner_type: str,
    *,
    nullable: bool = False,
    allow_commit_timestamp: bool = False,
) -> dict[str, Any]:
    """Map a Cloud Spanner INFORMATION_SCHEMA SPANNER_TYPE string to a JSON Schema dict."""
    stripped = spanner_type.strip()
    array_match = _ARRAY_INNER_RE.match(stripped)
    if array_match:
        inner = array_match.group(1).strip()
        schema: dict[str, Any] = {
            "type": "array",
            "items": spanner_type_to_json_schema(inner, nullable=False),
        }
    else:
        base = spanner_base_type(stripped)
        if base == "STRING":
            schema = {"type": "string"}
        elif base == "INT64":
            schema = {"type": "integer"}
        elif base == "BOOL":
            schema = {"type": "boolean"}
        elif base in ("FLOAT32", "FLOAT64"):
            schema = {"type": "number"}
        elif base == "NUMERIC":
            schema = {
                "anyOf": [{"type": "string"}, {"type": "number"}],
                "description": "Exact decimal value (string recommended for precision).",
            }
        elif base == "UUID":
            schema = {"type": "string", "format": "uuid"}
        elif base == "DATE":
            schema = {
                "type": "string",
                "format": "date",
                "description": "ISO 8601 date (YYYY-MM-DD).",
            }
        elif base == "TIMESTAMP":
            ts_schema: dict[str, Any] = {
                "type": "string",
                "format": "date-time",
                "description": "RFC 3339 UTC timestamp.",
            }
            if allow_commit_timestamp:
                marker_schema: dict[str, Any] = {
                    "type": "object",
                    "properties": {COMMIT_TIMESTAMP_MARKER_KEY: {"const": True}},
                    "required": [COMMIT_TIMESTAMP_MARKER_KEY],
                    "additionalProperties": False,
                    "description": (
                        "Write-only marker resolved to Spanner PENDING_COMMIT_TIMESTAMP()."
                    ),
                }
                branches = [ts_schema, marker_schema]
                if nullable:
                    branches.append({"type": "null"})
                return {"anyOf": branches}
            schema = ts_schema
        elif base == "BYTES":
            schema = {
                "type": "string",
                "contentEncoding": "base64",
                "description": "Standard padded RFC 4648 base64 string.",
            }
        elif base == "JSON":
            schema = {"description": "Arbitrary JSON value."}
        else:
            schema = {"type": "string"}

    if nullable:
        return {"anyOf": [schema, {"type": "null"}]}
    return schema


def coerce_typed_value(
    value: Any,
    spanner_type: str,
    col_name: str,
    *,
    allow_commit_timestamp: bool = False,
) -> Any:
    """Coerce a JSON wire value to the Python type expected by the internal engine."""
    if value is None:
        return None

    stripped = spanner_type.strip()
    array_match = _ARRAY_INNER_RE.match(stripped)
    if array_match:
        if not isinstance(value, list):
            raise TypeError(f"Column {col_name!r} expects an array, got {type(value).__name__}")
        inner_type = array_match.group(1).strip()
        return [coerce_typed_value(item, inner_type, col_name) for item in value]

    base = spanner_base_type(stripped)
    if base == "STRING":
        if not isinstance(value, str):
            raise TypeError(f"Column {col_name!r} expects string, got {type(value).__name__}")
        return value
    if base == "INT64":
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeError(f"Column {col_name!r} expects integer, got {type(value).__name__}")
        return value
    if base == "BOOL":
        if not isinstance(value, bool):
            raise TypeError(f"Column {col_name!r} expects boolean, got {type(value).__name__}")
        return value
    if base in ("FLOAT32", "FLOAT64"):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TypeError(f"Column {col_name!r} expects number, got {type(value).__name__}")
        return float(value)
    if base == "NUMERIC":
        if isinstance(value, decimal.Decimal):
            return value
        if isinstance(value, bool) or not isinstance(value, (int, float, str)):
            raise TypeError(
                f"Column {col_name!r} expects decimal string or number, got {type(value).__name__}"
            )
        return decimal.Decimal(str(value))
    if base == "UUID":
        if isinstance(value, uuid.UUID):
            return value
        if isinstance(value, str):
            return uuid.UUID(value)
        raise TypeError(f"Column {col_name!r} expects UUID string, got {type(value).__name__}")
    if base == "DATE":
        if isinstance(value, datetime.datetime):
            raise TypeError(f"Column {col_name!r} expects ISO date string, got datetime")
        if isinstance(value, datetime.date):
            return value
        if isinstance(value, str):
            return parse_date_iso(value)
        raise TypeError(
            f"Column {col_name!r} expects ISO date string (YYYY-MM-DD), got {type(value).__name__}"
        )
    if base == "TIMESTAMP":
        if value is COMMIT_TIMESTAMP_SENTINEL:
            if not allow_commit_timestamp:
                raise ValueError(f"Column {col_name!r} does not allow commit timestamp markers")
            return COMMIT_TIMESTAMP_SENTINEL
        if isinstance(value, Mapping):
            if is_commit_timestamp_marker(value):
                if not allow_commit_timestamp:
                    raise ValueError(f"Column {col_name!r} does not allow commit timestamp markers")
                return COMMIT_TIMESTAMP_SENTINEL
            if COMMIT_TIMESTAMP_MARKER_KEY in value or allow_commit_timestamp:
                raise ValueError(
                    f"Column {col_name!r} expects RFC 3339 timestamp string or exact "
                    f"{{'{COMMIT_TIMESTAMP_MARKER_KEY}': true}}"
                )
            raise TypeError(
                f"Column {col_name!r} expects RFC 3339 timestamp string, got {type(value).__name__}"
            )
        if isinstance(value, datetime.datetime):
            return value
        if isinstance(value, str):
            if value == spanner.COMMIT_TIMESTAMP:
                raise ValueError(
                    f"Column {col_name!r} rejects raw {spanner.COMMIT_TIMESTAMP!r}; "
                    f"use {{'{COMMIT_TIMESTAMP_MARKER_KEY}': true}} when allowed"
                )
            return parse_timestamp_rfc3339(value)
        raise TypeError(
            f"Column {col_name!r} expects RFC 3339 timestamp string, got {type(value).__name__}"
        )
    if base == "BYTES":
        return normalize_base64_bytes(value)
    if value is COMMIT_TIMESTAMP_SENTINEL:
        raise TypeError(f"Column {col_name!r} does not accept commit timestamp sentinel")
    if base == "JSON":
        return value
    return value


def coerce_value_for_column(
    value: Any,
    col: ColumnSchema,
    *,
    allow_commit_timestamp: bool = False,
) -> Any:
    """Coerce a JSON wire value for a specific ColumnSchema."""
    return coerce_typed_value(
        value,
        col.spanner_type,
        col.name,
        allow_commit_timestamp=allow_commit_timestamp,
    )


def coerce_key_for_table(table: TableSchema, raw_key: Any) -> dict[str, Any]:
    """Validate and coerce a primary-key object for a table."""
    if not isinstance(raw_key, Mapping):
        raise TypeError(f"key for table {table.name!r} must be an object")
    pk_map = {col.name: col for col in table.pk_columns}
    unknown = sorted(set(raw_key.keys()) - set(pk_map.keys()))
    if unknown:
        raise ValueError(f"Unknown primary-key column(s) {unknown} for table {table.name!r}")
    missing = [col.name for col in table.pk_columns if col.name not in raw_key]
    if missing:
        raise ValueError(f"Missing primary-key column(s) {missing} for table {table.name!r}")
    return {col.name: coerce_value_for_column(raw_key[col.name], col) for col in table.pk_columns}


def coerce_where_for_table(
    table: TableSchema,
    raw_where: Any,
    *,
    required: bool = False,
) -> dict[str, Any] | None:
    """Validate and coerce an equality-filter mapping for a table."""
    if raw_where is None:
        if required:
            return {}
        return None
    if not isinstance(raw_where, Mapping):
        raise TypeError(f"where filter for table {table.name!r} must be an object")
    col_map = {col.name: col for col in data_columns(table)}
    coerced: dict[str, Any] = {}
    for col_name, val in raw_where.items():
        if col_name not in col_map:
            raise ValueError(f"Unknown filter column {col_name!r} on table {table.name!r}")
        coerced[col_name] = coerce_value_for_column(val, col_map[col_name])
    return coerced


def coerce_row_for_table(
    table: TableSchema,
    raw_row: Any,
    *,
    require_all_non_nullable: bool = False,
) -> dict[str, Any]:
    """Validate and coerce a row dict for insert or update."""
    if not isinstance(raw_row, Mapping):
        raise TypeError(f"row for table {table.name!r} must be an object")
    col_map = {col.name: col for col in data_columns(table)}
    pk_names = {col.name for col in table.pk_columns}
    coerced: dict[str, Any] = {}
    for col_name, val in raw_row.items():
        if col_name not in col_map:
            raise ValueError(f"Unknown or read-only column {col_name!r} on table {table.name!r}")
        col = col_map[col_name]
        coerced[col_name] = coerce_value_for_column(
            val,
            col,
            allow_commit_timestamp=is_commit_timestamp_writable(col, pk_names),
        )

    missing_pk = [col.name for col in table.pk_columns if col.name not in coerced]
    if missing_pk:
        raise ValueError(f"Missing primary-key column(s) {missing_pk} for table {table.name!r}")

    if require_all_non_nullable:
        missing_req = [
            col.name
            for col in data_columns(table)
            if not col.is_nullable and col.name not in coerced
        ]
        if missing_req:
            raise ValueError(
                f"Missing required non-null column(s) {missing_req} for insert on {table.name!r}"
            )
    return coerced


def to_json_safe(value: Any) -> Any:
    """Convert Spanner/Python values to pure JSON-serializable primitives."""
    if value is COMMIT_TIMESTAMP_SENTINEL:
        return dict(COMMIT_TIMESTAMP_MARKER)
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, datetime.datetime):
        return format_timestamp_rfc3339_utc(value)
    if isinstance(value, datetime.date):
        return format_date_iso(value)
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, bytes):
        return normalize_base64_bytes(value).decode("ascii")
    if isinstance(value, JsonObject):
        serialized = value.serialize()
        if serialized is None:
            return None
        try:
            return json.loads(serialized)
        except json.JSONDecodeError:
            return serialized
    if isinstance(value, Mapping):
        return {str(k): to_json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_json_safe(v) for v in value]
    return str(value)
