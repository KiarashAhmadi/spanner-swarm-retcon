"""Canonical RowKey encoding matching docs/contracts.md §1 and schema/rowkey_vectors.json."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from retcon.catalog import TableSchema


def encode_row_key(parts: Sequence[str | int]) -> str:
    """Encode primary-key parts as a compact JSON array of strings with no HTML escaping.

    Only STRING and INT64 primary-key parts (Python str and int, excluding bool) are supported.
    """
    if isinstance(parts, (str, bytes)):
        raise TypeError("parts must be a sequence of key values, not a single str/bytes")
    if len(parts) == 0:
        raise ValueError("RowKey must contain at least one primary-key part")

    encoded: list[str] = []
    for part in parts:
        if isinstance(part, bool) or not isinstance(part, (str, int)):
            raise TypeError(
                f"Unsupported primary-key part type {type(part).__name__}; "
                "only STRING (str) and INT64 (int) are supported"
            )
        encoded.append(str(part))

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

    validated: list[str | int] = []
    for col, val in zip(pk_cols, raw_values, strict=True):
        base_type = col.base_type
        if base_type == "STRING":
            if not isinstance(val, str):
                raise TypeError(
                    f"Primary-key column {table.name}.{col.name} expects str, "
                    f"got {type(val).__name__}"
                )
            validated.append(val)
        elif base_type == "INT64":
            if isinstance(val, bool) or not isinstance(val, int):
                raise TypeError(
                    f"Primary-key column {table.name}.{col.name} expects int (INT64), "
                    f"got {type(val).__name__}"
                )
            validated.append(val)
        else:
            raise TypeError(
                f"Unsupported primary-key type {col.spanner_type!r} on "
                f"{table.name}.{col.name}; only STRING and INT64 are supported"
            )

    return encode_row_key(validated), tuple(validated)
