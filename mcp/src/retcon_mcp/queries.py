"""Operator-registered named queries stored in retcon.NamedQueries (M9.3, D32)."""

from __future__ import annotations

import decimal
import json
import logging
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from google.api_core import exceptions as google_exceptions
from google.cloud.spanner_v1.data_types import JsonObject

from retcon_mcp._internal.catalog import Catalog, spanner_param_type
from retcon_mcp._internal.errors import UnboundedQueryError
from retcon_mcp._internal.reader import check_sql_allowed
from retcon_mcp._internal.rowkey import normalize_base64_bytes
from retcon_mcp._internal.types import (
    TABLE_NAMED_QUERIES,
    TRACKING_MODE_INLINE,
    RowSource,
    normalize_timestamp,
)
from retcon_mcp.schema import coerce_typed_value, spanner_type_to_json_schema

NAMED_QUERY_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,47}$")
_PARAM_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")

SCALAR_PARAM_TYPES = frozenset(
    {
        "STRING",
        "INT64",
        "BOOL",
        "FLOAT64",
        "FLOAT32",
        "BYTES",
        "DATE",
        "TIMESTAMP",
        "JSON",
        "NUMERIC",
        "UUID",
    }
)

_MIN_MAX_ROWS = 1
_MAX_MAX_ROWS = 1000

_logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class NamedQueryParam:
    """Typed parameter definition for a named query."""

    name: str
    type: str
    required: bool = True


@dataclass(frozen=True)
class NamedQuerySpec:
    """Operator-registered parameterized SQL/GQL query loaded from retcon.NamedQueries."""

    name: str
    description: str
    statement: str
    params: tuple[NamedQueryParam, ...]
    sources: tuple[RowSource, ...]
    max_rows: int = 200
    enabled: bool = True


def _decode_json_array(raw: Any, field_name: str) -> list[dict[str, Any]]:
    if isinstance(raw, JsonObject):
        serialized = raw.serialize()
        if not serialized:
            raise ValueError(f"{field_name} JSON is empty or null")
        parsed = json.loads(serialized)
    elif isinstance(raw, str):
        parsed = json.loads(raw)
    elif isinstance(raw, list):
        parsed = raw
    else:
        raise TypeError(f"{field_name} must be a JSON array, got {type(raw).__name__}")

    if not isinstance(parsed, list):
        raise TypeError(f"{field_name} must be a JSON array, got {type(parsed).__name__}")
    for idx, item in enumerate(parsed):
        if not isinstance(item, dict):
            raise TypeError(f"{field_name}[{idx}] must be an object, got {type(item).__name__}")
    return parsed


def _parse_params(raw: Any) -> tuple[NamedQueryParam, ...]:
    items = _decode_json_array(raw, "Params")
    out: list[NamedQueryParam] = []
    for idx, item in enumerate(items):
        name = item.get("name")
        param_type = item.get("type")
        if not isinstance(name, str) or not name.strip():
            raise ValueError(f"Params[{idx}].name must be a non-empty string")
        if not isinstance(param_type, str) or not param_type.strip():
            raise ValueError(f"Params[{idx}].type must be a non-empty string")
        required = item.get("required", True)
        if not isinstance(required, bool):
            raise TypeError(f"Params[{idx}].required must be a boolean")
        out.append(
            NamedQueryParam(
                name=name.strip(),
                type=param_type.strip().upper(),
                required=required,
            )
        )
    return tuple(out)


def _parse_sources(raw: Any) -> tuple[RowSource, ...]:
    items = _decode_json_array(raw, "Sources")
    out: list[RowSource] = []
    for idx, item in enumerate(items):
        table = item.get("table")
        if not isinstance(table, str) or not table.strip():
            raise ValueError(f"Sources[{idx}].table must be a non-empty string")
        key = item.get("key")
        if not isinstance(key, list) or not key:
            raise ValueError(f"Sources[{idx}].key must be a non-empty array of column names")
        cleaned_key: list[str] = []
        for col in key:
            if not isinstance(col, str) or not col.strip():
                raise ValueError(f"Sources[{idx}].key entries must be non-empty strings")
            cleaned_key.append(col.strip())
        step = item.get("step")
        if step is not None:
            if not isinstance(step, str):
                raise TypeError(f"Sources[{idx}].step must be a string or null")
            step = step.strip() or None
        out.append(RowSource(table=table.strip(), key=tuple(cleaned_key), step=step))
    return tuple(out)


def load_named_queries(database: Any) -> list[NamedQuerySpec]:
    """Load enabled named queries from retcon.NamedQueries ordered by QueryName.

    Returns an empty list with a warning when retcon.NamedQueries does not exist yet
    (pre-M9.3 schema). Individual malformed rows are logged as errors and skipped.
    """
    if database is None:
        return []

    sql = (
        "SELECT QueryName, Description, Statement, Params, Sources, MaxRows, Enabled "
        f"FROM {TABLE_NAMED_QUERIES} "
        "WHERE Enabled = TRUE "
        "ORDER BY QueryName"
    )
    try:
        with database.snapshot() as snap:
            rows = list(snap.execute_sql(sql))
    except (google_exceptions.NotFound, google_exceptions.InvalidArgument) as exc:
        if "namedqueries" in str(exc).lower():
            _logger.warning("Skipping %s lookup (table not found): %s", TABLE_NAMED_QUERIES, exc)
            return []
        raise

    specs: list[NamedQuerySpec] = []
    for row in rows:
        query_name = row[0] if len(row) > 0 else None
        try:
            if len(row) != 7:
                raise ValueError(f"expected 7 columns, got {len(row)}")
            name, description, statement, raw_params, raw_sources, max_rows, enabled = row
            if not isinstance(name, str):
                raise TypeError("QueryName must be a string")
            if description is not None and not isinstance(description, str):
                raise TypeError("Description must be a string or null")
            if not isinstance(statement, str):
                raise TypeError("Statement must be a string")
            if isinstance(max_rows, bool) or not isinstance(max_rows, int):
                raise TypeError(f"MaxRows must be an integer, got {type(max_rows).__name__}")
            if not isinstance(enabled, bool):
                raise TypeError(f"Enabled must be a boolean, got {type(enabled).__name__}")
            if not enabled:
                continue
            params = _parse_params(raw_params)
            sources = _parse_sources(raw_sources)
            specs.append(
                NamedQuerySpec(
                    name=name.strip(),
                    description=(description or "").strip(),
                    statement=statement.strip(),
                    params=params,
                    sources=sources,
                    max_rows=max_rows,
                    enabled=enabled,
                )
            )
        except Exception as exc:  # noqa: BLE001
            _logger.error("Skipping malformed named query %r: %s", query_name, exc)
    return specs


def validate_named_query(spec: NamedQuerySpec, catalog: Catalog) -> str | None:
    """Validate a NamedQuerySpec against a Catalog. Returns None if valid, else a reason."""
    if not isinstance(spec.name, str) or not NAMED_QUERY_NAME_RE.match(spec.name):
        return f"invalid query name {spec.name!r} (must match {NAMED_QUERY_NAME_RE.pattern})"
    if not isinstance(spec.statement, str) or not spec.statement.strip():
        return "statement must be non-empty"
    try:
        check_sql_allowed(spec.statement)
    except (UnboundedQueryError, ValueError) as exc:
        return str(exc)

    if (
        isinstance(spec.max_rows, bool)
        or not isinstance(spec.max_rows, int)
        or not (_MIN_MAX_ROWS <= spec.max_rows <= _MAX_MAX_ROWS)
    ):
        return (
            f"max_rows must be between {_MIN_MAX_ROWS} and {_MAX_MAX_ROWS} (got {spec.max_rows!r})"
        )

    if not spec.sources:
        return "sources must contain at least one entry"

    for src in spec.sources:
        if src.table not in catalog:
            return f"source table {src.table!r} is not in catalog"
        table_meta = catalog.get_table(src.table)
        if len(src.key) != len(table_meta.pk_columns):
            return (
                f"source table {src.table!r} expects {len(table_meta.pk_columns)} "
                f"primary-key column(s), got {len(src.key)}"
            )
        if any(not isinstance(col, str) or not col.strip() for col in src.key):
            return f"source table {src.table!r} contains an empty key column name"
        if len(set(src.key)) != len(src.key):
            return f"source table {src.table!r} contains duplicate key columns"
        if table_meta.tracking_mode == TRACKING_MODE_INLINE and (
            src.step is None or not src.step.strip()
        ):
            return f"source table {src.table!r} is INLINE and requires a non-empty step column"

    seen_params: set[str] = set()
    for param in spec.params:
        if not isinstance(param.name, str) or not _PARAM_NAME_RE.match(param.name):
            return f"invalid parameter name {param.name!r} (must match {_PARAM_NAME_RE.pattern})"
        if param.name in seen_params:
            return f"duplicate parameter name {param.name!r}"
        seen_params.add(param.name)
        if not isinstance(param.type, str) or param.type.strip().upper() not in SCALAR_PARAM_TYPES:
            return f"invalid scalar parameter type {param.type!r} for parameter {param.name!r}"

    return None


def build_named_query_input_schema(spec: NamedQuerySpec) -> dict[str, Any]:
    """Build the JSON Schema for an MCP run_<name> tool."""
    required_params = [param.name for param in spec.params if param.required]
    params_properties = {
        param.name: spanner_type_to_json_schema(
            param.type.strip().upper(), nullable=not param.required
        )
        for param in spec.params
    }
    return {
        "type": "object",
        "properties": {
            "turn_id": {"type": "string", "minLength": 1},
            "params": {
                "type": "object",
                "properties": params_properties,
                "required": required_params,
                "additionalProperties": False,
            },
        },
        "required": ["turn_id"] + (["params"] if required_params else []),
        "additionalProperties": False,
    }


def coerce_named_query_params(
    spec: NamedQuerySpec,
    raw_params: Any,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Validate and coerce raw MCP params into (params, param_types) for Turn.sql()."""
    if raw_params is None:
        raw_map: Mapping[str, Any] = {}
    elif isinstance(raw_params, Mapping):
        raw_map = raw_params
    else:
        raise TypeError(f"params for query {spec.name!r} must be an object")

    param_map = {param.name: param for param in spec.params}
    unknown = sorted(set(raw_map.keys()) - set(param_map.keys()))
    if unknown:
        raise ValueError(f"Unknown parameter(s) {unknown} for query {spec.name!r}")

    missing = [param.name for param in spec.params if param.required and param.name not in raw_map]
    if missing:
        raise ValueError(f"Missing required parameter(s) {missing} for query {spec.name!r}")

    coerced_params: dict[str, Any] = {}
    param_types_map: dict[str, Any] = {}
    for param in spec.params:
        if param.name not in raw_map:
            continue
        p_type = param.type.strip().upper()
        raw_val = raw_map[param.name]
        if raw_val is None and param.required:
            raise ValueError(f"Parameter {param.name!r} for query {spec.name!r} cannot be null")
        try:
            coerced = coerce_typed_value(raw_val, p_type, param.name)
        except decimal.InvalidOperation as exc:
            raise ValueError(
                f"Parameter {param.name!r} for query {spec.name!r} is not a valid NUMERIC: {exc}"
            ) from exc

        if coerced is not None:
            if p_type == "UUID":
                coerced = str(coerced)
            elif p_type == "BYTES":
                coerced = normalize_base64_bytes(coerced)
            elif p_type == "TIMESTAMP":
                coerced = normalize_timestamp(coerced)
            elif p_type == "NUMERIC":
                coerced = decimal.Decimal(coerced)
            elif p_type == "JSON" and not isinstance(coerced, JsonObject):
                coerced = JsonObject(coerced)

        coerced_params[param.name] = coerced
        param_types_map[param.name] = spanner_param_type(p_type)

    return coerced_params, param_types_map
