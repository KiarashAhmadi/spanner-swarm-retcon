"""Dynamic INFORMATION_SCHEMA catalog discovery for business tables (docs/contracts.md, "Table discovery and tracking modes")."""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any

from google.cloud.spanner_v1 import param_types

from retcon_mcp._internal.types import (
    POLICY_MVCC_RESTORE,
    RETCON_STEP_ID_COL,
    SCHEMA_RETCON,
    SYSTEM_SCHEMAS,
    TABLE_TABLE_POLICIES,
    TABLE_TRACKED_TABLES,
    TRACKING_MODE_INLINE,
    VALID_POLICIES,
    VALID_TRACKING_MODES,
)

_COLUMNS_SQL = f"""
SELECT c.TABLE_SCHEMA, c.TABLE_NAME, c.COLUMN_NAME, c.SPANNER_TYPE, c.IS_NULLABLE, c.IS_GENERATED
FROM INFORMATION_SCHEMA.COLUMNS c
JOIN INFORMATION_SCHEMA.TABLES t
  ON c.TABLE_CATALOG = t.TABLE_CATALOG
 AND c.TABLE_SCHEMA = t.TABLE_SCHEMA
 AND c.TABLE_NAME = t.TABLE_NAME
WHERE t.TABLE_TYPE = 'BASE TABLE'
  AND c.TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', '{SCHEMA_RETCON}')
ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, c.ORDINAL_POSITION
"""

_PK_SQL = f"""
SELECT ic.TABLE_SCHEMA, ic.TABLE_NAME, ic.COLUMN_NAME, ic.ORDINAL_POSITION
FROM INFORMATION_SCHEMA.INDEX_COLUMNS ic
JOIN INFORMATION_SCHEMA.TABLES t
  ON ic.TABLE_CATALOG = t.TABLE_CATALOG
 AND ic.TABLE_SCHEMA = t.TABLE_SCHEMA
 AND ic.TABLE_NAME = t.TABLE_NAME
WHERE t.TABLE_TYPE = 'BASE TABLE'
  AND ic.TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', '{SCHEMA_RETCON}')
  AND ic.INDEX_TYPE = 'PRIMARY_KEY'
  AND ic.ORDINAL_POSITION IS NOT NULL
ORDER BY ic.TABLE_SCHEMA, ic.TABLE_NAME, ic.ORDINAL_POSITION
"""

_TRACKED_TABLES_SQL = f"""
SELECT TableName, TrackingMode
FROM {TABLE_TRACKED_TABLES}
ORDER BY TableName
"""

_TABLE_POLICIES_SQL = f"""
SELECT TableName, Policy
FROM {TABLE_TABLE_POLICIES}
ORDER BY TableName
"""

_COLUMN_OPTIONS_SQL = f"""
SELECT co.TABLE_SCHEMA, co.TABLE_NAME, co.COLUMN_NAME, co.OPTION_NAME, co.OPTION_VALUE
FROM INFORMATION_SCHEMA.COLUMN_OPTIONS co
JOIN INFORMATION_SCHEMA.TABLES t
  ON co.TABLE_CATALOG = t.TABLE_CATALOG
 AND co.TABLE_SCHEMA = t.TABLE_SCHEMA
 AND co.TABLE_NAME = t.TABLE_NAME
WHERE t.TABLE_TYPE = 'BASE TABLE'
  AND co.TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'SPANNER_SYS', '{SCHEMA_RETCON}')
  AND LOWER(co.OPTION_NAME) = 'allow_commit_timestamp'
ORDER BY co.TABLE_SCHEMA, co.TABLE_NAME, co.COLUMN_NAME
"""


def canonical_table_name(schema: str, table_name: str) -> str:
    """Return canonical table name ('table' for default schema, else 'schema.table')."""
    return f"{schema}.{table_name}" if schema else table_name


_ARRAY_RE = re.compile(r"^ARRAY<(.+?)>(?:\(.*\))?$", re.IGNORECASE)
_SCALAR_BASE_RE = re.compile(r"^([A-Z0-9_]+)", re.IGNORECASE)

_SCALAR_PARAM_TYPES: dict[str, Any] = {
    "STRING": param_types.STRING,
    "INT64": param_types.INT64,
    "BOOL": param_types.BOOL,
    "FLOAT64": param_types.FLOAT64,
    "FLOAT32": param_types.FLOAT32,
    "BYTES": param_types.BYTES,
    "DATE": param_types.DATE,
    "TIMESTAMP": param_types.TIMESTAMP,
    "JSON": param_types.JSON,
    "NUMERIC": param_types.NUMERIC,
    "UUID": param_types.UUID,
}


def spanner_base_type(spanner_type: str) -> str:
    """Return the normalized base Spanner type name (e.g. 'STRING(128)' -> 'STRING')."""
    stripped = spanner_type.strip()
    if stripped.upper().startswith("ARRAY<"):
        return "ARRAY"
    match = _SCALAR_BASE_RE.match(stripped)
    if not match:
        return stripped.upper()
    return match.group(1).upper()


def spanner_param_type(spanner_type: str) -> Any:
    """Map a Spanner INFORMATION_SCHEMA SPANNER_TYPE string to a spanner param_types Type."""
    stripped = spanner_type.strip()
    array_match = _ARRAY_RE.match(stripped)
    if array_match:
        inner = array_match.group(1).strip()
        return param_types.Array(spanner_param_type(inner))
    base = spanner_base_type(stripped)
    if base not in _SCALAR_PARAM_TYPES:
        raise ValueError(f"Unsupported Spanner column type: {spanner_type!r}")
    return _SCALAR_PARAM_TYPES[base]


@dataclass(frozen=True)
class ColumnSchema:
    """Metadata for a single table column discovered from INFORMATION_SCHEMA."""

    name: str
    spanner_type: str
    is_nullable: bool = True
    is_generated: bool = False
    allow_commit_timestamp: bool = False

    @property
    def base_type(self) -> str:
        return spanner_base_type(self.spanner_type)

    @property
    def param_type(self) -> Any:
        return spanner_param_type(self.spanner_type)


@dataclass(frozen=True)
class TableSchema:
    """Metadata for a business table discovered from INFORMATION_SCHEMA / retcon.TrackedTables."""

    name: str
    columns: tuple[ColumnSchema, ...]
    pk_columns: tuple[ColumnSchema, ...]
    schema: str = ""
    raw_name: str = ""
    tracking_mode: str = TRACKING_MODE_INLINE
    policy: str = POLICY_MVCC_RESTORE

    def __post_init__(self) -> None:
        if "." in self.name:
            inferred_schema, inferred_raw = self.name.split(".", 1)
            if not self.schema:
                object.__setattr__(self, "schema", inferred_schema)
            if not self.raw_name:
                object.__setattr__(self, "raw_name", inferred_raw)
        elif not self.raw_name:
            object.__setattr__(self, "raw_name", self.name)

    @property
    def non_generated_columns(self) -> tuple[ColumnSchema, ...]:
        return tuple(c for c in self.columns if not c.is_generated)

    @property
    def readable_column_names(self) -> list[str]:
        return [c.name for c in self.columns if not c.is_generated]

    @property
    def pk_column_names(self) -> list[str]:
        return [c.name for c in self.pk_columns]

    @property
    def column_map(self) -> dict[str, ColumnSchema]:
        return {c.name: c for c in self.columns}


class Catalog:
    """Dynamic catalog of business tables (retcon.TrackedTables + inline RetconStepId tables)."""

    def __init__(self, tables: dict[str, TableSchema]) -> None:
        self._tables = dict(tables)

    @property
    def tables(self) -> dict[str, TableSchema]:
        return dict(self._tables)

    def get_table(self, name: str) -> TableSchema:
        try:
            return self._tables[name]
        except KeyError as exc:
            raise KeyError(
                f"Table {name!r} is not a discovered business table (known: {sorted(self._tables)})"
            ) from exc

    def __contains__(self, name: str) -> bool:
        return name in self._tables

    @classmethod
    def from_rows(
        cls,
        column_rows: Iterable[Sequence[Any]],
        pk_rows: Iterable[Sequence[Any]],
        tracked_rows: Iterable[Sequence[Any]] = (),
        policy_rows: Iterable[Sequence[Any]] = (),
        column_option_rows: Iterable[Sequence[Any]] = (),
    ) -> Catalog:
        """Build a Catalog from INFORMATION_SCHEMA, TrackedTables, and TablePolicies rows."""
        allow_commit_ts: dict[tuple[str, str], bool] = {}
        for table_schema, table_name, col_name, option_name, option_value in column_option_rows:
            schema_str = "" if table_schema is None else str(table_schema)
            if schema_str in SYSTEM_SCHEMAS:
                continue
            if str(option_name).strip().lower() != "allow_commit_timestamp":
                continue
            canonical = canonical_table_name(schema_str, str(table_name))
            enabled = option_value is True or (
                isinstance(option_value, str) and option_value.strip().upper() == "TRUE"
            )
            allow_commit_ts[(canonical, str(col_name))] = enabled

        cols_by_table: dict[str, list[ColumnSchema]] = {}
        meta_by_table: dict[str, tuple[str, str]] = {}
        for row in column_rows:
            table_schema, table_name, col_name, spanner_type, is_nullable, is_generated = row
            schema_str = "" if table_schema is None else str(table_schema)
            if schema_str in SYSTEM_SCHEMAS:
                continue
            raw_name = str(table_name)
            canonical = canonical_table_name(schema_str, raw_name)
            nullable = str(is_nullable).upper() == "YES"
            generated = str(is_generated).upper() not in ("NEVER", "", "NONE", "FALSE")
            allows_commit = (
                not generated
                and spanner_base_type(str(spanner_type)) == "TIMESTAMP"
                and allow_commit_ts.get((canonical, str(col_name)), False)
            )
            meta_by_table.setdefault(canonical, (schema_str, raw_name))
            cols_by_table.setdefault(canonical, []).append(
                ColumnSchema(
                    name=col_name,
                    spanner_type=spanner_type,
                    is_nullable=nullable,
                    is_generated=generated,
                    allow_commit_timestamp=allows_commit,
                )
            )

        pk_entries_by_table: dict[str, list[tuple[int, str]]] = {}
        for table_schema, table_name, col_name, ordinal in pk_rows:
            schema_str = "" if table_schema is None else str(table_schema)
            if schema_str in SYSTEM_SCHEMAS:
                continue
            canonical = canonical_table_name(schema_str, str(table_name))
            pk_entries_by_table.setdefault(canonical, []).append((int(ordinal), str(col_name)))

        tracked_modes: dict[str, str] = {}
        for table_name, tracking_mode in tracked_rows:
            mode = str(tracking_mode).upper()
            if mode not in VALID_TRACKING_MODES:
                raise ValueError(
                    f"Invalid tracking mode {tracking_mode!r} for table {table_name!r}; "
                    f"expected one of {sorted(VALID_TRACKING_MODES)}"
                )
            tracked_modes[str(table_name)] = mode

        policies: dict[str, str] = {}
        for table_name, policy_val in policy_rows:
            pol = str(policy_val).upper()
            if pol not in VALID_POLICIES:
                raise ValueError(
                    f"Invalid table policy {policy_val!r} for table {table_name!r}; "
                    f"expected one of {sorted(VALID_POLICIES)}"
                )
            policies[str(table_name)] = pol

        business_tables: dict[str, TableSchema] = {}
        for canonical, cols in cols_by_table.items():
            col_map = {c.name: c for c in cols}
            if canonical in tracked_modes:
                tracking_mode = tracked_modes[canonical]
            elif RETCON_STEP_ID_COL in col_map:
                tracking_mode = TRACKING_MODE_INLINE
            else:
                continue
            schema_str, raw_name = meta_by_table[canonical]
            pk_entries = sorted(pk_entries_by_table.get(canonical, []), key=lambda item: item[0])
            pk_cols = tuple(col_map[name] for _ord, name in pk_entries if name in col_map)
            business_tables[canonical] = TableSchema(
                name=canonical,
                columns=tuple(cols),
                pk_columns=pk_cols,
                schema=schema_str,
                raw_name=raw_name,
                tracking_mode=tracking_mode,
                policy=policies.get(canonical, POLICY_MVCC_RESTORE),
            )
        return cls(business_tables)

    @classmethod
    def load(cls, database: Any) -> Catalog:
        """Query Cloud Spanner INFORMATION_SCHEMA, retcon.TrackedTables, and retcon.TablePolicies."""
        with database.snapshot(multi_use=True) as snap:
            column_rows = list(snap.execute_sql(_COLUMNS_SQL))
            pk_rows = list(snap.execute_sql(_PK_SQL))
            tracked_rows = list(snap.execute_sql(_TRACKED_TABLES_SQL))
            policy_rows = list(snap.execute_sql(_TABLE_POLICIES_SQL))
            column_option_rows = list(snap.execute_sql(_COLUMN_OPTIONS_SQL))
        return cls.from_rows(
            column_rows,
            pk_rows,
            tracked_rows,
            policy_rows,
            column_option_rows,
        )
