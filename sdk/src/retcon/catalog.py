"""Dynamic INFORMATION_SCHEMA catalog discovery for business tables (docs/contracts.md §2)."""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any

from google.cloud.spanner_v1 import param_types

from retcon.types import RETCON_STEP_ID_COL

_COLUMNS_SQL = """
SELECT TABLE_NAME, COLUMN_NAME, SPANNER_TYPE, IS_NULLABLE, IS_GENERATED
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = ''
ORDER BY TABLE_NAME, ORDINAL_POSITION
"""

_PK_SQL = """
SELECT TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION
FROM INFORMATION_SCHEMA.INDEX_COLUMNS
WHERE TABLE_SCHEMA = '' AND INDEX_TYPE = 'PRIMARY_KEY'
ORDER BY TABLE_NAME, ORDINAL_POSITION
"""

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

    @property
    def base_type(self) -> str:
        return spanner_base_type(self.spanner_type)

    @property
    def param_type(self) -> Any:
        return spanner_param_type(self.spanner_type)


@dataclass(frozen=True)
class TableSchema:
    """Metadata for a business table discovered from INFORMATION_SCHEMA."""

    name: str
    columns: tuple[ColumnSchema, ...]
    pk_columns: tuple[ColumnSchema, ...]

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
    """Dynamic catalog of business tables (tables carrying RetconStepId)."""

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
    ) -> Catalog:
        """Build a Catalog from INFORMATION_SCHEMA.COLUMNS and INDEX_COLUMNS rows."""
        cols_by_table: dict[str, list[ColumnSchema]] = {}
        for table_name, col_name, spanner_type, is_nullable, is_generated in column_rows:
            nullable = str(is_nullable).upper() == "YES"
            generated = str(is_generated).upper() not in ("NEVER", "", "NONE", "FALSE")
            cols_by_table.setdefault(table_name, []).append(
                ColumnSchema(
                    name=col_name,
                    spanner_type=spanner_type,
                    is_nullable=nullable,
                    is_generated=generated,
                )
            )

        pk_names_by_table: dict[str, list[str]] = {}
        for table_name, col_name, _ordinal in pk_rows:
            pk_names_by_table.setdefault(table_name, []).append(col_name)

        business_tables: dict[str, TableSchema] = {}
        for table_name, cols in cols_by_table.items():
            col_map = {c.name: c for c in cols}
            if RETCON_STEP_ID_COL not in col_map:
                continue
            pk_names = pk_names_by_table.get(table_name, [])
            pk_cols = tuple(col_map[name] for name in pk_names if name in col_map)
            business_tables[table_name] = TableSchema(
                name=table_name,
                columns=tuple(cols),
                pk_columns=pk_cols,
            )
        return cls(business_tables)

    @classmethod
    def load(cls, database: Any) -> Catalog:
        """Query Cloud Spanner INFORMATION_SCHEMA to discover all business tables."""
        with database.snapshot() as snap:
            column_rows = list(snap.execute_sql(_COLUMNS_SQL))
        with database.snapshot() as snap:
            pk_rows = list(snap.execute_sql(_PK_SQL))
        return cls.from_rows(column_rows, pk_rows)
