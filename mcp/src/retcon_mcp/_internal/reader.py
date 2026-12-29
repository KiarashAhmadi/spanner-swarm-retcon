"""Consistent-snapshot reader, query-scope capture, and early quarantine checks (M1.1)."""

from __future__ import annotations

import datetime
import decimal
import itertools
import re
import uuid
from collections.abc import Mapping, Sequence
from typing import Any

from google.cloud import spanner
from google.cloud.spanner_v1 import param_types
from google.cloud.spanner_v1.data_types import JsonObject

from retcon_mcp._internal.catalog import Catalog, TableSchema
from retcon_mcp._internal.errors import (
    QuarantinedError,
    TransactionStateError,
    UnboundedQueryError,
)
from retcon_mcp._internal.rowkey import (
    encode_row_key_typed,
    extract_table_key,
    normalize_base64_bytes,
)
from retcon_mcp._internal.types import (
    AGGREGATE_ROW_LIMIT,
    HANDOFF_CANCELLED,
    RETCON_STEP_ID_COL,
    SCOPE_AGGREGATE,
    SCOPE_GET,
    SCOPE_QUERY,
    SCOPE_SQL,
    SCOPE_VECTOR,
    STATUS_QUARANTINED,
    TABLE_AGENT_STEPS,
    TABLE_HANDOFFS,
    TABLE_QUARANTINED_ROWS,
    TABLE_ROW_HEADS,
    TRACKING_COLUMNS,
    TRACKING_MODE_SIDECAR,
    UNTRACKED_STEP_ID,
    ReadRecord,
    RowSource,
    ScopeRecord,
    format_date_iso,
    format_timestamp_rfc3339_utc,
    normalize_timestamp,
    parse_date_iso,
    parse_timestamp_rfc3339,
)

_AGGREGATE_OPS = frozenset({"COUNT", "SUM", "MIN", "MAX", "AVG"})

# Primary-key-seeking early-quarantine branch against retcon.QuarantinedRows
# (PK: TableName, RowKey, IncidentId).
EARLY_QUARANTINED_ROWS_BRANCH_SQL = (
    "SELECT 'ROW' AS Kind, CONCAT(q.TableName, ':', q.RowKey) AS Id "
    "FROM ("
    "  SELECT t AS TableName, k AS RowKey "
    "  FROM UNNEST(@q_tables) AS t WITH OFFSET pos "
    "  JOIN UNNEST(@q_keys) AS k WITH OFFSET pos2 ON pos = pos2"
    ") r "
    f"JOIN@{{JOIN_METHOD=APPLY_JOIN}} {TABLE_QUARANTINED_ROWS} q "
    "  ON q.TableName = r.TableName AND q.RowKey = r.RowKey "
    "WHERE q.PoisonTs <= @q_snapshot_ts "
    "  AND (q.RestoredTs IS NULL OR @q_snapshot_ts < q.RestoredTs)"
)

_ORDER_BY_ITEM_RE = re.compile(
    r"^\s*`?([A-Za-z_][A-Za-z0-9_]*)`?(?:\s+(ASC|DESC))?\s*$", re.IGNORECASE
)

_DISALLOWED_SQL_PATTERNS = (
    re.compile(r"\bGROUP\s+BY\b", re.IGNORECASE),
    re.compile(r"\bHAVING\b", re.IGNORECASE),
    re.compile(
        r"\b("
        r"COUNT|SUM|AVG|MIN|MAX|ANY_VALUE|ARRAY_AGG|"
        r"BIT_AND|BIT_OR|BIT_XOR|COUNTIF|LOGICAL_AND|LOGICAL_OR|"
        r"STRING_AGG|CORR|COVAR_POP|COVAR_SAMP|"
        r"STDDEV|STDDEV_POP|STDDEV_SAMP|VAR_POP|VAR_SAMP|VARIANCE|"
        r"APPROX_COUNT_DISTINCT"
        r")\s*\(",
        re.IGNORECASE,
    ),
)

# Lexer that strips comments, string literals, and backtick identifiers before checking SQL.
_SQL_STRIP_RE = re.compile(
    r"--[^\n]*"
    r"|#[^\n]*"
    r"|/\*[\s\S]*?\*/"
    r"|(?:[rRbB]{0,2})'''[\s\S]*?'''"
    r'|(?:[rRbB]{0,2})"""[\s\S]*?"""'
    r"|(?:[rRbB]{0,2})'(?:\\.|[^'\\])*'"
    r'|(?:[rRbB]{0,2})"(?:\\.|[^"\\])*"'
    r"|`(?:\\.|[^`\\])*`"
)


def check_sql_allowed(statement: str) -> None:
    """Reject aggregates, GROUP BY, and HAVING in agent SQL/GQL queries (I11)."""
    if not statement or not statement.strip():
        raise ValueError("SQL statement must be non-empty")

    def _replace(match: re.Match[str]) -> str:
        token = match.group(0)
        if token.startswith("`"):
            return " _IDENT_ "
        return " "

    cleaned = _SQL_STRIP_RE.sub(_replace, statement)
    for pattern in _DISALLOWED_SQL_PATTERNS:
        found = pattern.search(cleaned)
        if found:
            raise UnboundedQueryError(
                f"Disallowed aggregate or grouping construct in turn.sql(): {found.group(0)!r} "
                "(I11: agent tools cannot run unbounded aggregates)"
            )


def _quote_ident(name: str) -> str:
    return f"`{name}`"


def _quote_table_name(name: str) -> str:
    """Quote each dot-separated segment of a canonical table name (e.g. `app`.`Assets`)."""
    parts = name.split(".")
    if not parts or len(parts) > 2 or any(not part for part in parts):
        raise ValueError(f"Invalid canonical table name: {name!r}")
    return ".".join(_quote_ident(part) for part in parts)


def _json_safe(value: Any) -> Any:
    """Convert filter values into JSON-serializable primitives for retcon.StepScopes.Filters (I10)."""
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
        return value.serialize()
    if isinstance(value, Mapping):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    return str(value)


def _encode_where_value(value: Any, base_type: str, col_name: str) -> Any:
    """Normalize a parameterized equality filter value for google-cloud-spanner."""
    if base_type == "UUID":
        if isinstance(value, uuid.UUID):
            return str(value)
        if isinstance(value, str):
            return str(uuid.UUID(value))
        raise TypeError(f"UUID filter on {col_name!r} expects uuid.UUID or str")
    if base_type == "BYTES":
        return normalize_base64_bytes(value)
    if base_type == "TIMESTAMP":
        if isinstance(value, datetime.datetime):
            return normalize_timestamp(value)
        if isinstance(value, str):
            return parse_timestamp_rfc3339(value)
        raise TypeError(f"TIMESTAMP filter on {col_name!r} expects datetime or RFC 3339 str")
    if base_type == "DATE":
        if isinstance(value, datetime.datetime):
            raise TypeError(f"DATE filter on {col_name!r} expects datetime.date, not datetime")
        if isinstance(value, datetime.date):
            return value
        if isinstance(value, str):
            return parse_date_iso(value)
        raise TypeError(f"DATE filter on {col_name!r} expects datetime.date or YYYY-MM-DD str")
    if base_type == "BOOL":
        if not isinstance(value, bool):
            raise TypeError(f"BOOL filter on {col_name!r} expects bool")
        return value
    if base_type == "NUMERIC":
        if isinstance(value, decimal.Decimal):
            return value
        if isinstance(value, bool) or not isinstance(value, (int, str)):
            raise TypeError(f"NUMERIC filter on {col_name!r} expects Decimal, int, or str")
        return decimal.Decimal(value)
    return value


def normalize_scope_filters(where: Mapping[str, Any] | None) -> dict[str, Any]:
    """Normalize equality filter values for StepScopes.Filters."""
    if not where:
        return {}
    return {str(k): _json_safe(v) for k, v in where.items()}


def _build_where_clause(
    table: TableSchema,
    where: Mapping[str, Any] | None,
    param_prefix: str = "w",
) -> tuple[list[str], dict[str, Any], dict[str, Any]]:
    """Build parameterized equality predicates validated against table metadata."""
    clauses: list[str] = []
    params: dict[str, Any] = {}
    p_types: dict[str, Any] = {}
    if not where:
        return clauses, params, p_types

    col_map = table.column_map
    for idx, (col_name, value) in enumerate(where.items()):
        if col_name not in col_map:
            raise ValueError(f"Unknown column {col_name!r} on table {table.name!r}")
        col = col_map[col_name]
        if value is None:
            clauses.append(f"{_quote_ident(col_name)} IS NULL")
        else:
            pname = f"{param_prefix}_{idx}"
            clauses.append(f"{_quote_ident(col_name)} = @{pname}")
            params[pname] = _encode_where_value(value, col.base_type, col_name)
            p_types[pname] = col.param_type
    return clauses, params, p_types


def _build_order_by_clause(table: TableSchema, order_by: str | None) -> str:
    """Validate and format an ORDER BY clause against the table's known columns."""
    if not order_by:
        return ""
    col_map = table.column_map
    parts: list[str] = []
    for raw_item in order_by.split(","):
        match = _ORDER_BY_ITEM_RE.match(raw_item)
        if not match:
            raise ValueError(f"Invalid order_by expression: {raw_item!r}")
        col_name = match.group(1)
        direction = match.group(2)
        if col_name not in col_map:
            raise ValueError(f"Unknown order_by column {col_name!r} on table {table.name!r}")
        if direction:
            parts.append(f"{_quote_ident(col_name)} {direction.upper()}")
        else:
            parts.append(_quote_ident(col_name))
    return " ORDER BY " + ", ".join(parts)


def _extract_read_timestamp(results: Any) -> datetime.datetime:
    """Extract and normalize the Spanner read timestamp from a StreamedResultSet."""
    metadata = getattr(results, "metadata", None)
    if metadata is None:
        raise RuntimeError("Spanner result set did not return metadata with a read timestamp")
    txn_meta = getattr(metadata, "transaction", None)
    read_ts = getattr(txn_meta, "read_timestamp", None) if txn_meta is not None else None
    if read_ts is None:
        raise RuntimeError("Spanner result set metadata did not include transaction.read_timestamp")
    return normalize_timestamp(read_ts)


def _is_sidecar(table_meta: TableSchema) -> bool:
    return table_meta.tracking_mode == TRACKING_MODE_SIDECAR


def _readable_columns_for_mode(table_meta: TableSchema) -> list[str]:
    if _is_sidecar(table_meta):
        return [c for c in table_meta.readable_column_names if c not in TRACKING_COLUMNS]
    return table_meta.readable_column_names


def _row_to_dict(columns: Sequence[str], row: Sequence[Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for col, val in zip(columns, row, strict=True):
        if isinstance(val, datetime.datetime):
            out[col] = normalize_timestamp(val)
        else:
            out[col] = val
    return out


class SnapshotReader:
    """Consistent single-snapshot reader with lineage/scope capture and early quarantine checks.

    - The first read opens a strong single-use snapshot and captures its Spanner read timestamp.
    - Every subsequent read in the turn opens a single-use snapshot at that exact timestamp,
      so all reads see one consistent snapshot while never holding a transaction open during
      LLM calls (I3).
    - Every read runs a strong quarantine check and raises QuarantinedError early (D8).
    - Only IDs, query scopes, and timestamps are captured in lineage (I10).
    """

    def __init__(
        self,
        database: Any,
        catalog: Catalog,
        *,
        prev_step_id: str | None = None,
        consumed_handoff_id: str | None = None,
        consumed_handoff_step_id: str | None = None,
    ) -> None:
        self._database = database
        self._catalog = catalog
        self._prev_step_id = prev_step_id
        self._consumed_handoff_id = consumed_handoff_id
        self._consumed_handoff_step_id = consumed_handoff_step_id
        self._snapshot_ts: datetime.datetime | None = None
        self._reads: list[ReadRecord] = []
        self._checked_rows: set[tuple[str, str]] = set()
        self._scopes: list[ScopeRecord] = []

    @property
    def snapshot_ts(self) -> datetime.datetime | None:
        return self._snapshot_ts

    @property
    def reads(self) -> tuple[ReadRecord, ...]:
        return tuple(self._reads)

    @property
    def checked_rows(self) -> frozenset[tuple[str, str]]:
        return frozenset(self._checked_rows)

    @property
    def scopes(self) -> tuple[ScopeRecord, ...]:
        return tuple(self._scopes)

    def export_state(self) -> dict[str, Any]:
        """Export snapshot timestamp, read lineage, checked rows, and scopes as JSON-safe state."""
        return {
            "snapshot_ts": (
                format_timestamp_rfc3339_utc(self._snapshot_ts)
                if self._snapshot_ts is not None
                else None
            ),
            "reads": [
                {
                    "table": r.table,
                    "row_key": r.row_key,
                    "source_step_id": r.source_step_id,
                    "snapshot_ts": format_timestamp_rfc3339_utc(r.snapshot_ts),
                }
                for r in self._reads
            ],
            "checked_rows": sorted([t, k] for t, k in self._checked_rows),
            "scopes": [
                {
                    "table": s.table,
                    "kind": s.kind,
                    "filters": dict(s.filters),
                    "row_limit": s.row_limit,
                    "snapshot_ts": format_timestamp_rfc3339_utc(s.snapshot_ts),
                }
                for s in self._scopes
            ],
        }

    def restore_state(self, state: Mapping[str, Any]) -> None:
        """Restore previously exported state into a fresh SnapshotReader before any reads."""
        if self._snapshot_ts is not None or self._reads or self._checked_rows or self._scopes:
            raise TransactionStateError(
                "Cannot restore reader state after reads or snapshot timestamp have been recorded"
            )
        if not isinstance(state, Mapping):
            raise TypeError(f"state must be a mapping, got {type(state).__name__}")

        raw_snapshot_ts = state.get("snapshot_ts")
        if raw_snapshot_ts is None:
            snapshot_ts: datetime.datetime | None = None
        elif isinstance(raw_snapshot_ts, str):
            snapshot_ts = parse_timestamp_rfc3339(raw_snapshot_ts)
        else:
            raise TypeError(
                f"state['snapshot_ts'] must be an RFC 3339 string or None, "
                f"got {type(raw_snapshot_ts).__name__}"
            )

        raw_reads = state.get("reads", [])
        if not isinstance(raw_reads, list):
            raise TypeError("state['reads'] must be a list")
        reads: list[ReadRecord] = []
        for entry in raw_reads:
            if not isinstance(entry, Mapping):
                raise TypeError("each entry in state['reads'] must be a mapping")
            table = entry.get("table")
            row_key = entry.get("row_key")
            source_step_id = entry.get("source_step_id")
            r_ts = entry.get("snapshot_ts")
            if (
                not isinstance(table, str)
                or not isinstance(row_key, str)
                or not isinstance(source_step_id, str)
                or not isinstance(r_ts, str)
            ):
                raise TypeError(f"Invalid read record in exported state: {entry!r}")
            reads.append(
                ReadRecord(
                    table=table,
                    row_key=row_key,
                    source_step_id=source_step_id,
                    snapshot_ts=parse_timestamp_rfc3339(r_ts),
                )
            )

        raw_checked = state.get("checked_rows", [])
        if not isinstance(raw_checked, list):
            raise TypeError("state['checked_rows'] must be a list")
        checked_rows: set[tuple[str, str]] = set()
        for pair in raw_checked:
            if (
                not isinstance(pair, (list, tuple))
                or len(pair) != 2
                or not isinstance(pair[0], str)
                or not isinstance(pair[1], str)
            ):
                raise ValueError(f"Invalid checked_rows entry in exported state: {pair!r}")
            checked_rows.add((pair[0], pair[1]))

        raw_scopes = state.get("scopes", [])
        if not isinstance(raw_scopes, list):
            raise TypeError("state['scopes'] must be a list")
        scopes: list[ScopeRecord] = []
        for entry in raw_scopes:
            if not isinstance(entry, Mapping):
                raise TypeError("each entry in state['scopes'] must be a mapping")
            table = entry.get("table")
            kind = entry.get("kind")
            filters = entry.get("filters")
            row_limit = entry.get("row_limit")
            s_ts = entry.get("snapshot_ts")
            if (
                not isinstance(table, str)
                or not isinstance(kind, str)
                or not isinstance(filters, Mapping)
                or (
                    row_limit is not None
                    and (isinstance(row_limit, bool) or not isinstance(row_limit, int))
                )
                or not isinstance(s_ts, str)
            ):
                raise ValueError(f"Invalid scope record in exported state: {entry!r}")
            scopes.append(
                ScopeRecord(
                    table=table,
                    kind=kind,
                    filters=dict(filters),
                    row_limit=row_limit,
                    snapshot_ts=parse_timestamp_rfc3339(s_ts),
                )
            )

        self._snapshot_ts = snapshot_ts
        self._reads = reads
        self._checked_rows = checked_rows
        self._scopes = scopes

    def _open_snapshot(self) -> Any:
        if self._snapshot_ts is None:
            return self._database.snapshot()
        return self._database.snapshot(read_timestamp=self._snapshot_ts)

    def _capture_snapshot_ts(self, results: Any) -> datetime.datetime:
        if self._snapshot_ts is None:
            self._snapshot_ts = _extract_read_timestamp(results)
        return self._snapshot_ts

    def _lookup_sidecar_step_ids(self, table_name: str, row_keys: Sequence[str]) -> dict[str, str]:
        """Batch-read LastStepId from retcon.RowHeads at the turn's exact snapshot_ts."""
        unique_keys = sorted(set(row_keys))
        if not unique_keys:
            return {}
        sql = (
            f"SELECT RowKey, LastStepId FROM {TABLE_ROW_HEADS} "
            "WHERE TableName = @rh_table AND RowKey IN UNNEST(@rh_keys)"
        )
        with self._open_snapshot() as snap:
            rows = list(
                snap.execute_sql(
                    sql,
                    params={"rh_table": table_name, "rh_keys": unique_keys},
                    param_types={
                        "rh_table": param_types.STRING,
                        "rh_keys": param_types.Array(param_types.STRING),
                    },
                )
            )
        return {str(row[0]): str(row[1]) for row in rows}

    def _build_read_records(
        self,
        table_meta: TableSchema,
        row_dicts: Sequence[dict[str, Any]],
        snapshot_ts: datetime.datetime,
    ) -> tuple[list[ReadRecord], list[tuple[str, str]], list[str]]:
        extracted = [
            (row_dict, extract_table_key(table_meta, row_dict)[0]) for row_dict in row_dicts
        ]
        sidecar = _is_sidecar(table_meta)
        sidecar_heads = (
            self._lookup_sidecar_step_ids(table_meta.name, [rk for _, rk in extracted])
            if sidecar and extracted
            else {}
        )
        read_records: list[ReadRecord] = []
        row_pairs: list[tuple[str, str]] = []
        step_ids: list[str] = []
        for row_dict, row_key in extracted:
            if sidecar:
                src = sidecar_heads.get(row_key) or UNTRACKED_STEP_ID
            else:
                src = row_dict.get(RETCON_STEP_ID_COL) or UNTRACKED_STEP_ID
            row_pairs.append((table_meta.name, row_key))
            step_ids.append(src)
            read_records.append(
                ReadRecord(
                    table=table_meta.name,
                    row_key=row_key,
                    source_step_id=src,
                    snapshot_ts=snapshot_ts,
                )
            )
        return read_records, row_pairs, step_ids

    def _early_quarantine_check(
        self,
        *,
        step_ids: Sequence[str],
        row_pairs: Sequence[tuple[str, str]],
        snapshot_ts: datetime.datetime,
    ) -> None:
        """Perform a strong single-use quarantine check on read inputs (D8)."""
        unique_steps = sorted(
            {
                sid
                for sid in (
                    *step_ids,
                    self._prev_step_id,
                    self._consumed_handoff_step_id,
                )
                if sid and sid != UNTRACKED_STEP_ID
            }
        )
        unique_rows = sorted(set(row_pairs))

        branches: list[str] = []
        params: dict[str, Any] = {}
        p_types: dict[str, Any] = {}

        if unique_steps:
            branches.append(
                "SELECT 'STEP' AS Kind, StepId AS Id "
                f"FROM {TABLE_AGENT_STEPS} "
                "WHERE StepId IN UNNEST(@q_step_ids) AND Status = @q_status"
            )
            params["q_step_ids"] = unique_steps
            p_types["q_step_ids"] = param_types.Array(param_types.STRING)
            params["q_status"] = STATUS_QUARANTINED
            p_types["q_status"] = param_types.STRING

        if unique_rows:
            branches.append(EARLY_QUARANTINED_ROWS_BRANCH_SQL)
            params["q_tables"] = [t for t, _ in unique_rows]
            p_types["q_tables"] = param_types.Array(param_types.STRING)
            params["q_keys"] = [k for _, k in unique_rows]
            p_types["q_keys"] = param_types.Array(param_types.STRING)
            params["q_snapshot_ts"] = snapshot_ts
            p_types["q_snapshot_ts"] = param_types.TIMESTAMP

        if self._consumed_handoff_id is not None:
            branches.append(
                "SELECT 'HANDOFF' AS Kind, HandoffId AS Id "
                f"FROM {TABLE_HANDOFFS} "
                "WHERE HandoffId = @q_handoff_id AND Status = @q_cancelled"
            )
            params["q_handoff_id"] = self._consumed_handoff_id
            p_types["q_handoff_id"] = param_types.STRING
            params["q_cancelled"] = HANDOFF_CANCELLED
            p_types["q_cancelled"] = param_types.STRING

        if not branches:
            return

        sql = " UNION ALL ".join(branches) + " LIMIT 1"
        with self._database.snapshot() as strong_snap:
            hits = list(strong_snap.execute_sql(sql, params=params, param_types=p_types))
        if hits:
            kind, ident = hits[0][0], hits[0][1]
            raise QuarantinedError(f"Early quarantine check rejected read ({kind}={ident})")

    def get(self, table: str, key: Any) -> dict[str, Any] | None:
        """Fetch a single row by primary key from the turn's consistent snapshot."""
        table_meta = self._catalog.get_table(table)
        row_key, key_values = extract_table_key(table_meta, key)
        columns = _readable_columns_for_mode(table_meta)

        with self._open_snapshot() as snap:
            results = snap.read(
                table=table_meta.name,
                columns=columns,
                keyset=spanner.KeySet(keys=[list(key_values)]),
            )
            rows = list(results)
            snapshot_ts = self._capture_snapshot_ts(results)

        row_dict = _row_to_dict(columns, rows[0]) if rows else None
        source_step_ids: list[str] = []
        if row_dict is not None:
            if _is_sidecar(table_meta):
                heads = self._lookup_sidecar_step_ids(table_meta.name, [row_key])
                src = heads.get(row_key) or UNTRACKED_STEP_ID
            else:
                src = row_dict.get(RETCON_STEP_ID_COL) or UNTRACKED_STEP_ID
            source_step_ids.append(src)

        self._early_quarantine_check(
            step_ids=source_step_ids,
            row_pairs=[(table_meta.name, row_key)],
            snapshot_ts=snapshot_ts,
        )

        self._checked_rows.add((table_meta.name, row_key))
        pk_filters = dict(zip(table_meta.pk_column_names, key_values, strict=True))
        self._scopes.append(
            ScopeRecord(
                table=table_meta.name,
                kind=SCOPE_GET,
                filters=normalize_scope_filters(pk_filters),
                row_limit=1,
                snapshot_ts=snapshot_ts,
            )
        )
        if row_dict is not None:
            self._reads.append(
                ReadRecord(
                    table=table_meta.name,
                    row_key=row_key,
                    source_step_id=source_step_ids[0],
                    snapshot_ts=snapshot_ts,
                )
            )
        return row_dict

    def query(
        self,
        table: str,
        where: Mapping[str, Any] | None = None,
        order_by: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """Query rows from a business table with optional equality filters and limit."""
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("limit must be a positive integer")

        table_meta = self._catalog.get_table(table)
        columns = _readable_columns_for_mode(table_meta)
        select_cols = ", ".join(_quote_ident(c) for c in columns)

        clauses, params, p_types = _build_where_clause(table_meta, where)
        where_sql = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        order_sql = _build_order_by_clause(table_meta, order_by)
        params["__retcon_limit"] = limit
        p_types["__retcon_limit"] = param_types.INT64

        sql = (
            f"SELECT {select_cols} FROM {_quote_table_name(table_meta.name)}"
            f"{where_sql}{order_sql} LIMIT @__retcon_limit"
        )

        with self._open_snapshot() as snap:
            results = snap.execute_sql(sql, params=params, param_types=p_types)
            raw_rows = list(results)
            snapshot_ts = self._capture_snapshot_ts(results)

        row_dicts = [_row_to_dict(columns, r) for r in raw_rows]
        read_records, row_pairs, step_ids = self._build_read_records(
            table_meta, row_dicts, snapshot_ts
        )

        self._early_quarantine_check(
            step_ids=step_ids,
            row_pairs=row_pairs,
            snapshot_ts=snapshot_ts,
        )

        self._reads.extend(read_records)
        self._checked_rows.update(row_pairs)
        self._scopes.append(
            ScopeRecord(
                table=table_meta.name,
                kind=SCOPE_QUERY,
                filters=normalize_scope_filters(where),
                row_limit=limit,
                snapshot_ts=snapshot_ts,
            )
        )
        return row_dicts

    def aggregate(
        self,
        table: str,
        op: str,
        column: str | None = None,
        where: Mapping[str, Any] | None = None,
    ) -> int | float | decimal.Decimal | None:
        """Compute a filtered aggregate locally so every row's lineage is recorded (I11)."""
        op_upper = op.upper()
        if op_upper not in _AGGREGATE_OPS:
            raise ValueError(f"Unsupported aggregate op {op!r}; expected one of {_AGGREGATE_OPS}")
        if not where:
            raise UnboundedQueryError(
                "turn.aggregate() requires a non-empty where filter "
                "(I11: unbounded global aggregates are disallowed)"
            )

        table_meta = self._catalog.get_table(table)
        if op_upper != "COUNT" and not column:
            raise ValueError(f"Aggregate {op_upper} requires a column name")
        if column is not None and column not in table_meta.column_map:
            raise ValueError(f"Unknown column {column!r} on table {table_meta.name!r}")

        select_list: list[str] = list(table_meta.pk_column_names)
        if not _is_sidecar(table_meta) and RETCON_STEP_ID_COL not in select_list:
            select_list.append(RETCON_STEP_ID_COL)
        if column is not None and column not in select_list:
            select_list.append(column)

        clauses, params, p_types = _build_where_clause(table_meta, where)
        params["__retcon_limit"] = AGGREGATE_ROW_LIMIT + 1
        p_types["__retcon_limit"] = param_types.INT64

        select_sql = ", ".join(_quote_ident(c) for c in select_list)
        sql = (
            f"SELECT {select_sql} FROM {_quote_table_name(table_meta.name)} "
            f"WHERE {' AND '.join(clauses)} LIMIT @__retcon_limit"
        )

        with self._open_snapshot() as snap:
            results = snap.execute_sql(sql, params=params, param_types=p_types)
            raw_rows = list(results)
            snapshot_ts = self._capture_snapshot_ts(results)

        if len(raw_rows) > AGGREGATE_ROW_LIMIT:
            raise UnboundedQueryError(
                f"Aggregate on {table_meta.name} matched more than {AGGREGATE_ROW_LIMIT} rows; "
                "narrow the filter (I11)"
            )

        row_dicts = [_row_to_dict(select_list, r) for r in raw_rows]
        read_records, row_pairs, step_ids = self._build_read_records(
            table_meta, row_dicts, snapshot_ts
        )

        self._early_quarantine_check(
            step_ids=step_ids,
            row_pairs=row_pairs,
            snapshot_ts=snapshot_ts,
        )

        self._reads.extend(read_records)
        self._checked_rows.update(row_pairs)
        self._scopes.append(
            ScopeRecord(
                table=table_meta.name,
                kind=SCOPE_AGGREGATE,
                filters=normalize_scope_filters(where),
                row_limit=AGGREGATE_ROW_LIMIT,
                snapshot_ts=snapshot_ts,
            )
        )

        if op_upper == "COUNT":
            if column is None:
                return len(row_dicts)
            return sum(1 for r in row_dicts if r[column] is not None)

        assert column is not None
        values = [r[column] for r in row_dicts if r[column] is not None]
        if not values:
            return None
        if op_upper == "SUM":
            return sum(values)
        if op_upper == "MIN":
            return min(values)
        if op_upper == "MAX":
            return max(values)
        # AVG
        return sum(values) / len(values)

    def vector_search(
        self,
        table: str,
        column: str,
        vector: Sequence[float],
        k: int = 5,
        where: Mapping[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Exact KNN search using COSINE_DISTANCE over the turn's consistent snapshot."""
        if isinstance(k, bool) or not isinstance(k, int) or k <= 0:
            raise ValueError("k must be a positive integer")
        if not vector:
            raise ValueError("vector must be non-empty")

        table_meta = self._catalog.get_table(table)
        if column not in table_meta.column_map:
            raise ValueError(f"Unknown vector column {column!r} on table {table_meta.name!r}")
        vec_col = table_meta.column_map[column]

        columns = _readable_columns_for_mode(table_meta)
        select_cols = ", ".join(_quote_ident(c) for c in columns)

        clauses, params, p_types = _build_where_clause(table_meta, where)
        clauses.insert(0, f"{_quote_ident(column)} IS NOT NULL")

        params["__retcon_vector"] = [float(v) for v in vector]
        if "FLOAT32" in vec_col.spanner_type.upper():
            p_types["__retcon_vector"] = param_types.Array(param_types.FLOAT32)
        else:
            p_types["__retcon_vector"] = param_types.Array(param_types.FLOAT64)
        params["__retcon_k"] = k
        p_types["__retcon_k"] = param_types.INT64

        sql = (
            f"SELECT {select_cols}, "
            f"COSINE_DISTANCE({_quote_ident(column)}, @__retcon_vector) AS __retcon_distance "
            f"FROM {_quote_table_name(table_meta.name)} "
            f"WHERE {' AND '.join(clauses)} "
            f"ORDER BY __retcon_distance ASC "
            f"LIMIT @__retcon_k"
        )

        with self._open_snapshot() as snap:
            results = snap.execute_sql(sql, params=params, param_types=p_types)
            raw_rows = list(results)
            snapshot_ts = self._capture_snapshot_ts(results)

        row_dicts = [_row_to_dict(columns, r[: len(columns)]) for r in raw_rows]
        read_records, row_pairs, step_ids = self._build_read_records(
            table_meta, row_dicts, snapshot_ts
        )

        self._early_quarantine_check(
            step_ids=step_ids,
            row_pairs=row_pairs,
            snapshot_ts=snapshot_ts,
        )

        self._reads.extend(read_records)
        self._checked_rows.update(row_pairs)
        self._scopes.append(
            ScopeRecord(
                table=table_meta.name,
                kind=SCOPE_VECTOR,
                filters=normalize_scope_filters(where),
                row_limit=k,
                snapshot_ts=snapshot_ts,
            )
        )
        return row_dicts

    def sql(
        self,
        statement: str,
        params: Mapping[str, Any] | None = None,
        param_types_map: Mapping[str, Any] | None = None,
        sources: Sequence[RowSource] | None = None,
        max_rows: int | None = None,
    ) -> list[dict[str, Any]]:
        """Execute a SQL or GQL query with explicit RowSource provenance declarations."""
        if max_rows is not None and (
            isinstance(max_rows, bool) or not isinstance(max_rows, int) or max_rows < 1
        ):
            raise ValueError("max_rows must be a positive integer")
        check_sql_allowed(statement)
        if not sources:
            raise ValueError(
                "turn.sql() requires at least one RowSource declaring key and step columns"
            )

        validated_sources: list[tuple[RowSource, TableSchema]] = []
        for src in sources:
            table_meta = self._catalog.get_table(src.table)
            if len(src.key) != len(table_meta.pk_columns):
                raise ValueError(
                    f"RowSource for {src.table!r} must provide {len(table_meta.pk_columns)} "
                    f"key column(s), got {len(src.key)}"
                )
            if not _is_sidecar(table_meta) and src.step is None:
                raise ValueError(
                    f"RowSource for INLINE table {src.table!r} requires a step column name"
                )
            validated_sources.append((src, table_meta))

        with self._open_snapshot() as snap:
            results = snap.execute_sql(
                statement,
                params=dict(params) if params is not None else None,
                param_types=dict(param_types_map) if param_types_map is not None else None,
            )
            if max_rows is not None:
                raw_rows = list(itertools.islice(results, max_rows + 1))
                if len(raw_rows) > max_rows:
                    raise UnboundedQueryError(f"Query exceeded max_rows={max_rows}")
            else:
                raw_rows = list(results)
            snapshot_ts = self._capture_snapshot_ts(results)
            field_names = [f.name for f in results.fields]

        field_set = set(field_names)
        sidecar_lookup_sources: set[int] = set()
        for idx, (src, table_meta) in enumerate(validated_sources):
            missing_keys = [k for k in src.key if k not in field_set]
            if missing_keys:
                raise ValueError(
                    f"turn.sql() result is missing key column(s) {missing_keys} "
                    f"declared for source table {src.table!r}"
                )
            if _is_sidecar(table_meta) and (
                src.step is None or (src.step == RETCON_STEP_ID_COL and src.step not in field_set)
            ):
                sidecar_lookup_sources.add(idx)
                continue
            if src.step not in field_set:
                raise ValueError(
                    f"turn.sql() result is missing step column {src.step!r} "
                    f"declared for source table {src.table!r}"
                )

        row_dicts = [_row_to_dict(field_names, r) for r in raw_rows]
        pending_entries: list[tuple[int, dict[str, Any], TableSchema, str]] = []
        keys_to_lookup: dict[str, list[str]] = {}
        for row_dict in row_dicts:
            for idx, (src, table_meta) in enumerate(validated_sources):
                key_vals = [row_dict[k] for k in src.key]
                if all(v is None for v in key_vals):
                    continue
                if any(v is None for v in key_vals):
                    raise ValueError(
                        f"Partial NULL primary key for source table {src.table!r}: {key_vals!r}"
                    )
                pk_types = [col.base_type for col in table_meta.pk_columns]
                row_key = encode_row_key_typed(key_vals, pk_types)
                pending_entries.append((idx, row_dict, table_meta, row_key))
                if idx in sidecar_lookup_sources:
                    keys_to_lookup.setdefault(table_meta.name, []).append(row_key)

        sidecar_heads_by_table = {
            tbl: self._lookup_sidecar_step_ids(tbl, keys) for tbl, keys in keys_to_lookup.items()
        }

        read_records: list[ReadRecord] = []
        row_pairs: list[tuple[str, str]] = []
        step_ids: list[str] = []
        for idx, row_dict, table_meta, row_key in pending_entries:
            src, _ = validated_sources[idx]
            if idx in sidecar_lookup_sources:
                src_step = sidecar_heads_by_table[table_meta.name].get(row_key) or UNTRACKED_STEP_ID
            else:
                assert src.step is not None
                src_step = row_dict[src.step] or UNTRACKED_STEP_ID
            row_pairs.append((table_meta.name, row_key))
            step_ids.append(src_step)
            read_records.append(
                ReadRecord(
                    table=table_meta.name,
                    row_key=row_key,
                    source_step_id=src_step,
                    snapshot_ts=snapshot_ts,
                )
            )

        self._early_quarantine_check(
            step_ids=step_ids,
            row_pairs=row_pairs,
            snapshot_ts=snapshot_ts,
        )

        self._reads.extend(read_records)
        self._checked_rows.update(row_pairs)
        for src, table_meta in validated_sources:
            self._scopes.append(
                ScopeRecord(
                    table=table_meta.name,
                    kind=SCOPE_SQL,
                    filters={},
                    row_limit=max_rows,
                    snapshot_ts=snapshot_ts,
                )
            )
        return row_dicts
