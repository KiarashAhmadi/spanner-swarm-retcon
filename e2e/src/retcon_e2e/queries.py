"""Manifest-backed named query loading, seeding, and parity checks (D32, M13.2).

Parses only the requested ``queries:`` entries from an explicit declarative
manifest using the dev-only ``pyyaml`` dependency (never interpolating or
connecting to the manifest's target ``project``/``instance``/``database``) so
temporary test databases seed ``retcon.NamedQueries`` before starting
``ManagedMCPServer``.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_EXPECTED_API_VERSION = "retcon.dev/v1"
_DEFAULT_MAX_ROWS = 200
_MIN_MAX_ROWS = 1
_MAX_MAX_ROWS = 1000


@dataclass(frozen=True)
class ManifestNamedQuery:
    """Normalized named query row parsed from a declarative ``retcon.yaml`` manifest."""

    name: str
    description: str
    statement: str
    params: list[dict[str, Any]]
    sources: list[dict[str, Any]]
    max_rows: int
    enabled: bool


def _parse_params(query_name: str, raw_params: Any) -> list[dict[str, Any]]:
    if raw_params is None:
        return []
    if not isinstance(raw_params, list):
        raise TypeError(f"Query {query_name!r} params must be a list")
    out: list[dict[str, Any]] = []
    for idx, item in enumerate(raw_params):
        if not isinstance(item, Mapping):
            raise TypeError(f"Query {query_name!r} params[{idx}] must be a mapping")
        name = item.get("name")
        param_type = item.get("type")
        if not isinstance(name, str) or not name.strip():
            raise ValueError(f"Query {query_name!r} params[{idx}].name must be a non-empty string")
        if not isinstance(param_type, str) or not param_type.strip():
            raise ValueError(f"Query {query_name!r} params[{idx}].type must be a non-empty string")
        required = item.get("required", True)
        if not isinstance(required, bool):
            raise TypeError(f"Query {query_name!r} params[{idx}].required must be a boolean")
        out.append(
            {
                "name": name.strip(),
                "type": param_type.strip().upper(),
                "required": required,
            }
        )
    return out


def _parse_sources(query_name: str, raw_sources: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_sources, list) or not raw_sources:
        raise ValueError(f"Query {query_name!r} sources must be a non-empty list")
    out: list[dict[str, Any]] = []
    for idx, item in enumerate(raw_sources):
        if not isinstance(item, Mapping):
            raise TypeError(f"Query {query_name!r} sources[{idx}] must be a mapping")
        table = item.get("table")
        if not isinstance(table, str) or not table.strip():
            raise ValueError(
                f"Query {query_name!r} sources[{idx}].table must be a non-empty string"
            )
        raw_key = item.get("key")
        if not isinstance(raw_key, list) or not raw_key:
            raise ValueError(f"Query {query_name!r} sources[{idx}].key must be a non-empty list")
        key: list[str] = []
        for col in raw_key:
            if not isinstance(col, str) or not col.strip():
                raise ValueError(f"Query {query_name!r} sources[{idx}].key entries must be strings")
            key.append(col.strip())
        entry: dict[str, Any] = {"table": table.strip(), "key": key}
        step = item.get("step")
        if step is not None:
            if not isinstance(step, str):
                raise ValueError(f"Query {query_name!r} sources[{idx}].step must be a string")
            cleaned_step = step.strip()
            if cleaned_step:
                entry["step"] = cleaned_step
        out.append(entry)
    return out


def _parse_query_entry(raw: Any, idx: int) -> ManifestNamedQuery:
    if not isinstance(raw, Mapping):
        raise TypeError(f"queries[{idx}] must be a mapping")
    name = raw.get("name")
    if not isinstance(name, str) or not name.strip():
        raise ValueError(f"queries[{idx}].name must be a non-empty string")
    q_name = name.strip()

    raw_desc = raw.get("description")
    if raw_desc is None:
        description = ""
    elif isinstance(raw_desc, str):
        description = raw_desc.strip()
    else:
        raise ValueError(f"Query {q_name!r} description must be a string")

    raw_sql = raw.get("sql")
    if not isinstance(raw_sql, str) or not raw_sql.strip():
        raise ValueError(f"Query {q_name!r} sql must be a non-empty string")
    statement = raw_sql.strip()

    raw_max_rows = raw.get("max_rows", _DEFAULT_MAX_ROWS)
    if (
        isinstance(raw_max_rows, bool)
        or not isinstance(raw_max_rows, int)
        or not (_MIN_MAX_ROWS <= raw_max_rows <= _MAX_MAX_ROWS)
    ):
        raise ValueError(
            f"Query {q_name!r} max_rows must be an integer in "
            f"[{_MIN_MAX_ROWS}, {_MAX_MAX_ROWS}], got {raw_max_rows!r}"
        )

    raw_enabled = raw.get("enabled", True)
    if not isinstance(raw_enabled, bool):
        raise TypeError(f"Query {q_name!r} enabled must be a boolean")

    return ManifestNamedQuery(
        name=q_name,
        description=description,
        statement=statement,
        params=_parse_params(q_name, raw.get("params")),
        sources=_parse_sources(q_name, raw.get("sources")),
        max_rows=raw_max_rows,
        enabled=raw_enabled,
    )


def load_manifest_named_queries(
    *,
    manifest_path: Path,
    database_id: str,
    query_names: Sequence[str] | None = None,
) -> list[ManifestNamedQuery]:
    """Load named query definitions for ``database_id`` from a Retcon YAML manifest.

    Uses the dev-only ``pyyaml`` dependency lazily and ignores all manifest
    connection fields (``project``, ``instance``, ``database``). Both
    ``manifest_path`` and ``database_id`` must be supplied explicitly. When
    ``query_names`` is provided, only those queries are returned in the exact
    requested order; missing or duplicate names raise ``ValueError``.
    """
    if not isinstance(manifest_path, (str, os.PathLike)):
        raise TypeError(f"manifest_path must be a Path, got {type(manifest_path).__name__}")
    raw_path = os.fspath(manifest_path)
    if not isinstance(raw_path, str) or not raw_path.strip():
        raise ValueError("manifest_path must be a non-empty path")
    path = Path(raw_path)

    if not isinstance(database_id, str) or not database_id.strip():
        raise ValueError("database_id must be a non-empty string")

    import yaml

    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(doc, Mapping):
        raise TypeError(f"Manifest {path} must contain a YAML mapping")
    api_version = doc.get("apiVersion")
    if api_version != _EXPECTED_API_VERSION:
        raise ValueError(
            f"Manifest {path} has unsupported apiVersion {api_version!r} "
            f"(expected {_EXPECTED_API_VERSION!r})"
        )

    databases = doc.get("databases")
    if not isinstance(databases, list):
        raise TypeError(f"Manifest {path} databases must be a list")

    matches = [
        entry
        for entry in databases
        if isinstance(entry, Mapping) and entry.get("id") == database_id
    ]
    if len(matches) != 1:
        available = [entry.get("id") for entry in databases if isinstance(entry, Mapping)]
        raise ValueError(
            f"Expected exactly 1 database with id={database_id!r} in {path}, "
            f"found {len(matches)} (available: {available})"
        )

    raw_queries = matches[0].get("queries")
    if raw_queries is None:
        raw_queries = []
    if not isinstance(raw_queries, list):
        raise TypeError(f"Database {database_id!r} queries in {path} must be a list")

    parsed: dict[str, ManifestNamedQuery] = {}
    for idx, item in enumerate(raw_queries):
        spec = _parse_query_entry(item, idx)
        if spec.name in parsed:
            raise ValueError(
                f"Duplicate named query {spec.name!r} for database {database_id!r} in {path}"
            )
        parsed[spec.name] = spec

    if query_names is None:
        return list(parsed.values())

    seen_requested: set[str] = set()
    selected: list[ManifestNamedQuery] = []
    missing: list[str] = []
    for name in query_names:
        if name in seen_requested:
            raise ValueError(f"Duplicate requested query name {name!r}")
        seen_requested.add(name)
        spec = parsed.get(name)
        if spec is None:
            missing.append(name)
        else:
            selected.append(spec)
    if missing:
        raise ValueError(
            f"Missing named query definition(s) {missing} for database {database_id!r} in {path} "
            f"(available: {sorted(parsed)})"
        )
    return selected


def _decode_spanner_json(raw: Any) -> Any:
    serialize = getattr(raw, "serialize", None)
    if callable(serialize):
        return json.loads(serialize())
    if isinstance(raw, str):
        return json.loads(raw)
    return raw


def verify_named_queries_parity(
    database: Any,
    expected: Sequence[ManifestNamedQuery],
) -> None:
    """Assert that ``retcon.NamedQueries`` in ``database`` matches ``expected`` rows exactly."""
    if not expected:
        return

    from google.cloud import spanner

    names = [q.name for q in expected]
    with database.snapshot() as snap:
        rows = list(
            snap.execute_sql(
                "SELECT QueryName, Description, Statement, Params, Sources, MaxRows, Enabled "
                "FROM retcon.NamedQueries WHERE QueryName IN UNNEST(@names)",
                params={"names": names},
                param_types={"names": spanner.param_types.Array(spanner.param_types.STRING)},
            )
        )

    actual = {str(row[0]): row for row in rows}
    for q in expected:
        if q.name not in actual:
            raise AssertionError(
                f"Named query {q.name!r} missing from retcon.NamedQueries after seeding"
            )
        _, desc, stmt, raw_params, raw_sources, max_rows, enabled = actual[q.name]
        actual_desc = (desc or "").strip() if isinstance(desc, str) or desc is None else desc
        actual_stmt = (stmt or "").strip() if isinstance(stmt, str) or stmt is None else stmt
        actual_params = _decode_spanner_json(raw_params)
        actual_sources = _decode_spanner_json(raw_sources)
        if actual_desc != q.description:
            raise AssertionError(
                f"Named query {q.name!r} Description mismatch: {actual_desc!r} != {q.description!r}"
            )
        if actual_stmt != q.statement:
            raise AssertionError(
                f"Named query {q.name!r} Statement mismatch: {actual_stmt!r} != {q.statement!r}"
            )
        if actual_params != q.params:
            raise AssertionError(
                f"Named query {q.name!r} Params mismatch: {actual_params!r} != {q.params!r}"
            )
        if actual_sources != q.sources:
            raise AssertionError(
                f"Named query {q.name!r} Sources mismatch: {actual_sources!r} != {q.sources!r}"
            )
        if max_rows != q.max_rows or isinstance(max_rows, bool):
            raise AssertionError(
                f"Named query {q.name!r} MaxRows mismatch: {max_rows!r} != {q.max_rows!r}"
            )
        if enabled is not q.enabled:
            raise AssertionError(
                f"Named query {q.name!r} Enabled mismatch: {enabled!r} != {q.enabled!r}"
            )


def seed_named_queries_from_manifest(
    database: Any,
    *,
    manifest_path: Path,
    database_id: str,
    query_names: Sequence[str],
    verify: bool = True,
) -> list[ManifestNamedQuery]:
    """Idempotently seed selected manifest queries into ``database``'s ``retcon.NamedQueries``."""
    queries = load_manifest_named_queries(
        manifest_path=manifest_path,
        database_id=database_id,
        query_names=query_names,
    )
    if not queries:
        return queries

    from google.cloud.spanner_v1.data_types import JsonObject

    columns = [
        "QueryName",
        "Description",
        "Statement",
        "Params",
        "Sources",
        "MaxRows",
        "Enabled",
    ]
    values = [
        [
            q.name,
            q.description or None,
            q.statement,
            JsonObject(q.params),
            JsonObject(q.sources),
            q.max_rows,
            q.enabled,
        ]
        for q in queries
    ]

    def _upsert(txn: Any) -> None:
        txn.insert_or_update("retcon.NamedQueries", columns=columns, values=values)

    database.run_in_transaction(_upsert)
    if verify:
        verify_named_queries_parity(database, queries)
    return queries


def verify_mcp_named_query_tools(
    tools: Sequence[Mapping[str, Any]],
    expected: Sequence[ManifestNamedQuery],
) -> None:
    """Assert that live MCP ``tools/list`` output matches each enabled manifest named query."""
    by_name = {str(tool.get("name")): tool for tool in tools}
    for q in expected:
        if not q.enabled:
            continue
        tool_name = f"run_{q.name}"
        if tool_name not in by_name:
            raise AssertionError(
                f"Expected MCP named query tool {tool_name!r} in tools/list; "
                f"got {sorted(name for name in by_name if name.startswith('run_'))}"
            )
        input_schema = by_name[tool_name].get("inputSchema") or {}
        top_required = set(input_schema.get("required") or ())
        if "turn_id" not in top_required:
            raise AssertionError(f"Tool {tool_name!r} inputSchema must require 'turn_id'")
        expected_required = {p["name"] for p in q.params if p["required"]}
        if bool(expected_required) != ("params" in top_required):
            raise AssertionError(
                f"Tool {tool_name!r} top-level 'params' required mismatch: {sorted(top_required)}"
            )
        params_schema = (input_schema.get("properties") or {}).get("params") or {}
        actual_param_names = set((params_schema.get("properties") or {}).keys())
        expected_param_names = {p["name"] for p in q.params}
        if actual_param_names != expected_param_names:
            raise AssertionError(
                f"Tool {tool_name!r} params mismatch: "
                f"{sorted(actual_param_names)} != {sorted(expected_param_names)}"
            )
        actual_required = set(params_schema.get("required") or ())
        if actual_required != expected_required:
            raise AssertionError(
                f"Tool {tool_name!r} required params mismatch: "
                f"{sorted(actual_required)} != {sorted(expected_required)}"
            )
