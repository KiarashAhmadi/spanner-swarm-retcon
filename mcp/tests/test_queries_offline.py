"""Offline unit tests for M9.3 operator-registered named queries (I1, I11, D32)."""

from __future__ import annotations

import datetime
import decimal
import logging
from typing import Any, Self

import pytest
from google.api_core import datetime_helpers
from google.api_core import exceptions as google_exceptions
from google.cloud.spanner_v1 import param_types
from google.cloud.spanner_v1.data_types import JsonObject

from retcon_mcp._internal.catalog import Catalog
from retcon_mcp._internal.errors import UnboundedQueryError
from retcon_mcp._internal.types import TRACKING_MODE_SIDECAR, RowSource
from retcon_mcp.queries import (
    SCALAR_PARAM_TYPES,
    NamedQueryParam,
    NamedQuerySpec,
    build_named_query_input_schema,
    coerce_named_query_params,
    load_named_queries,
    validate_named_query,
)
from retcon_mcp.server import RetconMCPServer


def _sample_catalog() -> Catalog:
    col_rows = [
        ("", "Customers", "CustomerId", "STRING(64)", "NO", "NEVER"),
        ("", "Customers", "Tier", "STRING(32)", "YES", "NEVER"),
        ("", "Customers", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("", "CustomerLinks", "CustomerId", "STRING(64)", "NO", "NEVER"),
        ("", "CustomerLinks", "LinkedCustomerId", "STRING(64)", "NO", "NEVER"),
        ("", "CustomerLinks", "RetconStepId", "STRING(36)", "YES", "NEVER"),
        ("ledger", "Entries", "AccountId", "UUID", "NO", "NEVER"),
        ("ledger", "Entries", "EntryId", "UUID", "NO", "NEVER"),
        ("ledger", "Entries", "Delta", "NUMERIC", "NO", "NEVER"),
    ]
    pk_rows = [
        ("", "Customers", "CustomerId", 1),
        ("", "CustomerLinks", "CustomerId", 1),
        ("", "CustomerLinks", "LinkedCustomerId", 2),
        ("ledger", "Entries", "AccountId", 1),
        ("ledger", "Entries", "EntryId", 2),
    ]
    tracked_rows = [("ledger.Entries", TRACKING_MODE_SIDECAR)]
    return Catalog.from_rows(col_rows, pk_rows, tracked_rows)


def _valid_spec(**overrides: Any) -> NamedQuerySpec:
    base: dict[str, Any] = {
        "name": "customer_links",
        "description": "Linked customers.",
        "statement": (
            "SELECT c.CustomerId, c.RetconStepId FROM Customers AS c WHERE c.CustomerId = @cid"
        ),
        "params": (NamedQueryParam("cid", "STRING", required=True),),
        "sources": (RowSource("Customers", key=("CustomerId",), step="RetconStepId"),),
        "max_rows": 200,
        "enabled": True,
    }
    base.update(overrides)
    return NamedQuerySpec(**base)


def test_M9_3_validate_named_query_valid_inline_and_sidecar() -> None:
    """I1, I11: Valid inline join and sidecar (step=None) named queries pass validation."""
    catalog = _sample_catalog()
    inline_spec = _valid_spec(
        statement=(
            "SELECT c.CustomerId AS SrcId, c.RetconStepId AS SrcStep, "
            "d.CustomerId AS DstId, d.RetconStepId AS DstStep, l.RetconStepId AS LinkStep "
            "FROM Customers c JOIN CustomerLinks l ON l.CustomerId = c.CustomerId "
            "JOIN Customers d ON d.CustomerId = l.LinkedCustomerId "
            "WHERE c.CustomerId = @cid"
        ),
        sources=(
            RowSource("Customers", key=("SrcId",), step="SrcStep"),
            RowSource("CustomerLinks", key=("SrcId", "DstId"), step="LinkStep"),
            RowSource("Customers", key=("DstId",), step="DstStep"),
        ),
    )
    assert validate_named_query(inline_spec, catalog) is None

    sidecar_spec = _valid_spec(
        name="ledger_entries",
        statement="SELECT AccountId, EntryId, Delta FROM `ledger`.`Entries`",
        params=(),
        sources=(RowSource("ledger.Entries", key=("AccountId", "EntryId"), step=None),),
        max_rows=1000,
    )
    assert validate_named_query(sidecar_spec, catalog) is None

    all_types_spec = _valid_spec(
        params=tuple(NamedQueryParam(f"p_{i}", t.lower()) for i, t in enumerate(SCALAR_PARAM_TYPES))
    )
    assert validate_named_query(all_types_spec, catalog) is None


@pytest.mark.parametrize(
    ("overrides", "expected_substr"),
    [
        ({"name": "1bad"}, "invalid query name"),
        ({"name": "bad-name"}, "invalid query name"),
        ({"name": "a" * 49}, "invalid query name"),
        ({"statement": "   "}, "non-empty"),
        ({"statement": "SELECT COUNT(*) FROM Customers"}, "aggregate"),
        ({"statement": "SELECT Tier FROM Customers GROUP BY Tier"}, "aggregate"),
        ({"statement": "GRAPH G MATCH (n) RETURN SUM(n.x)"}, "aggregate"),
        ({"max_rows": 0}, "max_rows"),
        ({"max_rows": -5}, "max_rows"),
        ({"max_rows": 1001}, "max_rows"),
        ({"max_rows": True}, "max_rows"),
        ({"sources": ()}, "sources must contain"),
        (
            {"sources": (RowSource("MissingTable", key=("Id",), step="RetconStepId"),)},
            "not in catalog",
        ),
        (
            {"sources": (RowSource("CustomerLinks", key=("CustomerId",), step="RetconStepId"),)},
            "expects 2 primary-key",
        ),
        (
            {"sources": (RowSource("CustomerLinks", key=("Id", "Id"), step="RetconStepId"),)},
            "duplicate key",
        ),
        (
            {"sources": (RowSource("Customers", key=("CustomerId",), step=None),)},
            "INLINE and requires a non-empty step",
        ),
        ({"params": (NamedQueryParam("bad-param", "STRING"),)}, "invalid parameter name"),
        (
            {"params": (NamedQueryParam("cid", "STRING"), NamedQueryParam("cid", "INT64"))},
            "duplicate parameter name",
        ),
        ({"params": (NamedQueryParam("cid", "ARRAY<STRING>"),)}, "invalid scalar parameter type"),
    ],
)
def test_M9_3_validate_named_query_rejects_invalid(
    overrides: dict[str, Any], expected_substr: str
) -> None:
    """I1, I11: Invalid named queries return a descriptive reason instead of raising."""
    catalog = _sample_catalog()
    reason = validate_named_query(_valid_spec(**overrides), catalog)
    assert reason is not None
    assert expected_substr.lower() in reason.lower()


def test_M9_3_build_named_query_input_schema() -> None:
    """D32: Input schema includes params in required only when at least one param is required."""
    spec_req = _valid_spec(
        params=(
            NamedQueryParam("cid", "STRING", required=True),
            NamedQueryParam("limit_amt", "NUMERIC", required=False),
        )
    )
    schema_req = build_named_query_input_schema(spec_req)
    assert schema_req["required"] == ["turn_id", "params"]
    assert schema_req["additionalProperties"] is False
    params_schema = schema_req["properties"]["params"]
    assert params_schema["required"] == ["cid"]
    assert params_schema["additionalProperties"] is False
    assert params_schema["properties"]["cid"] == {"type": "string"}
    assert "anyOf" in params_schema["properties"]["limit_amt"]

    spec_opt = _valid_spec(params=(NamedQueryParam("tier", "STRING", required=False),))
    schema_opt = build_named_query_input_schema(spec_opt)
    assert schema_opt["required"] == ["turn_id"]
    assert schema_opt["properties"]["params"]["required"] == []

    spec_none = _valid_spec(params=())
    schema_none = build_named_query_input_schema(spec_none)
    assert schema_none["required"] == ["turn_id"]
    assert schema_none["properties"]["params"]["properties"] == {}


def test_M9_3_coerce_named_query_params() -> None:
    """D32: Coerces all 11 scalar types for Spanner and rejects missing/unknown/null required."""
    spec = _valid_spec(
        params=(
            NamedQueryParam("s", "STRING"),
            NamedQueryParam("i", "INT64"),
            NamedQueryParam("b", "BOOL"),
            NamedQueryParam("f64", "FLOAT64"),
            NamedQueryParam("f32", "FLOAT32"),
            NamedQueryParam("by", "BYTES"),
            NamedQueryParam("d", "DATE"),
            NamedQueryParam("ts", "TIMESTAMP"),
            NamedQueryParam("j", "JSON"),
            NamedQueryParam("n", "NUMERIC"),
            NamedQueryParam("u", "UUID"),
            NamedQueryParam("opt", "STRING", required=False),
            NamedQueryParam("opt_null", "INT64", required=False),
        )
    )
    coerced, ptypes = coerce_named_query_params(
        spec,
        {
            "s": "hello",
            "i": 42,
            "b": True,
            "f64": 3.5,
            "f32": 1.25,
            "by": "3q2+7w==",
            "d": "2026-12-28",
            "ts": "2026-12-28T14:00:00.5+02:00",
            "j": {"k": [1, 2]},
            "n": "123.45",
            "u": "550E8400-E29B-41D4-A716-446655440000",
            "opt_null": None,
        },
    )
    assert coerced["s"] == "hello"
    assert coerced["i"] == 42
    assert coerced["b"] is True
    assert coerced["f64"] == 3.5
    assert coerced["f32"] == 1.25
    assert coerced["by"] == b"3q2+7w=="
    assert coerced["d"] == datetime.date(2026, 12, 28)
    assert isinstance(coerced["ts"], datetime_helpers.DatetimeWithNanoseconds)
    assert coerced["ts"].hour == 12
    assert coerced["ts"].nanosecond == 500_000_000
    assert isinstance(coerced["j"], JsonObject)
    assert coerced["j"].serialize() == '{"k":[1,2]}'
    assert coerced["n"] == decimal.Decimal("123.45")
    assert coerced["u"] == "550e8400-e29b-41d4-a716-446655440000"
    assert "opt" not in coerced
    assert coerced["opt_null"] is None
    assert ptypes["u"] == param_types.UUID
    assert ptypes["by"] == param_types.BYTES
    assert ptypes["j"] == param_types.JSON
    assert ptypes["n"] == param_types.NUMERIC
    assert ptypes["opt_null"] == param_types.INT64

    # None raw_params allowed when no required params.
    empty_spec = _valid_spec(params=(NamedQueryParam("opt", "STRING", required=False),))
    assert coerce_named_query_params(empty_spec, None) == ({}, {})

    # Non-mapping rejected.
    with pytest.raises(TypeError, match="must be an object"):
        coerce_named_query_params(empty_spec, ["x"])

    # Missing required, null required, unknown param, bad NUMERIC rejected.
    simple = _valid_spec(params=(NamedQueryParam("cid", "STRING", required=True),))
    with pytest.raises(ValueError, match="Missing required"):
        coerce_named_query_params(simple, {})
    with pytest.raises(ValueError, match="cannot be null"):
        coerce_named_query_params(simple, {"cid": None})
    with pytest.raises(ValueError, match="Unknown parameter"):
        coerce_named_query_params(simple, {"cid": "c1", "extra": 1})

    num_spec = _valid_spec(params=(NamedQueryParam("amt", "NUMERIC", required=True),))
    with pytest.raises(ValueError, match="not a valid NUMERIC"):
        coerce_named_query_params(num_spec, {"amt": "not-a-number"})


class _FakeSnapshot:
    def __init__(self, rows: list[Any] | None = None, exc: Exception | None = None) -> None:
        self._rows = rows or []
        self._exc = exc

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        pass

    def execute_sql(self, sql: str) -> list[Any]:
        if self._exc is not None:
            raise self._exc
        return self._rows


class _FakeDB:
    def __init__(self, rows: list[Any] | None = None, exc: Exception | None = None) -> None:
        self._rows = rows
        self._exc = exc

    def snapshot(self) -> _FakeSnapshot:
        return _FakeSnapshot(rows=self._rows, exc=self._exc)


def test_M9_3_load_named_queries_skips_malformed_and_handles_missing_table(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """D32: load_named_queries skips malformed rows with error log and handles missing table."""
    assert load_named_queries(None) == []

    # Missing table returns [] with a warning.
    with caplog.at_level(logging.WARNING):
        db_missing = _FakeDB(
            exc=google_exceptions.InvalidArgument("Table not found: retcon.NamedQueries")
        )
        assert load_named_queries(db_missing) == []
    assert any("NamedQueries" in rec.message for rec in caplog.records)

    # Unrelated InvalidArgument is propagated.
    db_err = _FakeDB(exc=google_exceptions.InvalidArgument("Syntax error near SELECT"))
    with pytest.raises(google_exceptions.InvalidArgument):
        load_named_queries(db_err)

    # Valid + malformed + disabled rows: only valid enabled row returned; malformed logged.
    caplog.clear()
    rows = [
        (
            "good_query",
            "Find customer",
            "SELECT CustomerId, RetconStepId FROM Customers WHERE CustomerId = @cid",
            JsonObject([{"name": "cid", "type": "string", "required": True}]),
            JsonObject([{"table": "Customers", "key": ["CustomerId"], "step": "RetconStepId"}]),
            150,
            True,
        ),
        (
            "bad_json_params",
            None,
            "SELECT 1",
            "{not-valid-json",
            "[]",
            100,
            True,
        ),
        (
            "bad_sources_shape",
            None,
            "SELECT 1",
            "[]",
            '[{"table": "Customers", "key": "CustomerId"}]',
            100,
            True,
        ),
        (
            "bad_max_rows_bool",
            None,
            "SELECT 1",
            "[]",
            '[{"table": "Customers", "key": ["CustomerId"]}]',
            True,
            True,
        ),
        (
            "disabled_query",
            None,
            "SELECT 1",
            "[]",
            '[{"table": "Customers", "key": ["CustomerId"], "step": "RetconStepId"}]',
            100,
            False,
        ),
    ]
    with caplog.at_level(logging.ERROR):
        specs = load_named_queries(_FakeDB(rows=rows))
    assert len(specs) == 1
    assert specs[0].name == "good_query"
    assert specs[0].description == "Find customer"
    assert specs[0].params == (NamedQueryParam("cid", "STRING", required=True),)
    assert specs[0].sources == (RowSource("Customers", key=("CustomerId",), step="RetconStepId"),)
    assert specs[0].max_rows == 150
    error_msgs = [rec.message for rec in caplog.records if rec.levelno == logging.ERROR]
    assert len(error_msgs) == 3
    assert any("bad_json_params" in m for m in error_msgs)
    assert any("bad_sources_shape" in m for m in error_msgs)
    assert any("bad_max_rows_bool" in m for m in error_msgs)


def test_M9_3_server_registers_named_queries_skips_invalid_and_enforces_principal(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """I1, I11, D32: RetconMCPServer exposes run_<name>, skips invalid/disabled/duplicate queries, enforces principal, and forwards max_rows."""
    from test_tools_offline import _FakeClient, _FakeTurn, _InMemoryTurnStore

    catalog = _sample_catalog()
    sql_calls: list[dict[str, Any]] = []
    raise_unbounded = False

    class _SqlFakeTurn(_FakeTurn):
        def sql(
            self,
            statement: str,
            params: Any = None,
            param_types: Any = None,
            sources: Any = None,
            max_rows: int | None = None,
        ) -> list[dict[str, Any]]:
            sql_calls.append(
                {
                    "statement": statement,
                    "params": params,
                    "param_types": param_types,
                    "sources": sources,
                    "max_rows": max_rows,
                }
            )
            if raise_unbounded:
                raise UnboundedQueryError(f"Query exceeded max_rows={max_rows}")
            return [{"CustomerId": "c1", "RetconStepId": "step-1"}]

    class _SqlFakeClient(_FakeClient):
        def refresh_catalog(self) -> Catalog:
            return self.catalog

        def agent(self, agent_id: str, run_id: str | None = None, kind: str = "AGENT") -> Any:
            from test_tools_offline import _FakeAgent

            def _make_turn(handoff: Any = None) -> _SqlFakeTurn:
                turn = _SqlFakeTurn()
                self.last_turn = turn
                return turn

            return _FakeAgent(agent_id, run_id or "run-1", _make_turn)

    valid = _valid_spec(name="customer_links", max_rows=75)
    valid_dup = _valid_spec(name="customer_links", description="Duplicate name", max_rows=10)
    disabled = _valid_spec(name="disabled_q", enabled=False)
    bad_table = _valid_spec(
        name="bad_tbl",
        sources=(RowSource("Missing", key=("Id",), step="RetconStepId"),),
    )
    bad_pk = _valid_spec(
        name="bad_pk",
        sources=(RowSource("CustomerLinks", key=("CustomerId",), step="RetconStepId"),),
    )
    bad_agg = _valid_spec(name="bad_agg", statement="SELECT COUNT(*) FROM Customers")

    client: Any = _SqlFakeClient(catalog)
    store = _InMemoryTurnStore(client)
    with caplog.at_level(logging.ERROR):
        srv = RetconMCPServer(
            client,
            catalog=catalog,
            turn_store=store,
            table_policies={},
            named_queries=[valid, valid_dup, disabled, bad_table, bad_pk, bad_agg],
        )

    tool_names = {t.name for t in srv.registry.list_tools()}
    assert "run_customer_links" in tool_names
    for absent in ("run_disabled_q", "run_bad_tbl", "run_bad_pk", "run_bad_agg"):
        assert absent not in tool_names
    assert list(srv.registry.named_queries.keys()) == ["customer_links"]
    assert srv.registry.named_queries["customer_links"].max_rows == 75
    err_msgs = [r.message for r in caplog.records if r.levelno == logging.ERROR]
    assert len(err_msgs) == 4

    # refresh() preserves explicit named_queries.
    srv.refresh()
    assert "run_customer_links" in {t.name for t in srv.registry.list_tools()}

    # Execute as owner principal: forwards max_rows, params, param_types, and sources.
    beg = srv.registry.call_tool("begin_turn", {"agent_id": "a1"}, principal="alice@example.com")
    tid = beg.structured_content["turn_id"]
    res = srv.registry.call_tool(
        "run_customer_links",
        {"turn_id": tid, "params": {"cid": "c1"}},
        principal="alice@example.com",
    )
    assert res.is_error is False
    assert res.structured_content == {
        "rows": [{"CustomerId": "c1", "RetconStepId": "step-1"}],
        "count": 1,
    }
    assert len(sql_calls) == 1
    assert sql_calls[0]["max_rows"] == 75
    assert sql_calls[0]["params"] == {"cid": "c1"}
    assert sql_calls[0]["param_types"] == {"cid": param_types.STRING}

    # Wrong principal returns UNKNOWN_TURN without executing SQL.
    wrong = srv.registry.call_tool(
        "run_customer_links",
        {"turn_id": tid, "params": {"cid": "c1"}},
        principal="bob@example.com",
    )
    assert wrong.is_error is True
    assert wrong.structured_content["error"] == "UNKNOWN_TURN"
    assert len(sql_calls) == 1

    # UnboundedQueryError maps to UNBOUNDED_QUERY (retryable=False, stop=False).
    raise_unbounded = True
    over = srv.registry.call_tool(
        "run_customer_links",
        {"turn_id": tid, "params": {"cid": "c1"}},
        principal="alice@example.com",
    )
    assert over.is_error is True
    assert over.structured_content["error"] == "UNBOUNDED_QUERY"
    assert over.structured_content["retryable"] is False
    assert over.structured_content["stop"] is False
