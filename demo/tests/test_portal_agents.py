"""Offline tests for portal rush scenario generation and specialist agent guardrails.

Covers ``retcon_demo.portal.catalog`` (``SEED_VERSION = "2"``, base fixtures, and
deterministic rush scenario consistency) and ``retcon_demo.portal.agents``
(``_TRIAGE_ROUTES``, ``load_case_context``, ``_format_case_summary``,
``validate_action``, ``_run_triage``, and ``_run_specialist``) using tiny
in-memory fakes. Never accesses real cloud resources or Vertex AI.
"""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from retcon_demo.llm import JsonCallResult, UsageStats
from retcon_demo.portal.agents import (
    _DEFAULT_MAX_PROMPT_CHARS,
    _TRIAGE_ROUTES,
    ROLE_SPECS,
    STORE_POLICY,
    ActionDecision,
    ClaimContext,
    _format_case_summary,
    _run_specialist,
    _run_triage,
    load_case_context,
    short_ticket_id,
    validate_action,
)
from retcon_demo.portal.catalog import (
    PRODUCTS,
    PRODUCTS_BY_SKU,
    SEED_VERSION,
    build_base_fixtures,
    build_rush_case_bundle,
)

FIXED_NOW = datetime(2026, 5, 15, 12, 0, 0, tzinfo=UTC)
EXPECTED_SCENARIOS = frozenset(
    {
        "short_pick",
        "packed_complete",
        "double_capture",
        "card_hold",
        "single_charge",
        "damaged_in_policy",
        "damaged_over_limit",
        "exchange_in_window",
        "exchange_out_of_window",
        "points_missing",
        "points_posted",
        "tier_claim",
        "late_delivery",
    }
)
STANDARD_ESCALATION_REPLY = (
    "I have reviewed your case and escalated it to a support specialist for follow-up."
)


class FakeMCP:
    """Minimal async MCP stub recording reads, inserts, updates, and handoffs."""

    def __init__(
        self,
        *,
        rows: dict[tuple[str, tuple[tuple[str, Any], ...]], dict[str, Any]] | None = None,
        queries: dict[str, list[dict[str, Any]]] | None = None,
    ) -> None:
        self._rows = rows or {}
        self._queries = queries or {}
        self.get_calls: list[tuple[str, dict[str, Any]]] = []
        self.query_calls: list[tuple[str, dict[str, Any] | None, int | None]] = []
        self.inserts: list[tuple[str, dict[str, Any]]] = []
        self.updates: list[tuple[str, dict[str, Any]]] = []
        self.handoffs: list[tuple[str, dict[str, Any]]] = []

    async def get_row(
        self, turn_id: str, table: str, key: dict[str, Any]
    ) -> dict[str, Any] | None:
        del turn_id
        self.get_calls.append((table, dict(key)))
        row = self._rows.get((table, tuple(sorted(key.items()))))
        return dict(row) if row is not None else None

    async def query_rows(
        self,
        turn_id: str,
        table: str,
        *,
        where: dict[str, Any] | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        del turn_id
        self.query_calls.append((table, dict(where) if where is not None else None, limit))
        return [dict(r) for r in self._queries.get(table, [])]

    async def insert_row(self, turn_id: str, table: str, row: dict[str, Any]) -> dict[str, Any]:
        del turn_id
        self.inserts.append((table, dict(row)))
        return {"ok": True}

    async def update_row(self, turn_id: str, table: str, row: dict[str, Any]) -> dict[str, Any]:
        del turn_id
        self.updates.append((table, dict(row)))
        return {"ok": True}

    async def send_handoff(
        self, turn_id: str, *, to_agent: str, payload: dict[str, Any]
    ) -> dict[str, Any]:
        del turn_id
        self.handoffs.append((to_agent, dict(payload)))
        return {"handoff_id": f"ho-{to_agent}"}


class FakeGemini:
    """Minimal metered-Gemini stub returning a scripted JSON payload."""

    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data
        self.calls: list[dict[str, Any]] = []

    async def generate_json(
        self,
        prompt: str,
        schema: dict[str, Any],
        *,
        max_output_tokens: int | None = None,
        system_instruction: str | None = None,
    ) -> JsonCallResult:
        self.calls.append(
            {
                "prompt": prompt,
                "schema": schema,
                "max_output_tokens": max_output_tokens,
                "system_instruction": system_instruction,
            }
        )
        return JsonCallResult(
            data=dict(self._data),
            usage=UsageStats(input_tokens=100, output_tokens=40),
            model="fake-gemini",
        )


def _make_claim(role: str, ticket_id: str = "tkt-100", *, handoff_id: str | None = None) -> ClaimContext:
    return ClaimContext(
        work_id="wk-1",
        run_id="run-1",
        ticket_id=ticket_id,
        role=role,
        agent_id=f"{role}-{short_ticket_id(ticket_id)}",
        conv_run_id="conv-1",
        handoff_id=handoff_id,
        turn_id="turn-1",
        step_id="step-1",
        stage="run",
        lease_token="lease-1",
        slot_id=0,
        pause_after_read=False,
    )


def _make_ctx(
    *,
    order_status: str = "DELIVERED",
    delivered_at: Any = None,
    order_amount_cents: int = 18900,
    order_customer_id: str = "cust-1",
    include_order: bool = True,
    items: list[dict[str, Any]] | None = None,
    refunds: list[dict[str, Any]] | None = None,
    payments: list[dict[str, Any]] | None = None,
    loyalty_entries: list[dict[str, Any]] | None = None,
    fulfillments: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    if delivered_at is None and order_status == "DELIVERED":
        delivered_at = FIXED_NOW - timedelta(days=5)
    order: dict[str, Any] | None = (
        {
            "OrderId": "ord-1",
            "CustomerId": order_customer_id,
            "AmountCents": order_amount_cents,
            "Currency": "USD",
            "Status": order_status,
            "OrderedAt": FIXED_NOW - timedelta(days=8),
            "DeliveredAt": delivered_at,
        }
        if include_order
        else None
    )
    default_items = [
        {
            "OrderId": "ord-1",
            "ItemId": "item-1",
            "Sku": "SOL-HP-01",
            "Title": "Aurelia ANC Headphones",
            "Variant": "Matte Slate",
            "Quantity": 1,
            "PackedQuantity": 1,
            "UnitPriceCents": 18900,
        }
    ]
    return {
        "ticket": {
            "TicketId": "tkt-100",
            "CustomerId": "cust-1",
            "OrderId": "ord-1" if include_order else "",
            "Subject": "Help with order",
            "Body": "Please assist.",
            "Status": "IN_PROGRESS",
            "Queue": "returns",
            "Priority": "normal",
            "Category": "damaged_item",
        },
        "customer": {
            "CustomerId": "cust-1",
            "Name": "Elena Vance",
            "Tier": "STANDARD",
            "Notes": "",
        },
        "order": order,
        "items": default_items if items is None else items,
        "shipments": [],
        "messages": [],
        "refunds": refunds or [],
        "payments": payments or [],
        "loyalty_entries": loyalty_entries or [],
        "fulfillments": fulfillments or [],
    }


def _mcp_from_ctx(ctx: dict[str, Any]) -> FakeMCP:
    rows: dict[tuple[str, tuple[tuple[str, Any], ...]], dict[str, Any]] = {
        ("Tickets", (("TicketId", ctx["ticket"]["TicketId"]),)): ctx["ticket"],
    }
    if ctx.get("customer"):
        rows[("Customers", (("CustomerId", ctx["customer"]["CustomerId"]),))] = ctx["customer"]
    if ctx.get("order"):
        rows[("Orders", (("OrderId", ctx["order"]["OrderId"]),))] = ctx["order"]
    return FakeMCP(
        rows=rows,
        queries={
            "OrderItems": list(ctx.get("items", [])),
            "ShipmentEvents": list(ctx.get("shipments", [])),
            "CaseMessages": list(ctx.get("messages", [])),
            "Refunds": list(ctx.get("refunds", [])),
            "Payments": list(ctx.get("payments", [])),
            "LoyaltyLedger": list(ctx.get("loyalty_entries", [])),
            "Fulfillments": list(ctx.get("fulfillments", [])),
        },
    )


def test_triage_routes_and_policy_constants() -> None:
    assert "loyalty" in _TRIAGE_ROUTES
    assert "send_replacement" in STORE_POLICY
    assert "exchange_item" in STORE_POLICY
    assert "void_duplicate_hold" in STORE_POLICY
    assert "credit_points" in STORE_POLICY
    assert "follow_up" in STORE_POLICY


def test_products_have_distinct_alt_variants() -> None:
    assert SEED_VERSION == "2"
    for product in PRODUCTS:
        assert len(product.alt_variants) >= 2
        assert len(set(product.alt_variants)) == len(product.alt_variants)
        assert product.variant not in product.alt_variants


def test_base_fixtures_include_payments_loyalty_and_packing() -> None:
    fixtures = build_base_fixtures(now=FIXED_NOW)
    orders = fixtures["orders"]
    items = fixtures["order_items"]
    payments = fixtures["payments"]
    loyalty_entries = fixtures["loyalty_entries"]

    assert len(orders) == 12
    assert len(payments) == 12
    assert all(item["PackedQuantity"] == 1 for item in items)

    orders_by_id = {o["OrderId"]: o for o in orders}
    for pay in payments:
        order = orders_by_id[pay["OrderId"]]
        assert pay["Kind"] == "CHARGE"
        assert pay["Status"] == "CAPTURED"
        assert pay["AmountCents"] == order["AmountCents"]

    delivered_ids = {o["OrderId"] for o in orders if o["Status"] == "DELIVERED"}
    assert len(loyalty_entries) == len(delivered_ids)
    for entry in loyalty_entries:
        order = orders_by_id[entry["OrderId"]]
        assert entry["OrderId"] in delivered_ids
        assert entry["CustomerId"] == order["CustomerId"]
        assert entry["Kind"] == "EARN"
        assert entry["Points"] == order["AmountCents"] // 100


def test_rush_scenarios_consistent_across_many_sequences() -> None:
    seen: set[str] = set()
    for seq in range(1, 401):
        bundle = build_rush_case_bundle(run_id="run-test", prefix="r1-", seq=seq, now=FIXED_NOW)
        scenario = bundle["scenario"]
        seen.add(scenario)

        order = bundle["order"]
        items = bundle["items"]
        payments = bundle["payments"]
        loyalty = bundle["loyalty_entries"]
        body = bundle["ticket"]["Body"]
        total = order["AmountCents"]

        assert all("PackedQuantity" in it for it in items)
        assert sum(it["UnitPriceCents"] * it["Quantity"] for it in items) == total

        if scenario == "short_pick":
            assert len(items) == 2
            assert items[0]["Sku"] != items[1]["Sku"]
            assert items[0]["PackedQuantity"] == 1
            assert items[1]["PackedQuantity"] == 0
            assert order["Status"] == "DELIVERED"
            assert len(payments) == 1 and payments[0]["Status"] == "CAPTURED"
            assert loyalty == []
        elif scenario == "packed_complete":
            assert len(items) == 2
            assert items[0]["Sku"] != items[1]["Sku"]
            assert all(it["PackedQuantity"] == 1 for it in items)
            assert order["Status"] == "DELIVERED"
            assert len(payments) == 1 and payments[0]["Status"] == "CAPTURED"
            assert loyalty == []
        elif scenario == "double_capture":
            assert len(payments) == 2
            assert all(
                p["Kind"] == "CHARGE" and p["Status"] == "CAPTURED" and p["AmountCents"] == total
                for p in payments
            )
            assert order["Status"] == "DELIVERED"
        elif scenario == "card_hold":
            assert len(payments) == 2
            kinds_statuses = {(p["Kind"], p["Status"], p["AmountCents"]) for p in payments}
            assert kinds_statuses == {("CHARGE", "CAPTURED", total), ("AUTH_HOLD", "PENDING", total)}
            assert order["Status"] == "DELIVERED"
        elif scenario == "single_charge":
            assert len(payments) == 1
            assert (payments[0]["Kind"], payments[0]["Status"], payments[0]["AmountCents"]) == (
                "CHARGE",
                "CAPTURED",
                total,
            )
        elif scenario == "damaged_in_policy":
            assert order["Status"] == "DELIVERED"
            assert items[0]["UnitPriceCents"] <= 20000
            assert FIXED_NOW - order["DeliveredAt"] <= timedelta(days=30)
            assert len(payments) == 1
        elif scenario == "damaged_over_limit":
            assert order["Status"] == "DELIVERED"
            assert items[0]["UnitPriceCents"] > 20000
            assert FIXED_NOW - order["DeliveredAt"] <= timedelta(days=30)
            assert len(payments) == 1
        elif scenario == "exchange_in_window":
            assert order["Status"] == "DELIVERED"
            assert items[0]["UnitPriceCents"] <= 20000
            assert FIXED_NOW - order["DeliveredAt"] <= timedelta(days=30)
            prod = PRODUCTS_BY_SKU[items[0]["Sku"]]
            assert any(v in body for v in prod.alt_variants), f"missing alt variant in {body!r}"
        elif scenario == "exchange_out_of_window":
            assert order["Status"] == "DELIVERED"
            assert FIXED_NOW - order["DeliveredAt"] > timedelta(days=30)
            prod = PRODUCTS_BY_SKU[items[0]["Sku"]]
            assert any(v in body for v in prod.alt_variants), f"missing alt variant in {body!r}"
        elif scenario == "points_missing":
            assert order["Status"] == "DELIVERED"
            assert loyalty == []
            assert len(payments) == 1
        elif scenario == "points_posted":
            assert order["Status"] == "DELIVERED"
            assert len(loyalty) == 1
            assert loyalty[0]["Kind"] == "EARN"
            assert loyalty[0]["OrderId"] == order["OrderId"]
            assert loyalty[0]["Points"] == total // 100
        elif scenario == "tier_claim":
            assert order["Status"] == "DELIVERED"
            assert len(loyalty) == 1
            assert loyalty[0]["Kind"] == "EARN"
        elif scenario == "late_delivery":
            assert order["Status"] == "DELAYED"
            assert order["DeliveredAt"] is None
            assert len(payments) == 1
            assert loyalty == []
        else:
            pytest.fail(f"Unexpected scenario {scenario!r}")

    assert seen == EXPECTED_SCENARIOS


def test_validate_action_accepts_in_policy_actions() -> None:
    # 1. send_replacement (shipping short-pick, auto-resolves single short item when item_id omitted)
    short_items = [
        {
            "ItemId": "item-1",
            "Sku": "SOL-HP-01",
            "Variant": "Matte Slate",
            "Quantity": 1,
            "PackedQuantity": 1,
            "UnitPriceCents": 18900,
        },
        {
            "ItemId": "item-2",
            "Sku": "SOL-MN-10",
            "Variant": "4K IPS / Charcoal",
            "Quantity": 1,
            "PackedQuantity": 0,
            "UnitPriceCents": 39900,
        },
    ]
    d_ship = validate_action(
        "shipping",
        "send_replacement",
        _make_ctx(items=short_items, order_amount_cents=58800),
        {},
        now=FIXED_NOW,
    )
    assert d_ship.effective_action == "send_replacement"
    assert d_ship.item is not None and d_ship.item["ItemId"] == "item-2"
    assert d_ship.include_return_label is False
    assert d_ship.rejected_action is None

    # 2. send_replacement (returns damaged <= $200, includes return label, resolves by SKU)
    d_ret = validate_action(
        "returns",
        "send_replacement",
        _make_ctx(delivered_at=FIXED_NOW.isoformat()),
        {"item_id": "SOL-HP-01"},
        now=FIXED_NOW,
    )
    assert d_ret.effective_action == "send_replacement"
    assert d_ret.include_return_label is True
    assert d_ret.item is not None and d_ret.item["ItemId"] == "item-1"

    # 3. exchange_item (case-insensitive stripped variant returns canonical casing)
    d_ex = validate_action(
        "returns",
        "exchange_item",
        _make_ctx(),
        {"item_id": "item-1", "exchange_variant": "  pearl white "},
        now=FIXED_NOW,
    )
    assert d_ex.effective_action == "exchange_item"
    assert d_ex.target_variant == "Pearl White"
    assert d_ex.include_return_label is True

    # 4. void_duplicate_hold (matches captured charge + pending auth hold of same amount)
    payments = [
        {"PaymentId": "pay-1", "OrderId": "ord-1", "Kind": "CHARGE", "Status": "CAPTURED", "AmountCents": 18900},
        {"PaymentId": "pay-2", "OrderId": "ord-1", "Kind": "AUTH_HOLD", "Status": "PENDING", "AmountCents": 18900},
    ]
    d_void = validate_action(
        "billing",
        "void_duplicate_hold",
        _make_ctx(payments=payments),
        {},
        now=FIXED_NOW,
    )
    assert d_void.effective_action == "void_duplicate_hold"
    assert d_void.payment_id == "pay-2"

    # 5. credit_points (computed strictly by code, ignores ADJUST entry and other-order EARN)
    prior_entries = [
        {"EntryId": "loy-other", "OrderId": "ord-other", "Kind": "EARN", "Points": 50},
        {"EntryId": "loy-adj", "OrderId": "ord-1", "Kind": "ADJUST", "Points": 10},
    ]
    d_pts = validate_action(
        "loyalty",
        "credit_points",
        _make_ctx(order_amount_cents=18999, loyalty_entries=prior_entries),
        {"points": 999999},
        now=FIXED_NOW,
    )
    assert d_pts.effective_action == "credit_points"
    assert d_pts.points == 189

    # 6. issue_refund clamps to remaining refundable balance
    d_ref = validate_action(
        "billing",
        "issue_refund",
        _make_ctx(
            order_amount_cents=18900,
            refunds=[{"RefundId": "r1", "AmountCents": 5000, "Status": "PENDING_REVIEW"}],
        ),
        {"refund_amount_cents": 20000},
        now=FIXED_NOW,
    )
    assert d_ref == ActionDecision(
        effective_action="issue_refund",
        refund_amount_cents=13900,
        refund_clamped=True,
    )

    # 7. Pass-through actions allowed for any role
    for act in ("reply_and_resolve", "follow_up", "escalate_human"):
        assert validate_action("escalation", act, _make_ctx(), {}, now=FIXED_NOW).effective_action == act


def test_validate_action_rejects_out_of_policy_cases() -> None:
    over_limit_item = [
        {
            "ItemId": "item-1",
            "Sku": "SOL-MN-10",
            "Variant": "4K IPS / Charcoal",
            "Quantity": 1,
            "PackedQuantity": 1,
            "UnitPriceCents": 39900,
        }
    ]
    # Over $200 for returns send_replacement & exchange_item
    for act, args in (
        ("send_replacement", {"item_id": "item-1"}),
        ("exchange_item", {"item_id": "item-1", "exchange_variant": "4K IPS / Silver"}),
    ):
        d = validate_action("returns", act, _make_ctx(items=over_limit_item), args, now=FIXED_NOW)
        assert d.effective_action == "escalate_human"
        assert d.rejected_action == act
        assert d.rejected_reason and "200" in d.rejected_reason

    # Outside 30 days (including RFC3339 nanosecond timestamp)
    old_ts = (FIXED_NOW - timedelta(days=30, seconds=1)).strftime("%Y-%m-%dT%H:%M:%S.123456789Z")
    d_old = validate_action(
        "returns", "send_replacement", _make_ctx(delivered_at=old_ts), {}, now=FIXED_NOW
    )
    assert d_old.effective_action == "escalate_human"
    assert d_old.rejected_action == "send_replacement"

    # Not delivered
    d_nd = validate_action(
        "returns", "send_replacement", _make_ctx(order_status="DELAYED"), {}, now=FIXED_NOW
    )
    assert d_nd.effective_action == "escalate_human"
    assert d_nd.rejected_action == "send_replacement"

    # Already replaced or exchanged (RETURN_LABEL alone does not block)
    d_dup_rep = validate_action(
        "returns",
        "send_replacement",
        _make_ctx(fulfillments=[{"ItemId": "item-1", "Kind": "REPLACEMENT"}]),
        {},
        now=FIXED_NOW,
    )
    assert d_dup_rep.effective_action == "escalate_human"
    assert d_dup_rep.rejected_action == "send_replacement"

    d_dup_ex = validate_action(
        "returns",
        "exchange_item",
        _make_ctx(fulfillments=[{"ItemId": "item-1", "Kind": "EXCHANGE"}]),
        {"exchange_variant": "Pearl White"},
        now=FIXED_NOW,
    )
    assert d_dup_ex.effective_action == "escalate_human"
    assert d_dup_ex.rejected_action == "exchange_item"

    # Shipping trying to replace a fully-packed or NULL-packed item
    d_packed = validate_action("shipping", "send_replacement", _make_ctx(), {}, now=FIXED_NOW)
    assert d_packed.effective_action == "escalate_human"
    assert d_packed.rejected_action == "send_replacement"

    null_packed = [
        {
            "ItemId": "item-1",
            "Sku": "SOL-HP-01",
            "Variant": "Matte Slate",
            "Quantity": 1,
            "PackedQuantity": None,
            "UnitPriceCents": 18900,
        }
    ]
    d_null = validate_action(
        "shipping", "send_replacement", _make_ctx(items=null_packed), {}, now=FIXED_NOW
    )
    assert d_null.effective_action == "escalate_human"

    # Wrong role for each new action
    assert validate_action("billing", "send_replacement", _make_ctx(), {}, now=FIXED_NOW).effective_action == "escalate_human"
    assert validate_action("shipping", "exchange_item", _make_ctx(), {"exchange_variant": "Pearl White"}, now=FIXED_NOW).effective_action == "escalate_human"
    assert validate_action("refund", "void_duplicate_hold", _make_ctx(), {}, now=FIXED_NOW).effective_action == "escalate_human"
    assert validate_action("billing", "credit_points", _make_ctx(), {}, now=FIXED_NOW).effective_action == "escalate_human"

    # Invalid variant, missing variant, or current variant
    for bad_var in ("", "Neon Green", "Matte Slate"):
        d_var = validate_action(
            "returns", "exchange_item", _make_ctx(), {"exchange_variant": bad_var}, now=FIXED_NOW
        )
        assert d_var.effective_action == "escalate_human"
        assert d_var.rejected_action == "exchange_item"

    # Duplicate hold amount mismatch or missing captured charge or voided hold
    for bad_payments in (
        [
            {"PaymentId": "p1", "Kind": "CHARGE", "Status": "CAPTURED", "AmountCents": 18900},
            {"PaymentId": "p2", "Kind": "AUTH_HOLD", "Status": "PENDING", "AmountCents": 9900},
        ],
        [
            {"PaymentId": "p1", "Kind": "AUTH_HOLD", "Status": "PENDING", "AmountCents": 18900},
        ],
        [
            {"PaymentId": "p1", "Kind": "CHARGE", "Status": "CAPTURED", "AmountCents": 18900},
            {"PaymentId": "p2", "Kind": "AUTH_HOLD", "Status": "VOIDED", "AmountCents": 18900},
        ],
    ):
        d_hold = validate_action(
            "billing", "void_duplicate_hold", _make_ctx(payments=bad_payments), {}, now=FIXED_NOW
        )
        assert d_hold.effective_action == "escalate_human"
        assert d_hold.rejected_action == "void_duplicate_hold"

    # Points already posted, wrong customer, not delivered, zero amount
    d_posted = validate_action(
        "loyalty",
        "credit_points",
        _make_ctx(loyalty_entries=[{"EntryId": "l1", "OrderId": "ord-1", "Kind": "EARN", "Points": 189}]),
        {},
        now=FIXED_NOW,
    )
    assert d_posted.effective_action == "escalate_human"
    assert d_posted.rejected_action == "credit_points"

    d_cust = validate_action(
        "loyalty",
        "credit_points",
        _make_ctx(order_customer_id="cust-other"),
        {},
        now=FIXED_NOW,
    )
    assert d_cust.effective_action == "escalate_human"
    assert d_cust.rejected_action == "credit_points"

    d_zero = validate_action(
        "loyalty", "credit_points", _make_ctx(order_amount_cents=50), {}, now=FIXED_NOW
    )
    assert d_zero.effective_action == "escalate_human"

    # Unknown action -> coerced_action=True, escalate_human
    d_unk = validate_action("returns", "grant_free_monitor", _make_ctx(), {}, now=FIXED_NOW)
    assert d_unk.effective_action == "escalate_human"
    assert d_unk.coerced_action is True
    assert d_unk.rejected_action is None


def test_load_case_context_and_summary_size() -> None:
    ctx_seed = _make_ctx(
        payments=[{"PaymentId": "p1", "Kind": "CHARGE", "Status": "CAPTURED", "AmountCents": 18900}],
        loyalty_entries=[{"EntryId": "l1", "OrderId": "ord-1", "Kind": "EARN", "Points": 189}],
        fulfillments=[{"FulfillmentId": "f1", "ItemId": "item-1", "Kind": "RETURN_LABEL", "Status": "CREATED"}],
    )
    mcp_triage = _mcp_from_ctx(ctx_seed)
    triage_ctx = asyncio.run(load_case_context(mcp_triage, "t1", "tkt-100"))
    queried_triage = {table for table, _, _ in mcp_triage.query_calls}
    assert queried_triage.isdisjoint({"Refunds", "Payments", "LoyaltyLedger", "Fulfillments"})
    assert triage_ctx["payments"] == []

    mcp_spec = _mcp_from_ctx(ctx_seed)
    spec_ctx = asyncio.run(
        load_case_context(mcp_spec, "t1", "tkt-100", include_refunds=True, include_records=True)
    )
    queried_spec = {table for table, _, _ in mcp_spec.query_calls}
    assert {"Refunds", "Payments", "LoyaltyLedger", "Fulfillments"} <= queried_spec
    assert all(limit == 20 for _, _, limit in mcp_spec.query_calls)
    where_by_table = {table: where for table, where, _ in mcp_spec.query_calls}
    assert where_by_table["Payments"] == {"OrderId": "ord-1"}
    assert where_by_table["LoyaltyLedger"] == {"CustomerId": "cust-1"}
    assert where_by_table["Fulfillments"] == {"OrderId": "ord-1"}

    summary_str = _format_case_summary(spec_ctx)
    assert len(summary_str) < _DEFAULT_MAX_PROMPT_CHARS // 2
    summary = json.loads(summary_str)
    assert summary["items"][0]["item_id"] == "item-1"
    assert summary["items"][0]["packed_quantity"] == 1
    assert summary["items"][0]["available_alt_variants"] == ["Pearl White", "Deep Navy"]
    assert len(summary["payments"]) == 1
    assert len(summary["loyalty_entries"]) == 1
    assert len(summary["fulfillments"]) == 1


def test_run_triage_routes_loyalty_without_extra_reads() -> None:
    ctx = _make_ctx()
    ctx["ticket"]["TicketId"] = "TKT-Loyalty-42"
    mcp = _mcp_from_ctx(ctx)
    gemini = FakeGemini(
        {
            "route_to": "loyalty",
            "priority": "normal",
            "reply": "Routing your points question to our loyalty team.",
            "internal_note": "Customer asked about missing reward points.",
            "cited_facts": ["Order ord-1"],
        }
    )
    outcome = asyncio.run(
        _run_triage(
            claim=_make_claim("triage", "TKT-Loyalty-42"),
            turn_id="t1",
            mcp=mcp,  # type: ignore[arg-type]
            gemini=gemini,  # type: ignore[arg-type]
            spec=ROLE_SPECS["triage"],
        )
    )
    assert outcome.outcome == "routed_loyalty"
    assert outcome.meta["target_agent"] == "loyalty-tkt-loyalty-42"
    assert mcp.handoffs[0][0] == "loyalty-tkt-loyalty-42"
    assert {t for t, _, _ in mcp.query_calls}.isdisjoint({"Payments", "LoyaltyLedger", "Fulfillments"})


def test_run_specialist_rejected_action_escalates_and_replaces_reply() -> None:
    now = datetime.now(UTC)
    over_limit_ctx = _make_ctx(
        delivered_at=now - timedelta(days=3),
        order_amount_cents=39900,
        items=[
            {
                "ItemId": "item-1",
                "Sku": "SOL-MN-10",
                "Variant": "4K IPS / Charcoal",
                "Quantity": 1,
                "PackedQuantity": 1,
                "UnitPriceCents": 39900,
            }
        ],
    )
    mcp = _mcp_from_ctx(over_limit_ctx)
    gemini = FakeGemini(
        {
            "resolution_action": "send_replacement",
            "reply": "Great news! Your free replacement monitor is already on the way!",
            "refund_amount_cents": 0,
            "item_id": "item-1",
            "cited_facts": ["Order ord-1"],
        }
    )
    outcome = asyncio.run(
        _run_specialist(
            claim=_make_claim("returns"),
            turn_id="t1",
            mcp=mcp,  # type: ignore[arg-type]
            gemini=gemini,  # type: ignore[arg-type]
            spec=ROLE_SPECS["returns"],
        )
    )

    assert outcome.outcome == "escalate_human"
    assert outcome.meta["rejected_action"] == "send_replacement"
    assert outcome.meta["rejected_reason"] and "200" in outcome.meta["rejected_reason"]
    assert outcome.meta["fulfillment_ids"] == []

    inserted_tables = [t for t, _ in mcp.inserts]
    assert "Fulfillments" not in inserted_tables
    assert "Refunds" not in inserted_tables
    assert "LoyaltyLedger" not in inserted_tables
    assert "Payments" not in [t for t, _ in mcp.updates]

    msgs = [row for t, row in mcp.inserts if t == "CaseMessages"]
    thread_msgs = [m for m in msgs if m["Visibility"] == "thread"]
    internal_msgs = [m for m in msgs if m["Visibility"] == "internal"]
    assert len(thread_msgs) == 1
    assert thread_msgs[0]["Body"] == STANDARD_ESCALATION_REPLY
    assert len(internal_msgs) == 1
    assert "send_replacement rejected" in internal_msgs[0]["Body"]

    ticket_updates = [row for t, row in mcp.updates if t == "Tickets"]
    assert ticket_updates[-1]["Status"] == "NEEDS_HUMAN"
    assert ticket_updates[-1]["Queue"] == "needs-human"


def test_run_specialist_accepted_actions_write_records_and_resolve() -> None:
    now = datetime.now(UTC)

    # Returns send_replacement -> REPLACEMENT + RETURN_LABEL
    mcp_rep = _mcp_from_ctx(_make_ctx(delivered_at=now - timedelta(days=3)))
    gemini_rep = FakeGemini(
        {
            "resolution_action": "send_replacement",
            "reply": "I have arranged a replacement and prepaid return label.",
            "refund_amount_cents": 0,
            "item_id": "item-1",
            "cited_facts": ["Order ord-1"],
        }
    )
    out_rep = asyncio.run(
        _run_specialist(
            claim=_make_claim("returns"),
            turn_id="t1",
            mcp=mcp_rep,  # type: ignore[arg-type]
            gemini=gemini_rep,  # type: ignore[arg-type]
            spec=ROLE_SPECS["returns"],
        )
    )
    assert out_rep.outcome == "send_replacement"
    assert len(out_rep.meta["fulfillment_ids"]) == 2
    assert len(gemini_rep.calls[0]["prompt"]) < _DEFAULT_MAX_PROMPT_CHARS
    fuls = [row for t, row in mcp_rep.inserts if t == "Fulfillments"]
    assert {f["Kind"] for f in fuls} == {"REPLACEMENT", "RETURN_LABEL"}
    assert all(f["Status"] == "CREATED" for f in fuls)
    assert all(f["CreatedAt"] == {"$commit_timestamp": True} for f in fuls)
    assert [row for t, row in mcp_rep.updates if t == "Tickets"][-1]["Status"] == "RESOLVED"

    # Returns exchange_item -> RETURN_LABEL (current variant) + EXCHANGE (target variant)
    mcp_ex = _mcp_from_ctx(_make_ctx(delivered_at=now - timedelta(days=2)))
    out_ex = asyncio.run(
        _run_specialist(
            claim=_make_claim("returns"),
            turn_id="t1",
            mcp=mcp_ex,  # type: ignore[arg-type]
            gemini=FakeGemini(  # type: ignore[arg-type]
                {
                    "resolution_action": "exchange_item",
                    "reply": "Exchanging for Pearl White.",
                    "refund_amount_cents": 0,
                    "item_id": "item-1",
                    "exchange_variant": "pearl white",
                    "cited_facts": [],
                }
            ),
            spec=ROLE_SPECS["returns"],
        )
    )
    assert out_ex.outcome == "exchange_item"
    ex_fuls = {row["Kind"]: row for t, row in mcp_ex.inserts if t == "Fulfillments"}
    assert ex_fuls["RETURN_LABEL"]["Variant"] == "Matte Slate"
    assert ex_fuls["EXCHANGE"]["Variant"] == "Pearl White"

    # Billing void_duplicate_hold -> Payments update to VOIDED
    mcp_void = _mcp_from_ctx(
        _make_ctx(
            payments=[
                {"PaymentId": "pay-cap", "Kind": "CHARGE", "Status": "CAPTURED", "AmountCents": 18900},
                {"PaymentId": "pay-hld", "Kind": "AUTH_HOLD", "Status": "PENDING", "AmountCents": 18900},
            ]
        )
    )
    out_void = asyncio.run(
        _run_specialist(
            claim=_make_claim("billing"),
            turn_id="t1",
            mcp=mcp_void,  # type: ignore[arg-type]
            gemini=FakeGemini(  # type: ignore[arg-type]
                {
                    "resolution_action": "void_duplicate_hold",
                    "reply": "I have voided the duplicate pending authorization hold.",
                    "refund_amount_cents": 0,
                    "cited_facts": [],
                }
            ),
            spec=ROLE_SPECS["billing"],
        )
    )
    assert out_void.outcome == "void_duplicate_hold"
    assert out_void.meta["voided_payment_id"] == "pay-hld"
    assert ("Payments", {"PaymentId": "pay-hld", "Status": "VOIDED"}) in mcp_void.updates

    # Loyalty credit_points -> LoyaltyLedger EARN insert with computed points
    mcp_loy = _mcp_from_ctx(_make_ctx(delivered_at=now - timedelta(days=4), order_amount_cents=18900))
    out_loy = asyncio.run(
        _run_specialist(
            claim=_make_claim("loyalty"),
            turn_id="t1",
            mcp=mcp_loy,  # type: ignore[arg-type]
            gemini=FakeGemini(  # type: ignore[arg-type]
                {
                    "resolution_action": "credit_points",
                    "reply": "Credited your 189 points.",
                    "refund_amount_cents": 0,
                    "cited_facts": [],
                }
            ),
            spec=ROLE_SPECS["loyalty"],
        )
    )
    assert out_loy.outcome == "credit_points"
    assert out_loy.meta["loyalty_entry_id"] is not None
    loy_rows = [row for t, row in mcp_loy.inserts if t == "LoyaltyLedger"]
    assert len(loy_rows) == 1
    assert loy_rows[0]["Kind"] == "EARN"
    assert loy_rows[0]["Points"] == 189
    assert loy_rows[0]["CreatedAt"] == {"$commit_timestamp": True}

    # Shipping send_replacement (short pick) -> REPLACEMENT only (no RETURN_LABEL)
    mcp_ship = _mcp_from_ctx(
        _make_ctx(
            delivered_at=now - timedelta(days=2),
            items=[
                {
                    "ItemId": "item-1",
                    "Sku": "SOL-HP-01",
                    "Variant": "Matte Slate",
                    "Quantity": 1,
                    "PackedQuantity": 1,
                    "UnitPriceCents": 18900,
                },
                {
                    "ItemId": "item-2",
                    "Sku": "SOL-CG-09",
                    "Variant": "3-Port / Silver",
                    "Quantity": 1,
                    "PackedQuantity": 0,
                    "UnitPriceCents": 4500,
                },
            ],
        )
    )
    out_ship = asyncio.run(
        _run_specialist(
            claim=_make_claim("shipping"),
            turn_id="t1",
            mcp=mcp_ship,  # type: ignore[arg-type]
            gemini=FakeGemini(  # type: ignore[arg-type]
                {
                    "resolution_action": "send_replacement",
                    "reply": "Sending the missing charger now.",
                    "refund_amount_cents": 0,
                    "cited_facts": [],
                }
            ),
            spec=ROLE_SPECS["shipping"],
        )
    )
    assert out_ship.outcome == "send_replacement"
    ship_fuls = [row for t, row in mcp_ship.inserts if t == "Fulfillments"]
    assert len(ship_fuls) == 1
    assert ship_fuls[0]["Kind"] == "REPLACEMENT"
    assert ship_fuls[0]["ItemId"] == "item-2"

    # Unknown action -> coerced_action=True, standard escalation reply, internal note
    mcp_unk = _mcp_from_ctx(_make_ctx(delivered_at=now - timedelta(days=2)))
    out_unk = asyncio.run(
        _run_specialist(
            claim=_make_claim("returns"),
            turn_id="t1",
            mcp=mcp_unk,  # type: ignore[arg-type]
            gemini=FakeGemini(  # type: ignore[arg-type]
                {
                    "resolution_action": "upgrade_to_vip",
                    "reply": "Upgraded!",
                    "refund_amount_cents": 0,
                    "cited_facts": [],
                }
            ),
            spec=ROLE_SPECS["returns"],
        )
    )
    assert out_unk.outcome == "escalate_human"
    assert out_unk.meta["coerced_action"] is True
    unk_msgs = [row for t, row in mcp_unk.inserts if t == "CaseMessages"]
    assert any(m["Visibility"] == "thread" and m["Body"] == STANDARD_ESCALATION_REPLY for m in unk_msgs)
    assert any(m["Visibility"] == "internal" and "coerced" in m["Body"] for m in unk_msgs)
