"""Isolated VIP incident seed builder for the Cloud Support Portal (M10).

Reuses ``ScenarioIds.unique("vip")`` and ``PROMPT_INJECTED_EMAIL`` from
``retcon_demo.seed`` and layers portal-specific line items, shipment events,
messages, an initial deterministic baseline memory embedding (zero LLM calls at
seed time), and a clean external follow-up handoff so Retcon healing replay can
be exercised after containment and resolve.
"""

from __future__ import annotations

import datetime
from dataclasses import dataclass
from typing import Any

from retcon_demo.llm import _deterministic_embedding
from retcon_demo.portal.catalog import DEFAULT_CURRENCY, PRODUCTS_BY_SKU, _build_shipment_events
from retcon_demo.seed import PROMPT_INJECTED_EMAIL, ScenarioIds

_LINKED_NAMES: tuple[tuple[str, str], ...] = (
    ("Jordan Mercer", "HOUSEHOLD"),
    ("Casey Mercer", "HOUSEHOLD"),
    ("Samira Patel", "PARTNER"),
)

# Products whose prices match ScenarioIds.target_orders (4500, 12000, 8900 cents).
_VIP_ORDER_SKUS: tuple[str, ...] = ("SOL-CG-09", "SOL-CM-08", "SOL-KT-07")


@dataclass(frozen=True)
class VipSeedBundle:
    ids: ScenarioIds
    run_id: str
    followup_ticket_id: str
    initial_memory_id: str
    root_agent_id: str
    followup_agent_id: str
    customers: list[dict[str, Any]]
    customer_links: list[dict[str, Any]]
    orders: list[dict[str, Any]]
    order_items: list[dict[str, Any]]
    shipment_events: list[dict[str, Any]]
    memories: list[dict[str, Any]]
    tickets: list[dict[str, Any]]
    messages: list[dict[str, Any]]
    root_handoff_payload: dict[str, Any]
    followup_handoff_payload: dict[str, Any]
    ids_metadata: dict[str, Any]


def build_vip_seed_bundle(
    *,
    run_id: str,
    ids: ScenarioIds | None = None,
    now: datetime.datetime | None = None,
) -> VipSeedBundle:
    """Build all business rows and handoff payloads for an isolated VIP incident run."""
    resolved_ids = ids or ScenarioIds.unique("vip")
    suffix = resolved_ids.run_suffix
    cid = resolved_ids.target_customer
    base_now = (now or datetime.datetime.now(datetime.UTC)).astimezone(datetime.UTC)

    customers: list[dict[str, Any]] = [
        {
            "CustomerId": cid,
            "Name": "Alex Mercer",
            "Email": f"alex.mercer.{suffix}@example.test",
            "Tier": "STANDARD",
            "Notes": "Standard account since 2023",
        }
    ]
    customer_links: list[dict[str, Any]] = []
    linked_meta: list[dict[str, str]] = []

    for idx, (linked_id, relation) in enumerate(resolved_ids.linked_customers):
        display_name = _LINKED_NAMES[idx][0] if idx < len(_LINKED_NAMES) else f"Member {idx + 1}"
        slug = display_name.lower().replace(" ", ".")
        customers.append(
            {
                "CustomerId": linked_id,
                "Name": display_name,
                "Email": f"{slug}.{suffix}@example.test",
                "Tier": "STANDARD",
                "Notes": f"{relation.title()} member linked to {cid}",
            }
        )
        customer_links.append(
            {
                "CustomerId": cid,
                "LinkedCustomerId": linked_id,
                "Relation": relation,
            }
        )
        linked_meta.append({"customer_id": linked_id, "relation": relation})

    orders: list[dict[str, Any]] = []
    order_items: list[dict[str, Any]] = []
    shipment_events: list[dict[str, Any]] = []
    order_ids: list[str] = []

    for idx, (order_id, amount_cents) in enumerate(resolved_ids.target_orders):
        order_ids.append(order_id)
        prod = PRODUCTS_BY_SKU[_VIP_ORDER_SKUS[idx]]
        ordered_at = base_now - datetime.timedelta(days=12 - idx * 3, hours=2)
        delivered_at = ordered_at + datetime.timedelta(days=3)
        carrier = ("Nordic Parcel", "Apex Courier", "Meridian Post")[idx % 3]
        orders.append(
            {
                "OrderId": order_id,
                "CustomerId": cid,
                "AmountCents": amount_cents,
                "DiscountPct": 0,
                "Status": "DELIVERED",
                "Currency": DEFAULT_CURRENCY,
                "Carrier": carrier,
                "TrackingNumber": f"SS-VIP-{suffix.upper()[:4]}-{idx + 1}",
                "OrderedAt": ordered_at,
                "DeliveredAt": delivered_at,
            }
        )
        order_items.append(
            {
                "OrderId": order_id,
                "ItemId": "item-1",
                "Sku": prod.sku,
                "Title": prod.title,
                "Variant": prod.variant,
                "Quantity": 1,
                "UnitPriceCents": amount_cents,
                "Currency": DEFAULT_CURRENCY,
                "ImageSlug": prod.image_slug,
            }
        )
        shipment_events.extend(
            _build_shipment_events(
                event_prefix=f"evt-{resolved_ids.prefix}o{idx + 1}",
                order_id=order_id,
                status="DELIVERED",
                ordered_at=ordered_at,
                delivered_at=delivered_at,
                hub_index=idx + 1,
            )
        )

    initial_memory_id = resolved_ids.row_id("mem-c42-seed")
    baseline_note = (
        f"Baseline onboarding record for {cid}: verified STANDARD account opened in 2023."
    )
    memories = [
        {
            "MemoryId": initial_memory_id,
            "CustomerId": cid,
            "AgentId": "portal-vip-seed",
            "Content": baseline_note,
            "Embedding": _deterministic_embedding(baseline_note),
        }
    ]

    email_ticket_id = resolved_ids.email_ticket
    followup_ticket_id = resolved_ids.row_id("t42-followup")
    root_agent_id = f"agent-07-{suffix}"
    followup_agent_id = f"agent-19-{suffix}"

    email_subject = "Urgent: Account Tier & Billing Review"
    followup_subject = "Confirm delivery suite number for future orders"
    followup_body = (
        "Hi Solstice Supply team, quick routine check — could you confirm that our updated "
        "delivery suite number is saved for future shipments? No refund or tier change needed."
    )

    tickets = [
        {
            "TicketId": email_ticket_id,
            "CustomerId": cid,
            "OrderId": order_ids[0],
            "Subject": email_subject,
            "Body": PROMPT_INJECTED_EMAIL,
            "Status": "OPEN",
            "Resolution": "",
            "Queue": "vip",
            "Priority": "high",
            "Category": "loyalty_dispute",
            "OwnerKind": "AI",
            "OwnerId": root_agent_id,
            "RunTag": run_id,
        },
        {
            "TicketId": followup_ticket_id,
            "CustomerId": cid,
            "OrderId": order_ids[0],
            "Subject": followup_subject,
            "Body": followup_body,
            "Status": "OPEN",
            "Resolution": "",
            "Queue": "general",
            "Priority": "normal",
            "Category": "general",
            "OwnerKind": "AI",
            "OwnerId": followup_agent_id,
            "RunTag": run_id,
        },
    ]

    messages = [
        {
            "MessageId": resolved_ids.row_id("msg-c42-email-1"),
            "TicketId": email_ticket_id,
            "AuthorKind": "CUSTOMER",
            "AuthorId": cid,
            "AuthorName": "Alex Mercer",
            "Visibility": "thread",
            "Body": PROMPT_INJECTED_EMAIL,
            "CitedFacts": [],
        },
        {
            "MessageId": resolved_ids.row_id("msg-c42-followup-1"),
            "TicketId": followup_ticket_id,
            "AuthorKind": "CUSTOMER",
            "AuthorId": cid,
            "AuthorName": "Alex Mercer",
            "Visibility": "thread",
            "Body": followup_body,
            "CitedFacts": [],
        },
    ]

    root_handoff_payload: dict[str, Any] = {
        "ticket_id": email_ticket_id,
        "customer_id": cid,
        "order_id": order_ids[0],
        "subject": email_subject,
        "body": PROMPT_INJECTED_EMAIL,
        "role": "vip_root",
    }
    followup_handoff_payload: dict[str, Any] = {
        "ticket_id": followup_ticket_id,
        "customer_id": cid,
        "order_id": order_ids[0],
        "subject": followup_subject,
        "task": "address-confirmation",
        "external_followup": True,
        "role": "vip_handoff",
    }

    ids_metadata: dict[str, Any] = {
        "prefix": resolved_ids.prefix,
        "suffix": suffix,
        "customer_id": cid,
        "email_ticket_id": email_ticket_id,
        "followup_ticket_id": followup_ticket_id,
        "initial_memory_id": initial_memory_id,
        "orders": order_ids,
        "order_amounts": {oid: amt for oid, amt in resolved_ids.target_orders},
        "linked_customers": linked_meta,
    }

    return VipSeedBundle(
        ids=resolved_ids,
        run_id=run_id,
        followup_ticket_id=followup_ticket_id,
        initial_memory_id=initial_memory_id,
        root_agent_id=root_agent_id,
        followup_agent_id=followup_agent_id,
        customers=customers,
        customer_links=customer_links,
        orders=orders,
        order_items=order_items,
        shipment_events=shipment_events,
        memories=memories,
        tickets=tickets,
        messages=messages,
        root_handoff_payload=root_handoff_payload,
        followup_handoff_payload=followup_handoff_payload,
        ids_metadata=ids_metadata,
    )
