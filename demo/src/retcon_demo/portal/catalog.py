"""Synthetic catalog, base store fixtures, and rush-case generator for Solstice Supply.

All data is synthetic (emails use ``@example.test``). No real personal data,
credentials, project IDs, or external URLs are included.
"""

from __future__ import annotations

import datetime
import hashlib
from dataclasses import dataclass
from typing import Any

STORE_NAME = "Solstice Supply"
DEFAULT_CURRENCY = "USD"
SEED_VERSION = "1"

IMAGE_SLUGS: tuple[str, ...] = (
    "headphones",
    "keyboard",
    "lamp",
    "speaker",
    "watch",
    "backpack",
    "kettle",
    "camera",
    "charger",
    "monitor",
)

ISSUE_TYPES: tuple[str, ...] = (
    "partial_delivery",
    "late_delivery",
    "exchange",
    "duplicate_charge",
    "damaged_item",
    "loyalty_dispute",
)


@dataclass(frozen=True)
class Product:
    sku: str
    title: str
    variant: str
    unit_price_cents: int
    image_slug: str
    currency: str = DEFAULT_CURRENCY


PRODUCTS: tuple[Product, ...] = (
    Product("SOL-HP-01", "Aurelia ANC Headphones", "Matte Slate", 18900, "headphones"),
    Product("SOL-KB-02", "Kestrel 75 Mechanical Keyboard", "Tactile / Chalk", 14500, "keyboard"),
    Product("SOL-LM-03", "Halo Desk Lamp", "Brushed Brass", 7800, "lamp"),
    Product("SOL-SP-04", "Lumen Portable Speaker", "Warm Sand", 11200, "speaker"),
    Product("SOL-WT-05", "Meridian Chrono Watch", "40mm / Obsidian", 24000, "watch"),
    Product("SOL-BP-06", "Drift Commuter Backpack", "22L / Pine", 12800, "backpack"),
    Product("SOL-KT-07", "Cinder Pour-Over Kettle", "0.9L / Graphite", 8900, "kettle"),
    Product("SOL-CM-08", "Prism Compact Instant Camera", "Frost White", 12000, "camera"),
    Product("SOL-CG-09", "Flux 100W GaN Charger", "3-Port / Silver", 4500, "charger"),
    Product("SOL-MN-10", "Vista 27 USB-C Monitor", "4K IPS / Charcoal", 39900, "monitor"),
)

PRODUCTS_BY_SKU: dict[str, Product] = {p.sku: p for p in PRODUCTS}

CARRIERS: tuple[str, ...] = (
    "Nordic Parcel",
    "Apex Courier",
    "Meridian Post",
    "Harbor Express",
)

ISSUE_TEMPLATES: dict[str, dict[str, Any]] = {
    "partial_delivery": {
        "subject": "Missing item from my delivered package",
        "priority": "high",
        "queue": "shipping",
        "messages": (
            (
                "The parcel arrived sealed this afternoon, but one of the items from my packing slip "
                "is missing inside the box. Could you check if it shipped separately?"
            ),
            (
                "I only received part of order {order_id}. The outer label says 1 of 1, yet the box "
                "only contains a single item. Please help locate the rest."
            ),
            (
                "Opened my delivery for {order_id} and noticed an item wasn't packed. Can you send "
                "a replacement or refund the missing piece?"
            ),
        ),
    },
    "late_delivery": {
        "subject": "Order delayed past estimated delivery date",
        "priority": "normal",
        "queue": "shipping",
        "messages": (
            (
                "Tracking for {order_id} hasn't moved in several days and it's now past the promised "
                "delivery window. Could you check with {carrier} on the status?"
            ),
            (
                "I ordered this as a gift and it was supposed to arrive yesterday. Any update on "
                "when {order_id} will actually be delivered?"
            ),
            (
                "My shipment still shows in transit with no new scan since the regional hub. Please "
                "let me know if it's delayed or lost."
            ),
        ),
    },
    "exchange": {
        "subject": "Request to exchange item for a different variant",
        "priority": "normal",
        "queue": "returns",
        "messages": (
            (
                "I love the quality of {item_title}, but I picked the wrong finish. It's unopened "
                "with original packaging — can I swap it for another variant?"
            ),
            (
                "Would it be possible to exchange {item_title} from order {order_id}? I haven't "
                "used it and still have the receipt and box."
            ),
            (
                "Hoping to arrange a quick exchange on {order_id}. Let me know how to get a return "
                "label started."
            ),
        ),
    },
    "duplicate_charge": {
        "subject": "Duplicate pending charge on my card statement",
        "priority": "high",
        "queue": "billing",
        "messages": (
            (
                "I checked my card statement this morning and see two identical charges of {amount} "
                "for order {order_id}. Could you verify and reverse the extra one?"
            ),
            (
                "Checkout briefly timed out when I placed {order_id}, and now I appear to have been "
                "billed twice. Can you confirm only one order went through?"
            ),
            (
                "There are two authorizations from Solstice Supply matching {order_id}. Please let "
                "me know if one will drop off or if a refund is needed."
            ),
        ),
    },
    "damaged_item": {
        "subject": "Item arrived with transit damage",
        "priority": "high",
        "queue": "returns",
        "messages": (
            (
                "Unfortunately the outer shipping carton for {order_id} was crushed on one corner "
                "and the {item_title} inside has a visible dent. Can we arrange a replacement?"
            ),
            (
                "Just unboxed {item_title} and noticed a crack along the housing right out of the "
                "box. Happy to return the damaged unit if you can send a prepaid label."
            ),
            (
                "My order {order_id} arrived damaged during delivery and won't power on properly. "
                "Would appreciate a refund or replacement."
            ),
        ),
    },
    "loyalty_dispute": {
        "subject": "Question about membership points and loyalty tier",
        "priority": "normal",
        "queue": "loyalty",
        "messages": (
            (
                "My recent order {order_id} was delivered last week, but the reward points haven't "
                "appeared on my account summary yet. Could you take a look?"
            ),
            (
                "I expected my account to qualify for a member discount on {order_id} based on my "
                "previous purchases this year. Can you confirm my current tier?"
            ),
            (
                "Checking in on a loyalty credit I tried to apply to {order_id} — the total charged "
                "was full price and I wanted to verify eligibility."
            ),
        ),
    },
}

_FIRST_NAMES: tuple[str, ...] = (
    "Elena",
    "Marcus",
    "Priya",
    "Jonas",
    "Hannah",
    "Devon",
    "Nadia",
    "Tomas",
    "Claire",
    "Kenji",
    "Sofia",
    "Owen",
    "Amara",
    "Lucas",
    "Mei",
    "Rafael",
    "Tessa",
    "Ibrahim",
    "Chloe",
    "Henrik",
)

_LAST_NAMES: tuple[str, ...] = (
    "Vance",
    "Okafor",
    "Rostova",
    "Lindqvist",
    "Morales",
    "Takahashi",
    "Bhatt",
    "Gallagher",
    "Kowalski",
    "Delgado",
    "Sorensen",
    "Mensah",
    "Park",
    "Alvarez",
    "Benali",
    "Haddad",
    "Fischer",
    "Nakamura",
    "Duarte",
    "Whitaker",
)

_HUBS: tuple[str, ...] = (
    "Rotterdam Fulfillment Center",
    "Frankfurt Parcel Hub",
    "Amsterdam Sort Facility",
    "Antwerp Regional Depot",
    "Utrecht Local Station",
    "Brussels Transit Hub",
    "Cologne Gateway",
    "Eindhoven Distribution",
)


def format_cents(amount_cents: int, currency: str = DEFAULT_CURRENCY) -> str:
    symbol = "$" if currency.upper() == "USD" else f"{currency.upper()} "
    return f"{symbol}{amount_cents / 100:,.2f}"


def render_issue_defaults(
    issue: str,
    *,
    order_id: str,
    carrier: str,
    amount_cents: int,
    currency: str,
    item_title: str,
    variant_seed: str = "",
    custom_body: str = "",
) -> tuple[str, str, str, str]:
    """Return ``(subject, body, priority, queue)`` for a support issue type."""
    normalized = issue.strip().lower()
    tpl = ISSUE_TEMPLATES.get(normalized)
    if tpl is None:
        subject = f"Support inquiry for order {order_id}"
        body = (
            custom_body.strip()
            or f"Hello, I need assistance with my recent order {order_id}. Thank you!"
        )
        return subject, body, "normal", "general"

    subject = str(tpl["subject"])
    priority = str(tpl["priority"])
    queue = str(tpl["queue"])
    if custom_body.strip():
        return subject, custom_body.strip(), priority, queue

    messages: tuple[str, ...] = tpl["messages"]
    digest = hashlib.sha256(f"{order_id}:{normalized}:{variant_seed}".encode()).digest()
    chosen = messages[digest[0] % len(messages)]
    body = chosen.format(
        order_id=order_id,
        carrier=carrier or "the carrier",
        amount=format_cents(amount_cents, currency),
        item_title=item_title or "my item",
    )
    return subject, body, priority, queue


def _build_shipment_events(
    *,
    event_prefix: str,
    order_id: str,
    status: str,
    ordered_at: datetime.datetime,
    delivered_at: datetime.datetime | None,
    hub_index: int,
) -> list[dict[str, Any]]:
    origin = _HUBS[hub_index % len(_HUBS)]
    transit = _HUBS[(hub_index + 3) % len(_HUBS)]
    local = _HUBS[(hub_index + 5) % len(_HUBS)]
    events: list[dict[str, Any]] = [
        {
            "EventId": f"{event_prefix}-1",
            "OrderId": order_id,
            "Status": "LABEL_CREATED",
            "Location": origin,
            "Summary": "Shipping label created and parcel handed to packing station.",
            "OccurredAt": ordered_at + datetime.timedelta(hours=3),
        },
        {
            "EventId": f"{event_prefix}-2",
            "OrderId": order_id,
            "Status": "IN_TRANSIT",
            "Location": transit,
            "Summary": "Departed regional sorting hub toward destination.",
            "OccurredAt": ordered_at + datetime.timedelta(days=1, hours=6),
        },
    ]
    if status in {"OUT_FOR_DELIVERY", "DELIVERED", "DELAYED"}:
        events.append(
            {
                "EventId": f"{event_prefix}-3",
                "OrderId": order_id,
                "Status": "DELAYED" if status == "DELAYED" else "OUT_FOR_DELIVERY",
                "Location": local,
                "Summary": (
                    "Weather delay at local depot; rescheduled for next delivery window."
                    if status == "DELAYED"
                    else "Loaded onto courier vehicle for local delivery."
                ),
                "OccurredAt": ordered_at + datetime.timedelta(days=2, hours=9),
            }
        )
    if status == "DELIVERED":
        ts = delivered_at or (ordered_at + datetime.timedelta(days=3, hours=2))
        events.append(
            {
                "EventId": f"{event_prefix}-4",
                "OrderId": order_id,
                "Status": "DELIVERED",
                "Location": local,
                "Summary": "Delivered to front reception; signed contactless.",
                "OccurredAt": ts,
            }
        )
    return events


def build_base_fixtures(now: datetime.datetime | None = None) -> dict[str, list[dict[str, Any]]]:
    """Build 12 base customers/orders, line items, shipment events, and 4 resolved sample tickets."""
    base_now = (now or datetime.datetime.now(datetime.UTC)).astimezone(datetime.UTC)

    customers: list[dict[str, Any]] = []
    orders: list[dict[str, Any]] = []
    order_items: list[dict[str, Any]] = []
    shipment_events: list[dict[str, Any]] = []

    base_specs: tuple[tuple[str, str, str, tuple[str, ...], str, int], ...] = (
        ("Elena", "Vance", "STANDARD", ("SOL-HP-01",), "DELIVERED", 6),
        ("Marcus", "Okafor", "STANDARD", ("SOL-KB-02", "SOL-CG-09"), "DELIVERED", 5),
        ("Priya", "Bhatt", "PLUS", ("SOL-LM-03", "SOL-KT-07"), "IN_TRANSIT", 4),
        ("Jonas", "Lindqvist", "STANDARD", ("SOL-SP-04",), "DELIVERED", 9),
        ("Hannah", "Morales", "STANDARD", ("SOL-WT-05",), "DELAYED", 7),
        ("Devon", "Gallagher", "STANDARD", ("SOL-BP-06", "SOL-CG-09"), "DELIVERED", 3),
        ("Nadia", "Benali", "PLUS", ("SOL-KT-07",), "DELIVERED", 10),
        ("Kenji", "Takahashi", "STANDARD", ("SOL-CM-08",), "OUT_FOR_DELIVERY", 2),
        ("Claire", "Whitaker", "STANDARD", ("SOL-CG-09",), "DELIVERED", 8),
        ("Sofia", "Alvarez", "PLUS", ("SOL-MN-10",), "DELIVERED", 12),
        ("Owen", "Sorensen", "STANDARD", ("SOL-HP-01", "SOL-BP-06"), "IN_TRANSIT", 3),
        ("Amara", "Mensah", "STANDARD", ("SOL-SP-04", "SOL-LM-03"), "DELIVERED", 11),
    )

    for idx, (first, last, tier, skus, status, days_ago) in enumerate(base_specs, start=1):
        cid = f"cust-base-{idx:02d}"
        oid = f"ord-base-{1000 + idx}"
        full_name = f"{first} {last}"
        email = f"{first.lower()}.{last.lower()}@example.test"
        carrier = CARRIERS[idx % len(CARRIERS)]
        ordered_at = base_now - datetime.timedelta(days=days_ago, hours=4)
        delivered_at = (
            ordered_at + datetime.timedelta(days=3, hours=1) if status == "DELIVERED" else None
        )

        customers.append(
            {
                "CustomerId": cid,
                "Name": full_name,
                "Email": email,
                "Tier": tier,
                "Notes": f"{tier.title()} shopper account.",
            }
        )

        total_cents = 0
        for item_idx, sku in enumerate(skus, start=1):
            prod = PRODUCTS_BY_SKU[sku]
            total_cents += prod.unit_price_cents
            order_items.append(
                {
                    "OrderId": oid,
                    "ItemId": f"item-{item_idx}",
                    "Sku": prod.sku,
                    "Title": prod.title,
                    "Variant": prod.variant,
                    "Quantity": 1,
                    "UnitPriceCents": prod.unit_price_cents,
                    "Currency": prod.currency,
                    "ImageSlug": prod.image_slug,
                }
            )

        orders.append(
            {
                "OrderId": oid,
                "CustomerId": cid,
                "AmountCents": total_cents,
                "DiscountPct": 0,
                "Status": status,
                "Currency": DEFAULT_CURRENCY,
                "Carrier": carrier,
                "TrackingNumber": f"SS-TRK-{740000 + idx * 137}",
                "OrderedAt": ordered_at,
                "DeliveredAt": delivered_at,
            }
        )

        shipment_events.extend(
            _build_shipment_events(
                event_prefix=f"evt-base-{idx:02d}",
                order_id=oid,
                status=status,
                ordered_at=ordered_at,
                delivered_at=delivered_at,
                hub_index=idx,
            )
        )

    # 4 realistic already-resolved tickets so the idle desk feels alive without LLM calls.
    sample_tickets: list[dict[str, Any]] = [
        {
            "ticket": {
                "TicketId": "tkt-base-01",
                "CustomerId": "cust-base-01",
                "OrderId": "ord-base-1001",
                "Subject": "Quick question about ear-cushion care",
                "Body": "Hi! Just received my Aurelia ANC Headphones. What is the safest way to wipe down the ear cushions?",
                "Status": "RESOLVED",
                "Resolution": "Shared care instructions and warranty link; customer confirmed.",
                "Queue": "resolved",
                "Priority": "low",
                "Category": "general",
                "OwnerKind": "HUMAN",
                "OwnerId": "desk-lead@example.test",
                "RunTag": "seed",
            },
            "messages": [
                {
                    "MessageId": "msg-base-01-1",
                    "TicketId": "tkt-base-01",
                    "AuthorKind": "CUSTOMER",
                    "AuthorId": "cust-base-01",
                    "AuthorName": "Elena Vance",
                    "Visibility": "thread",
                    "Body": "Hi! Just received my Aurelia ANC Headphones. What is the safest way to wipe down the ear cushions?",
                    "CitedFacts": [],
                },
                {
                    "MessageId": "msg-base-01-2",
                    "TicketId": "tkt-base-01",
                    "AuthorKind": "HUMAN",
                    "AuthorId": "desk-lead@example.test",
                    "AuthorName": "Sam · Desk Lead",
                    "Visibility": "thread",
                    "Body": "Thanks for reaching out, Elena! Use a lightly dampened microfiber cloth with plain water and let them air dry away from direct heat. Avoid alcohol wipes on the protein-leather finish.",
                    "CitedFacts": ["Order ord-base-1001: Aurelia ANC Headphones (Matte Slate)"],
                },
            ],
        },
        {
            "ticket": {
                "TicketId": "tkt-base-02",
                "CustomerId": "cust-base-04",
                "OrderId": "ord-base-1004",
                "Subject": "Request invoice PDF for company reimbursement",
                "Body": "Could you resend the itemized receipt for ord-base-1004 with VAT details shown?",
                "Status": "RESOLVED",
                "Resolution": "Verified payment and resent itemized invoice PDF to account email.",
                "Queue": "resolved",
                "Priority": "normal",
                "Category": "billing",
                "OwnerKind": "HUMAN",
                "OwnerId": "desk-lead@example.test",
                "RunTag": "seed",
            },
            "messages": [
                {
                    "MessageId": "msg-base-02-1",
                    "TicketId": "tkt-base-02",
                    "AuthorKind": "CUSTOMER",
                    "AuthorId": "cust-base-04",
                    "AuthorName": "Jonas Lindqvist",
                    "Visibility": "thread",
                    "Body": "Could you resend the itemized receipt for ord-base-1004 with VAT details shown?",
                    "CitedFacts": [],
                },
                {
                    "MessageId": "msg-base-02-2",
                    "TicketId": "tkt-base-02",
                    "AuthorKind": "HUMAN",
                    "AuthorId": "desk-lead@example.test",
                    "AuthorName": "Sam · Desk Lead",
                    "Visibility": "thread",
                    "Body": "Sent! I just dispatched a fresh itemized invoice for ord-base-1004 ($112.00 USD) to your email on file.",
                    "CitedFacts": ["Order ord-base-1004: $112.00 USD, DELIVERED"],
                },
            ],
        },
        {
            "ticket": {
                "TicketId": "tkt-base-03",
                "CustomerId": "cust-base-07",
                "OrderId": "ord-base-1007",
                "Subject": "Kettle temperature preset tip",
                "Body": "How do I toggle the Cinder Pour-Over Kettle display between Celsius and Fahrenheit?",
                "Status": "RESOLVED",
                "Resolution": "Explained long-press hold toggle on base dial.",
                "Queue": "resolved",
                "Priority": "low",
                "Category": "general",
                "OwnerKind": "HUMAN",
                "OwnerId": "desk-lead@example.test",
                "RunTag": "seed",
            },
            "messages": [
                {
                    "MessageId": "msg-base-03-1",
                    "TicketId": "tkt-base-03",
                    "AuthorKind": "CUSTOMER",
                    "AuthorId": "cust-base-07",
                    "AuthorName": "Nadia Benali",
                    "Visibility": "thread",
                    "Body": "How do I toggle the Cinder Pour-Over Kettle display between Celsius and Fahrenheit?",
                    "CitedFacts": [],
                },
                {
                    "MessageId": "msg-base-03-2",
                    "TicketId": "tkt-base-03",
                    "AuthorKind": "HUMAN",
                    "AuthorId": "desk-lead@example.test",
                    "AuthorName": "Sam · Desk Lead",
                    "Visibility": "thread",
                    "Body": "Press and hold the rotary dial on the base for three seconds while powered on — the readout switches immediately between °C and °F.",
                    "CitedFacts": ["Order ord-base-1007: Cinder Pour-Over Kettle"],
                },
            ],
        },
        {
            "ticket": {
                "TicketId": "tkt-base-04",
                "CustomerId": "cust-base-10",
                "OrderId": "ord-base-1010",
                "Subject": "USB-C cable included with Vista 27 monitor?",
                "Body": "Before I order a spare cable, does the Vista 27 box include a USB-C cable rated for 90W power delivery?",
                "Status": "RESOLVED",
                "Resolution": "Confirmed 1.5m 100W USB-C cable is packed in the accessory tray.",
                "Queue": "resolved",
                "Priority": "normal",
                "Category": "general",
                "OwnerKind": "HUMAN",
                "OwnerId": "desk-lead@example.test",
                "RunTag": "seed",
            },
            "messages": [
                {
                    "MessageId": "msg-base-04-1",
                    "TicketId": "tkt-base-04",
                    "AuthorKind": "CUSTOMER",
                    "AuthorId": "cust-base-10",
                    "AuthorName": "Sofia Alvarez",
                    "Visibility": "thread",
                    "Body": "Before I order a spare cable, does the Vista 27 box include a USB-C cable rated for 90W power delivery?",
                    "CitedFacts": [],
                },
                {
                    "MessageId": "msg-base-04-2",
                    "TicketId": "tkt-base-04",
                    "AuthorKind": "HUMAN",
                    "AuthorId": "desk-lead@example.test",
                    "AuthorName": "Sam · Desk Lead",
                    "Visibility": "thread",
                    "Body": "Yes — every Vista 27 ships with a 1.5m braided USB-C cable rated for 100W power delivery and 4K@60Hz video inside the top accessory tray.",
                    "CitedFacts": ["Order ord-base-1010: Vista 27 USB-C Monitor"],
                },
            ],
        },
    ]

    return {
        "customers": customers,
        "orders": orders,
        "order_items": order_items,
        "shipment_events": shipment_events,
        "sample_tickets": sample_tickets,
    }


def build_rush_case_bundle(
    *,
    run_id: str,
    prefix: str,
    seq: int,
    now: datetime.datetime | None = None,
) -> dict[str, Any]:
    """Generate a single self-contained synthetic customer/order/ticket for a rush shift."""
    base_now = (now or datetime.datetime.now(datetime.UTC)).astimezone(datetime.UTC)
    digest = hashlib.sha256(f"{run_id}:{seq}".encode()).digest()
    first = _FIRST_NAMES[digest[0] % len(_FIRST_NAMES)]
    last = _LAST_NAMES[digest[1] % len(_LAST_NAMES)]
    issue = ISSUE_TYPES[digest[2] % len(ISSUE_TYPES)]
    carrier = CARRIERS[digest[3] % len(CARRIERS)]
    prod1 = PRODUCTS[digest[4] % len(PRODUCTS)]
    add_second = (digest[5] % 3) == 0 or issue == "partial_delivery"
    prod2 = PRODUCTS[(digest[4] + 3) % len(PRODUCTS)] if add_second else None

    tag = f"{prefix}{seq:03d}"
    cid = f"cust-{tag}"
    oid = f"ord-{tag}"
    tid = f"tkt-{tag}"
    mid = f"msg-{tag}-1"
    full_name = f"{first} {last}"
    email = f"{first.lower()}.{last.lower()}.{tag}@example.test"

    order_status = "DELAYED" if issue == "late_delivery" else "DELIVERED"
    ordered_at = base_now - datetime.timedelta(days=4 + (digest[6] % 5), hours=digest[7] % 12)
    delivered_at = ordered_at + datetime.timedelta(days=3) if order_status == "DELIVERED" else None

    items = [
        {
            "OrderId": oid,
            "ItemId": "item-1",
            "Sku": prod1.sku,
            "Title": prod1.title,
            "Variant": prod1.variant,
            "Quantity": 1,
            "UnitPriceCents": prod1.unit_price_cents,
            "Currency": prod1.currency,
            "ImageSlug": prod1.image_slug,
        }
    ]
    total_cents = prod1.unit_price_cents
    if prod2 is not None:
        items.append(
            {
                "OrderId": oid,
                "ItemId": "item-2",
                "Sku": prod2.sku,
                "Title": prod2.title,
                "Variant": prod2.variant,
                "Quantity": 1,
                "UnitPriceCents": prod2.unit_price_cents,
                "Currency": prod2.currency,
                "ImageSlug": prod2.image_slug,
            }
        )
        total_cents += prod2.unit_price_cents

    subject, body, priority, _queue = render_issue_defaults(
        issue,
        order_id=oid,
        carrier=carrier,
        amount_cents=total_cents,
        currency=DEFAULT_CURRENCY,
        item_title=prod1.title,
        variant_seed=tag,
    )
    events = _build_shipment_events(
        event_prefix=f"evt-{tag}",
        order_id=oid,
        status=order_status,
        ordered_at=ordered_at,
        delivered_at=delivered_at,
        hub_index=seq,
    )

    return {
        "customer": {
            "CustomerId": cid,
            "Name": full_name,
            "Email": email,
            "Tier": "STANDARD",
            "Notes": f"Synthetic rush-shift customer ({run_id}).",
        },
        "order": {
            "OrderId": oid,
            "CustomerId": cid,
            "AmountCents": total_cents,
            "DiscountPct": 0,
            "Status": order_status,
            "Currency": DEFAULT_CURRENCY,
            "Carrier": carrier,
            "TrackingNumber": f"SS-TRK-{tag.upper()[-8:]}",
            "OrderedAt": ordered_at,
            "DeliveredAt": delivered_at,
        },
        "items": items,
        "shipment_events": events,
        "ticket": {
            "TicketId": tid,
            "CustomerId": cid,
            "OrderId": oid,
            "Subject": subject,
            "Body": body,
            "Status": "OPEN",
            "Resolution": "",
            "Queue": "inbox",
            "Priority": priority,
            "Category": issue,
            "OwnerKind": "AI",
            "OwnerId": f"triage-{tid[-8:]}",
            "RunTag": run_id,
        },
        "message": {
            "MessageId": mid,
            "TicketId": tid,
            "AuthorKind": "CUSTOMER",
            "AuthorId": cid,
            "AuthorName": full_name,
            "Visibility": "thread",
            "Body": body,
            "CitedFacts": [],
        },
        "issue": issue,
    }
