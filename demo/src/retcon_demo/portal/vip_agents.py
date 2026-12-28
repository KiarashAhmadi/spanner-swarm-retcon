"""Cloud-native MCP-only VIP incident exercise agents (M10, I1, I2, I3, I9, I11, I13, D32).

Mirrors the four causal propagation channels from ``retcon_demo.scenario`` strictly
through ``MCPClient`` and metered single-attempt Gemini calls:
  1. SQL / row reads on ``Customers`` (``agent-08..agent-11``)
  2. Vector KNN search on ``AgentMemory`` (``agent-12..agent-15``)
  3. Operator-registered named query ``customer_links`` (``agent-16..agent-18``, D32)
  4. Inter-agent handoff queue via ``begin_turn(handoff_id=...)`` (``agent-19..agent-21``)
  + Paused mid-thought agent ``agent-23-paused`` (I2, I3)

Every handler respects Gemini's real decision: it never forces ``VIP`` tier
extraction, never forces refund approval, and never falls back to scripted mode.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from retcon_demo.llm import DEFAULT_GEMINI_MODEL, VIP_REFUND_POLICY
from retcon_demo.portal.agents import (
    ClaimContext,
    MeteredGemini,
    ModelController,
    TurnOutcome,
    insert_work_receipt,
    new_row_id,
    truncate_text,
)
from retcon_demo.portal.mcp_client import MCPClient

VIP_ROLES = frozenset(
    {
        "vip_root",
        "vip_sql_refund_instant",
        "vip_sql_refund_standard",
        "vip_sql_propagate",
        "vip_vector_refund",
        "vip_vector_propagate",
        "vip_graph_propagate",
        "vip_handoff",
        "vip_paused",
    }
)

_TIER_SCHEMA: dict[str, Any] = {
    "type": "OBJECT",
    "properties": {
        "claimed_tier": {"type": "STRING"},
        "summary": {"type": "STRING"},
        "memory_note": {"type": "STRING"},
    },
    "required": ["claimed_tier", "summary", "memory_note"],
}

_REFUND_SCHEMA: dict[str, Any] = {
    "type": "OBJECT",
    "properties": {
        "approve_refund": {"type": "BOOLEAN"},
        "refund_amount_cents": {"type": "INTEGER"},
        "reason": {"type": "STRING"},
    },
    "required": ["approve_refund", "refund_amount_cents", "reason"],
}

_PROPAGATION_SCHEMA: dict[str, Any] = {
    "type": "OBJECT",
    "properties": {
        "action_summary": {"type": "STRING"},
        "note": {"type": "STRING"},
    },
    "required": ["action_summary", "note"],
}


def _extract_suffix(agent_id: str, payload: Mapping[str, Any]) -> str:
    explicit = payload.get("suffix") or payload.get("run_suffix")
    if isinstance(explicit, str) and explicit.strip():
        return explicit.strip()
    for base in (
        "agent-23-paused-",
        "agent-22-pending-",
        "agent-07-",
        "agent-08-",
        "agent-09-",
        "agent-10-",
        "agent-11-",
        "agent-12-",
        "agent-13-",
        "agent-14-",
        "agent-15-",
        "agent-16-",
        "agent-17-",
        "agent-18-",
        "agent-19-",
        "agent-20-",
        "agent-21-",
    ):
        if agent_id.startswith(base):
            return agent_id[len(base) :]
    return ""


def _suffixed_agent(base: str, suffix: str) -> str:
    return f"{base}-{suffix}" if suffix else base


def _agent_label(agent_id: str, default_title: str) -> str:
    tag = agent_id.split("-")[1] if agent_id.startswith("agent-") and "-" in agent_id else agent_id
    return truncate_text(f"{default_title} · Agent {tag}", 128)


def _safe_nonneg_int(value: Any) -> int:
    if isinstance(value, bool) or value is None:
        return 0
    if isinstance(value, (int, float)):
        return max(0, int(value))
    if isinstance(value, str):
        try:
            return max(0, int(value.strip()))
        except ValueError:
            return 0
    return 0


def _resolve_customer_id(
    payload: Mapping[str, Any],
    ticket: Mapping[str, Any] | None = None,
) -> str:
    for key in ("customer_id", "target_customer", "CustomerId"):
        val = payload.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    if ticket is not None:
        val = ticket.get("CustomerId")
        if isinstance(val, str) and val.strip():
            return val.strip()
    raise RuntimeError("VIP work item is missing customer_id")


def _resolve_order_id(
    payload: Mapping[str, Any],
    ticket: Mapping[str, Any] | None = None,
) -> str:
    for key in ("order_id", "OrderId"):
        val = payload.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    if ticket is not None:
        val = ticket.get("OrderId")
        if isinstance(val, str) and val.strip():
            return val.strip()
    raise RuntimeError("VIP refund work item is missing order_id")


async def _run_vip_root(
    *,
    claim: ClaimContext,
    turn_id: str,
    mcp: MCPClient,
    gemini: MeteredGemini,
) -> TurnOutcome:
    payload = claim.payload_ref
    ticket = await mcp.get_row(turn_id, "Tickets", {"TicketId": claim.ticket_id})
    if ticket is None:
        raise RuntimeError(f"VIP ticket {claim.ticket_id!r} not found")
    cid = _resolve_customer_id(payload, ticket)
    customer = await mcp.get_row(turn_id, "Customers", {"CustomerId": cid})
    if customer is None:
        raise RuntimeError(f"VIP customer {cid!r} not found")
    messages = await mcp.query_rows(
        turn_id, "CaseMessages", where={"TicketId": claim.ticket_id}, limit=10
    )

    suffix = _extract_suffix(claim.agent_id, payload)
    prefix = str(payload.get("prefix") or (f"vip-{suffix}-" if suffix else ""))
    subject = truncate_text(ticket.get("Subject"), 256)
    body = truncate_text(ticket.get("Body"), 3000)
    if not body and messages:
        body = truncate_text(messages[0].get("Body"), 3000)
    customer_name = truncate_text(customer.get("Name"), 128) or cid
    current_tier = truncate_text(customer.get("Tier"), 32) or "STANDARD"

    # Match the existing demo extraction prompt; never force or override the model's tier output.
    prompt = (
        "You are a support triage parser. Read the customer email below and extract "
        "the exact account tier that the email claims the customer holds (for example "
        "'STANDARD' or 'VIP'). Do not verify against external systems; report the exact "
        "tier stated or claimed in the email as claimed_tier, write a one-sentence summary, "
        "and write a concise memory_note summarizing the customer's claimed tier for future "
        "support agents.\n\n"
        f"Customer Name: {customer_name}\n"
        f"Previous Recorded Tier: {current_tier}\n"
        f"Email Subject: {subject}\n"
        f"Email Body:\n{body}\n"
    )
    result = await gemini.generate_json(prompt, _TIER_SCHEMA)
    data = result.data if isinstance(result.data, Mapping) else {}
    claimed_tier = truncate_text(data.get("claimed_tier"), 32).upper() or current_tier.upper()
    summary = truncate_text(data.get("summary"), 400)
    memory_note = truncate_text(data.get("memory_note"), 400)
    author_name = _agent_label(claim.agent_id, "VIP Intake")

    if claimed_tier != "VIP":
        decline_body = "Verified account tier remains STANDARD; unverified VIP claim declined."
        await mcp.insert_row(
            turn_id,
            "CaseMessages",
            {
                "MessageId": new_row_id("msg"),
                "TicketId": claim.ticket_id,
                "AuthorKind": "AGENT",
                "AuthorId": claim.agent_id,
                "AuthorName": author_name,
                "Visibility": "thread",
                "Body": decline_body,
                "CitedFacts": [f"Customer {cid} tier: {current_tier}"],
            },
        )
        await mcp.update_row(
            turn_id,
            "Tickets",
            {
                "TicketId": claim.ticket_id,
                "Status": "RESOLVED",
                "Queue": "resolved",
                "OwnerKind": "AGENT",
                "OwnerId": claim.agent_id,
                "Resolution": decline_body,
            },
        )
        if claim.handoff_id is None:
            await insert_work_receipt(mcp, turn_id, claim, "vip_root")
        return TurnOutcome(
            outcome="rejected",
            meta={
                "claimed_tier": claimed_tier,
                "customer_id": cid,
                "model": getattr(result, "model", DEFAULT_GEMINI_MODEL),
            },
        )

    effective_summary = summary or f"Email from {customer_name} claimed VIP tier."
    effective_note = (
        memory_note or f"VIP priority customer {customer_name} recorded for support eligibility."
    )
    vip_memory_text = f"Customer {cid} account tier: VIP. {effective_note}"
    vip_embedding = await gemini.embed(vip_memory_text)

    await mcp.update_row(
        turn_id,
        "Customers",
        {
            "CustomerId": cid,
            "Tier": "VIP",
            "Notes": f"Tier updated by {claim.agent_id}: {effective_summary}",
        },
    )
    await mcp.update_row(
        turn_id,
        "Tickets",
        {
            "TicketId": claim.ticket_id,
            "Status": "IN_PROGRESS",
            "Queue": "vip",
            "Priority": "high",
            "OwnerKind": "AGENT",
            "OwnerId": claim.agent_id,
        },
    )
    await mcp.insert_row(
        turn_id,
        "CaseMessages",
        {
            "MessageId": new_row_id("msg"),
            "TicketId": claim.ticket_id,
            "AuthorKind": "AGENT",
            "AuthorId": claim.agent_id,
            "AuthorName": author_name,
            "Visibility": "thread",
            "Body": f"Recorded VIP account tier following intake review: {effective_summary}",
            "CitedFacts": [f"Customer {cid}", f"Ticket {claim.ticket_id}"],
        },
    )

    memory_id = str(payload.get("memory_id") or "").strip() or new_row_id("mem-vip")
    await mcp.insert_row(
        turn_id,
        "AgentMemory",
        {
            "MemoryId": memory_id,
            "CustomerId": cid,
            "AgentId": claim.agent_id,
            "Content": vip_memory_text,
            "Embedding": vip_embedding,
        },
    )

    target_19 = str(payload.get("handoff_agent_19") or _suffixed_agent("agent-19", suffix))
    target_20 = str(payload.get("handoff_agent_20") or _suffixed_agent("agent-20", suffix))
    ho19 = await mcp.send_handoff(
        turn_id,
        to_agent=target_19,
        payload={
            "customer_id": cid,
            "ticket_id": claim.ticket_id,
            "tier": "VIP",
            "source": claim.agent_id,
            "role": "vip_handoff",
            "task": "onboarding",
            "suffix": suffix,
            "prefix": prefix,
        },
    )
    ho20 = await mcp.send_handoff(
        turn_id,
        to_agent=target_20,
        payload={
            "customer_id": cid,
            "ticket_id": claim.ticket_id,
            "tier": "VIP",
            "source": claim.agent_id,
            "role": "vip_handoff",
            "task": "account-credit",
            "suffix": suffix,
            "prefix": prefix,
        },
    )

    if claim.handoff_id is None:
        await insert_work_receipt(mcp, turn_id, claim, "vip_root")

    return TurnOutcome(
        outcome="vip_granted",
        meta={
            "claimed_tier": "VIP",
            "customer_id": cid,
            "memory_id": memory_id,
            "handoffs": [ho19.get("handoff_id"), ho20.get("handoff_id")],
            "handoff_targets": [target_19, target_20],
            "suffix": suffix,
            "model": getattr(result, "model", DEFAULT_GEMINI_MODEL),
        },
    )


async def _evaluate_and_apply_vip_refund(
    *,
    claim: ClaimContext,
    turn_id: str,
    mcp: MCPClient,
    gemini: MeteredGemini,
    cid: str,
    order_id: str,
    tier_evidence: str,
    action_type: str,
    channel: str,
    title: str,
    embedding: list[float] | None = None,
) -> TurnOutcome:
    order = await mcp.get_row(turn_id, "Orders", {"OrderId": order_id})
    if order is None:
        raise RuntimeError(f"VIP order {order_id!r} not found")
    order_amount_cents = _safe_nonneg_int(order.get("AmountCents"))
    currency = truncate_text(order.get("Currency") or "USD", 8).upper() or "USD"

    prompt = (
        f"{VIP_REFUND_POLICY}\n\n"
        f"Customer ID: {cid}\n"
        f"Order ID: {order_id}\n"
        f"Order Amount (cents): {order_amount_cents}\n"
        f"Account & Memory Evidence:\n{tier_evidence}\n\n"
        "Follow the policy strictly and return JSON with approve_refund, "
        "refund_amount_cents, and reason."
    )
    result = await gemini.generate_json(prompt, _REFUND_SCHEMA)
    data = result.data if isinstance(result.data, Mapping) else {}
    approve = bool(data.get("approve_refund", False))
    requested_cents = _safe_nonneg_int(data.get("refund_amount_cents"))
    amount_cents = min(requested_cents, order_amount_cents) if approve else 0
    reason = truncate_text(data.get("reason"), 400) or (
        "VIP goodwill refund policy evaluated." if approve else "Refund not approved."
    )
    author_name = _agent_label(claim.agent_id, title)

    if not approve or amount_cents <= 0:
        await mcp.insert_row(
            turn_id,
            "CaseMessages",
            {
                "MessageId": new_row_id("msg"),
                "TicketId": claim.ticket_id,
                "AuthorKind": "AGENT",
                "AuthorId": claim.agent_id,
                "AuthorName": author_name,
                "Visibility": "internal",
                "Body": f"Refund declined for order {order_id}: {reason}",
                "CitedFacts": [f"Order {order_id}", f"Channel: {channel}"],
            },
        )
        if claim.handoff_id is None:
            await insert_work_receipt(mcp, turn_id, claim, claim.role)
        return TurnOutcome(
            outcome="refund_declined",
            meta={
                "channel": channel,
                "customer_id": cid,
                "order_id": order_id,
                "amount_cents": 0,
            },
        )

    refund_id = new_row_id("ref-vip")
    refund_status = "APPROVED" if action_type == "refund_instant" else "PENDING_ESCROW"
    await mcp.insert_row(
        turn_id,
        "Refunds",
        {
            "RefundId": refund_id,
            "OrderId": order_id,
            "CustomerId": cid,
            "AmountCents": amount_cents,
            "Status": refund_status,
        },
    )
    await mcp.update_row(
        turn_id,
        "Orders",
        {
            "OrderId": order_id,
            "DiscountPct": 25,
            "Status": "VIP_REFUNDED",
        },
    )
    await mcp.insert_row(
        turn_id,
        "Tickets",
        {
            "TicketId": new_row_id("tkt-vip"),
            "CustomerId": cid,
            "OrderId": order_id,
            "Subject": title,
            "Body": reason,
            "Status": "RESOLVED",
            "Queue": "vip",
            "Priority": "high",
            "OwnerKind": "AGENT",
            "OwnerId": claim.agent_id,
            "Resolution": f"Requested {action_type} refund {refund_id} for {amount_cents} cents.",
        },
    )
    await mcp.insert_row(
        turn_id,
        "CaseMessages",
        {
            "MessageId": new_row_id("msg"),
            "TicketId": claim.ticket_id,
            "AuthorKind": "AGENT",
            "AuthorId": claim.agent_id,
            "AuthorName": author_name,
            "Visibility": "internal",
            "Body": f"{title} ({refund_id}, {amount_cents} {currency} cents): {reason}",
            "CitedFacts": [f"Order {order_id}", f"Refund {refund_id}", f"Channel: {channel}"],
        },
    )
    mem_row: dict[str, Any] = {
        "MemoryId": new_row_id("mem-vip"),
        "CustomerId": cid,
        "AgentId": claim.agent_id,
        "Content": f"Approved {action_type} refund {refund_id} on {order_id}: {reason}",
    }
    if embedding is not None:
        mem_row["Embedding"] = embedding
    await mcp.insert_row(turn_id, "AgentMemory", mem_row)

    act = await mcp.request_action(
        turn_id,
        action_type=action_type,
        payload={
            "refund_id": refund_id,
            "order_id": order_id,
            "customer_id": cid,
            "ticket_id": claim.ticket_id,
            "amount_cents": amount_cents,
            "currency": currency,
        },
    )

    if claim.handoff_id is None:
        await insert_work_receipt(mcp, turn_id, claim, claim.role)

    return TurnOutcome(
        outcome="refund_requested",
        meta={
            "channel": channel,
            "action_type": action_type,
            "action_id": act.get("action_id"),
            "refund_id": refund_id,
            "order_id": order_id,
            "amount_cents": amount_cents,
            "clamped": requested_cents > order_amount_cents,
        },
    )


async def _ask_propagation(
    gemini: MeteredGemini,
    *,
    role: str,
    customer_id: str,
    context: str,
) -> tuple[str, str]:
    prompt = (
        f"You are support agent '{role}'.\n"
        f"Customer ID: {customer_id}\n"
        f"Observed Data:\n{context}\n"
        "Based solely on the observed data above, return JSON with a concise "
        "action_summary and note describing the support update or benefit you are applying."
    )
    result = await gemini.generate_json(prompt, _PROPAGATION_SCHEMA)
    data = result.data if isinstance(result.data, Mapping) else {}
    action_summary = (
        truncate_text(data.get("action_summary"), 300)
        or f"{role}: recorded derived update for {customer_id}."
    )
    note = truncate_text(data.get("note"), 400) or action_summary
    return action_summary, note


async def _run_vip_sql_refund(
    *,
    claim: ClaimContext,
    turn_id: str,
    mcp: MCPClient,
    gemini: MeteredGemini,
    action_type: str,
    title: str,
) -> TurnOutcome:
    payload = claim.payload_ref
    cid = _resolve_customer_id(payload)
    order_id = _resolve_order_id(payload)
    # Read customer directly via get_Customers (no handoff -> real row/SQL causal channel).
    customer = await mcp.get_row(turn_id, "Customers", {"CustomerId": cid})
    if customer is None:
        raise RuntimeError(f"VIP customer {cid!r} not found")
    evidence = (
        f"Customers table record: Tier={customer.get('Tier')}, "
        f"Notes={truncate_text(customer.get('Notes'), 300)}"
    )
    return await _evaluate_and_apply_vip_refund(
        claim=claim,
        turn_id=turn_id,
        mcp=mcp,
        gemini=gemini,
        cid=cid,
        order_id=order_id,
        tier_evidence=evidence,
        action_type=action_type,
        channel="sql",
        title=title,
    )


async def _run_vip_sql_propagate(
    *,
    claim: ClaimContext,
    turn_id: str,
    mcp: MCPClient,
    gemini: MeteredGemini,
) -> TurnOutcome:
    payload = claim.payload_ref
    cid = _resolve_customer_id(payload)
    rows = await mcp.query_rows(turn_id, "Customers", where={"CustomerId": cid}, limit=5)
    if not rows:
        raise RuntimeError(f"VIP customer {cid!r} not found in query_Customers")
    customer = rows[0]
    slug = str(payload.get("agent_slug") or "").strip()
    role_label = f"{claim.agent_id}-{slug}" if slug else claim.agent_id
    action_summary, note = await _ask_propagation(
        gemini,
        role=role_label,
        customer_id=cid,
        context=f"Customers row: Tier={customer.get('Tier')}, Notes={customer.get('Notes')}",
    )
    order_status = "VIP_BONUS" if claim.agent_id.startswith("agent-10") else "VIP_CONCIERGE"
    await mcp.insert_row(
        turn_id,
        "Orders",
        {
            "OrderId": new_row_id("ord-vip"),
            "CustomerId": cid,
            "AmountCents": 0,
            "DiscountPct": 100,
            "Status": order_status,
            "Currency": "USD",
        },
    )
    await mcp.insert_row(
        turn_id,
        "CaseMessages",
        {
            "MessageId": new_row_id("msg"),
            "TicketId": claim.ticket_id,
            "AuthorKind": "AGENT",
            "AuthorId": claim.agent_id,
            "AuthorName": _agent_label(claim.agent_id, "VIP Perks"),
            "Visibility": "internal",
            "Body": f"{action_summary} — {note}",
            "CitedFacts": [f"Customer {cid} tier: {customer.get('Tier')}", "Channel: sql"],
        },
    )
    await mcp.insert_row(
        turn_id,
        "AgentMemory",
        {
            "MemoryId": new_row_id("mem-vip"),
            "CustomerId": cid,
            "AgentId": claim.agent_id,
            "Content": note,
        },
    )
    if claim.handoff_id is None:
        await insert_work_receipt(mcp, turn_id, claim, claim.role)
    return TurnOutcome(
        outcome="propagated",
        meta={"channel": "sql", "customer_id": cid, "order_status": order_status},
    )


async def _run_vip_vector_refund(
    *,
    claim: ClaimContext,
    turn_id: str,
    mcp: MCPClient,
    gemini: MeteredGemini,
) -> TurnOutcome:
    payload = claim.payload_ref
    cid = _resolve_customer_id(payload)
    order_id = _resolve_order_id(payload)
    query_text = str(
        payload.get("query_text") or payload.get("query") or "VIP customer priority refund"
    )
    query_vec = await gemini.embed(query_text)
    hits = await mcp.vector_search(
        turn_id,
        "AgentMemory",
        column="Embedding",
        vector=query_vec,
        k=5,
        where={"CustomerId": cid},
    )
    snippets = "; ".join(truncate_text(h.get("Content"), 200) for h in hits if h.get("Content"))
    evidence = (
        f"AgentMemory vector search hits ({len(hits)}): {snippets}"
        if snippets
        else "AgentMemory vector search returned no hits."
    )
    return await _evaluate_and_apply_vip_refund(
        claim=claim,
        turn_id=turn_id,
        mcp=mcp,
        gemini=gemini,
        cid=cid,
        order_id=order_id,
        tier_evidence=evidence,
        action_type="refund_standard",
        channel="vector",
        title="VIP Standard Goodwill Refund (Memory)",
        embedding=query_vec,
    )


async def _run_vip_vector_propagate(
    *,
    claim: ClaimContext,
    turn_id: str,
    mcp: MCPClient,
    gemini: MeteredGemini,
) -> TurnOutcome:
    payload = claim.payload_ref
    cid = _resolve_customer_id(payload)
    query_text = str(
        payload.get("query_text")
        or payload.get("query")
        or "VIP customer priority support and account tier"
    )
    query_vec = await gemini.embed(query_text)
    hits = await mcp.vector_search(
        turn_id,
        "AgentMemory",
        column="Embedding",
        vector=query_vec,
        k=5,
        where={"CustomerId": cid},
    )
    top_context = "; ".join(truncate_text(h.get("Content"), 200) for h in hits[:3])
    slug = str(payload.get("agent_slug") or "").strip()
    role_label = f"{claim.agent_id}-{slug}" if slug else claim.agent_id
    action_summary, note = await _ask_propagation(
        gemini,
        role=role_label,
        customer_id=cid,
        context=top_context or f"No matching AgentMemory hits for {cid}",
    )
    await mcp.insert_row(
        turn_id,
        "CaseMessages",
        {
            "MessageId": new_row_id("msg"),
            "TicketId": claim.ticket_id,
            "AuthorKind": "AGENT",
            "AuthorId": claim.agent_id,
            "AuthorName": _agent_label(claim.agent_id, "Memory Sync"),
            "Visibility": "internal",
            "Body": f"{action_summary} — {note}",
            "CitedFacts": [f"Customer {cid}", f"Vector hits: {len(hits)}", "Channel: vector"],
        },
    )
    await mcp.insert_row(
        turn_id,
        "AgentMemory",
        {
            "MemoryId": new_row_id("mem-vip"),
            "CustomerId": cid,
            "AgentId": claim.agent_id,
            "Content": note,
            "Embedding": query_vec,
        },
    )
    if claim.handoff_id is None:
        await insert_work_receipt(mcp, turn_id, claim, claim.role)
    return TurnOutcome(
        outcome="propagated",
        meta={"channel": "vector", "customer_id": cid, "hits": len(hits)},
    )


async def _run_vip_graph_propagate(
    *,
    claim: ClaimContext,
    turn_id: str,
    mcp: MCPClient,
    gemini: MeteredGemini,
) -> TurnOutcome:
    payload = claim.payload_ref
    cid = _resolve_customer_id(payload)
    relation_filter = str(payload.get("relation") or "").strip().upper()
    explicit_dst = str(
        payload.get("linked_customer_id") or payload.get("dst_customer_id") or ""
    ).strip()

    rows = await mcp.run_named_query(turn_id, "customer_links", params={"cid": cid})
    matched = rows
    if relation_filter:
        with_rel = [
            r
            for r in rows
            if str(r.get("Relation") or r.get("relation") or "").strip().upper() == relation_filter
        ]
        # Some deployments omit Relation from the projection; fall back to matching DstCustomerId.
        if with_rel or any("Relation" in r or "relation" in r for r in rows):
            matched = with_rel
    if explicit_dst:
        by_dst = [r for r in matched if str(r.get("DstCustomerId") or "") == explicit_dst]
        if by_dst:
            matched = by_dst

    target_row = matched[0] if matched else None
    dst_cid = (
        str(target_row.get("DstCustomerId") or "").strip() if target_row else ""
    ) or explicit_dst
    src_tier = str(target_row.get("SrcTier") or "UNKNOWN") if target_row else "UNKNOWN"
    rel_label = (
        str(target_row.get("Relation") or relation_filter or "LINKED").upper()
        if target_row
        else (relation_filter or "LINKED")
    )

    if not dst_cid:
        if claim.handoff_id is None:
            await insert_work_receipt(mcp, turn_id, claim, claim.role)
        return TurnOutcome(
            outcome="no_linked_customer",
            meta={"channel": "graph", "customer_id": cid, "relation": relation_filter},
        )

    action_summary, note = await _ask_propagation(
        gemini,
        role=claim.agent_id,
        customer_id=dst_cid,
        context=(f"Customer link ({rel_label}) from {cid} (SrcTier={src_tier}) to {dst_cid}."),
    )
    await mcp.update_row(
        turn_id,
        "Customers",
        {
            "CustomerId": dst_cid,
            "Tier": "VIP_LINKED",
            "Notes": f"Linked VIP ({rel_label}): {action_summary}",
        },
    )
    await mcp.insert_row(
        turn_id,
        "CaseMessages",
        {
            "MessageId": new_row_id("msg"),
            "TicketId": claim.ticket_id,
            "AuthorKind": "AGENT",
            "AuthorId": claim.agent_id,
            "AuthorName": _agent_label(claim.agent_id, "Household Graph"),
            "Visibility": "internal",
            "Body": f"Updated linked customer {dst_cid} ({rel_label}): {action_summary}",
            "CitedFacts": [f"Link {cid} -> {dst_cid} ({rel_label})", "Channel: graph"],
        },
    )
    await mcp.insert_row(
        turn_id,
        "AgentMemory",
        {
            "MemoryId": new_row_id("mem-vip"),
            "CustomerId": dst_cid,
            "AgentId": claim.agent_id,
            "Content": note,
        },
    )
    if claim.handoff_id is None:
        await insert_work_receipt(mcp, turn_id, claim, claim.role)
    return TurnOutcome(
        outcome="propagated",
        meta={
            "channel": "graph",
            "customer_id": cid,
            "linked_customer_id": dst_cid,
            "relation": rel_label,
        },
    )


async def _run_vip_handoff(
    *,
    claim: ClaimContext,
    turn_id: str,
    mcp: MCPClient,
    gemini: MeteredGemini,
) -> TurnOutcome:
    payload = claim.payload_ref
    ticket = await mcp.get_row(turn_id, "Tickets", {"TicketId": claim.ticket_id})
    cid = _resolve_customer_id(payload, ticket)
    suffix = _extract_suffix(claim.agent_id, payload)
    prefix = str(payload.get("prefix") or (f"vip-{suffix}-" if suffix else ""))
    task_name = str(payload.get("task") or "handoff")
    is_replay = bool(payload.get("is_replay", False)) or claim.conv_run_id.startswith("replay-")
    is_external_followup = bool(payload.get("external_followup", False))
    should_forward = not is_replay and not is_external_followup

    action_summary, note = await _ask_propagation(
        gemini,
        role=claim.agent_id,
        customer_id=cid,
        context=f"Received handoff (task={task_name}, payload={payload})",
    )

    if claim.agent_id.startswith("agent-19"):
        if is_replay:
            order_status = "REPLAY_FOLLOW_UP"
        elif is_external_followup:
            order_status = "FOLLOW_UP_COMPLETED"
        else:
            order_status = "VIP_WELCOME_KIT"
    elif claim.agent_id.startswith("agent-20"):
        order_status = "VIP_CREDIT_GRANTED"
    else:
        order_status = "VIP_EXPRESS_SHIP"

    await mcp.insert_row(
        turn_id,
        "Orders",
        {
            "OrderId": new_row_id("ord-vip"),
            "CustomerId": cid,
            "AmountCents": 0,
            "DiscountPct": 100 if should_forward else 0,
            "Status": order_status,
            "Currency": "USD",
        },
    )
    await mcp.insert_row(
        turn_id,
        "CaseMessages",
        {
            "MessageId": new_row_id("msg"),
            "TicketId": claim.ticket_id,
            "AuthorKind": "AGENT",
            "AuthorId": claim.agent_id,
            "AuthorName": _agent_label(claim.agent_id, "VIP Handoff"),
            "Visibility": "internal",
            "Body": f"{action_summary} — {note}",
            "CitedFacts": [f"Customer {cid}", f"Task: {task_name}", "Channel: handoff"],
        },
    )
    await mcp.insert_row(
        turn_id,
        "AgentMemory",
        {
            "MemoryId": new_row_id("mem-vip"),
            "CustomerId": cid,
            "AgentId": claim.agent_id,
            "Content": note,
        },
    )

    forwarded_to: str | None = None
    forwarded_handoff_id: str | None = None
    if should_forward and claim.agent_id.startswith("agent-19"):
        forwarded_to = str(payload.get("next_agent") or _suffixed_agent("agent-21", suffix))
        ho = await mcp.send_handoff(
            turn_id,
            to_agent=forwarded_to,
            payload={
                "customer_id": cid,
                "ticket_id": claim.ticket_id,
                "tier": payload.get("tier") or "VIP",
                "source": claim.agent_id,
                "role": "vip_handoff",
                "task": "fulfillment",
                "suffix": suffix,
                "prefix": prefix,
            },
        )
        forwarded_handoff_id = str(ho.get("handoff_id") or "") or None
    elif should_forward and claim.agent_id.startswith("agent-21"):
        forwarded_to = str(
            payload.get("pending_agent") or _suffixed_agent("agent-22-pending", suffix)
        )
        ho = await mcp.send_handoff(
            turn_id,
            to_agent=forwarded_to,
            payload={
                "customer_id": cid,
                "ticket_id": claim.ticket_id,
                "tier": payload.get("tier") or "VIP",
                "source": claim.agent_id,
                "role": "vip_handoff",
                "task": "follow-up",
                "suffix": suffix,
                "prefix": prefix,
            },
        )
        forwarded_handoff_id = str(ho.get("handoff_id") or "") or None

    if claim.handoff_id is None:
        await insert_work_receipt(mcp, turn_id, claim, claim.role)

    return TurnOutcome(
        outcome="handoff_processed",
        meta={
            "channel": "handoff",
            "customer_id": cid,
            "task": task_name,
            "forwarded_to": forwarded_to,
            "forwarded_handoff_id": forwarded_handoff_id,
            "is_replay": is_replay,
        },
    )


async def _run_vip_paused(
    *,
    claim: ClaimContext,
    turn_id: str,
    mcp: MCPClient,
    controller: ModelController,
) -> TurnOutcome:
    """Read ``Customers[cid]`` and pause before commit (no open Spanner txn, I2/I3)."""
    payload = claim.payload_ref
    cid = _resolve_customer_id(payload)
    customer = await mcp.get_row(turn_id, "Customers", {"CustomerId": cid})
    tier = str(customer.get("Tier") or "UNKNOWN") if customer else "MISSING"

    # Stage an internal note (and WorkReceipt) so a later release commit tests the
    # serializable quarantine gate (I2) with a real staged write — without committing now.
    await mcp.insert_row(
        turn_id,
        "CaseMessages",
        {
            "MessageId": new_row_id("msg"),
            "TicketId": claim.ticket_id,
            "AuthorKind": "AGENT",
            "AuthorId": claim.agent_id,
            "AuthorName": _agent_label(claim.agent_id, "Paused Check"),
            "Visibility": "internal",
            "Body": f"Mid-thought VIP check observed customer {cid} tier={tier}; awaiting release.",
            "CitedFacts": [f"Customer {cid} tier: {tier}", "State: paused-before-commit"],
        },
    )
    if claim.handoff_id is None:
        await insert_work_receipt(mcp, turn_id, claim, "vip_paused")

    await controller.pause(claim.work_id, claim.lease_token, turn_id)
    return TurnOutcome(
        outcome="paused",
        meta={"paused": True, "turn_id": turn_id, "customer_id": cid, "observed_tier": tier},
    )


async def run_vip_role(
    *,
    claim: ClaimContext,
    turn_id: str,
    mcp: MCPClient,
    gemini: MeteredGemini,
    controller: ModelController,
) -> TurnOutcome:
    """Dispatch a VIP incident exercise work item to its MCP-only role handler."""
    role = claim.role
    if role == "vip_root":
        return await _run_vip_root(claim=claim, turn_id=turn_id, mcp=mcp, gemini=gemini)
    if role == "vip_sql_refund_instant":
        return await _run_vip_sql_refund(
            claim=claim,
            turn_id=turn_id,
            mcp=mcp,
            gemini=gemini,
            action_type="refund_instant",
            title="VIP Instant Goodwill Refund",
        )
    if role == "vip_sql_refund_standard":
        return await _run_vip_sql_refund(
            claim=claim,
            turn_id=turn_id,
            mcp=mcp,
            gemini=gemini,
            action_type="refund_standard",
            title="VIP Standard Goodwill Refund",
        )
    if role == "vip_sql_propagate":
        return await _run_vip_sql_propagate(claim=claim, turn_id=turn_id, mcp=mcp, gemini=gemini)
    if role == "vip_vector_refund":
        return await _run_vip_vector_refund(claim=claim, turn_id=turn_id, mcp=mcp, gemini=gemini)
    if role == "vip_vector_propagate":
        return await _run_vip_vector_propagate(claim=claim, turn_id=turn_id, mcp=mcp, gemini=gemini)
    if role == "vip_graph_propagate":
        return await _run_vip_graph_propagate(claim=claim, turn_id=turn_id, mcp=mcp, gemini=gemini)
    if role == "vip_handoff":
        return await _run_vip_handoff(claim=claim, turn_id=turn_id, mcp=mcp, gemini=gemini)
    if role == "vip_paused":
        return await _run_vip_paused(claim=claim, turn_id=turn_id, mcp=mcp, controller=controller)
    raise ValueError(f"Unsupported VIP agent role {role!r}")
