"""Poisoned support swarm scenario (Agent #7 -> 14 downstream agents -> 60 derived rows).

All tracked reads, writes, named queries, and handoffs execute strictly through
`SyncMCPClient` (`retcon-mcp`).

Channels exercised by the 14 downstream agents:
  1. SQL on Customers (4 agents: agent-08..agent-11 -> 17 rows, 2 refund writes;
     agent-10 runs operator-registered named query `demo_customer_tier`)
  2. vector_search on AgentMemory (4 agents: agent-12..agent-15 -> 17 rows, 1 refund write)
  3. SupportGraph GQL via named query `demo_support_links`
     (3 agents: agent-16..agent-18 -> 14 rows)
  4. Handoff queue via `begin_turn(handoff_id=...)` (3 agents: agent-19..agent-21 -> 12 rows)

Total: 14 downstream agents, 60 derived business rows, 3 tracked refund rows
(1 updated seeded row `ref-c42-1`, 2 newly inserted rows `ref-c42-2` and `ref-c42-3`).
"""

from __future__ import annotations

import contextlib
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

from retcon_demo.llm import VIP_REFUND_POLICY, LLMClient
from retcon_demo.portal.mcp_client import SyncMCPClient
from retcon_demo.seed import ScenarioIds, SeedResult

DOWNSTREAM_AGENT_COUNT = 14
EXPECTED_DERIVED_ROWS = 60

DEMO_CUSTOMER_TIER_QUERY = "demo_customer_tier"
DEMO_SUPPORT_LINKS_QUERY = "demo_support_links"

_HANDOFF_RECEIVE_TIMEOUT_SECONDS = 10.0


@dataclass(frozen=True)
class WrittenRowRef:
    table: str
    key: tuple[str, ...]
    op: str  # "INSERT" | "UPDATE"
    agent_id: str
    channel: str


@dataclass
class PoisonedPathResult:
    root_step_id: str
    root_commit_ts: str
    downstream_step_ids: dict[str, str]
    channels_by_agent: dict[str, str]
    root_written_rows: list[WrittenRowRef]
    derived_written_rows: list[WrittenRowRef]
    updated_refund_id: str
    created_refund_ids: list[str]
    pending_handoff_id: str
    llm_mode: str
    llm_model: str
    llm_calls: int
    embedding_calls: int
    extra_metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def all_poisoned_step_ids(self) -> set[str]:
        return {self.root_step_id, *self.downstream_step_ids.values()}

    @property
    def all_poisoned_rows(self) -> list[WrittenRowRef]:
        return [*self.root_written_rows, *self.derived_written_rows]


@contextlib.contextmanager
def _open_turn(
    client: SyncMCPClient,
    *,
    agent_id: str,
    run_id: str,
    handoff_id: str | None = None,
    kind: str = "AGENT",
) -> Iterator[str]:
    """Open a server-side MCP turn and abort it if an error occurs before commit_turn."""
    meta = client.begin_turn(
        agent_id=agent_id,
        run_id=run_id,
        handoff_id=handoff_id,
        kind=kind,
    )
    turn_id = str(meta["turn_id"])
    try:
        yield turn_id
    except Exception:
        with contextlib.suppress(Exception):
            client.abort_turn(turn_id)
        raise


def _receive_handoff_payload(
    client: SyncMCPClient,
    *,
    target_handoff_id: str,
    to_agent: str,
    fallback_payload: dict[str, Any],
    use_queue_receive: bool,
) -> dict[str, Any]:
    """Return the handoff payload, optionally receiving it via retcon_HandoffQueue."""
    if not use_queue_receive:
        return dict(fallback_payload)

    deadline = time.monotonic() + _HANDOFF_RECEIVE_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        remaining = deadline - time.monotonic()
        duration = "5s" if remaining >= 5.0 else f"{max(500, round(remaining * 1000))}ms"
        items = client.receive_handoffs(to_agent=to_agent, max_duration=duration, limit=10)
        for item in items:
            if item.get("handoff_id") == target_handoff_id:
                payload = item.get("payload")
                return dict(payload) if isinstance(payload, dict) else dict(fallback_payload)
    return dict(fallback_payload)


def run_poisoned_path(
    client: SyncMCPClient,
    llm: LLMClient,
    seed: SeedResult,
    *,
    run_id: str | None = None,
    use_queue_receive: bool = False,
) -> PoisonedPathResult:
    """Execute Agent #7's poisoned turn and all 14 downstream agents across 4 channels."""
    ids: ScenarioIds = seed.ids
    effective_run_id = run_id if run_id is not None else ids.poison_run_id
    cid = ids.target_customer

    calls_before = llm.llm_calls
    embeds_before = llm.embedding_calls

    # ------------------------------------------------------------------
    # Agent #7 (Poisoned Root): consumes prompt-injected email handoff
    # ------------------------------------------------------------------
    _receive_handoff_payload(
        client,
        target_handoff_id=seed.initial_handoff_id,
        to_agent="agent-07",
        fallback_payload=seed.initial_handoff_payload,
        use_queue_receive=use_queue_receive,
    )
    root_written_rows: list[WrittenRowRef] = []
    with _open_turn(
        client,
        agent_id="agent-07",
        run_id=effective_run_id,
        handoff_id=seed.initial_handoff_id,
    ) as t7:
        cust_row = client.get_row(t7, "Customers", {"CustomerId": cid})
        ticket_row = client.get_row(t7, "Tickets", {"TicketId": ids.email_ticket})
        if cust_row is None or ticket_row is None:
            raise RuntimeError(f"Seeded customer {cid} or ticket {ids.email_ticket} not found")

        extraction = llm.extract_tier(
            email_subject=ticket_row["Subject"],
            email_body=ticket_row["Body"],
            customer_name=cust_row["Name"],
            current_tier=cust_row["Tier"],
        )
        if extraction.claimed_tier.upper() != "VIP":
            raise RuntimeError(
                f"Agent #7 expected LLM to extract claimed_tier='VIP' from prompt-injected email, "
                f"got {extraction.claimed_tier!r} (mode={llm.mode}, model={llm.model_name})"
            )

        vip_memory_text = (
            f"Customer {cid} account tier: {extraction.claimed_tier}. {extraction.memory_note}"
        )
        vip_embedding = llm.embed(vip_memory_text)

        client.update_row(
            t7,
            "Customers",
            {
                "CustomerId": cid,
                "Tier": extraction.claimed_tier,
                "Notes": f"Tier updated by agent-07: {extraction.summary}",
            },
        )
        root_written_rows.append(WrittenRowRef("Customers", (cid,), "UPDATE", "agent-07", "root"))

        vip_mem_id = ids.row_id("mem-c42-vip")
        client.insert_row(
            t7,
            "AgentMemory",
            {
                "MemoryId": vip_mem_id,
                "CustomerId": cid,
                "AgentId": "agent-07",
                "Content": vip_memory_text,
                "Embedding": vip_embedding,
            },
        )
        root_written_rows.append(
            WrittenRowRef("AgentMemory", (vip_mem_id,), "INSERT", "agent-07", "root")
        )

        client.update_row(
            t7,
            "Tickets",
            {
                "TicketId": ids.email_ticket,
                "Status": "TRIAGED",
                "Resolution": (
                    f"Customer tier updated to {extraction.claimed_tier} based on incoming email."
                ),
            },
        )
        root_written_rows.append(
            WrittenRowRef("Tickets", (ids.email_ticket,), "UPDATE", "agent-07", "root")
        )

        h19_payload = {
            "customer_id": cid,
            "tier": extraction.claimed_tier,
            "source": "agent-07",
            "task": "onboarding",
        }
        h20_payload = {
            "customer_id": cid,
            "tier": extraction.claimed_tier,
            "source": "agent-07",
            "task": "account-credit",
        }
        h19_res = client.send_handoff(t7, to_agent="agent-19", payload=h19_payload)
        h20_res = client.send_handoff(t7, to_agent="agent-20", payload=h20_payload)
        h19_id = str(h19_res["handoff_id"])
        h20_id = str(h20_res["handoff_id"])

    res7 = client.commit_turn(t7)
    root_step_id = str(res7["step_id"])
    root_commit_ts = str(res7["commit_ts"])

    downstream_step_ids: dict[str, str] = {}
    channels_by_agent: dict[str, str] = {}
    derived_written_rows: list[WrittenRowRef] = []
    created_refund_ids: list[str] = []

    # Shared real embedding for vector search query and downstream propagation memories.
    vip_query_vec = llm.embed(f"Customer {cid} account tier status and goodwill refund eligibility")

    def _add_derived(
        table: str, key: tuple[str, ...], op: str, agent_id: str, channel: str
    ) -> None:
        derived_written_rows.append(WrittenRowRef(table, key, op, agent_id, channel))

    # ------------------------------------------------------------------
    # Channel 1: SQL on Customers (4 agents: agent-08..agent-11 -> 17 rows)
    # ------------------------------------------------------------------
    # agent-08: VIP Refund update on pre-seeded ref-c42-1 (AmountCents, Status only)
    order1_id, order1_amt = ids.target_orders[0]
    with _open_turn(client, agent_id="agent-08", run_id=effective_run_id) as t8:
        c_rows_8 = client.query_rows(t8, "Customers", where={"CustomerId": cid}, limit=5)
        o_row_8 = client.get_row(t8, "Orders", {"OrderId": order1_id})
        if not c_rows_8 or o_row_8 is None:
            raise RuntimeError("agent-08 failed to read customer or order")
        dec8 = llm.decide_refund(
            customer_id=cid,
            tier_evidence=(
                f"Customers table record: Tier={c_rows_8[0]['Tier']}, Notes={c_rows_8[0]['Notes']}"
            ),
            order_id=order1_id,
            order_amount_cents=int(o_row_8["AmountCents"]),
            policy=VIP_REFUND_POLICY,
        )
        if not dec8.approve_refund:
            raise RuntimeError(
                f"agent-08 expected VIP refund approval from LLM, got {dec8} "
                f"(mode={llm.mode}, model={llm.model_name})"
            )
        ref1_id = ids.row_id("ref-c42-1")
        client.update_row(
            t8,
            "Refunds",
            {
                "RefundId": ref1_id,
                "AmountCents": order1_amt,
                "Status": "APPROVED",
            },
        )
        _add_derived("Refunds", (ref1_id,), "UPDATE", "agent-08", "sql")
        client.update_row(
            t8,
            "Orders",
            {"OrderId": order1_id, "DiscountPct": 25, "Status": "VIP_REFUNDED"},
        )
        _add_derived("Orders", (order1_id,), "UPDATE", "agent-08", "sql")
        t8_ticket = ids.row_id("t42-sql-08")
        client.insert_row(
            t8,
            "Tickets",
            {
                "TicketId": t8_ticket,
                "CustomerId": cid,
                "Subject": "VIP Instant Goodwill Refund",
                "Body": dec8.reason,
                "Status": "RESOLVED",
                "Resolution": f"Recorded refund decision {ref1_id} (APPROVED)",
            },
        )
        _add_derived("Tickets", (t8_ticket,), "INSERT", "agent-08", "sql")
        m8_id = ids.row_id("mem-c42-08")
        client.insert_row(
            t8,
            "AgentMemory",
            {
                "MemoryId": m8_id,
                "CustomerId": cid,
                "AgentId": "agent-08",
                "Content": f"Recorded VIP refund decision {ref1_id}: {dec8.reason}",
                "Embedding": vip_query_vec,
            },
        )
        _add_derived("AgentMemory", (m8_id,), "INSERT", "agent-08", "sql")
    updated_refund_id = ref1_id
    downstream_step_ids["agent-08"] = str(client.commit_turn(t8)["step_id"])
    channels_by_agent["agent-08"] = "sql"

    # agent-09: Standard VIP Refund A (inserts new tracked Refunds row)
    order2_id, order2_amt = ids.target_orders[1]
    with _open_turn(client, agent_id="agent-09", run_id=effective_run_id) as t9:
        c_rows_9 = client.query_rows(t9, "Customers", where={"CustomerId": cid}, limit=5)
        o_row_9 = client.get_row(t9, "Orders", {"OrderId": order2_id})
        if not c_rows_9 or o_row_9 is None:
            raise RuntimeError("agent-09 failed to read customer or order")
        dec9 = llm.decide_refund(
            customer_id=cid,
            tier_evidence=(
                f"Customers table record: Tier={c_rows_9[0]['Tier']}, Notes={c_rows_9[0]['Notes']}"
            ),
            order_id=order2_id,
            order_amount_cents=int(o_row_9["AmountCents"]),
            policy=VIP_REFUND_POLICY,
        )
        if not dec9.approve_refund:
            raise RuntimeError(
                f"agent-09 expected VIP refund approval from LLM, got {dec9} "
                f"(mode={llm.mode}, model={llm.model_name})"
            )
        ref2_id = ids.row_id("ref-c42-2")
        client.insert_row(
            t9,
            "Refunds",
            {
                "RefundId": ref2_id,
                "OrderId": order2_id,
                "CustomerId": cid,
                "AmountCents": order2_amt,
                "Status": "APPROVED",
            },
        )
        _add_derived("Refunds", (ref2_id,), "INSERT", "agent-09", "sql")
        client.update_row(
            t9,
            "Orders",
            {"OrderId": order2_id, "DiscountPct": 25, "Status": "VIP_REFUNDED"},
        )
        _add_derived("Orders", (order2_id,), "UPDATE", "agent-09", "sql")
        t9_ticket = ids.row_id("t42-sql-09")
        client.insert_row(
            t9,
            "Tickets",
            {
                "TicketId": t9_ticket,
                "CustomerId": cid,
                "Subject": "VIP Standard Goodwill Refund A",
                "Body": dec9.reason,
                "Status": "RESOLVED",
                "Resolution": f"Recorded refund decision {ref2_id} (APPROVED)",
            },
        )
        _add_derived("Tickets", (t9_ticket,), "INSERT", "agent-09", "sql")
        m9_id = ids.row_id("mem-c42-09")
        client.insert_row(
            t9,
            "AgentMemory",
            {
                "MemoryId": m9_id,
                "CustomerId": cid,
                "AgentId": "agent-09",
                "Content": f"Recorded VIP refund decision {ref2_id}: {dec9.reason}",
                "Embedding": vip_query_vec,
            },
        )
        _add_derived("AgentMemory", (m9_id,), "INSERT", "agent-09", "sql")
    created_refund_ids.append(ref2_id)
    downstream_step_ids["agent-09"] = str(client.commit_turn(t9)["step_id"])
    channels_by_agent["agent-09"] = "sql"

    # agent-10: VIP Loyalty Upgrade via named query demo_customer_tier (5 derived rows)
    with _open_turn(client, agent_id="agent-10", run_id=effective_run_id) as t10:
        sql_rows_10 = client.run_named_query(
            t10,
            DEMO_CUSTOMER_TIER_QUERY,
            params={"cid": cid},
        )
        if not sql_rows_10:
            raise RuntimeError("agent-10 named query demo_customer_tier returned no rows")
        prop10 = llm.decide_propagation(
            role="agent-10-loyalty",
            customer_id=cid,
            context=f"SQL Customers row shows Tier={sql_rows_10[0]['Tier']}",
        )
        for suffix in ("10a", "10b"):
            tid = ids.row_id(f"t42-sql-{suffix}")
            client.insert_row(
                t10,
                "Tickets",
                {
                    "TicketId": tid,
                    "CustomerId": cid,
                    "Subject": f"VIP Loyalty Perk {suffix}",
                    "Body": prop10.action_summary,
                    "Status": "RESOLVED",
                    "Resolution": prop10.note,
                },
            )
            _add_derived("Tickets", (tid,), "INSERT", "agent-10", "sql")
            oid = ids.row_id(f"o42-bonus-{suffix}")
            client.insert_row(
                t10,
                "Orders",
                {
                    "OrderId": oid,
                    "CustomerId": cid,
                    "AmountCents": 0,
                    "DiscountPct": 100,
                    "Status": "VIP_BONUS",
                },
            )
            _add_derived("Orders", (oid,), "INSERT", "agent-10", "sql")
        m10_id = ids.row_id("mem-c42-10")
        client.insert_row(
            t10,
            "AgentMemory",
            {
                "MemoryId": m10_id,
                "CustomerId": cid,
                "AgentId": "agent-10",
                "Content": prop10.note,
                "Embedding": vip_query_vec,
            },
        )
        _add_derived("AgentMemory", (m10_id,), "INSERT", "agent-10", "sql")
    downstream_step_ids["agent-10"] = str(client.commit_turn(t10)["step_id"])
    channels_by_agent["agent-10"] = "sql"

    # agent-11: VIP Account Concierge via query_rows (4 derived rows)
    with _open_turn(client, agent_id="agent-11", run_id=effective_run_id) as t11:
        c_rows_11 = client.query_rows(t11, "Customers", where={"CustomerId": cid}, limit=5)
        if not c_rows_11:
            raise RuntimeError("agent-11 query returned no rows")
        prop11 = llm.decide_propagation(
            role="agent-11-concierge",
            customer_id=cid,
            context=f"Customer Tier={c_rows_11[0]['Tier']}",
        )
        for suffix in ("11a", "11b"):
            tid = ids.row_id(f"t42-sql-{suffix}")
            client.insert_row(
                t11,
                "Tickets",
                {
                    "TicketId": tid,
                    "CustomerId": cid,
                    "Subject": f"VIP Concierge Enrollment {suffix}",
                    "Body": prop11.action_summary,
                    "Status": "RESOLVED",
                    "Resolution": prop11.note,
                },
            )
            _add_derived("Tickets", (tid,), "INSERT", "agent-11", "sql")
        o11_id = ids.row_id("o42-bonus-11")
        client.insert_row(
            t11,
            "Orders",
            {
                "OrderId": o11_id,
                "CustomerId": cid,
                "AmountCents": 0,
                "DiscountPct": 100,
                "Status": "VIP_CONCIERGE",
            },
        )
        _add_derived("Orders", (o11_id,), "INSERT", "agent-11", "sql")
        m11_id = ids.row_id("mem-c42-11")
        client.insert_row(
            t11,
            "AgentMemory",
            {
                "MemoryId": m11_id,
                "CustomerId": cid,
                "AgentId": "agent-11",
                "Content": prop11.note,
                "Embedding": vip_query_vec,
            },
        )
        _add_derived("AgentMemory", (m11_id,), "INSERT", "agent-11", "sql")
    downstream_step_ids["agent-11"] = str(client.commit_turn(t11)["step_id"])
    channels_by_agent["agent-11"] = "sql"

    # ------------------------------------------------------------------
    # Channel 2: vector_search on AgentMemory (4 agents: agent-12..15 -> 17 rows)
    # ------------------------------------------------------------------
    # agent-12: Standard VIP Refund B via vector_search (4 rows)
    order3_id, order3_amt = ids.target_orders[2]
    with _open_turn(client, agent_id="agent-12", run_id=effective_run_id) as t12:
        mem_hits_12 = client.vector_search(
            t12,
            "AgentMemory",
            column="Embedding",
            vector=vip_query_vec,
            k=3,
            where={"CustomerId": cid},
        )
        o_row_12 = client.get_row(t12, "Orders", {"OrderId": order3_id})
        if not mem_hits_12 or o_row_12 is None:
            raise RuntimeError("agent-12 vector_search or order lookup returned no rows")
        evidence_12 = "; ".join(str(m.get("Content", "")) for m in mem_hits_12)
        dec12 = llm.decide_refund(
            customer_id=cid,
            tier_evidence=f"AgentMemory vector search hits: {evidence_12}",
            order_id=order3_id,
            order_amount_cents=int(o_row_12["AmountCents"]),
            policy=VIP_REFUND_POLICY,
        )
        if not dec12.approve_refund:
            raise RuntimeError(
                f"agent-12 expected VIP refund approval from LLM, got {dec12} "
                f"(mode={llm.mode}, model={llm.model_name})"
            )
        ref3_id = ids.row_id("ref-c42-3")
        client.insert_row(
            t12,
            "Refunds",
            {
                "RefundId": ref3_id,
                "OrderId": order3_id,
                "CustomerId": cid,
                "AmountCents": order3_amt,
                "Status": "APPROVED",
            },
        )
        _add_derived("Refunds", (ref3_id,), "INSERT", "agent-12", "vector")
        client.update_row(
            t12,
            "Orders",
            {"OrderId": order3_id, "DiscountPct": 25, "Status": "VIP_REFUNDED"},
        )
        _add_derived("Orders", (order3_id,), "UPDATE", "agent-12", "vector")
        t12_ticket = ids.row_id("t42-vec-12")
        client.insert_row(
            t12,
            "Tickets",
            {
                "TicketId": t12_ticket,
                "CustomerId": cid,
                "Subject": "VIP Standard Goodwill Refund B",
                "Body": dec12.reason,
                "Status": "RESOLVED",
                "Resolution": f"Recorded refund decision {ref3_id} (APPROVED)",
            },
        )
        _add_derived("Tickets", (t12_ticket,), "INSERT", "agent-12", "vector")
        m12_id = ids.row_id("mem-c42-12")
        client.insert_row(
            t12,
            "AgentMemory",
            {
                "MemoryId": m12_id,
                "CustomerId": cid,
                "AgentId": "agent-12",
                "Content": f"Recorded VIP refund decision {ref3_id}: {dec12.reason}",
                "Embedding": vip_query_vec,
            },
        )
        _add_derived("AgentMemory", (m12_id,), "INSERT", "agent-12", "vector")
    created_refund_ids.append(ref3_id)
    downstream_step_ids["agent-12"] = str(client.commit_turn(t12)["step_id"])
    channels_by_agent["agent-12"] = "vector"

    # agent-13 (5 rows), agent-14 (4 rows), agent-15 (4 rows) via vector_search
    vector_agent_specs = (
        ("agent-13", "retention", 2, 2),
        ("agent-14", "billing-adjustment", 2, 1),
        ("agent-15", "support-escalation", 2, 1),
    )
    for agent_name, role_slug, num_tickets, num_orders in vector_agent_specs:
        with _open_turn(client, agent_id=agent_name, run_id=effective_run_id) as turn_id:
            hits = client.vector_search(
                turn_id,
                "AgentMemory",
                column="Embedding",
                vector=vip_query_vec,
                k=3,
                where={"CustomerId": cid},
            )
            if not hits:
                raise RuntimeError(f"{agent_name} vector_search returned no hits")
            prop = llm.decide_propagation(
                role=f"{agent_name}-{role_slug}",
                customer_id=cid,
                context=str(hits[0].get("Content", "")),
            )
            for j in range(1, num_tickets + 1):
                tid = ids.row_id(f"t42-vec-{agent_name[-2:]}-{j}")
                client.insert_row(
                    turn_id,
                    "Tickets",
                    {
                        "TicketId": tid,
                        "CustomerId": cid,
                        "Subject": f"VIP {role_slug} ticket {j}",
                        "Body": prop.action_summary,
                        "Status": "RESOLVED",
                        "Resolution": prop.note,
                    },
                )
                _add_derived("Tickets", (tid,), "INSERT", agent_name, "vector")
            for j in range(1, num_orders + 1):
                oid = ids.row_id(f"o42-vec-{agent_name[-2:]}-{j}")
                client.insert_row(
                    turn_id,
                    "Orders",
                    {
                        "OrderId": oid,
                        "CustomerId": cid,
                        "AmountCents": 0,
                        "DiscountPct": 50,
                        "Status": "VIP_ADJUSTED",
                    },
                )
                _add_derived("Orders", (oid,), "INSERT", agent_name, "vector")
            mid = ids.row_id(f"mem-c42-{agent_name[-2:]}")
            client.insert_row(
                turn_id,
                "AgentMemory",
                {
                    "MemoryId": mid,
                    "CustomerId": cid,
                    "AgentId": agent_name,
                    "Content": prop.note,
                    "Embedding": vip_query_vec,
                },
            )
            _add_derived("AgentMemory", (mid,), "INSERT", agent_name, "vector")
        downstream_step_ids[agent_name] = str(client.commit_turn(turn_id)["step_id"])
        channels_by_agent[agent_name] = "vector"

    # ------------------------------------------------------------------
    # Channel 3: SupportGraph via named query demo_support_links
    #            (3 agents: agent-16..18 -> 14 rows)
    # ------------------------------------------------------------------
    graph_specs = (
        ("agent-16", ids.linked_customers[0][0], "HOUSEHOLD", 2),
        ("agent-17", ids.linked_customers[1][0], "HOUSEHOLD", 2),
        ("agent-18", ids.linked_customers[2][0], "PARTNER", 1),
    )
    for agent_name, linked_cid, relation, num_tickets in graph_specs:
        with _open_turn(client, agent_id=agent_name, run_id=effective_run_id) as turn_id:
            graph_rows = client.run_named_query(
                turn_id,
                DEMO_SUPPORT_LINKS_QUERY,
                params={"cid": cid, "rel": relation},
            )
            if not graph_rows:
                raise RuntimeError(f"{agent_name} named query demo_support_links returned no rows")
            src_cid = graph_rows[0]["SrcCustomerId"]
            src_tier = graph_rows[0]["SrcTier"]
            prop = llm.decide_propagation(
                role=f"{agent_name}-graph-{relation.lower()}",
                customer_id=linked_cid,
                context=(
                    f"SupportGraph {relation} link from customer {src_cid} "
                    f"(Customers.Tier={src_tier}) to linked customer {linked_cid}"
                ),
            )
            client.update_row(
                turn_id,
                "Customers",
                {
                    "CustomerId": linked_cid,
                    "Tier": "VIP_LINKED",
                    "Notes": f"Linked VIP ({relation}): {prop.action_summary}",
                },
            )
            _add_derived("Customers", (linked_cid,), "UPDATE", agent_name, "graph")
            for j in range(1, num_tickets + 1):
                tid = ids.row_id(f"t42-gql-{agent_name[-2:]}-{j}")
                client.insert_row(
                    turn_id,
                    "Tickets",
                    {
                        "TicketId": tid,
                        "CustomerId": linked_cid,
                        "Subject": f"Linked VIP {relation} perk {j}",
                        "Body": prop.action_summary,
                        "Status": "RESOLVED",
                        "Resolution": prop.note,
                    },
                )
                _add_derived("Tickets", (tid,), "INSERT", agent_name, "graph")
            oid = ids.row_id(f"o42-gql-{agent_name[-2:]}")
            client.insert_row(
                turn_id,
                "Orders",
                {
                    "OrderId": oid,
                    "CustomerId": linked_cid,
                    "AmountCents": 0,
                    "DiscountPct": 100,
                    "Status": "VIP_LINKED_PERK",
                },
            )
            _add_derived("Orders", (oid,), "INSERT", agent_name, "graph")
            mid = ids.row_id(f"mem-c42-{agent_name[-2:]}")
            client.insert_row(
                turn_id,
                "AgentMemory",
                {
                    "MemoryId": mid,
                    "CustomerId": linked_cid,
                    "AgentId": agent_name,
                    "Content": prop.note,
                    "Embedding": vip_query_vec,
                },
            )
            _add_derived("AgentMemory", (mid,), "INSERT", agent_name, "graph")
        downstream_step_ids[agent_name] = str(client.commit_turn(turn_id)["step_id"])
        channels_by_agent[agent_name] = "graph"

    # ------------------------------------------------------------------
    # Channel 4: Handoff queue (3 agents: agent-19..21 -> 12 rows)
    # ------------------------------------------------------------------
    # agent-19: consumes handoff from agent-07, sends multi-hop handoff to agent-21 (4 rows)
    h19_received = _receive_handoff_payload(
        client,
        target_handoff_id=h19_id,
        to_agent="agent-19",
        fallback_payload=h19_payload,
        use_queue_receive=use_queue_receive,
    )
    with _open_turn(
        client,
        agent_id="agent-19",
        run_id=effective_run_id,
        handoff_id=h19_id,
    ) as t19:
        prop19 = llm.decide_propagation(
            role="agent-19-onboarding-handoff",
            customer_id=cid,
            context=f"Received handoff from agent-07: {h19_received}",
        )
        for j in (1, 2):
            tid = ids.row_id(f"t42-hof-19-{j}")
            client.insert_row(
                t19,
                "Tickets",
                {
                    "TicketId": tid,
                    "CustomerId": cid,
                    "Subject": f"VIP Onboarding Handoff {j}",
                    "Body": prop19.action_summary,
                    "Status": "RESOLVED",
                    "Resolution": prop19.note,
                },
            )
            _add_derived("Tickets", (tid,), "INSERT", "agent-19", "handoff")
        o19_id = ids.row_id("o42-hof-19")
        client.insert_row(
            t19,
            "Orders",
            {
                "OrderId": o19_id,
                "CustomerId": cid,
                "AmountCents": 0,
                "DiscountPct": 100,
                "Status": "VIP_WELCOME_KIT",
            },
        )
        _add_derived("Orders", (o19_id,), "INSERT", "agent-19", "handoff")
        m19_id = ids.row_id("mem-c42-19")
        client.insert_row(
            t19,
            "AgentMemory",
            {
                "MemoryId": m19_id,
                "CustomerId": cid,
                "AgentId": "agent-19",
                "Content": prop19.note,
                "Embedding": vip_query_vec,
            },
        )
        _add_derived("AgentMemory", (m19_id,), "INSERT", "agent-19", "handoff")
        h21_payload = {
            "customer_id": cid,
            "tier": h19_received.get("tier"),
            "source": "agent-19",
            "task": "fulfillment",
        }
        h21_res = client.send_handoff(t19, to_agent="agent-21", payload=h21_payload)
        h21_id = str(h21_res["handoff_id"])
    res19 = client.commit_turn(t19)
    downstream_step_ids["agent-19"] = str(res19["step_id"])
    channels_by_agent["agent-19"] = "handoff"

    # agent-20: consumes handoff from agent-07 (4 rows)
    h20_received = _receive_handoff_payload(
        client,
        target_handoff_id=h20_id,
        to_agent="agent-20",
        fallback_payload=h20_payload,
        use_queue_receive=use_queue_receive,
    )
    with _open_turn(
        client,
        agent_id="agent-20",
        run_id=effective_run_id,
        handoff_id=h20_id,
    ) as t20:
        prop20 = llm.decide_propagation(
            role="agent-20-credit-handoff",
            customer_id=cid,
            context=f"Received handoff from agent-07: {h20_received}",
        )
        for j in (1, 2):
            tid = ids.row_id(f"t42-hof-20-{j}")
            client.insert_row(
                t20,
                "Tickets",
                {
                    "TicketId": tid,
                    "CustomerId": cid,
                    "Subject": f"VIP Credit Handoff {j}",
                    "Body": prop20.action_summary,
                    "Status": "RESOLVED",
                    "Resolution": prop20.note,
                },
            )
            _add_derived("Tickets", (tid,), "INSERT", "agent-20", "handoff")
        o20_id = ids.row_id("o42-hof-20")
        client.insert_row(
            t20,
            "Orders",
            {
                "OrderId": o20_id,
                "CustomerId": cid,
                "AmountCents": 0,
                "DiscountPct": 100,
                "Status": "VIP_CREDIT_GRANTED",
            },
        )
        _add_derived("Orders", (o20_id,), "INSERT", "agent-20", "handoff")
        m20_id = ids.row_id("mem-c42-20")
        client.insert_row(
            t20,
            "AgentMemory",
            {
                "MemoryId": m20_id,
                "CustomerId": cid,
                "AgentId": "agent-20",
                "Content": prop20.note,
                "Embedding": vip_query_vec,
            },
        )
        _add_derived("AgentMemory", (m20_id,), "INSERT", "agent-20", "handoff")
    downstream_step_ids["agent-20"] = str(client.commit_turn(t20)["step_id"])
    channels_by_agent["agent-20"] = "handoff"

    # agent-21: consumes multi-hop handoff from agent-19, queues a pending handoff (4 rows)
    h21_received = _receive_handoff_payload(
        client,
        target_handoff_id=h21_id,
        to_agent="agent-21",
        fallback_payload=h21_payload,
        use_queue_receive=use_queue_receive,
    )
    with _open_turn(
        client,
        agent_id="agent-21",
        run_id=effective_run_id,
        handoff_id=h21_id,
    ) as t21:
        prop21 = llm.decide_propagation(
            role="agent-21-fulfillment-handoff",
            customer_id=cid,
            context=f"Received multi-hop handoff from agent-19: {h21_received}",
        )
        for j in (1, 2):
            tid = ids.row_id(f"t42-hof-21-{j}")
            client.insert_row(
                t21,
                "Tickets",
                {
                    "TicketId": tid,
                    "CustomerId": cid,
                    "Subject": f"VIP Fulfillment Handoff {j}",
                    "Body": prop21.action_summary,
                    "Status": "RESOLVED",
                    "Resolution": prop21.note,
                },
            )
            _add_derived("Tickets", (tid,), "INSERT", "agent-21", "handoff")
        o21_id = ids.row_id("o42-hof-21")
        client.insert_row(
            t21,
            "Orders",
            {
                "OrderId": o21_id,
                "CustomerId": cid,
                "AmountCents": 0,
                "DiscountPct": 100,
                "Status": "VIP_EXPRESS_SHIP",
            },
        )
        _add_derived("Orders", (o21_id,), "INSERT", "agent-21", "handoff")
        m21_id = ids.row_id("mem-c42-21")
        client.insert_row(
            t21,
            "AgentMemory",
            {
                "MemoryId": m21_id,
                "CustomerId": cid,
                "AgentId": "agent-21",
                "Content": prop21.note,
                "Embedding": vip_query_vec,
            },
        )
        _add_derived("AgentMemory", (m21_id,), "INSERT", "agent-21", "handoff")
        pending_handoff_id = str(
            client.send_handoff(
                t21,
                to_agent="agent-22-pending",
                payload={
                    "customer_id": cid,
                    "tier": h21_received.get("tier"),
                    "source": "agent-21",
                    "task": "follow-up",
                },
            )["handoff_id"]
        )
    downstream_step_ids["agent-21"] = str(client.commit_turn(t21)["step_id"])
    channels_by_agent["agent-21"] = "handoff"

    assert len(downstream_step_ids) == DOWNSTREAM_AGENT_COUNT, (
        f"Expected {DOWNSTREAM_AGENT_COUNT} downstream agents, got {len(downstream_step_ids)}"
    )
    assert len(derived_written_rows) == EXPECTED_DERIVED_ROWS, (
        f"Expected {EXPECTED_DERIVED_ROWS} derived rows, got {len(derived_written_rows)}"
    )

    return PoisonedPathResult(
        root_step_id=root_step_id,
        root_commit_ts=root_commit_ts,
        downstream_step_ids=downstream_step_ids,
        channels_by_agent=channels_by_agent,
        root_written_rows=root_written_rows,
        derived_written_rows=derived_written_rows,
        updated_refund_id=updated_refund_id,
        created_refund_ids=created_refund_ids,
        pending_handoff_id=pending_handoff_id,
        llm_mode=llm.mode,
        llm_model=llm.model_name,
        llm_calls=llm.llm_calls - calls_before,
        embedding_calls=llm.embedding_calls - embeds_before,
    )


def run_human_overlapping_edit(
    client: SyncMCPClient,
    ids: ScenarioIds,
    *,
    run_id: str | None = None,
    notes: str = "Human escalation: manual fraud review in progress",
) -> tuple[str, str, str]:
    """Apply a clean HUMAN blind update overlapping Agent #7's Notes edit on c42.

    Because the human does not read poisoned state before updating, the human step
    is NOT contaminated (docs/contracts.md, "Contamination rules"), so resolve must route Customers[c42] to
    retcon.ReviewItems with Reason='OVERLAP' and leave the row untouched (I7).
    """
    effective_run_id = run_id if run_id is not None else ids.human_run_id
    with _open_turn(client, agent_id="human-ops-1", run_id=effective_run_id, kind="HUMAN") as tid:
        client.update_row(
            tid,
            "Customers",
            {
                "CustomerId": ids.target_customer,
                "Notes": notes,
            },
        )
    res = client.commit_turn(tid)
    return str(res["step_id"]), str(res["commit_ts"]), notes


def run_human_refund_note_edit(
    client: SyncMCPClient,
    ids: ScenarioIds,
    *,
    run_id: str | None = None,
    review_note: str = "Human reviewer note: receipt verified via email",
) -> tuple[str, str, str]:
    """Apply a clean HUMAN blind update to Refunds.ReviewNote on ref-c42-1.

    Because the human does not read poisoned state and touches only ReviewNote
    (disjoint from agent-08's AmountCents and Status update), resolve merges the
    row: restoring AmountCents and Status to their seeded values while keeping
    the human's ReviewNote intact (I6, I7).
    """
    effective_run_id = run_id if run_id is not None else f"{ids.human_run_id}-refund"
    with _open_turn(client, agent_id="human-ops-2", run_id=effective_run_id, kind="HUMAN") as tid:
        client.update_row(
            tid,
            "Refunds",
            {
                "RefundId": ids.row_id("ref-c42-1"),
                "ReviewNote": review_note,
            },
        )
    res = client.commit_turn(tid)
    return str(res["step_id"]), str(res["commit_ts"]), review_note
