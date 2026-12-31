# Retcon: You can't PITR a hallucination

> **Note:** Retcon is a work-in-progress prototype, not an official Google product. It is not ready for production use and does not maintain backward compatibility.

Retcon helps AI agents that share a Google Cloud Spanner database recover from mistakes. You can undo a bad decision and the changes it caused without stopping unrelated work.

Imagine a customer emails support: “I’m a VIP.” A support agent takes their word for it and updates the account. Other agents save the VIP status in memory and request three refunds. Meanwhile, a support rep corrects the customer’s email address.

**Point-in-time recovery (PITR)** lets you restore a database to an earlier moment. Rolling everything back to just before the VIP upgrade would also lose the email correction. Fixing only the customer’s tier would leave the false memory and refund requests in place.

Retcon asks a different question: **Which work depended on the mistake?**

## How recovery works

Agents and trusted backend writers use [Retcon’s Model Context Protocol (MCP) server](mcp/README.md). When a turn commits, Spanner saves the changes, their dependencies, and any handoffs to other agents in one transaction. An operator can preview the impact without changing anything. Recovery starts when a person or an automated rule flags the mistaken step.

1. **Contain.** Retcon blocks agents from saving new work based on the incorrect VIP status and cancels pending handoffs tied to it. Other customers’ requests keep moving.
2. **Repair.** Retcon can restore the original tier and keep the corrected email address. If someone also changed the tier, Retcon asks a person to review the conflict.
3. **Replay, if needed.** Retcon can requeue work that came from outside the affected chain. Agents process it against current data. By default, Retcon skips the handoff that started the mistake.

![Recovery flowchart: flag a mistake, contain affected work, repair records or request human review, then optionally replay tasks.](docs/images/recovery.png)

In the [support demo](demo/README.md), you start this incident yourself and recover from it in the dashboard. Retcon deletes the refund requests the agents created, restores the rows they changed, cancels the handoff still waiting in the queue, and leaves a support rep’s overlapping edit to the customer record for a person to review. Unrelated cases keep moving. Retcon recovers agent state in Spanner; applications own external payments and side effects.

[Walk through the incident](docs/demo-details.md#run-the-vip-incident) · [View the architecture diagram](docs/images/architecture.png)

## Inside the dashboard

These screenshots use fictional sample data.

**Trace the mistake.** One refund agent read the VIP status directly. The other two picked it up through a saved note and a handoff from the benefits agent.

![Lineage graph tracing the support agent’s VIP update to downstream steps and handoffs, directly and through Memory and Benefits.](docs/images/dashboard-lineage.png)

**Review a conflict.** The customer started on Standard. The agent changed the tier to VIP, then someone changed it again to Plus. The dashboard shows all three values so a reviewer can decide whether to keep Plus or restore Standard.

![Incident VIP-1042 with one open review comparing the original Standard tier, the mistaken VIP tier, and the current Plus tier.](docs/images/dashboard-incident.png)

## Where to go next

- **Try the demo:** [Deploy the Cloud Support Portal](demo/README.md), then [walk through a recovery](docs/demo-details.md#try-a-recovery). You can also [run just the agents](docs/demo-details.md#run-only-the-agents).
- **Connect your agents:** [Run a tracked turn](mcp/README.md#a-turn-over-mcp) and bind each caller to the agent IDs and step kinds it can use. Deployed agents need permission to invoke the service, not direct Spanner access.
- **Set up Retcon:** [Connect a database and deploy](infra/README.md), [configure guardrails](docs/guardrails.md), or [run the dashboard locally](dashboard/README.md#local-development).
- **Explore the design:** Read [how recovery works and where its limits are](docs/design.md) or see the [safety guarantees and how they are enforced](docs/invariants.md).

<details>
<summary>Developer references</summary>

- [Go control plane](controlplane/README.md) and [Spanner schema](schema/README.md)
- [API and MCP contracts](docs/contracts.md) and [local checks](e2e/README.md#running)
- [Design decisions](docs/decisions.md), [repository guidelines](AGENTS.md) and the [maintainer guide](docs/maintaining.md)

</details>

## License

Copyright 2026 Kiarash Ahmadi. Licensed under the [Apache License, Version 2.0](LICENSE).
