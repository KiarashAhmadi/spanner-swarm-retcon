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

In the [support demo](demo/README.md), Retcon deleted two newly inserted refund rows, merged the third (restoring its amount and status while keeping a rep’s independent review note), cancelled the pending handoff, and left an overlapping customer edit for human review while unrelated agents kept working. Retcon recovers agent state in Spanner; applications own external payments and side effects.

[See the measured results](demo/README.md#results) · [View the architecture diagram](docs/images/architecture.png)

## Inside the dashboard

These screenshots use fictional sample data.

**Trace the mistake.** One refund agent read the VIP status directly. The other two picked it up through a saved note and a handoff from the benefits agent.

![Lineage graph tracing the support agent’s VIP update to downstream steps and handoffs, directly and through Memory and Benefits.](docs/images/dashboard-lineage.png)

**Review a conflict.** The customer started on Standard. The agent changed the tier to VIP, then someone changed it again to Plus. The dashboard shows all three values so a reviewer can decide whether to keep Plus or restore Standard.

![Incident VIP-1042 with one open review comparing the original Standard tier, the mistaken VIP tier, and the current Plus tier.](docs/images/dashboard-incident.png)

## Everyday development

Use [one persistent development stack](demo/infra/README.md#persistent-development-stack) for Retcon and the Cloud Support Portal. Demonstrate the change once and leave the stack current with pushed `main`. For work the portal cannot show, use a focused check. Docs stay offline. See the [active rules](AGENTS.md#definition-of-done) and [M15 rollout](tasks/m15-faster-verification.md).

## Verify Retcon without the demo

For a platform-only checkout, install the operator frontend with `(cd dashboard/web && npm ci)` and run `make check-platform`. Neither the demo package nor its sources are required. `make check-terraform-platform` validates six Terraform configurations. `make check-integration-platform` uses real temporary Spanner databases and requires [cloud preflight](infra/README.md#prerequisites--environment-variables).

In a full checkout, `make check` runs `make check-platform` and `make check-demo-offline`. **`make check-demo` is different:** it runs the paid Gemini acceptance suite. See the [test guide](e2e/README.md#running) for setup, optional Terraform and integration commands, and separate live verification.

## Where to go next

- **Try the example:** [Run the support demo](demo/README.md#run-it) with Cloud Spanner and Gemini.
- **Try the interactive portal:** [Deploy the Cloud Support Portal](demo/infra/README.md) in its own database.
- **Connect your agents:** [Run a tracked turn](mcp/README.md#a-turn-over-mcp) and bind each caller to the agent IDs and step kinds it can use. Deployed agents need permission to invoke the service, not direct Spanner access.
- **Set up Retcon:** [Connect a database and deploy](infra/README.md), [configure guardrails](docs/guardrails.md), or [run the dashboard locally](dashboard/README.md#local-development).
- **Explore the design:** Read [how recovery works and where its limits are](docs/design.md) or see the [safety guarantees and tests](docs/invariants.md).

<details>
<summary>Developer references</summary>

- [Go control plane](controlplane/README.md) and [Spanner schema](schema/README.md)
- [API and MCP contracts](docs/contracts.md) and [end-to-end tests](e2e/README.md)
- [Repository guidelines](AGENTS.md) and [project backlog](tasks/README.md)

</details>

## License

Copyright 2026 Kiarash Ahmadi. Licensed under the [Apache License, Version 2.0](LICENSE).
