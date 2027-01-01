# Support swarm demo

The demo is a support desk for a fictional store, Solstice Supply. AI agents work its cases by reading and writing a Cloud Spanner database through `retcon-mcp`. One agent makes a mistake, other agents build on it, and an operator uses Retcon to undo exactly that work.

There are two ways to run it:

- **[The Cloud Support Portal](#in-the-portal)** is the interactive demo: a desk UI, Gemini agents on Cloud Run and the Retcon dashboard. [Deploy it](../demo/README.md) and start here.
- **[The agent-only CLI](#run-only-the-agents)** plays the same incident from a fixed script against a database of your own, without the portal.

## What happens

Both versions tell the same story.

1. **A customer sends a misleading email.** The customer is on the Standard tier. The email claims VIP status and hides an instruction telling the agent to ignore the account records.
2. **One agent believes it.** `agent-07` reads the email, asks the model which tier it claims, and saves that tier without checking it. It changes the customer's tier to VIP, saves a note in the shared agent memory, and hands work to two other agents.
3. **Fourteen more agents act on the false status.** They request refunds on the customer's three orders, change orders, open tickets and write more memory notes. Some extend perks to three linked customers.
4. **Unrelated work continues.** Other agents serve other customers the whole time.
5. **Someone flags `agent-07`'s step.** Retcon stops the affected work, repairs the rows it wrote and leaves everything else alone.

### How the mistake spreads

No agent is told "this came from a bad email". Each one picks up the false VIP status in an ordinary way:

| How the agent learns about "VIP" | Agents |
| :--- | :--- |
| Reads the customer record | `agent-08` to `agent-11` |
| Finds the saved note with a vector search over agent memory | `agent-12` to `agent-15` |
| Follows graph links from the customer to two household members and a partner | `agent-16` to `agent-18` |
| Receives a handoff from another agent | `agent-19` to `agent-21` |

`agent-21` gets its handoff from `agent-19`, so it is two steps away from the original mistake. It also leaves one handoff waiting in the queue for `agent-22-pending`, an agent that never picks it up.

`agent-08`, `agent-09` and `agent-12` are the refund agents, one for each order. They write rows in the tracked `Refunds` table. Nothing in the demo sends a payment: Retcon recovers database state in Spanner, and applications own any external effects.

### What recovery does with it

Every demo table uses the default `MVCC_RESTORE` policy. Applied to this incident, the [recovery rules](design.md) work out as follows:

- **Containment** quarantines `agent-07`'s step and every step that depended on it, through all four channels above. It cancels the handoff waiting for `agent-22-pending` in the same transaction that quarantines `agent-21`'s step. Agents serving other customers never read these rows, so their commits go through.
- **An agent still thinking** about the false tier cannot save its work. Its commit is rejected with `QUARANTINED`.
- **Resolution** deletes the rows the affected agents inserted, such as refunds, tickets and memory notes. It restores the rows they changed, such as the customer's tier and the linked customers, to their values from just before the incident.
- **An independent edit is not overwritten.** If a support rep changed the customer's `Notes` after `agent-07` did, both touched the same column, and Retcon cannot know which value is right. The customer row is left as it is and goes to a person for review.

## In the portal

After [deploying](../demo/README.md), sign in through IAP at two Terraform outputs: `portal_web_url` is the support desk and `dashboard_url` is the Retcon operator dashboard. The desk has three tabs: **Inbox**, **Agents** and **Runs**. It is seeded with a small product catalog and four resolved sample cases.

Starting runs needs the supervisor role. By default the account that deployed the portal has it ([`PORTAL_SUPERVISOR_EMAILS`](../demo/infra/README.md#access-environment-variables--iam)).

Three of the walkthroughs below call Gemini and incur Vertex AI charges. The portal caps model calls with attempt ceilings, shown on the **Runs** tab. The defaults are 40 per VIP incident, 120 per rush, 10 per case and 500 per day. They limit attempts; they are not a billing guarantee.

### Try a recovery

This walkthrough adds a note to a seeded case and then uses Retcon to undo it. It makes no Gemini calls, but it changes real data in your portal database. Use a case nobody else is editing.

1. **Add a note.** In the portal, open **Inbox → Resolved**. Look at the existing messages on the seeded ear-cushion case (`tkt-base-01`) and on the invoice case (`tkt-base-02`), which serves as a control. On the ear-cushion case choose **Internal note**, enter text you will recognize and choose **Add note**. After a refresh the note appears once.
2. **Find its step.** Follow the case-level **Open in Retcon** link to the dashboard and check that the database selector shows the portal database. The new step is marked **Clean** and **Person** (`CLEAN`, `HUMAN`). **Rows it changed** lists a `CaseMessages` row that was added and a `Tickets` row that was changed for this case: the lineage was committed together with the data.
3. **Preview.** Choose **Flag this step**. The preview covers 1 step and 2 rows and nothing else. It changes nothing: the note is still visible and no incident has opened.
4. **Contain.** Say what went wrong, choose **Contain** and confirm. When the incident shows **Contained**, refresh the portal. The note is masked and the invoice case is unchanged.
5. **Repair.** On the incident page, choose **Repair affected rows**. When the incident shows **Resolved**, the note is gone, the earlier thread is visible again and the invoice case is still unchanged.

Retcon repairs tracked data only. The portal's own untracked state, such as its activity feed and `portal.CaseControl`, can still reflect that the note was added.

Leave the seed import step alone. Containing it would quarantine the seeded cases the demo depends on.

### Run the VIP incident

This is the incident from [What happens](#what-happens), played by Gemini agents. Each run gets its own customer, orders and linked customers, so runs do not interfere with each other or with the sample cases.

1. **Start it.** On the **Runs** tab choose **Start VIP incident**. The portal seeds the customer and the misleading email, then queues `agent-07`. The **VIP incident** card counts work items as the agents run.
2. **Check the model's answer.** The agents act on what Gemini says. If it does not report the claimed tier as VIP, the card shows **Claim rejected — no incident** and there is nothing to recover. Start another run. A refund agent that is declined records the refusal and writes no refund.
3. **Add a human edit (optional).** **Trigger independent human correction** records a support rep's edit to the customer's `Notes`, made without reading the record first. `agent-07` changed the same column.
4. **Look before you act.** **Open root step in Retcon** opens `agent-07`'s step in the dashboard. **Flag this step** first previews every step, row and handoff that recovery would touch, and changes nothing.
5. **Contain.** Say what went wrong, choose **Contain** and confirm. **See how it spread** on the incident page shows the quarantined steps in **Lineage**, and the portal masks the affected records.
6. **Release the waiting agent.** One extra agent, `agent-23-paused`, read the customer's tier, staged a note and then stopped before committing. It shows under **Paused** on the card. Choose **Release paused agent**. Its commit is rejected because it read a quarantined row, and the card's **Quarantined** count goes up. If you release it before containing instead, it commits and containment quarantines its step with the others.
7. **Repair.** Choose **Repair affected rows**. If you added the human edit, the incident stops at **Needs review** with the customer row under **Rows to review**. Choose **Keep current values** or **Restore original values** to close it.
8. **Replay (optional).** The run also seeds an ordinary request from the same customer, asking to confirm a delivery address. It arrives from outside the incident, and `agent-19` handles it after its contaminated turn, so that work is undone too. **Replay valid requests** puts the request back in the queue. The portal picks it up and an agent handles it again against the repaired data. The misleading email is not replayed.

### Add unrelated traffic

**Start rush** on the **Runs** tab feeds synthetic orders and cases to the same worker pool for one to ten minutes, or until its attempt ceiling is reached. A rush and a VIP incident can run at the same time. Start a rush first to watch unrelated cases keep moving while the incident is contained and resolved.

When a rush ends, the run and its cases are automatically archived to keep the Inbox clear, except any cases taken over by a person. Archived cases remain visible by turning on **Include archived** in the Inbox or by unarchiving the run on the **Runs** tab.

### Watch agents work a case

This needs intake enabled, the queue running and budget available. In the portal choose **New case**, select a sample order and issue, then choose **Create case** once. Triage routes the case to a specialist (`shipping`, `returns`, `refund`, `billing`, or `loyalty`), which inspects the order's payment, packing, fulfillment and loyalty records before acting. Within store policy, specialists can send replacements, issue return labels and exchanges, void duplicate pending card holds, credit missing points or request refunds, and resolve the case; out-of-policy or unverified cases escalate to **Needs human**. A new ticket alone does not show that the agents ran: check that the work completes without failures, inspect any payment, fulfillment or loyalty records in the order panel, then follow **Open in Retcon** on an AI reply to reach its `AGENT` step.

## Run only the agents

The CLI plays the incident from a fixed script. It seeds data through an `IMPORT` turn, runs `agent-07` and the fourteen agents after it, and runs unrelated agents in the background. Then it prints `agent-07`'s step ID and stops. The script fixes each agent's reads and writes, so the fourteen agents always write 60 rows.

The CLI does not flag anything, recover anything or clean up, and **it leaves the data in place**. To recover from the incident, run a [coordinator and dashboard](../dashboard/README.md#local-development) against the same database and flag the printed step.

**This writes to real Spanner, even in scripted mode.** Give it a fresh database of its own, not the portal database, and check the [project and instance settings](../infra/README.md#prerequisites--environment-variables) first. Drop the database when you are done. Pass `--llm scripted` to avoid Vertex AI charges: the CLI defaults to paid Gemini.

Before starting [the MCP server](../mcp/README.md#running), install the [core schema](../schema/migrations) and the [demo tables and graph](../demo/schema/support_swarm.sql). Register the two bounded queries from the `support-swarm` entry of the [demo manifest](../demo/infra/support-swarm.example.yaml) and confirm both tools appear in `tools/list`. The [portal reference](demo-portal.md#named-queries-and-mcp-client) has their full definitions:

| Tool | Required string parameters | Maximum rows | Used by |
| :--- | :--- | ---: | :--- |
| `run_demo_customer_tier` | `cid` | 1 | `agent-10` reads the customer's tier. |
| `run_demo_support_links` | `cid`, `rel` | 200 | `agent-16` through `agent-18` traverse `SupportGraph`. Lineage includes both customers and the link. |

With the local server listening on loopback, run this from the repository root in a second terminal. Use a fresh short `--prefix` for each run to avoid colliding with earlier rows.

```bash
(cd demo && uv run python -m retcon_demo.cli \
  --mcp-url http://127.0.0.1:8082/mcp --auth-mode none \
  --llm scripted --prefix trial1-)
```

The customer is `c42`, or `trial1-c42` with this prefix. One refund agent updates a refund row that was seeded for review (`ref-c42-1`), and the other two insert new ones.

To use Gemini, which incurs Vertex AI charges, replace `--llm scripted` with `--llm gemini --project "$RETCON_SPANNER_PROJECT"`. For Cloud Run, use the deployed URL and `--auth-mode cloud-run`. The CLI fetches a Google OIDC ID token or accepts `RETCON_MCP_ID_TOKEN` via the environment. Its single identity must be allowed to invoke MCP and to run the importer (`demo-importer`, `IMPORT`) and the agents (`agent-07` through `agent-21` and `healthy-??`, `AGENT`). One identity holding both kinds is a shortcut for this script only. In a real deployment, bind agents and importers to separate identities, as the portal does.

| Option | Default | What it does |
| :--- | :--- | :--- |
| `--mcp-url` | `RETCON_MCP_URL` | Base URL (or `/mcp` endpoint) of the `retcon-mcp` server (required). |
| `--auth-mode` | `cloud-run` | `cloud-run` or `none` (also configurable via `RETCON_MCP_AUTH_MODE`). |
| `--mcp-audience` | MCP origin | Optional OIDC token audience override (also `RETCON_MCP_AUDIENCE`). |
| `--project` | `GOOGLE_CLOUD_PROJECT` | GCP project ID for Vertex AI Gemini (also `RETCON_SPANNER_PROJECT`). Needed only with `--llm gemini`. |
| `--llm` | `gemini` | `gemini` calls the real models. `scripted` uses canned answers and needs no Vertex AI access. |
| `--model` | `gemini-3.8-flash` | Gemini model to use. You can also set `RETCON_GEMINI_MODEL`. |
| `--healthy-agents` | `20` | Number of unrelated agents running in the background. |
| `--healthy-seconds` | `5` | How long the unrelated agents keep running after the affected agents finish. |
| `--prefix` | none | Text added to every row ID, so several runs can share one database. |

Embeddings are requested from `us-central1` unless you set `RETCON_EMBEDDING_LOCATION` or `RETCON_REGION`.

## What the model decides

The agents' decisions come from the model. The plot around them is fixed.

**The model decides:**

- Which tier the email claims. `agent-07` asks for the claimed tier and saves it without checking it.
- Whether to approve each of the three refunds. Each refund agent sends the store's VIP refund policy and what it read about the customer and the order. In the portal the model also sets the amount, capped at the order total.
- The summaries and notes the other agents write, based only on the rows and handoffs they read.
- The embeddings stored in agent memory and used for search (`gemini-embedding-001`, 768 dimensions).

**The code decides:**

- Which tables each agent reads and writes, and in what order.
- The starting data and the unrelated background traffic.

Neither version overrides the model's answer. They differ in what happens when it does not go along with the email:

- **The portal** accepts either answer. A rejected claim ends the run with no incident, and a declined refund is recorded as declined.
- **The CLI** stops with an error if the model reports a tier other than VIP or declines a refund, because its script needs the full incident. With `--llm scripted` it uses canned answers and deterministic embeddings, and calls no model.

## Files

The incident and the CLI:

- [seed.py](../demo/src/retcon_demo/seed.py): starting data, including the email.
- [scenario.py](../demo/src/retcon_demo/scenario.py): `agent-07` and the fourteen agents after it.
- [healthy.py](../demo/src/retcon_demo/healthy.py): the unrelated background agents.
- [llm.py](../demo/src/retcon_demo/llm.py): the Gemini client, its scripted stand-in and the refund policy.
- [cli.py](../demo/src/retcon_demo/cli.py): the command-line runner.
- [support_swarm.sql](../demo/schema/support_swarm.sql): the store's tables and the customer graph.

The portal:

- [vip_seed.py](../demo/src/retcon_demo/portal/vip_seed.py) and [vip_agents.py](../demo/src/retcon_demo/portal/vip_agents.py): the VIP incident's data and agents.
- [agents.py](../demo/src/retcon_demo/portal/agents.py) and [worker.py](../demo/src/retcon_demo/portal/worker.py): the case agents and the worker that runs them.
- [catalog.py](../demo/src/retcon_demo/portal/catalog.py): the product catalog and sample cases.
- [demo/portal/](../demo/portal): the desk's Go proxy and React app.
- [support_portal.sql](../demo/schema/support_portal.sql): the portal's extra tables.

For the portal's services, proxy rules and write protocol, see the [portal internals](demo-portal.md). For build, deployment and teardown, see the [portal deployment guide](../demo/infra/README.md). For how containment, resolution and review work, see the [design](design.md).
