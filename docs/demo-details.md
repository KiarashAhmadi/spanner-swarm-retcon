# Support swarm demo reference

For the interactive demo, [deploy the Cloud Support Portal](../demo/README.md).

## What happens

1. **A customer sends a misleading email.** Customer `c42` is on the Standard tier. Their email claims VIP status and hides an instruction telling the agent to ignore the account records.
2. **One agent believes it.** `agent-07` reads the email, takes the claim at face value, changes the customer's tier to VIP, saves a note about it in the shared agent memory, and hands work to two other agents.
3. **Fourteen more agents act on the false status.** Together they write 60 rows: refunds, order changes, tickets, and memory notes, including perks for three linked customers. Three of them write tracked `Refunds` rows, one for each of the customer's orders.
4. **Two support reps make independent edits.** One updates the notes on `c42` (overlapping `agent-07`'s edit on the same row and column). A second adds a `ReviewNote` on the first refund row without touching its amount or status.
5. **Unrelated work continues.** Twenty other agents serve twenty other customers the whole time.
6. **Someone flags `agent-07`'s step.** Retcon blocks the affected work, cancels pending handoffs, undoes the contaminated changes, and preserves both independent human edits (leaving the overlapping customer row for review while merging the disjoint refund row).

## How the mistake spreads

No agent is told "this came from a bad email". Each one picks up the false VIP status in an ordinary way:

| How the agent learned about "VIP" | Agents | Rows written |
| :--- | :--- | :--- |
| Read the customer record with SQL | `agent-08` to `agent-11` | 17 |
| Found the saved note with a vector search over agent memory | `agent-12` to `agent-15` | 17 |
| Followed graph links from `c42` to two household members and a partner | `agent-16` to `agent-18` | 14 |
| Received a handoff from another agent | `agent-19` to `agent-21` | 12 |

`agent-21` gets its handoff from `agent-19`, so it is two steps away from the original mistake. It also leaves one handoff waiting in the queue for an agent that never picks it up. Retcon cancels that handoff when the mistake is flagged.

Retcon recovers tracked database state in Spanner only; applications own any external payment delivery or reversal. The three refund agents write tracked `Refunds` rows with no payment endpoint or external action queue:

- `agent-08` updates the pre-seeded `ref-c42-1` row (changing only `AmountCents` and `Status` from `0` / `PENDING_REVIEW` to the order total / `APPROVED`, leaving `ReviewNote` untouched).
- `agent-09` and `agent-12` insert two new `Refunds` rows (`ref-c42-2` and `ref-c42-3`).

After `agent-08` commits, an independent human step blind-updates only `ReviewNote` on `ref-c42-1`. When the incident is resolved, Retcon restores `AmountCents` and `Status` on `ref-c42-1` while keeping the human's `ReviewNote` intact (same-record disjoint column merge), deletes the two inserted poisoned refund rows, and cancels the pending handoff.

## Results

These numbers come from a single run of this scenario on 2026-12-29, at commit `8bd4310`. In that run `agent-07`'s step was flagged and the incident was contained and resolved while the unrelated agents kept working. The setup was `retcon-mcp` on loopback, Spanner Enterprise at 200 processing units, and `gemini-3.8-flash`. This is one measurement of an earlier revision, not a performance guarantee or a Cloud Run benchmark. The [agent-only CLI](#run-only-the-agents) runs the same agents but does not flag, repair or measure. The run took 121.0 s in total. The affected agents made 15 LLM and 2 embedding calls; the [scenario counters](../demo/src/retcon_demo/scenario.py) exclude the separate embedding used to seed healthy traffic.

Containment time is the interval between incident creation and containment in Spanner. Throughput compares healthy commits per second in the 10 seconds before the flag with the rate from the flag through 2 seconds after containment. Latency measures the `commit_turn` call, not the whole turn.

| What was checked | Measured | Target |
| :--- | :--- | :--- |
| Affected work is blocked quickly after the flag | 873.7 ms (2 sweeps) | under 1 second |
| Unrelated agents keep their pace in the incident window | 89.0% (11.83 vs 13.30 commits/s; 133 baseline, 34 during) | at least 80% |
| Unrelated commit latency, p50 / p95 (before → during) | 321.4 / 445.6 ms → 339.8 / 652.4 ms | Observed (no threshold) |
| No unrelated agent is blocked | 0 blocked, 0 / 1260 errors (0.00%) | 0 blocked, at most 1% errors |
| An agent that read the bad data and is still thinking can't save its work | Rejected | Rejected |
| Pending handoff is cancelled and tracked `Refunds` rows are repaired | 2 deleted, 1 merged (`ReviewNote` preserved) | Pending handoff cancelled; 2 inserted refund rows deleted; `ref-c42-1` restores `AmountCents` and `Status` while keeping `ReviewNote` |
| Changes made because of the mistake are undone | 62 repaired/merged, 1 left for review | 62 rows repaired/merged, 1 left for a person to review |
| Direct Spanner edits during quarantine | Disjoint edit preserved, overlapping edit routed to review, 0 alerts | Independent edit merges; overlapping edit routes to review; 0 alerts |

Containment took two search passes: Retcon keeps searching for affected work until a pass finds nothing new. Five results need a word of explanation:

- **Throughput over `retcon-mcp`.** Each healthy turn makes five MCP calls: begin, two reads, a staged update, and commit. The gateway stores turn state in Spanner between calls, which keeps the absolute rate low. The 89.0% compares rates within this run.
- **The merged refund row (`ref-c42-1`).** `agent-08` modified `AmountCents` and `Status`, while a human rep independently wrote `ReviewNote` without reading poisoned state. Because those column sets are disjoint, resolve merges the row: it restores `AmountCents` (`0`) and `Status` (`PENDING_REVIEW`) and keeps `ReviewNote`.
- **The rows repaired.** The 62 rows are the 60 written by the fourteen agents (including the merged `ref-c42-1` update and deleted `ref-c42-2`/`ref-c42-3` inserts) plus `agent-07`'s memory note and its ticket update. Rows the agents created are deleted, and rows they changed get their earlier values back.
- **The row left for review.** The 63rd row is the `c42` customer record. A support rep edited `Notes` after `agent-07` did (same column). Retcon won't overwrite a person's overlapping change, so it leaves that row alone, still showing VIP, and opens a review item.
- **Direct edits during quarantine.** Retcon does not monitor writes made outside `retcon-mcp`. The run applied two raw Spanner updates to quarantined customer rows under `MVCC_RESTORE`. The independent `Email` edit survived the 3-way merge. The overlapping `Tier` edit was left untouched and routed to human review. No alerts were emitted.

## Try a recovery

After [deploying the portal](../demo/README.md), sign in through IAP at `portal_web_url` (the support desk) and `dashboard_url` (the Retcon operator dashboard). This walkthrough adds a note to a seeded case and then uses Retcon to undo it. It makes no Gemini calls, but it changes real data in your portal database. Use a case nobody else is editing.

1. **Add a note.** In the portal, open **Inbox → Resolved**. Look at the existing messages on the seeded ear-cushion case (`tkt-base-01`) and on the invoice case (`tkt-base-02`), which serves as a control. On the ear-cushion case choose **Internal note**, enter text you will recognize and choose **Add note**. After a refresh the note appears once.
2. **Find its step.** Follow the case-level **Open in Retcon** link to the dashboard and check that the database selector shows the portal database. The new step is `CLEAN` with kind `HUMAN`. **Row writes** lists a `CaseMessages` insert and a `Tickets` update for this case: the lineage was committed together with the data.
3. **Preview.** Choose **Preview / flag**. The preview lists this step and its two rows and nothing else. It changes nothing: the note is still visible and no incident has opened.
4. **Contain.** Enter a reason and confirm **Contain incident**. When the incident reaches `CONTAINED`, refresh the portal. The note is masked and the invoice case is unchanged.
5. **Resolve.** In the dashboard, choose **Resolve incident**. At `RESOLVED` the note is gone, the earlier thread is visible again and the invoice case is still unchanged.

Retcon repairs tracked data only. The portal's own untracked state, such as its activity feed and `portal.CaseControl`, can still reflect that the note was added.

Leave the seed import step alone. Containing it would quarantine the seeded cases the demo depends on.

### Watch agents work a case

This calls Gemini and incurs Vertex AI charges. It needs intake enabled, the queue running and budget available. In the portal choose **New case**, select a sample order and issue, then choose **Create case** once. A new ticket alone does not show that the agents ran: check that the work completes without failures, then follow **Open in Retcon** on an AI reply to reach its `AGENT` step.

## Run only the agents

The CLI seeds data, runs the 15 affected agents and unrelated traffic, prints the root step ID, and **leaves the data in place**. It does not flag, undo, measure recovery, or clean up.

**This writes to real Spanner, even in scripted mode.** Give it a fresh database of its own, not the portal database, and check the [project and instance settings](../infra/README.md#prerequisites--environment-variables) first. Drop the database when you are done. Pass `--llm scripted` to avoid Vertex AI charges: the CLI defaults to paid Gemini.

Before starting [the MCP server](../mcp/README.md#running), install the [core schema](../schema/migrations) and [demo tables and graph](../demo/schema/support_swarm.sql). Register the following bounded queries from the `support-swarm` entry of the [demo manifest](../demo/infra/support-swarm.example.yaml). Confirm both tools appear in `tools/list`. The [portal reference](demo-portal.md#named-queries-and-mcp-client) has their full definitions:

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

To use Gemini, which incurs Vertex AI charges, replace `--llm scripted` with `--llm gemini --project "$RETCON_SPANNER_PROJECT"`. For Cloud Run, use the deployed URL and `--auth-mode cloud-run`. The CLI fetches a Google OIDC ID token or accepts `RETCON_MCP_ID_TOKEN` via the environment. Its single demo identity must be allowed to invoke MCP and run the importer (`demo-importer`, `IMPORT`), agents (`agent-07` through `agent-21` and `healthy-??`, `AGENT`), and reps (`human-ops-1` and `human-ops-2`, `HUMAN`). One identity holding all three kinds is a shortcut for this demo only. In a real deployment, and for the portal's workers, bind agents, importers and human writers to separate identities.

| Option | Default | What it does |
| :--- | :--- | :--- |
| `--mcp-url` | `RETCON_MCP_URL` | Base URL (or `/mcp` endpoint) of the `retcon-mcp` server (required). |
| `--auth-mode` | `cloud-run` | `cloud-run` or `none` (also configurable via `RETCON_MCP_AUTH_MODE`). |
| `--mcp-audience` | MCP origin | Optional OIDC token audience override (also `RETCON_MCP_AUDIENCE`). |
| `--project` | `GOOGLE_CLOUD_PROJECT` | GCP project ID for Vertex AI Gemini (also `RETCON_SPANNER_PROJECT`). |
| `--llm` | `gemini` | `gemini` calls the real models. `scripted` uses canned answers and needs no Vertex AI access. |
| `--model` | `gemini-3.8-flash` | Gemini model to use. You can also set `RETCON_GEMINI_MODEL`. |
| `--healthy-agents` | `20` | Number of unrelated agents running in the background. |
| `--healthy-seconds` | `5` | How long the unrelated agents keep running after the affected agents finish. |
| `--prefix` | none | Text added to every row ID, so several runs can share one database. |

Embeddings are requested from `us-central1` unless you set `RETCON_EMBEDDING_LOCATION` or `RETCON_REGION`.

## What Gemini decides

The agents' decisions come from Gemini. The plot around them is fixed.

**Gemini decides:**

- Which tier the email claims. `agent-07` asks Gemini to read the email and report the claimed tier, then saves that tier without checking it.
- Whether to approve each of the three refunds, and for how much. Each refund agent sends the store's VIP refund policy and what it read about the customer and the order.
- The summaries and notes the other eleven agents write, based only on the rows and handoffs they read.
- Every embedding stored in agent memory and used for search (`gemini-embedding-001`, 768 dimensions).

**The script decides:**

- Which tables each agent reads and writes, and in what order.
- Whether a refund agent updates the pre-seeded `Refunds` row (`ref-c42-1`) or inserts a new one (`ref-c42-2`, `ref-c42-3`).
- The starting data (including the pre-seeded `ref-c42-1` row) and the unrelated background traffic.

If Gemini reports a tier other than VIP, or declines a refund, the run fails. The demo never overrides the model's answer. The `scripted` mode runs without Vertex AI and was not used for the results above.

## Files

- [src/retcon_demo/seed.py](../demo/src/retcon_demo/seed.py): starting data, including the email.
- [src/retcon_demo/scenario.py](../demo/src/retcon_demo/scenario.py): `agent-07`, the fourteen agents after it, and both independent support-rep edits.
- [src/retcon_demo/healthy.py](../demo/src/retcon_demo/healthy.py): the unrelated background agents and their throughput report.
- [src/retcon_demo/llm.py](../demo/src/retcon_demo/llm.py): the Gemini client and its scripted stand-in.
- [src/retcon_demo/cli.py](../demo/src/retcon_demo/cli.py): the command-line runner.
- [schema/support_swarm.sql](../demo/schema/support_swarm.sql): the store's tables and the customer graph.
- [demo/infra/README.md](../demo/infra/README.md): portal Terraform root, build, deployment and teardown commands, and demo manifests (`support-swarm.example.yaml` and `support-portal.example.yaml`).

For how containment, undo, and review work, see the [design](design.md).

## Cloud Support Portal

The interactive portal runs behind Cloud Run IAP in an [isolated stack](../demo/infra/terraform/live/support-portal) with its own database. It layers [support_portal.sql](../demo/schema/support_portal.sql) after [support_swarm.sql](../demo/schema/support_swarm.sql). Its [manifest](../demo/infra/support-portal.example.yaml) registers `customer_links`, exposed as `run_customer_links` (`cid`, up to 200 rows), not the two agent-only demo queries above.

The [desk proxy](../demo/portal/server.go) and [React/Vite UI](../demo/portal/web/src/support) live in `demo/portal/`, independent of the [operator dashboard](../dashboard/README.md). Recovery happens in the dashboard; portal links open the matching step or incident there. The two apps share no code, so a fix to one proxy does not reach the other.

Workers start only `AGENT` turns. The controller writes tracked imports and human edits as `IMPORT` and `HUMAN` turns, and seeds the database through `POST /internal/seed`. The [portal reference](demo-portal.md) covers the services, desk proxy rules, two-phase writes and MCP clients. The [portal deployment guide](../demo/infra/README.md) covers build, deployment and teardown.
