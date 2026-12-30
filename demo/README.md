# Support swarm demo

This demo is a small online store whose customer support is run by AI agents sharing one Cloud Spanner database. One agent is tricked by an email, other agents build on its mistake, and Retcon cleans up while the rest of the team keeps working.

[Run the acceptance test](#run-it) for a measured incident on real Cloud Spanner and Vertex AI Gemini, or use the [Cloud Support Portal](#cloud-support-portal-m10) for an interactive deployment. Both use [retcon-mcp](../mcp/README.md) for all tracked access, including imports and human edits.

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

These are measurements from **one passing `make check-demo` run**, not a performance guarantee or a Cloud Run benchmark. M13.2 run #5 at `8bd4310` (2026-12-29) used loopback `retcon-mcp`, Spanner Enterprise at 200 processing units, and `gemini-3.8-flash`. It took 121.0 s total. The affected agents made 15 LLM and 2 embedding calls; the [scenario counters](src/retcon_demo/scenario.py) exclude the separate embedding used to seed healthy traffic.

Containment time is the interval between incident creation and containment in Spanner. The [acceptance test](tests/test_m5_2_demo_acceptance.py) compares healthy commits per second in the 10 seconds before the flag with the rate from the flag through 2 seconds after containment. Latency measures the `commit_turn` call, not the whole turn.

| What we check | Measured | Target |
| :--- | :--- | :--- |
| Affected work is blocked quickly after the flag | 873.7 ms (2 sweeps) | under 1 second |
| Unrelated agents keep their pace in the incident window | 89.0% (11.83 vs 13.30 commits/s; 133 baseline, 34 during) | at least 80% |
| Unrelated commit latency, p50 / p95 (before → during) | 321.4 / 445.6 ms → 339.8 / 652.4 ms | Observed (no threshold) |
| No unrelated agent is blocked | 0 blocked, 0 / 1260 errors (0.00%) | 0 blocked, at most 1% errors |
| An agent that read the bad data and is still thinking can't save its work | Rejected | Rejected |
| Pending handoff is cancelled and tracked `Refunds` rows are repaired | 2 deleted, 1 merged (`ReviewNote` preserved) | Pending handoff cancelled; 2 inserted refund rows deleted; `ref-c42-1` restores `AmountCents` and `Status` while keeping `ReviewNote` |
| Changes made because of the mistake are undone | 62 repaired/merged, 1 left for review | 62 rows repaired/merged, 1 left for a person to review |
| Direct Spanner edits during quarantine (no detector) | Disjoint edit preserved, overlapping edit routed to review, 0 alerts | Independent edit merges; overlapping edit routes to review; 0 alerts |

Five of these results need a word of explanation:

- **Throughput over `retcon-mcp`.** The 89.0% compares rates within this run, not against the older in-process client. The earlier post-M12 run retained 89.2% but had a higher baseline (39.30 vs 13.30 commits/s). Each healthy turn now makes five MCP calls: begin, two reads, a staged update, and commit. The gateway persists turn state in Spanner between calls. The thresholds stayed the same; see the run history below for failed attempts and scheduling changes.
- **The merged refund row (`ref-c42-1`).** `agent-08` modified `AmountCents` and `Status`, while a human rep independently wrote `ReviewNote` without reading poisoned state. Because those column sets are disjoint, resolve merges the row: restoring `AmountCents` (`0`) and `Status` (`PENDING_REVIEW`) while preserving `ReviewNote`.
- **The rows repaired.** The 62 rows are the 60 written by the fourteen agents (including the merged `ref-c42-1` update and deleted `ref-c42-2`/`ref-c42-3` inserts) plus `agent-07`'s memory note and its ticket update. Rows the agents created are deleted, and rows they changed get their earlier values back.
- **The row left for review.** The 63rd row is the `c42` customer record. A support rep edited `Notes` after `agent-07` did (same column). Retcon won't overwrite a person's overlapping change, so it leaves that row alone, still showing VIP, and opens a review item.
- **Direct edits during quarantine.** With the drift detector removed in M12 (D36), the test applies two raw Spanner updates (bypassing `retcon-mcp`) to quarantined customer rows under `MVCC_RESTORE`: an independent `Email` edit survives the 3-way merge, while an overlapping `Tier` edit stays untouched and routes to human review, with zero alerts emitted.

<details>
<summary>Historical pre-M13 baseline and M13.2 run log (<code>make check-demo</code>)</summary>

**Superseded post-M12 baseline (2026-12-29, removed direct in-process Python client, prior to M13):** `882.2 ms` containment (2 sweeps), `89.2%` healthy rate (`35.04` vs `39.30` commits/s), `0` blocked, `0 / 2771` errors (`0.00%`), mid-thought rejected, `2` refunds deleted / `1` merged, `62` rows repaired / `1` left for review, disjoint direct edit preserved / overlapping edit routed to review, `0` alerts.

**Earlier M13.2 `make check-demo` attempts over `retcon-mcp` (before passing run #5 above):**

- Attempts 1 and 2 failed when Gemini non-deterministically returned `approve_refund=False` (`agent-09`, then `agent-08`; prompts were left untouched).
- Attempt 3 (`783.8 ms`, `12.70 → 10.06` commits/s, ratio `79.2%`, `p50` `370.4 → 358.8 ms`, `0 / 1243` errors) and attempt 4 (`870.5 ms`, `12.70 → 9.41` commits/s, ratio `74.1%`, `p50` `361.0 → 331.2 ms`, `0 / 1246` errors) fell below the `80%` healthy-rate threshold because the original fixed think schedule phase-locked the 20 healthy workers into a lockstep convoy.
- Attempt 5 (reported in the table above) added deterministic, mean-preserving per-worker dephasing in [src/retcon_demo/healthy.py](src/retcon_demo/healthy.py) (fixed initial stagger over `4.0 × think_seconds` plus per-worker `uniform(0.25x, 1.75x)` think jitter seeded by 1-based worker index, preserving exact mean `1.0x` and applied identically across baseline and incident) with unchanged 20 workers, work, prompts, and thresholds.

**Pre-M11 runs (before external action removal in M11 and drift detector removal in M12):** retained for reference only; see the current table above for post-M13 results.

| Metric | Run 1 | Run 2 | Run 3 | Verifier run 1 | Verifier run 2 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Time from flag to contained | 628.7 ms | 547.6 ms | 601.0 ms | 845.2 ms | 626.8 ms |
| Unrelated commits per second, 10 s before the flag | 31.70 | 32.60 | 32.90 | 32.90 | 29.60 |
| Unrelated commits per second, from the flag to 2 s after containment | 32.72 | 33.36 | 33.83 | 37.26 | 29.31 |
| Rate during containment compared with before | 103.2% | 102.3% | 102.8% | 113.2% | 99.0% |
| Unrelated commit latency before, p50 / p95 | 104.6 / 144.9 ms | 102.1 / 149.0 ms | 93.6 / 150.0 ms | 90.0 / 152.5 ms | 116.1 / 230.9 ms |
| Unrelated commit latency during, p50 / p95 | 93.7 / 136.6 ms | 78.2 / 154.3 ms | 102.6 / 235.4 ms | 83.8 / 133.8 ms | 98.1 / 213.4 ms |
| Unrelated commits blocked / failed / total | 0 / 0 / 2445 | 0 / 0 / 2758 | 0 / 0 / 2436 | 0 / 0 / 2859 | 0 / 0 / 1912 |
| Save by the still-thinking agent rejected | Yes | Yes | Yes | Yes | Yes |
| Rows restored / left for review | 62 / 1 | 62 / 1 | 62 / 1 | 62 / 1 | 62 / 1 |
| Direct writes flagged / false alarms | 1 / 0 | 1 / 0 | 1 / 0 | 1 / 0 | 1 / 0 |

Containment took two search passes in every run. Retcon keeps searching for affected work until a pass finds nothing new.

</details>

<details>
<summary>Historical deployed-service numbers before M13 (<code>make smoke-deployed</code>, 2026-12-29)</summary>

These measurements predate the migration of the smoke clients to MCP. The [current swarm tests](tests/test_deployed_smoke.py) use the deployed coordinator and `retcon-mcp` on Cloud Run and a dedicated Spanner database. They do not create or drop databases. The required test uses scripted decisions; only the opt-in test uses real Gemini.

| Metric | Post-M12 (2026-12-29) | Post-M11 (2026-12-29) | Pre-M11 Run 1 | Pre-M11 Run 2 |
| :--- | :--- | :--- | :--- | :--- |
| Time from flag to contained | 245.0 ms (2 sweeps) | 264.5 ms (2 sweeps) | 540.3 ms | 221.5 ms |
| Unrelated commits blocked / failed / total | 0 / 0 / 1352 | 0 / 0 / 1255 | 0 / 0 / 1258 | 0 / 0 / 1285 |
| Tracked `Refunds` rows deleted / merged | 2 / 1 (`ReviewNote` preserved) | 2 / 1 (`ReviewNote` preserved) | — | — |
| Rows restored / left for review | 62 / 1 | 62 / 1 | 62 / 1 | 62 / 1 |
| Direct edits during quarantine (no detector) | Disjoint preserved, overlap → review, 0 alerts | — | — | — |
| Direct writes flagged / false alarms | — | 1 / 0 | 1 / 0 | 1 / 0 |

</details>

## Run it

**This test incurs real Spanner and Vertex AI charges.** You need Go, [uv](https://docs.astral.sh/uv/), Python 3.11+, an existing Spanner instance, and Application Default Credentials with permission to create and drop temporary databases, read and write them, and call Vertex AI. From the repository root, verify the project and instance against your private configuration first:

```bash
export RETCON_SPANNER_PROJECT="<verified-project>"
export RETCON_SPANNER_INSTANCE="<verified-instance>"
export CLOUDSDK_CORE_PROJECT="$RETCON_SPANNER_PROJECT"
make check-demo
```

The harness creates a temporary database, installs the core and demo schemas, and loads just the two demo queries from the [demo manifest](infra/support-swarm.example.yaml). It starts a local coordinator and loopback `retcon-mcp`, verifies the query tools, plays the story, prints the measurements, and drops the database even on failure. You do not need a running deployment or a separate `retcon apply`.

To check the demo without paying for Gemini:

- `make check-demo-offline` runs the demo Python, portal app and shell checks, including [metrics](tests/test_metrics_offline.py) and [manifest and named-query checks](tests/test_manifests.py). It needs platform sources and both [frontend installs](../e2e/README.md#running), not a cloud deployment.
- `make check-integration-swarm` runs the scripted swarm and [multi-run isolation](tests/test_multi_run_isolation.py) on real temporary Spanner databases. `make check-integration-demo` runs that phase and then `make check-integration-portal` serially. Neither runs the five paid M5.2 checks.
- `make check-terraform-demo` validates the two demo roots separately. It needs the reusable Retcon module and provider access, but deploys nothing.

### Verify a deployed swarm

Use the [isolated swarm fixture](infra/README.md#isolated-swarm-smoke-fixture) and export its [smoke inputs](../e2e/README.md#deployed-swarm), including `RETCON_SMOKE_DEMO_EMAIL`. `make smoke-demo-scripted` runs the incident on real authenticated Cloud Run and Spanner with `ScriptedLLMClient`. It blocks Gemini calls and still checks containment under 1,000 ms, healthy traffic, handoff cancellation, undo, merge and human review. This verifies deployment behavior, not model quality.

Only with explicit approval, `RETCON_DEMO_ALLOW_PAID=true make smoke-demo-gemini` runs the same checks with real generation and embedding calls. Model failures never fall back to scripted decisions. `make smoke-deployed` is the separate generic platform suite; it does not run this workload.

### Run only the agents

Unlike `make check-demo`, the CLI seeds data, runs the 15 affected agents and unrelated traffic, prints the root step ID, and **leaves the data in place**. It does not flag, undo, or clean up. Use a separate database you created for this run, not the temporary database from the acceptance test.

Before starting [the MCP server](../mcp/README.md#running), install the [core schema](../schema/migrations) and [demo tables and graph](schema/support_swarm.sql). Register the following bounded queries from the `support-swarm` entry of the [demo manifest](infra/support-swarm.example.yaml). Confirm both tools appear in `tools/list`:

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

For Gemini, replace `--llm scripted` with `--llm gemini --project "$RETCON_SPANNER_PROJECT"`. For Cloud Run, use the deployed URL and `--auth-mode cloud-run`. The CLI fetches a Google OIDC ID token or accepts `RETCON_MCP_ID_TOKEN` via the environment. Its single demo identity must be allowed to invoke MCP and run the importer (`demo-importer`, `IMPORT`), agents (`agent-07` through `agent-21` and `healthy-??`, `AGENT`), and reps (`human-ops-1` and `human-ops-2`, `HUMAN`). This is a [test-only binding](infra/terraform/live/swarm-smoke/main.tf), not a production worker role.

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

If Gemini reports a tier other than VIP, or declines a refund, the run fails. The demo never overrides the model's answer. The `scripted` mode exists for fast tests without Vertex AI and is never used for the results above.

## Files

- [src/retcon_demo/seed.py](src/retcon_demo/seed.py): starting data, including the email.
- [src/retcon_demo/scenario.py](src/retcon_demo/scenario.py): `agent-07`, the fourteen agents after it, and both independent support-rep edits.
- [src/retcon_demo/healthy.py](src/retcon_demo/healthy.py): the unrelated background agents and their throughput report.
- [src/retcon_demo/llm.py](src/retcon_demo/llm.py): the Gemini client and its scripted stand-in.
- [src/retcon_demo/cli.py](src/retcon_demo/cli.py): the command-line runner.
- [schema/support_swarm.sql](schema/support_swarm.sql): the store's tables and the customer graph.
- [infra/README.md](infra/README.md): portal Terraform root, build, deployment and teardown commands, and demo manifests (`support-swarm.example.yaml`, `swarm-smoke.example.yaml` and `support-portal.example.yaml`).
- [tests/test_m5_2_demo_acceptance.py](tests/test_m5_2_demo_acceptance.py): the checks behind `make check-demo`.

For how containment, undo, and review work, see the [design](../docs/design.md).

## Cloud Support Portal (M10)

The interactive portal runs behind Cloud Run IAP in an [isolated stack](infra/terraform/live/support-portal) with its own database. It layers [support_portal.sql](schema/support_portal.sql) after [support_swarm.sql](schema/support_swarm.sql). Its [manifest](infra/support-portal.example.yaml) registers `customer_links`, exposed as `run_customer_links` (`cid`, up to 200 rows), not the two M5 demo queries.

The [desk proxy](portal/server.go) and [React/Vite UI](portal/web/src/support/) live in `demo/portal/`, independent of the [operator dashboard](../dashboard/README.md). The proxy verifies IAP identity, assigns staff or supervisor access, and forwards only allowed desk operations to `RETCON_CONTROLLER_URL`. It cannot access Spanner or the coordinator. The UI shows restricted placeholders for quarantined records. `RETCON_DASHBOARD_URL` and `RETCON_DATABASE_ID` point step and incident links at the companion operator dashboard and its database (`?db=`); recovery happens there.

**Maintaining both proxies:** For auth or proxy changes, review both implementations and add the applicable fix and regression test to each. Follow the [security checklist](../dashboard/README.md#security-fixes-across-both-proxies). Run `npm ci` in each frontend, then `make check-dashboard check-portal-app` from the repository root. The portal Go proxy and UI have separate focused checks (`make check-portal-go`, `make check-portal-web`); `make check-portal` checks Python, not this app.

The [two HTTP clients](src/retcon_demo/portal/mcp_client.py) use separate [caller bindings](infra/terraform/live/support-portal/main.tf):

- **Workers** use `StreamableHTTPMCPClient` (async), have no Spanner IAM, and can start only `AGENT` turns. They handle Cloud Tasks, call metered Gemini, and read and write business records, including `Refunds` and `WorkReceipts`, through MCP.
- **The controller** uses `SyncStreamableHTTPMCPClient` (also used by the M5 CLI). It writes tracked imports as `portal-seed`, `portal-intake`, `portal-rush-seed`, or `portal-vip-seed` and human edits as `human-*`. Its MCP binding permits `IMPORT` and `HUMAN`, not `AGENT`. Direct mutations are limited to untracked `portal.*` tables; operational reads such as quarantine masking do not replace tracked inputs.

Bootstrap prepares the database; the controller owns seeding via `POST /internal/seed`. For each [pending operation](src/retcon_demo/portal/pending_ops.py), the controller reserves work in `portal.Meta`, commits one fully staged MCP turn per batch, then finalizes portal state. `/internal/reconcile` resumes interrupted operations. See the [portal deployment guide](infra/README.md) for setup. From the repository root, `./demo/infra/build-images.sh` builds all five images in Cloud Build by default; use `--portal-only` for just the backend and web images. `make check-integration-portal` tests the layered schema in a temporary database; `make smoke-support-portal` targets a deployed stack and requires `PORTAL_TEST_ALLOW_PAID=true` to include the Gemini scenario.
