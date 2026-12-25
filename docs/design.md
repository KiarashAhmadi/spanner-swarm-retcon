# You Can't PITR a Hallucination

> Snapshot of the owner's design doc, taken 2026-12-24. The design doc is the source of truth. Don't edit the design here; raise changes in [open-questions.md](open-questions.md).

#### Live, Zero-Stop-the-World Causal Recovery for Agent Swarms on Cloud Spanner

**Problem:** 200 autonomous agents share a live operational database for 45 minutes. At 10:02, Agent #7 hallucinates—or ingests a prompt-injected customer email—and commits one poisoned fact. By 10:05, 14 downstream agents have read it (via SQL, vector memory, or graph traversal) and produced 60 derived rows, queued handoffs, and external side effects—while 50,000 healthy transactions from other agents and humans committed in parallel.

You cannot run Point-in-Time Recovery (PITR) to 10:01:59 without erasing 3 minutes of valid business reality. Async tracing drifts from actual committed writes and cannot drive a transactional rollback. And single-node selective revocation or offline saga logs break the moment *other agents are still running* against the poisoned graph.

Production swarms need **live surgical retroactive undo** — reinvented for **concurrent, probabilistic, distributed LLM agents** on operational databases.

Spanner features that can be used for solving this:

**TrueTime + strict serializability (provably acyclic lineage)**  
**Spanner Graph (zero-drift provenance)**  
**MVCC time-travel (free undo log + exact replay)**  
**Spanner queues (atomic handoffs, instant kill-switch & escrow)**  
**Change Streams (drift detector & long-term audit)**

## High-Level Design (v0.2 draft)

### 1. Problem

200 autonomous agents share one live operational database. At 10:02, Agent #7 hallucinates (or gets prompt-injected) and commits one poisoned fact. By 10:05, 14 downstream agents have read it through SQL, vector memory, or graph traversal. They've produced 60 derived rows, queued handoffs, and scheduled external actions. Meanwhile, 50,000 healthy transactions committed alongside them.

Today's tools don't fit:

* **PITR** rolls back everything, including 3 minutes of valid business.  
* **Async tracing** drifts from what actually committed, so it can't safely drive a rollback.  
* **Offline saga logs** assume the system is quiet, but other agents keep reading and writing the poisoned data while you clean up.

**What we need:** a surgical, retroactive undo of one causal chain that runs while the rest of the swarm keeps going.

### 2. Goals and Non-Goals

| Goals | Non-Goals |
| :---- | :---- |
| Undo only the poisoned causal cone. Leave healthy writes untouched. | Deciding *whether* something is a hallucination (that comes from an operator, a guardrail, or a detector). |
| No downtime and no global locks during recovery. | Recalling external actions that already happened (we flag and compensate). |
| Lineage that can never drift from committed data. | Bit-identical LLM replay. |
| Stop poison from spreading *while* recovery runs. | Tracking channels outside the database (Slack, email inboxes). |
| Full audit trail of what was undone and why. |  |

### 3. Core Idea

Every agent turn records **what it read and what it wrote in the same transaction as the write itself**. That turns the database into its own causal graph. When a write is flagged, we walk that graph forward to find everything it contaminated, fence it off live, and restore pre-images from Spanner's own version history. Nothing outside the cone gets touched.

### 4. Architecture

![Architecture](images/architecture.png)

* **Retcon SDK:** the only way agents touch data. It captures lineage automatically and blocks commits that depend on quarantined data.  
* **Cloud Spanner:** one database holding business tables, vector memory, the lineage graph, and the work queues, all under one clock.  
* **Coordinator:** a stateless service that runs containment, resolution, and replay. It's crash-safe because all state lives in Spanner.  
* **Escrow Dispatcher:** sends external actions (refunds, emails) only after a short hold window, and only if the source is still clean.  
* **Drift Detector:** watches every change for writes that bypassed the SDK, and archives history for audit.

### 5. What Each Spanner Feature Solves

| Feature | Problem it solves | How Retcon uses it |
| :---- | :---- | :---- |
| **TrueTime + strict serializability** | Clock skew makes "who caused what" ambiguous. Live recovery races against agents that are mid-flight. | Global commit ordering means a reader always commits after the writer it read from, so the lineage is **provably acyclic**. Serializable commits mean an agent that read poisoned data either finishes before quarantine (and gets caught on the next sweep) or is **rejected at commit**. Nothing slips through. |
| **Spanner Graph** | A separate graph database for lineage lags behind and drifts from the real data. | Lineage tables are exposed as a property graph inside the same database. **Blast-radius queries run on the exact live state** with no ETL. |
| **MVCC time-travel** | Rollback normally needs a hand-built undo log, and debugging needs exact historical inputs. | Spanner keeps every row version for up to 7 days. Reading just before the poisoned commit returns the **exact pre-image** to restore. Reading at an agent's original snapshot returns its **exact inputs** for replay. |
| **Spanner Queues** | External brokers can't cancel a handoff atomically with the quarantine. Once a message is sent, it's gone. | Handoffs and external actions are queued **inside the agent's own transaction**. A delayed delivery time creates an **escrow window**. Quarantine deletes pending messages in the same transaction that fences the data: an instant kill-switch. |
| **Change Streams** | Some writes bypass the SDK (humans, legacy jobs, bugs). MVCC history expires after 7 days. | Every change is checked against recorded lineage, and **untracked writes are flagged**. The stream also feeds BigQuery for **long-term audit** and recovery past the 7-day window. |

*Bonus:* vector search and graph queries run in the same engine, so an agent's SQL, memory, and graph reads all come from **one consistent snapshot**.

### 6. How It Works

#### Normal operation: Read, Think, Commit

1. **Read:** the agent gathers context from one consistent snapshot without taking locks. The SDK records every row version it saw.  
2. **Think:** the LLM call happens outside any transaction, so slow models never hold locks.  
3. **Commit:** a short transaction checks that nothing the agent read has been quarantined, then writes the business changes, lineage, and queued handoffs and actions together.

#### Recovery

![Recovery flow](images/recovery.png)

**1. Contain (live, in milliseconds)**

* Walk the lineage graph forward from the flagged step to find every contaminated step, row, handoff, and pending action.  
* Mark them quarantined in small batches. At the same time, delete their pending queue messages.  
* Repeat until a sweep finds nothing new. Strict serializability means any agent racing the sweep is either caught by the next one or rejected at commit.  
* Healthy traffic never waits.

**2. Resolve (surgical undo)**

* **Poisoned inserts:** removed.  
* **Poisoned updates or deletes:** restored to the exact pre-image from version history.  
* **A healthy edit landed on top of poison:** never silently overwritten. Merge if the columns don't overlap. Otherwise send to a human with a 3-way diff.  
* **Older than 7 days:** recover from the BigQuery archive, with operator approval.  
* A **dry-run preview** shows the full blast radius before anything changes.

**3. Replay (optional)**

* **Forensic:** re-run an affected step on its original inputs with the poison removed, to ask "would it have acted differently?"  
* **Healing:** re-queue legitimate work (a real customer ticket, say) so agents redo it against today's clean data.

#### External side effects

Risky actions wait in escrow for a configurable window, longer for riskier actions. If quarantine lands inside the window, the action is cancelled. If it already went out, Retcon marks it for compensation (a refund reversal, a follow-up email, a ticket).

### 7. Limitations and Mitigations

| Risk | Mitigation |
| :---- | :---- |
| **Aggregate or "missing row" reads** (counts, top-k pushed out by poison) | The SDK records the *scope* that was queried, not just rows. Unbounded global aggregates aren't allowed in agent tools. |
| **Over-tainting** (agent read 100 rows, only 1 was bad) | Safe by default. Narrow tool queries reduce noise, and forensic replay can clear false positives. |
| **Agent memory between turns** | Each turn links to the previous one, so poison carried in conversation history is still traced. |
| **Writes outside the SDK** | Change Streams flags them, and Retcon won't blindly overwrite them. |
| **Side channels outside Spanner** | Out of scope. Route agent coordination through Spanner queues. |
| **7-day version limit** | BigQuery archive serves as a slower fallback. |
| **Overhead** | A few small lineage rows per turn (IDs only, no payload copies), plus one extra check at commit. |

### 8. Proof-of-Concept Plan

An **e-commerce support swarm**. A prompt-injected email makes Agent #7 grant a fake VIP status. The status spreads through SQL, vector memory, and graph links to 14 agents and 3 refund actions. Healthy background traffic runs throughout.

**The demo shows:**

1. Containment finishes in under a second while healthy throughput stays flat.  
2. An agent paused mid-thought is rejected when it tries to commit.  
3. Two escrowed refunds are cancelled. One already-sent refund goes to compensation.  
4. Poisoned rows are restored exactly. A human's overlapping edit goes to review instead of being overwritten.  
5. A rogue direct write is caught by the drift detector.

**Milestones:** SDK and lineage, then live containment and kill-switch, then resolution and escrow, then drift detection and audit, then replay and demo.

### 9. Open Questions

1. Language: Python end-to-end, or a Go control plane with a Python agent SDK?  
2. Is adding two small tracking columns to business tables acceptable, or should the design be zero-touch? Yes, it’s acceptable  
3. Real Gemini calls for the poisoned path, with simulated agents for background load? yes  
4. Replay in v1, or defer to v2?
