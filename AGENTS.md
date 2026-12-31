# AGENTS.md

Retcon is live causal recovery for AI agent swarms on Cloud Spanner. Each agent
turn records its lineage in the same transaction as its writes, so the work that
depended on a bad step can be contained, repaired and replayed while healthy
traffic keeps running.

Retcon is a prototype. Only the current revision is supported.

## Read first

| Doc | Read it for |
| :--- | :--- |
| [docs/design.md](docs/design.md) | How recovery works and where its limits are |
| [docs/invariants.md](docs/invariants.md) | The guarantees every change must preserve |
| [docs/contracts.md](docs/contracts.md) | Schema, row keys, HTTP API and MCP tools |
| [docs/spanner-notes.md](docs/spanner-notes.md) | Verified Spanner behavior. Read before schema, query or queue work |
| [docs/decisions.md](docs/decisions.md) | Why the system is shaped this way |
| [docs/maintaining.md](docs/maintaining.md) | How to verify a change, run the dev stack and use a disposable stack |

## Layout

| Path | Contents |
| :--- | :--- |
| [controlplane/](controlplane/README.md) | Go: coordinator, guard job, `retcon` CLI (`inspect`, `attach`, `detach`, `views`, `apply`, `registry`) and `migrate` CLI |
| [mcp/](mcp/README.md) | Python `retcon-mcp` server, the only tracked path to Spanner. Its engine in `mcp/src/retcon_mcp/_internal/` is private |
| [dashboard/](dashboard/README.md) | Operator dashboard: Go IAP proxy and React app |
| [schema/](schema/README.md) | Core DDL and row-key golden vectors |
| [infra/](infra/README.md) | Terraform modules and roots, image build, deploy and teardown scripts |
| [demo/](demo/README.md) | Support swarm demo and Cloud Support Portal, with their own infra in `demo/infra/` |
| [e2e/](e2e/README.md) | Offline deployment checks and the list of local checks |

## Rules

**Design**
- Preserve every invariant. Never weaken a check to make a test pass.
- `schema/` is the only contract shared by Go and Python. Change
  [schema/README.md](schema/README.md) and both sides in the same commit.
- No backward compatibility. When a contract changes, update every caller,
  test and doc together. No shims, no upgrade paths.
- The demo depends on Retcon, never the reverse. Platform code, fixtures, tests
  and tooling must not import, discover or special-case the demo.
- `dashboard/` and `demo/portal/` are independent apps with no shared code,
  symlinks or combined typecheck. Review both for auth and proxy fixes, apply
  them separately and show the behavior in each.
- Record new Spanner findings in [docs/spanner-notes.md](docs/spanner-notes.md)
  and say how you checked them (real instance or public docs).
- Ask the owner before settling an open design question. Record the answer in
  [docs/decisions.md](docs/decisions.md).
- READMEs and `docs/` are written for visitors: describe what the system and
  its tools do. Procedures for maintainers and agents go in
  [docs/maintaining.md](docs/maintaining.md) or this file.

**Cloud**
- Real Cloud Spanner only. There is no emulator. Use the dev database for live
  work. Integration fixtures use run-owned temporary databases, dropped even on
  failure.
- No local Docker. Build in Cloud Build with `infra/build-images.sh` (three core
  images) or `demo/infra/build-images.sh` (all five, or `--portal-only`).
  Deploy images pinned to `@sha256:` digests and verify against the live Cloud
  Run revisions. A successful build proves nothing about a deployment.
- Work only in the project named in the private `.env` and Terraform backend
  config. Pass `--project="$RETCON_SPANNER_PROJECT"` and export
  `CLOUDSDK_CORE_PROJECT`. Never rely on the ambient `gcloud` project. Stop if
  the target is ambiguous or differs. Ask the owner before touching any other
  project, and ask them to refresh credentials if authentication fails.
- Never commit project IDs, instance names, credentials or internal URLs.
- Deploy and tear down through the wrappers and follow the
  [ownership procedure](infra/README.md#ownership-records-and-cleanup):
  `--reserve-ownership` starts a new isolated stack, `--plan-only` never
  reserves, teardown applies a reviewed saved plan with the original inputs,
  and `ownership release` comes only after verified cleanup.
- Isolated stacks use a unique prefix of at most 15 characters, their own
  Terraform state and a root-specific `TF_DATA_DIR`. Keep a private inventory
  for any unusual disposable topology.
- Never touch shared build infrastructure, the state bucket, the Spanner
  instance or a stack you do not own. Stop if ownership is unclear. Clean up
  disposable resources and report leftovers.

**Owner permissions** (in the configured project only)
- Billable infrastructure, including temporary databases, Cloud Build and
  Cloud Run, may be created without asking each time.
- The designated [dev stack](docs/maintaining.md#persistent-development-stack)
  may be reset, have its database removed or be replaced, with downtime and new
  URLs. Verify its designation, ownership record, backend and live targets
  before use, and leave it seeded and working. Report new URLs privately.
- A small real-Gemini run within the configured budgets is allowed when the
  behavior needs it. Pass explicit paid flags where a command requires them
  and avoid unrelated model calls. Larger paid runs need approval.

## Verifying a change

There is no per-commit gate or mandatory suite. Demonstrate the combined change
once per task and cover all of it, not just the last commit.

- **Docs only:** review the text. No cloud calls.
- **Deployable:** use the
  [persistent dev stack](docs/maintaining.md#persistent-development-stack):
  `make dev-status`, then `make dev-update` (building only changed images),
  demonstrate the changed behavior live, push, then `make dev-verify-main`.
- **Anything else:** a focused local check from
  [e2e/README.md](e2e/README.md#running), or a disposable deployment only when
  nothing else can show the behavior.

A build or an unrelated health check is not evidence.

## Done

1. The changed behavior was demonstrated. Report what you ran, what you
   expected, what you saw, and which invariants it touches. Keep private
   deployment details out of Git.
2. Docs match the change, including [docs/invariants.md](docs/invariants.md)
   if a guarantee or its coverage moved.
3. Committed on `main` and pushed. For deployable work, the dev stack's live
   revisions, job images and applied configuration match pushed `main`. Reuse a
   matching stack instead of redeploying unchanged inputs; if `main` moves,
   reconcile the difference. A blocked, failed or rolled-back change is not
   done.
