# Maintaining Retcon

This page is for the people and coding agents who change this repository. It holds the procedures behind the working rules in [AGENTS.md](../AGENTS.md): how a change is verified, how the long-lived development stack is run, and what applies to disposable deployments.

To run Retcon rather than change it, start with the [demo](../demo/README.md) or the [deployment guide](../infra/README.md).

## Verifying a change

There is no mandatory suite. Pick the check that shows your change, run it once, and record what you ran, what you expected, what you saw and which [invariants](invariants.md) it touches.

- **Deployable changes:** verify on the [persistent development stack](#persistent-development-stack) and leave it serving pushed `main`.
- **Behavior the development stack cannot show:** use a [local check](../e2e/README.md#running) or a [disposable stack](#disposable-stacks).
- **Docs only:** review the text. No cloud calls.

Three documentation paths are image inputs, so editing them is a deployable change: `mcp/README.md` is copied into the `mcp` image, and `demo/README.md` and everything under `schema/` are staged into `portal-backend`.

### Live examples on the development stack

Follow the [everyday loop](#everyday-loop) to confirm the target and the serving revisions first. Core and demo changes use the same seeded deployment. Keep URLs, IDs and credentials private.

**Check seeded lineage and preview from the CLI — read-only, no Gemini.** Use your own authorized Cloud Run invoker, not impersonation. Set `RETCON_SPANNER_PROJECT` and `RETCON_PORTAL_DATABASE` from the verified private configuration. Confirm the database matches `spanner_database` and set `PORTAL_COORDINATOR_URL` to `coordinator_url` from this stack's [verified outputs](../demo/infra/terraform/live/support-portal/outputs.tf). In Bash with tracing off, `gcloud`, `curl` ≥ 7.82 and `jq`:

```bash
(
  set -euo pipefail
  export CLOUDSDK_CORE_PROJECT="${RETCON_SPANNER_PROJECT:?}"
  api="${PORTAL_COORDINATOR_URL:?}/v1/db/${RETCON_PORTAL_DATABASE:?}"
  token=$(gcloud auth print-identity-token --project="$RETCON_SPANNER_PROJECT")
  call() { printf 'Authorization: Bearer %s\n' "$token" | curl -fsS -H @- "$@"; }
  id=$(call -G "$api/tables/Tickets/history" --data-urlencode 'row_key=["tkt-base-01"]' |
    jq -er '[.writes[] | select(.agent_id=="portal-seed" and .kind=="IMPORT" and .op=="INSERT")]
            | select(length==1) | .[0].step_id')
  inspect() { call "$api/steps/$id" | jq -e 'select(.step.status=="CLEAN" and (.step.incident_id|not)) | {step,writes}'; }
  inspect
  call --json "$(jq -nc --arg id "$id" '{step_id:$id}')" "$api/preview" |
    jq -e --arg id "$id" 'select(.steps | index($id)) | {steps,rows:[.rows[] | {table,row_key,action}]}'
  inspect
)
```

Expect the same `CLEAN` import with no incident before and after preview. It inserted the ticket and two `CaseMessages` (`msg-base-01-1`, `msg-base-01-2`); all three rows and the step should appear in the preview. On a fresh seed, expect three proposed deletes. This observes committed writes and lineage (I1) and a read-only preview (I12), not atomicity or UI behavior. **Never contain the seed step.**

**UI changes.** Sign in through IAP at the private portal and dashboard URLs. Exercise the changed interaction in the affected app. For a proxy fix, see [Auth and proxy fixes](#auth-and-proxy-fixes).

**Tracked turn, preview or recovery (no Gemini calls).** Run the [recovery walkthrough](demo-details.md#try-a-recovery) on idle cases with no concurrent edits. It changes real dev data. The new step's row writes show I1, the unchanged note after preview shows I12, and the unchanged control case after resolution shows I6. Stop if the previewed step or scope differs from the walkthrough.

**Portal intake or worker changes (paid).** Only if needed, with intake enabled, the queue running and budget available, follow [Watch agents work a case](demo-details.md#watch-agents-work-a-case) and create one case. Check that work completes without failures and that an AI reply links to its `AGENT` step. A new ticket alone does not demonstrate worker execution.

### Auth and proxy fixes

`dashboard/` and `demo/portal/` each have their own proxy, dependencies, tests and UI. A change to one does not update the other.

For auth or proxy fixes, review both copies of `auth.go`, `config.go` and `server.go` and demonstrate the fix in each affected app, including denied requests. Check IAP signature and audience validation, outbound OIDC audience and credential stripping in both. Actor stamping and both trigger refusals belong to the dashboard; role, CSRF and route enforcement belong to the portal. Each proxy has an [offline check](../e2e/README.md#running).

## Persistent development stack

The maintainers keep **one isolated, non-default portal stack** for Retcon and the demo. Keep it seeded and running between tasks. Reuse its private inputs, state directory and ownership record. Never adopt another deployment or infer ownership from its name. For documentation-only work, stay offline.

### Everyday loop

Run from the repository root after [private setup](#private-setup). Keep output private. `dev-update` locks the target in this checkout. Coordinate one updater at a time across checkouts, machines and lower-level wrappers.

```bash
make dev-status       # Read-only inspection, not a deployment or a reservation.
make dev-update       # Use the current working tree; no automatic full rollout.
```

Read the status report before updating. It compares the working tree and settings against the private deployment baseline, Terraform outputs and live resources. Use `./demo/infra/portal-dev.sh status --json` for details. A successful inspection alone does not mean the deployment matches.

- `current`: No build or apply. `paused` is also a no-op, but you must [resume](../demo/infra/README.md#pause-resume--teardown) before finishing.
- `incremental_ready`: The update runs the [incremental deployment](../demo/infra/README.md#preview-incremental-updates-and-rollback) and checks the result. A portal UI edit should build just `portal-web`; one `portal-backend` image serves both controller and worker. Check the reported build and apply counts and elapsed time.
- `unverified` or `ownership_error`: Stop. Resolve conflicting or missing evidence before any mutation. Never change the designation to make the check pass.
- `bootstrap_required`, `drift` or `full_rollout_required`: Inspect the reason before considering [first deployment](#private-setup) or a [full rollout or reset](#full-rollout-or-reset).

Demonstrate the changed behavior live, manually or with a [live example](#live-examples-on-the-development-stack). Record the candidate, action, expected and observed result, and relevant [invariant IDs](invariants.md). A small real-Gemini case within configured budgets is authorized when needed, not on every update. A successful deployment alone does not demonstrate the change.

After pushing, run `make dev-verify-main` from clean `main`. This requires an HTTPS GitHub `origin`, authenticated `gh` and a current `origin/main`; checking a local ref alone is not enough. Confirm the five immutable images on the serving revisions and guard job, applied settings, schema and catalog, and a seeded demo with intake, queue and schedules running. If `main` moved, reconcile relevant changes and repeat only affected work. If rollout or demonstration fails, restore a usable deployment when safe, report the mismatch and leave the task open. [Rollback](../demo/infra/README.md#preview-incremental-updates-and-rollback) is not completion.

### Private setup

Verify the approved project and instance against the ignored `.env` and intended Terraform backend. Follow the [prerequisites](../demo/infra/README.md#prerequisites--shared-dependencies) for credentials and explicit project selection. **Shared resources must already exist:** the Enterprise Spanner instance, versioned state bucket, IAP service identity and `infra/terraform/live/build` infrastructure. If missing, stop and ask the owner; an isolated rollout must not create or change them.

[portal-dev.sh](../demo/infra/portal-dev.sh) reads both `.env` and the private designation `.retcon/dev-stack.env` at the repository root. Use regular files, not symlinks, with literal `KEY=VALUE` lines, not shell commands. Keep the designation private (`0600`); preserve it and the original deploy state across tasks. Pin any custom state paths, IAM settings and `TF_VAR_*` inputs in the designation, not just the shell. Resolve conflicting project or quota-project environment settings before proceeding.

Example `.retcon/dev-stack.env` (replace every placeholder and include any other original [stack settings](../demo/infra/README.md#access-environment-variables--iam)):

```text
RETCON_SPANNER_PROJECT=<same as .env>
RETCON_SPANNER_INSTANCE=<same as .env>
RETCON_REGION=<region>
RETCON_TFSTATE_BUCKET=<verified backend bucket>
RETCON_TFSTATE_PREFIX=<isolated state prefix>
RETCON_PORTAL_PREFIX=<unique resource prefix up to 15 characters>
RETCON_PORTAL_DATABASE=<dedicated database>
RETCON_INVOKER_EMAIL=<operator email>
PORTAL_SEED_INVOKERS=user:<authorized seed operator email>
```

Keep `<prefix>-db-<database>` within 30 characters to avoid truncating the service account ID. Only the dev commands read this designation. Before running `portal-deploy.sh` or `portal-teardown.sh` directly, explicitly export the verified original inputs, including any state path overrides. Do not rely on defaults.

**First deployment only:** Choose unused targets per [isolated portal stacks](../demo/infra/README.md#isolated-portal-stacks). Supply five immutable [image digests](../demo/infra/README.md#container-images) and preview with `./demo/infra/portal-dev.sh update --plan-only`. Review the plan, clear preview-only overrides and run `./demo/infra/portal-dev.sh update --full --reserve-ownership` once. This runs the [full deployment](../demo/infra/README.md#full-deployment-sequence), including bootstrap and seed. Missing or conflicting evidence for an existing target is a stop, not permission to re-reserve.

### Full rollout or reset

For changed deployment settings, catalog or interrupted operations, inspect `./demo/infra/portal-dev.sh update --plan-only`. Verify the target and review the changes before explicitly running `./demo/infra/portal-dev.sh update --full`. A full rollout rebuilds all five images. Never force through an incremental refusal.

`schema_reset_required` means the schema inputs changed but the database still exists. Bootstrap verifies ownership on existing databases; it does not apply changed DDL. Reset the designated stack rather than bypassing the check. For seed changes verify the actual data, not only the version marker.

Only this designated stack, its data and dedicated database may be replaced without another approval. Follow [teardown](../demo/infra/README.md#pause-resume--teardown) with the original inputs, including ownership checks, plan review, confirmation, cleanup verification and release before a fresh reservation. Do not touch the shared build root, state bucket, instance, default targets or unrelated resources. Restore seed data, intake, queue and schedules; communicate changed URLs privately.

## Disposable stacks

Use a disposable stack only when neither the development stack nor a local check can show the behavior. The mechanics are in [Isolated stacks](../infra/README.md#isolated-stacks) and [Ownership records and cleanup](../infra/README.md#ownership-records-and-cleanup), with the portal's additions in [Isolated portal stacks](../demo/infra/README.md#isolated-portal-stacks). These rules apply on top:

- Use only resources created for this run, in the verified project. A name, state prefix or local file alone does not prove a database belongs to the run.
- Keep a private inventory of reserved names, verified absences and actual creations, including partial failures.
- Do not change shared build resources, bucket settings or the IAP service identity. Do not use the default targets or the default root manifest for verification, and never run the global teardown.
- Exercise the changed path with the intended caller. For multi-database changes, check that coordinator requests stay within the selected database. Do not broaden IAM for verification.
- Do not suppress the teardown confirmation, delete Terraform state to pass a reservation check, or use `--skip-bootstrap` to adopt a database the run did not create.
- Clean up even on failure. Drop only databases whose creation you independently confirmed, release the ownership record only after verified cleanup, and report any leftovers.
- Do not provision another persistent stack.
