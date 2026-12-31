# M14 — Make the demo a one-way consumer of Retcon

**Complete (M14.1–M14.6).** See [verification evidence](#verification-evidence) and [D42](../docs/decisions.md). [MI.8](maintenance-iteration.md#deployment-separation-after-m13) separated deployment ownership. [D41](../docs/decisions.md) still kept the support UI and proxy in the dashboard, portal rules in shared tooling, and workload identities in runtime fixtures. M14 removes that remaining knowledge from Retcon, including its tests.

**Acceptance test:** In a clean checkout that has never contained `demo/`, install dependencies, build and test Retcon, validate its Terraform, stage its three images and preview a standalone deployment. Then verify the platform live from that checkout. A separate full checkout must still pass all repository gates and run the demo and portal. Removing files from a developer's working tree is not a test strategy.

## Owner decisions

- **Direction:** `demo → Retcon`, never the reverse. The demo may use public MCP tools, Retcon images, schema, Terraform modules and generic helpers. Platform code, tests, fixtures, manifests and tooling must neither reference nor discover the demo. Only repository-wide commands and documentation may describe both sides.
- **Separate applications:** Give the portal its own copies of the Go auth/proxy helpers and React components it needs. No shared dashboard packages, cross-app imports, symlinks or combined typecheck. Each application owns security fixes and regression tests.
- **Separate clients:** Give core end-to-end tests a small test-only MCP HTTP client. Leave the demo client independent. No new SDK, public engine exports or second implementation of tracked writes (D38).
- **Separate deployment rules:** The demo owns both portal images and their rollout logic. It may call generic Retcon helpers with explicit inputs. Retcon must not load a demo plugin, probe for the directory or special-case a workload name.
- **Checks:** Keep `make check`, `make check-integration` and `make check-terraform` mandatory for the full repository when applicable. Add explicit platform and demo checks; never silently skip a missing suite. Isolated live verification of both sides is required for M14 completion. Paid Gemini cases remain opt-in.

## Implementation order

Every task owns its checkbox in this file, affected guides and contract sections, and any changed [invariant test references](../docs/invariants.md). Follow [AGENTS.md](../AGENTS.md) at each commit. Update callers, tests and commands together; keep full gates working between tasks. Do not add compatibility shims (D39), change recovery semantics or weaken checks. Preserve historical milestones and decision records.

- [x] **M14.1 Give platform tests independent clients and fixtures**
  - **Needs:** M13.6 and MI.8.
  - **Files:** `e2e/` (package metadata, harness, schemas and tests), `demo/pyproject.toml`, `demo/tests/`, `repo_checks/` (repository-only checks and tests, including Markdown validation), `Makefile`, `docs/decisions.md`, `docs/contracts.md` §§13–16.
  - **Scope:** Record the owner decisions above as the M14 target, distinguishing planned changes from shipped behavior. Replace core imports of `retcon_demo.portal.mcp_client` with a test-only client for the public Streamable HTTP tools used by the tests. Cover local and authenticated calls, structured errors, concurrency and shutdown. Give core manifest helpers explicit inputs and neutral fixtures. Replace the M11/M12 recovery suites' workload DDL with platform-owned equivalents, preserving inline, sidecar and recovery cases. Keep race, brownfield, MCP and multi-DB tests on the platform side.
  - **Scope split:** Move workload-only tests, data and defaults (M5 acceptance, multi-run isolation, workload smoke, portal, named-query and manifest cases) under `demo/`. Split mixed tests rather than dropping assertions. Move cross-tree checks such as repository Markdown validation to repository-wide commands; keep the D38 import checks effective on both sides. Move portal build/wrapper cases with their owners in M14.2. Remove the `retcon-demo` dependency and any implicit reliance on its transitive packages.
  - **Done when:** A fresh core environment installs and collects tests without the demo package or its source on the import path. Core integration runs on real temporary Spanner databases without demo files. Both serialization orders, quarantine, recovery and caller isolation still have named tests. The full checkout runs every relocated case under its original offline, integration, deployed or paid classification.

- [x] **M14.2 Move portal build and rollout rules to the demo**
  - **Needs:** M14.1.
  - **Files:** `infra/build-images.sh`, `infra/deploy-common.sh`, `infra/deploy_inputs.py`, `infra/deploy_plan.py`, `infra/deploy.sh`, `demo/infra/`, `e2e/tests/test_deploy*.py`, `demo/tests/`, `Makefile`.
  - **Scope:** Keep the platform's image set to `controlplane`, `dashboard` and `mcp`. Move portal image selection and commands, build contexts, fingerprint inputs, bootstrap/seed and manifest lists, target mapping, operational outputs and rollout decisions to `demo/infra/`. Move the portal-specific build flags there, not to forwarding wrappers. Let demo code compose the platform images with its own two images using explicit, validated helper inputs. Move portal-specific deployment tests and fixtures to the demo. Keep the demo's direct use of the reusable Terraform module; do not require a running platform stack or its state.
  - **Done when:** Offline tests cover exact staged files, path and symlink rejection, caller-relative paths, failed builds preventing apply, immutable digests, verified reuse, preview and incremental updates. Runtime inputs never walk or hash the demo. Demo-side tests show a portal-only edit invalidates only the appropriate portal work, and a relevant generic helper change invalidates both. Preserve backend prefixes, resource addresses, outputs, catalog refresh and intake ordering.

- [x] **M14.3 Separate the portal proxy and frontend**
  - **Needs:** M14.2.
  - **Files:** `dashboard/`, `demo/` (new portal web application, Go module, Node project, image definitions and tests), `.gitignore` (portal dependencies and build outputs), `demo/infra/`, `infra/deploy_inputs.py`, `e2e/tests/`, `Makefile`, `docs/design.md`, `docs/contracts.md` §15.
  - **Scope:** Move the support proxy, routes, role configuration, SPA, tests and Cloud Build inputs into the demo. Copy only the auth, transport and UI dependencies it uses, including transitive styles/assets. Remove the mode switch, controller settings, portal routes, support build scripts and dual-tree staging logic from the operator app. Update the portal deployment and backend staging allowlist so the new web project is never shipped in the Python image. Document how maintainers check both copies when fixing auth or proxy issues.
  - **Done when:** Both apps build and test independently with their own dependency manifests and typechecks. A broken portal source file cannot break the operator build. The operator binary has no desk handler or support mode. Test IAP validation, OIDC audience, identity/header handling and access denial separately; retain operator trigger restrictions, portal role/CSRF/route checks, quarantine placeholders and database-specific operator links. Each web image contains only its own app.

- [x] **M14.4 Separate smoke identities and protect stack ownership**
  - **Needs:** M14.3.
  - **Files:** `controlplane/internal/registry/registry_test.go` (neutral database ID), `infra/terraform/live/runtime/`, `infra/{deploy,deploy-common,teardown}.sh`, `infra/deploy_plan.py`, `e2e/`, `demo/infra/`, `demo/tests/`, `Makefile`, `docs/contracts.md` §16.3.
  - **Scope:** Replace workload-specific smoke setup with generic two-database fixtures and a standalone tracked-turn and recovery smoke test. Move the workload identity, agent bindings and configuration for the existing deployed swarm smoke to demo-owned fixtures. Preserve the distinct DB-B endpoint, DB-scoped server identities, Spanner-less callers, unbound negative tests and single-endpoint default. Remove workload-specific names from core test data and runtime configuration.
  - **Deployed swarm:** Add a required demo-side smoke test using the existing `ScriptedLLMClient` for model decisions only. Use real authenticated Cloud Run services and real Spanner, retaining the scenario's containment timing, healthy traffic, handoff cancellation, undo, merge and human review assertions. Assert scripted mode and no Gemini calls. Preserve the existing real-Gemini smoke as a distinct opt-in test with its real-model assertions intact; never fall back to scripted mode on failure.
  - **Safety:** Replace hardcoded portal state/database exclusions with fail-closed ownership checks for isolated deploy and teardown. Check resolved targets, including manifests, before mutation. An empty optional denylist is not equivalent protection. Exercise the actual protected portal names from demo-side tests and arbitrary foreign targets from platform tests.
  - **Done when:** Generic deployed tests need no workload schema, query, principal or agent ID. Demo smoke still has narrowly scoped identities. Negative tests refuse shared, foreign, conflicting or ambiguous targets before apply or database deletion. Preview stays read-only (I12); no IAM widening or loss of I13 coverage.

- [x] **M14.5 Enforce independent platform checks**
  - **Needs:** M14.4.
  - **Files:** `Makefile`, `repo_checks/` (repository-only verification commands and tests), `e2e/tests/`, `demo/tests/`, `AGENTS.md`, `README.md`, `e2e/README.md`, `demo/README.md`, `infra/README.md`, `demo/infra/README.md`, `docs/contracts.md` §13.
  - **Scope:** Expose `make check-platform`, `make check-integration-platform` and `make check-terraform-platform` plus corresponding demo targets. Keep `make check-demo` reserved for the paid acceptance suite. Compose both sides and repository-only checks in the existing full gates. Preserve serial integration phases, individual shell checks, Go analysis, Python lint/tests, independent frontend builds and all Terraform roots. Keep the full Markdown/link checks outside platform-only collection.
  - **Done when:** Add an offline repository command to `make check` that uses a disposable clean source tree without `demo/`, installed demo packages, inherited import paths or prior build outputs. Exercise platform dependency resolution, builds, test collection and offline tests, image selection/staging and a command-recorded deployment preview without recursively invoking full gates. Test that forbidden reverse imports, paths and workload-specific build rules fail, even when gated off. Full gates must fail if either required tree is missing. Document the real integration, Terraform and live checks separately; never provision cloud resources in offline checks.

- [x] **M14.6 Verify both deployments and publish the evidence**
  - **Needs:** M14.5.
  - **Files:** This milestone, `tasks/README.md`, `AGENTS.md`, root and component READMEs, `docs/{design,contracts,invariants,decisions}.md`.
  - **Platform checkout:** With `demo/` absent, run all three platform gates, build the three images in Cloud Build, preview and deploy an isolated runtime, and run generic deployed smoke tests, including multi-DB isolation, recovery, guard and caller checks. Confirm a clean repeat preview and incremental no-op.
  - **Full checkout:** Run `make check`, `make check-terraform` and `make check-integration`. Run the scripted swarm smoke against the live deployment using demo-owned fixtures and run the portal's non-Gemini live checks. Check operator and portal routing, pause/resume and stack isolation. Run the Gemini benchmark, real-Gemini deployed swarm smoke and paid portal slice only on explicit opt-in; report skips, never count them as passes.
  - **Done when:** Follow the [cloud safeguards](../AGENTS.md): verify the configured Retcon project first, use isolated run-owned state, prefixes, databases and root-scoped Terraform data directories, review plans, and verify live Cloud Run revisions pinned to immutable digests. No local Docker or changes to existing stacks or shared build resources. Clean up run-owned resources even on failure. Record sanitized results, skipped cases and cleanup here. Leave this task open on any required verification blocker. Update current guides and backlog status only after verification.

## Verification evidence

**Verified (2026-12-30 to 2026-12-31):** Retcon deployed from a checkout that never contained the demo. The full checkout deployed the swarm and portal independently. All three ran in the verified project using a temporary 200-PU Spanner Enterprise instance, isolated state prefixes in a temporary GCS bucket, and a disposable build root. Cloud Build produced the images; no local Docker, production cutover or shared build changes.

### Revisions and gates

- **Frozen live candidate `90a6e20`.** During the first attempt on `d7ceee5`, Terraform 1.10.5 initialized a new GCS prefix during `--plan-only` with a single 181-byte, version-4 `default.tfstate` (serial 1, no resources or outputs). A repeat preview left it unchanged. The first reservation refused it before creating services. The fix accepts only an empty prefix or a validated initial stub, still rejecting locks, extra objects, later serials and unreadable or populated state.
- **Teardown fix `a968ebe`.** Destroy previews stopped before mutation because the Google provider (`hashicorp/google` 8.12.0) stored `projects/<project>/iap_web/cloud_run-<region>/services/<service>` in the plan's `before` values. The ownership check now recognizes this canonical IAP path while checking the project, region and resource prefix. Image inputs, Terraform, schema and runtime applications were unchanged from `90a6e20`.

Both full checkouts passed the following gates. Deployment tests are a subset of the offline checks, not additional coverage counts.

| Gate | Live candidate `90a6e20` | Teardown fix `a968ebe` |
| :--- | :--- | :--- |
| `make check` | Go and shell passed; MCP 147, e2e 82, demo 102, operator web 19, portal web 13, repository 7 | Go and shell passed; MCP 147, e2e 83, demo 103, operator web 19, portal web 13, repository 7 |
| Disposable platform proof in `make check` | 319 files; MCP 172 and e2e 94 collected | 320 files; MCP 172 and e2e 95 collected |
| `make check-deploy` (platform / demo) | 68 / 59 passed | 69 / 60 passed |
| `make check-terraform` (isolated per-root `TF_DATA_DIR`) | 8/8 valid | 8/8 valid |
| `make check-integration` (platform → swarm → portal) | 946 + 53 + 64 s | 936 + 48 + 81 s |

Both serial integration runs passed 17 Go packages, 25 MCP, 6 e2e, 2 swarm and 8 portal tests with no leftover harness databases. Separately, the **platform-only checkout** at `90a6e20` contained 319 SHA-256-verified files and no importable demo package. `make check-platform`, `make check-terraform-platform` (6/6) and `make check-integration-platform` (1,080 s; Go, 25 MCP and 6 e2e tests) passed with no leftover databases.

### Live results

All serving revisions and guard jobs matched their pinned SHA-256 image digests. Verified revisions served 100% of traffic. The runtime and portal both accepted the initial empty state during `--reserve-ownership`. Both repeat previews were clean; both incremental runs submitted zero builds, applied nothing and left revisions unchanged.

| Isolated stack | Initial plan (add / change / destroy) | Evidence |
| :--- | :--- | :--- |
| Standalone runtime | 49 / 0 / 0 | `make smoke-deployed`: 6/6 passed in 72.75 s, including recovery, guard and caller isolation. Four services and two guard jobs matched three images. Dashboard IAP enabled; no workload identity or output; smoke callers had no Spanner IAM. |
| Swarm | 33 / 0 / 0 | Three services and one guard job reused the runtime images. `make smoke-demo-scripted`: 1/1 passed in 28.64 s with zero Gemini calls. Containment took **457.8 ms over two sweeps** (limit 1,000 ms). Healthy traffic, cancellation, undo, merge and review checks passed. The caller had no Spanner IAM. |
| Support portal | 55 / 0 / 0 | Six services and one guard job matched five images. IAP enabled on both web apps. `make smoke-support-portal`: 2 passed, 1 skipped in 4.10 s. Verified unauthenticated rejection, web identity denial on internal routes and authorized idempotent seed. |

**Pause and isolation.** The saved pause plan (0 / 4 / 0) disabled intake and paused the queue and three schedules. Resume restored intake, the running queue and enabled schedules. The MCP catalog revision and controller IAM stayed unchanged. Standalone revisions, digests, service accounts, schedulers and GCS state generation and MD5 remained unchanged throughout portal operations.

**Routing.** Unauthenticated `GET /api/me` returned 302 to Google sign-in on all three UI endpoints. `RETCON_APP_MODE` was absent. The portal web service was configured to link only to its companion dashboard and database. The runtime coordinator listed only A/B and the companion listed only its own database. Each served its own overviews and rejected cross-stack reads with 404. The runtime had no desk API. Read-only portal desk requests returned four resolved cases, none quarantined, and zero runs; the controller returned 404 for `/v1/databases`.

**Not counted as passes.** `make check-demo` was not run. `make smoke-demo-gemini` and the paid portal Gemini case each skipped once. Direct scheduler impersonation was denied, so that branch of `test_m13_3_deployed_i1_i8_i13_internal_reconcile_and_seed_auth` was omitted without widening IAM. Triggering the configured Cloud Scheduler job verified authorized `POST /internal/reconcile` separately (HTTP 200). The owner waived interactive browser verification; routing evidence came from automated smoke, API and service configuration checks.

### Reviewed teardown

With `a968ebe` and a fresh platform-only copy for the runtime, both pre-destroy deployment previews reported no changes. Reviewed saved plans removed **143 Terraform resources** (55 portal, 33 swarm, 49 runtime, 6 disposable build); all four states were empty. All four deployment databases were dropped, the portal database only after its `portal.Meta` owner check. Both ownership records were released. The temporary instance, state bucket and 80 local temporary entries were removed. The private environment and cached Terraform backend pointers were unchanged.

The final audit found zero Spanner instances, GCS buckets, Artifact Registry repositories, Cloud Run services or jobs, Scheduler jobs or Tasks queues, and zero run-owned service accounts, logging metrics or alert policies. The Google-managed IAP service identity initialized once during preflight was intentionally retained.
