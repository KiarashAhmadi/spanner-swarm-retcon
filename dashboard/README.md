# Retcon Dashboard

Standalone operator dashboard for Retcon: a Go HTTP server/reverse proxy in `dashboard/` that serves the built React/Vite SPA from `dashboard/web/dist` and proxies authenticated `/api/*` requests to the Retcon recovery coordinator.

## Operator workflow

1. **Select the database.** A registered `?db=<id>` takes precedence over a saved choice, then the registry default. Confirm the selector before changing anything. Use the logical registry ID, not necessarily the Spanner database name.
2. **See what needs you.** **Overview** lists open incidents, each with its next action. The **Incidents** tab shows how many are waiting for a person.
3. **Investigate.** Find the suspect turn in **Steps**, follow its connections in **Lineage**, and open a row in **Tables** to see who changed it and what changed. **Alerts** lists guard breaches, and its **Policies** tab shows how each table is repaired (default `MVCC_RESTORE`). Configure rules and policies with [retcon apply](../controlplane/README.md), not in the dashboard.
4. **Preview and contain.** Choose **Flag a bad step** and pick the step by agent, run or ID, or choose **Flag this step** on the step itself. The dialog shows every step, row and handoff that depended on it. Previewing changes nothing. To go ahead, say what went wrong and choose **Contain**. Containment quarantines the affected steps and rows and cancels waiting handoffs; it does not yet repair the rows. **Contain without preview** is offered while a preview is loading or has failed.
5. **Repair and review.** The incident page always shows the next action. Choose **Repair affected rows**. Rows that Retcon cannot decide safely appear under **Rows to review**, where each choice says what it does to that row. **Keep current values** leaves the row as it is. **Restore original values** writes back the values from before the mistake. When the row did not exist before the mistake, that choice is **Delete this row** instead. **Apply table policy** appears for reversal and delta policies. A choice the [review rules](../docs/contracts.md#resolution-and-review) reject is disabled and says why: for example, `APPEND_REVERSAL` and `READ_ONLY_TRACKED` tables cannot be restored.
6. **Replay only if needed.** After the incident is resolved, **Replay valid requests** runs [healing replay](../docs/contracts.md#healing-replay): it requeues eligible incoming handoffs from outside the incident. The flagged step's own input is excluded by default. Applications remain responsible for external effects.

The dashboard shows plain-language names for the coordinator's values. Hover over a label to see the value used by the API, such as `REVIEW` for **Needs review**. IDs and exact timestamps are under **Technical details**.

## Architecture

- **No direct Spanner access**: the dashboard only talks to the coordinator over HTTP using a dedicated least-privilege service account (`roles/run.invoker` on the coordinator).
- **No `go:embed`**: static assets are served from `RETCON_STATIC_DIR` so the Go module builds and tests independently of `dashboard/web/dist`.
- **Fail-closed IAP authentication**: in production (behind Cloud Run `--iap`), every `/api/*` request must present a valid `X-Goog-IAP-JWT-Assertion` ES256 JWT signed by Google IAP (`https://www.gstatic.com/iap/verify/public_key-jwk`) with `iss = https://cloud.google.com/iap`, matching `RETCON_IAP_AUDIENCE`, and a non-empty `email` claim.
- **Server-side identity stamping**: the proxy never trusts browser-supplied actor fields. On both unprefixed (`/api/...`) and database-prefixed (`/api/db/{db}/...`) routes, it overwrites `flagged_by` on `POST .../incidents` and `resolved_by` on `POST .../incidents/{id}/reviews` with the verified operator email (removing any case-folding duplicate keys), preserving unknown JSON fields.
- **Machine-to-machine trigger restriction**: `/v1/triggers` is strictly machine-to-machine (for `guard` and external detectors). The dashboard proxy refuses every request whose rewritten upstream path targets `/v1/triggers` or `/v1/db/{db}/triggers` (including trailing-slash, double-slash, percent-encoded, and mixed-case variants, for any HTTP method) with HTTP `403` and a JSON error without contacting the coordinator.
- **Multi-database & governance UI (`dashboard/web/`)**: includes a shell database selector persisted in URL/localStorage (`GET /api/databases`, prefixing requests to `/api/db/{db}/...`) and a read-only **Alerts & policies** view.
- **Credential isolation**: incoming `Authorization`, `X-Serverless-Authorization`, `Proxy-Authorization`, `Cookie`, and all `X-Goog-*` headers are stripped (case-insensitively) before proxying so Cloud Run's signature-stripped IAP `X-Serverless-Authorization` header and caller credentials are never forwarded to the coordinator. When OIDC mode is enabled, the proxy attaches an auto-refreshed Google OIDC ID token with `aud = RETCON_COORDINATOR_URL` (and also deletes `X-Serverless-Authorization` on the outbound request).

## Routes

| Route | Behavior |
| --- | --- |
| `GET /health` | Returns `200 {"status":"ok"}` for Cloud Run startup/liveness probes (bypasses IAP JWT check). |
| `GET /api/me` | Returns `200 {"email":"<verified>","auth_mode":"iap"\|"dev"}` (`401` if unauthenticated). |
| `GET /api/health` | Proxies to coordinator `GET /health`. |
| `GET /api/databases` | Proxies to coordinator `GET /v1/databases`. |
| `POST /api/incidents`, `POST /api/db/{db}/incidents` | Stamps `flagged_by` with verified email and proxies to coordinator `POST /v1[/db/{db}]/incidents`. |
| `POST /api/incidents/{id}/reviews`, `POST /api/db/{db}/incidents/{id}/reviews` | Stamps `resolved_by` with verified email and proxies to coordinator `POST /v1[/db/{db}]/incidents/{id}/reviews`. |
| `/api/triggers`, `/api/db/{db}/triggers` (any method) | Refused with `403 Forbidden` JSON error without contacting the coordinator (machine-to-machine only). |
| `/api/*`, `/api/db/{db}/*` | Proxies all other routes to coordinator `/v1/*` and `/v1/db/{db}/*` preserving method, query string, `Content-Type`, body (up to 2 MiB), streaming, and status code. |
| `/*` (`GET`/`HEAD`) | Serves static files from `RETCON_STATIC_DIR` (`immutable` cache for `/assets/*`, `no-cache` for `index.html`) with SPA fallback to `index.html`. |

All responses include `X-Content-Type-Options: nosniff`, `Referrer-Policy: strict-origin-when-cross-origin`, and `X-Frame-Options: DENY`.

## Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `PORT` | `8081` | Listening TCP port (Cloud Run sets `8080`). |
| `RETCON_COORDINATOR_URL` | *(required)* | Base coordinator URL (trailing slashes are trimmed). |
| `RETCON_STATIC_DIR` | `./web/dist` if present, else `/srv/web` | Directory containing built SPA assets (`index.html`, `assets/`). |
| `RETCON_IAP_AUDIENCE` | *(empty)* | Expected Cloud IAP JWT `aud` claim. Enables IAP verification when set. |
| `RETCON_IAP_DISABLED` | `false` | Set to `true` (with `RETCON_IAP_AUDIENCE` empty) only for local dev. Startup fails fast if neither `RETCON_IAP_AUDIENCE` nor `RETCON_IAP_DISABLED=true` is set. |
| `RETCON_DEV_USER` | `dev@localhost` | Operator email used when `RETCON_IAP_DISABLED=true`. |
| `RETCON_COORDINATOR_AUTH` | `auto` | Outbound coordinator auth: `auto`, `oidc`, or `none`. `auto` chooses `oidc` when `K_SERVICE` is non-empty or `RETCON_COORDINATOR_URL` uses `https://`, otherwise `none`. |

## Local Development

Run these operator components in separate terminals from the repository root. Use Application Default Credentials and a test database that already has Retcon attached. Do not expose these local ports: IAP-disabled mode does not authenticate callers, and recovery operations change real data.

1. **Coordinator** (on `:8080`):
   ```bash
   cd controlplane
   RETCON_SPANNER_PROJECT=... RETCON_SPANNER_INSTANCE=... RETCON_DATABASE=... \
     go run ./cmd/coordinator
   ```

2. **Dashboard proxy** (on `:8081`, IAP disabled locally):
   ```bash
   cd dashboard
   RETCON_COORDINATOR_URL=http://localhost:8080 \
   RETCON_IAP_DISABLED=true \
   RETCON_DEV_USER=you@example.com \
     go run .
   ```

3. **Vite dev server** (proxies `/api` to `http://localhost:8081`):
   ```bash
   cd dashboard/web
   npm ci
   npm run dev
   ```

Open `http://localhost:5173` for Vite. To serve a production frontend build directly from the Go proxy instead, run `npm run build` in `dashboard/web` before starting the proxy, then open `http://localhost:8081`.

## Tests

`(cd dashboard && go test .)` from the repository root checks the Go proxy offline: IAP assertion validation, header stripping, actor stamping and the trigger refusals. No frontend install is needed. The React app has no automated tests.

This binary serves only the operator application. The [Cloud Support Portal](../docs/demo-portal.md#desk-proxy) has its own proxy, dependencies, tests and UI, so a change to one does not update the other. Maintainers follow a [checklist for auth and proxy fixes](../docs/maintaining.md#auth-and-proxy-fixes).

## Container Build

`Dockerfile` performs a multi-stage build (Node 24 builds `web/dist`, Go 1.27 builds a static binary, final image is `gcr.io/distroless/static-debian12:nonroot`). Build and push images in Google Cloud Build (no local Docker) via [the platform command](../infra/build-images.sh) for `dashboard/cloudbuild.yaml` with `_IMAGE` and `_IMAGE_LATEST` substitutions and `CLOUD_LOGGING_ONLY` logging, publishing immutable `@sha256:...` digests to Artifact Registry:

```bash
./infra/build-images.sh --images dashboard
```

This repository-root command builds the operator image only. Follow the [infrastructure guide](../infra/README.md) to deploy and verify its pinned digest on Cloud Run.
