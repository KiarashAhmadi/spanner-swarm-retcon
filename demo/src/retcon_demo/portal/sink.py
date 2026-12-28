"""Sandbox HTTP sink for Retcon escrow refund and compensation dispatches (M10, I9).

Holds ZERO Spanner IAM and ZERO Spanner/retcon imports. Validates the Retcon
dispatcher OIDC caller when ``PORTAL_AUTH_MODE=cloud-run`` and forwards
idempotent receipt records to the portal controller ``/internal/receipts``.
"""

from __future__ import annotations

import contextlib
import json
import logging
from collections.abc import AsyncIterator, Callable
from typing import Any

import httpx
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from retcon_demo.portal.auth import (
    AUTH_MODE_CLOUD_RUN,
    ForbiddenCallerError,
    UnauthenticatedError,
    verify_caller,
)
from retcon_demo.portal.config import SinkConfig

logger = logging.getLogger("retcon_demo.portal.sink")


def _default_id_token_fetcher(audience: str) -> str:
    from google.auth.transport.requests import Request as GoogleAuthRequest
    from google.oauth2 import id_token

    return str(id_token.fetch_id_token(GoogleAuthRequest(), audience))


def create_sink_app(
    config: SinkConfig,
    *,
    http_client: httpx.AsyncClient | None = None,
    token_fetcher: Callable[[str], str] | None = None,
) -> Starlette:
    """Create the Starlette ASGI app for ``retcon-portal-sink``."""
    owns_client = http_client is None
    client = http_client or httpx.AsyncClient(timeout=15.0)
    fetch_token = token_fetcher or _default_id_token_fetcher

    @contextlib.asynccontextmanager
    async def lifespan(_app: Starlette) -> AsyncIterator[None]:
        try:
            yield
        finally:
            if owns_client:
                await client.aclose()

    async def health(_request: Request) -> JSONResponse:
        return JSONResponse({"status": "ok"})

    async def _handle_dispatch(request: Request, kind: str) -> JSONResponse:
        try:
            verify_caller(
                request.headers,
                auth_mode=config.auth_mode,
                allowed_emails=config.allowed_dispatcher_sas,
            )
        except UnauthenticatedError as exc:
            return JSONResponse({"error": str(exc)}, status_code=401)
        except ForbiddenCallerError as exc:
            return JSONResponse({"error": str(exc)}, status_code=403)

        raw_body = await request.body()
        try:
            payload: Any = json.loads(raw_body.decode("utf-8")) if raw_body else {}
        except (UnicodeDecodeError, json.JSONDecodeError):
            return JSONResponse({"error": "Invalid JSON body"}, status_code=400)

        if not isinstance(payload, dict):
            return JSONResponse({"error": "JSON body must be an object"}, status_code=400)

        idempotency_key = (
            request.headers.get("Idempotency-Key") or str(payload.get("action_id") or "")
        ).strip()
        if not idempotency_key:
            return JSONResponse({"error": "Missing Idempotency-Key header"}, status_code=400)

        action_id = str(payload.get("action_id") or idempotency_key.split(":", 1)[0]).strip()
        action_type = str(payload.get("action_type") or "").strip()

        forward_headers = {"Content-Type": "application/json"}
        if config.auth_mode == AUTH_MODE_CLOUD_RUN:
            try:
                token = fetch_token(config.controller_url)
            except Exception:
                logger.exception("Failed to mint OIDC token for controller")
                return JSONResponse({"error": "Failed to authenticate upstream"}, status_code=502)
            forward_headers["Authorization"] = f"Bearer {token}"

        record_body = {
            "idempotency_key": idempotency_key,
            "action_id": action_id,
            "kind": kind,
            "action_type": action_type,
            "payload": payload,
        }
        url = f"{config.controller_url}/internal/receipts"
        try:
            resp = await client.post(url, json=record_body, headers=forward_headers)
        except httpx.HTTPError:
            logger.exception("Failed forwarding sandbox receipt to controller")
            return JSONResponse({"error": "Upstream controller unavailable"}, status_code=502)

        if resp.status_code >= 400:
            logger.error(
                "Controller rejected sandbox receipt (status=%s, kind=%s, action_id=%s)",
                resp.status_code,
                kind,
                action_id,
            )
            return JSONResponse(
                {"error": f"Controller rejected receipt (status {resp.status_code})"},
                status_code=502 if resp.status_code >= 500 else resp.status_code,
            )

        receipt = resp.json() if resp.content else {}
        return JSONResponse(
            {
                "status": "recorded",
                "idempotency_key": idempotency_key,
                "kind": kind,
                "receipt": receipt,
            }
        )

    async def refunds(request: Request) -> JSONResponse:
        return await _handle_dispatch(request, "refund")

    async def compensations(request: Request) -> JSONResponse:
        return await _handle_dispatch(request, "compensation")

    return Starlette(
        routes=[
            Route("/health", health, methods=["GET"]),
            Route("/refunds", refunds, methods=["POST"]),
            Route("/compensations", compensations, methods=["POST"]),
        ],
        lifespan=lifespan,
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    config = SinkConfig.from_env()
    app = create_sink_app(config)
    uvicorn.run(app, host=config.host, port=config.port)


if __name__ == "__main__":
    main()
