"""Starlette worker HTTP runtime and ``WorkerRunner`` for Retcon M10 (Cloud Support Portal).

Entrypoint: ``retcon-portal-worker`` (``retcon_demo.portal.worker:main``).
Workers hold zero Cloud Spanner IAM and never import ``google.cloud.spanner`` or
the ``retcon`` SDK; every turn runs through ``retcon-mcp`` (I1–I3, I10–I13) and
every Gemini call is metered through the portal controller with zero scripted
fallback.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import logging
import os
import re
import socket
import sys
import uuid
from collections.abc import Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, Protocol, Self, runtime_checkable

import httpx
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from retcon_demo.llm import DEFAULT_EMBEDDING_MODEL, DEFAULT_GEMINI_MODEL
from retcon_demo.portal.agents import (
    ORDINARY_ROLES,
    BudgetExhaustedError,
    ClaimContext,
    MeteredGemini,
    MeteredLLMClient,
    ModelController,
    RateLimitError,
    run_role,
    truncate_text,
)
from retcon_demo.portal.mcp_client import (
    AUTH_MODE_CLOUD_RUN,
    AUTH_MODE_NONE,
    VALID_AUTH_MODES,
    MCPAuthError,
    MCPClient,
    MCPClientError,
    MCPHandoffConsumedError,
    MCPQuarantinedError,
    MCPUnknownTurnError,
    OIDCTokenProvider,
    StreamableHTTPMCPClient,
)
from retcon_demo.portal.vip_agents import VIP_ROLES, run_vip_role

_logger = logging.getLogger(__name__)
_BASE64URL_RE = re.compile(r"^[A-Za-z0-9_-]+$")


class CallerAuthError(PermissionError):
    """Raised when an incoming ``/tasks/execute`` request fails OIDC verification."""

    def __init__(self, message: str, *, status_code: int = 401) -> None:
        super().__init__(message)
        self.status_code = status_code


class ControllerClientError(RuntimeError):
    """Raised when the portal controller internal API returns an unexpected failure."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


def _parse_email_set(raw: str | None) -> frozenset[str]:
    if not raw:
        return frozenset()
    items = [part.strip().lower() for part in raw.split(",") if part.strip()]
    return frozenset(items)


def _default_worker_instance() -> str:
    revision = os.environ.get("K_REVISION", "").strip()
    host = socket.gethostname()
    prefix = revision or host or "worker"
    return f"{prefix}-{uuid.uuid4().hex[:8]}"[:128]


@dataclass(frozen=True)
class WorkerConfig:
    """Environment-driven configuration for ``retcon-portal-worker``."""

    controller_url: str
    mcp_url: str
    project: str
    auth_mode: str = AUTH_MODE_CLOUD_RUN
    allowed_tasks_sas: frozenset[str] = field(default_factory=frozenset)
    host: str = "0.0.0.0"
    port: int = 8080
    gemini_model: str = DEFAULT_GEMINI_MODEL
    gemini_location: str = "global"
    embedding_model: str = DEFAULT_EMBEDDING_MODEL
    embedding_location: str = "europe-west1"
    max_output_tokens: int = 512
    lease_seconds: float = 90.0
    http_timeout_seconds: float = 30.0
    worker_instance: str = field(default_factory=_default_worker_instance)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> WorkerConfig:
        src = env if env is not None else os.environ
        auth_mode = (src.get("PORTAL_AUTH_MODE") or AUTH_MODE_CLOUD_RUN).strip().lower()
        if auth_mode not in VALID_AUTH_MODES:
            allowed = ", ".join(sorted(VALID_AUTH_MODES))
            raise ValueError(
                f"Unsupported PORTAL_AUTH_MODE {auth_mode!r}; expected one of: {allowed}"
            )
        controller_url = (src.get("PORTAL_CONTROLLER_URL") or "").strip().rstrip("/")
        if not controller_url:
            raise ValueError("PORTAL_CONTROLLER_URL is required")
        mcp_url = (src.get("PORTAL_MCP_URL") or "").strip().rstrip("/")
        if not mcp_url:
            raise ValueError("PORTAL_MCP_URL is required")
        project = (
            src.get("GOOGLE_CLOUD_PROJECT") or src.get("RETCON_SPANNER_PROJECT") or ""
        ).strip()
        if not project:
            raise ValueError("GOOGLE_CLOUD_PROJECT (or RETCON_SPANNER_PROJECT) is required")

        allowed_tasks_sas = _parse_email_set(src.get("PORTAL_ALLOWED_TASKS_SA"))
        if auth_mode == AUTH_MODE_CLOUD_RUN and not allowed_tasks_sas:
            raise ValueError("PORTAL_ALLOWED_TASKS_SA is required when PORTAL_AUTH_MODE=cloud-run")

        return cls(
            controller_url=controller_url,
            mcp_url=mcp_url,
            project=project,
            auth_mode=auth_mode,
            allowed_tasks_sas=allowed_tasks_sas,
            host=(src.get("HOST") or "0.0.0.0").strip(),
            port=int(src.get("PORT") or "8080"),
            gemini_model=(
                src.get("PORTAL_GEMINI_MODEL")
                or src.get("RETCON_GEMINI_MODEL")
                or DEFAULT_GEMINI_MODEL
            ).strip(),
            gemini_location=(src.get("PORTAL_GEMINI_LOCATION") or "global").strip(),
            embedding_model=(src.get("PORTAL_EMBEDDING_MODEL") or DEFAULT_EMBEDDING_MODEL).strip(),
            embedding_location=(
                src.get("PORTAL_EMBEDDING_LOCATION")
                or src.get("RETCON_EMBEDDING_LOCATION")
                or src.get("RETCON_REGION")
                or "europe-west1"
            ).strip(),
            max_output_tokens=max(1, int(src.get("PORTAL_MAX_OUTPUT_TOKENS") or "512")),
            lease_seconds=max(5.0, float(src.get("PORTAL_LEASE_SECONDS") or "90")),
            http_timeout_seconds=max(1.0, float(src.get("PORTAL_HTTP_TIMEOUT_SECONDS") or "30")),
            worker_instance=(src.get("PORTAL_WORKER_INSTANCE") or _default_worker_instance()),
        )


def extract_cloud_run_principal(headers: Mapping[str, str] | None) -> str:
    """Extract the verified caller email from a Cloud Run-validated ID token JWT.

    Matches ``retcon_mcp.auth.extract_cloud_run_principal``: prefers
    ``X-Serverless-Authorization`` over ``Authorization`` without falling back on
    a malformed header, rejects unverified or missing ``email``, and never
    includes raw tokens in error messages.
    """
    if headers is None:
        raise CallerAuthError("Missing HTTP request headers", status_code=401)
    lowered = {k.lower(): v for k, v in headers.items()}
    if "x-serverless-authorization" in lowered:
        raw_auth = lowered["x-serverless-authorization"]
    elif "authorization" in lowered:
        raw_auth = lowered["authorization"]
    else:
        raise CallerAuthError("Missing Authorization header", status_code=401)

    if not isinstance(raw_auth, str):
        raise CallerAuthError("Invalid Authorization header", status_code=401)
    parts = raw_auth.strip().split()
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1]:
        raise CallerAuthError("Authorization header must use Bearer scheme", status_code=401)

    segments = parts[1].split(".")
    if len(segments) != 3 or any(not seg for seg in segments):
        raise CallerAuthError("Malformed ID token", status_code=401)
    payload_b64 = segments[1]
    if not _BASE64URL_RE.fullmatch(payload_b64):
        raise CallerAuthError("Invalid ID token encoding", status_code=401)

    padded = payload_b64 + "=" * (-len(payload_b64) % 4)
    try:
        claims = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
    except (binascii.Error, UnicodeError, ValueError, json.JSONDecodeError):
        raise CallerAuthError("Invalid ID token payload", status_code=401) from None

    if not isinstance(claims, dict):
        raise CallerAuthError("ID token payload must be a JSON object", status_code=401)
    if "email_verified" in claims and claims["email_verified"] is not True:
        raise CallerAuthError("Caller email is not verified", status_code=401)
    email = claims.get("email")
    if not isinstance(email, str) or not email.strip():
        raise CallerAuthError("ID token is missing email claim", status_code=401)
    return email.strip().lower()


def verify_tasks_caller(
    headers: Mapping[str, str] | None,
    *,
    auth_mode: str,
    allowed_emails: frozenset[str],
) -> str:
    """Verify the Cloud Tasks caller SA on ``POST /tasks/execute``."""
    if auth_mode == AUTH_MODE_NONE:
        return "local"
    email = extract_cloud_run_principal(headers)
    if email not in allowed_emails:
        raise CallerAuthError("Caller is not authorized to invoke worker tasks", status_code=403)
    return email


@runtime_checkable
class WorkerController(ModelController, Protocol):
    """Full controller internal API surface consumed by ``WorkerRunner``."""

    async def claim(self, work_id: str, worker_instance: str) -> dict[str, Any]: ...

    async def heartbeat(self, work_id: str, lease_token: str) -> dict[str, Any]: ...

    async def bind_turn(self, work_id: str, lease_token: str, turn_id: str) -> dict[str, Any]: ...

    async def assert_active(self, work_id: str, lease_token: str) -> dict[str, Any]: ...

    async def mark_committing(
        self,
        work_id: str,
        lease_token: str,
        turn_id: str,
    ) -> dict[str, Any]: ...

    async def finish(
        self,
        work_id: str,
        lease_token: str,
        *,
        step_id: str,
        outcome: str,
        meta: dict[str, Any],
    ) -> dict[str, Any]: ...

    async def fail(
        self,
        work_id: str,
        lease_token: str,
        *,
        error: str,
        retryable: bool,
        throttled: bool = False,
    ) -> dict[str, Any]: ...

    async def mark_quarantined(
        self,
        work_id: str,
        lease_token: str,
        *,
        reason: str,
    ) -> dict[str, Any]: ...


class ControllerClient:
    """Async HTTP client for the portal controller's ``/internal/work/*`` endpoints."""

    def __init__(
        self,
        base_url: str,
        *,
        auth_mode: str = AUTH_MODE_CLOUD_RUN,
        timeout: float = 30.0,
        audience: str | None = None,
        http_client: httpx.AsyncClient | None = None,
        token_provider: OIDCTokenProvider | None = None,
    ) -> None:
        cleaned = base_url.strip().rstrip("/")
        if not cleaned:
            raise ValueError("base_url must be a non-empty URL")
        self._base_url = cleaned
        self._audience = (audience or cleaned).rstrip("/")
        self._tokens = token_provider or OIDCTokenProvider(auth_mode=auth_mode)
        self._owns_client = http_client is None
        self._http = http_client or httpx.AsyncClient(timeout=timeout)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._owns_client:
            await self._http.aclose()

    async def _post(
        self,
        path: str,
        body: dict[str, Any],
        *,
        allow_429: bool = False,
    ) -> tuple[int, dict[str, Any]]:
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        try:
            token = await self._tokens.get_token(self._audience)
        except MCPAuthError as exc:
            raise ControllerClientError(exc.message, status_code=401) from exc
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"

        url = f"{self._base_url}{path}"
        try:
            resp = await self._http.post(url, headers=headers, json=body)
        except httpx.HTTPError as exc:
            raise ControllerClientError(
                f"Controller POST {path} transport error: {type(exc).__name__}"
            ) from exc

        if resp.status_code in (401, 403):
            self._tokens.invalidate(self._audience)
            raise ControllerClientError(
                f"Controller POST {path} rejected with HTTP {resp.status_code}",
                status_code=resp.status_code,
            )

        parsed: dict[str, Any] = {}
        try:
            raw = resp.json()
            if isinstance(raw, Mapping):
                parsed = dict(raw)
        except (json.JSONDecodeError, ValueError):
            parsed = {}

        if resp.status_code == 200 or (allow_429 and resp.status_code == 429):
            return resp.status_code, parsed
        raise ControllerClientError(
            f"Controller POST {path} failed with HTTP {resp.status_code}",
            status_code=resp.status_code,
        )

    async def claim(self, work_id: str, worker_instance: str) -> dict[str, Any]:
        status, data = await self._post(
            f"/internal/work/{work_id}/claim",
            {"worker_instance": worker_instance},
            allow_429=True,
        )
        if status == 429:
            return {
                "action": "retry_later",
                "reason": str(data.get("reason") or "slots_full"),
                "claim": None,
            }
        return data

    async def heartbeat(self, work_id: str, lease_token: str) -> dict[str, Any]:
        _, data = await self._post(
            f"/internal/work/{work_id}/heartbeat",
            {"lease_token": lease_token},
        )
        return data

    async def bind_turn(self, work_id: str, lease_token: str, turn_id: str) -> dict[str, Any]:
        _, data = await self._post(
            f"/internal/work/{work_id}/bind-turn",
            {"lease_token": lease_token, "turn_id": turn_id},
        )
        return data

    async def reserve_model_attempt(
        self,
        work_id: str,
        lease_token: str,
        kind: str,
    ) -> dict[str, Any]:
        _, data = await self._post(
            f"/internal/work/{work_id}/reserve-model",
            {"lease_token": lease_token, "kind": kind},
        )
        return data

    async def record_usage(
        self,
        work_id: str,
        lease_token: str,
        *,
        input_tokens: int,
        output_tokens: int,
        throttled: bool = False,
        failed: bool = False,
    ) -> dict[str, Any]:
        _, data = await self._post(
            f"/internal/work/{work_id}/record-usage",
            {
                "lease_token": lease_token,
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
                "throttled": throttled,
                "failed": failed,
            },
        )
        return data

    async def assert_active(self, work_id: str, lease_token: str) -> dict[str, Any]:
        _, data = await self._post(
            f"/internal/work/{work_id}/assert-active",
            {"lease_token": lease_token},
        )
        return data

    async def mark_committing(
        self,
        work_id: str,
        lease_token: str,
        turn_id: str,
    ) -> dict[str, Any]:
        _, data = await self._post(
            f"/internal/work/{work_id}/mark-committing",
            {"lease_token": lease_token, "turn_id": turn_id},
        )
        return data

    async def pause(self, work_id: str, lease_token: str, turn_id: str) -> dict[str, Any]:
        _, data = await self._post(
            f"/internal/work/{work_id}/pause",
            {"lease_token": lease_token, "turn_id": turn_id},
        )
        return data

    async def finish(
        self,
        work_id: str,
        lease_token: str,
        *,
        step_id: str,
        outcome: str,
        meta: dict[str, Any],
    ) -> dict[str, Any]:
        _, data = await self._post(
            f"/internal/work/{work_id}/finish",
            {
                "lease_token": lease_token,
                "step_id": step_id,
                "outcome": outcome,
                "meta": meta,
            },
        )
        return data

    async def fail(
        self,
        work_id: str,
        lease_token: str,
        *,
        error: str,
        retryable: bool,
        throttled: bool = False,
    ) -> dict[str, Any]:
        _, data = await self._post(
            f"/internal/work/{work_id}/fail",
            {
                "lease_token": lease_token,
                "error": truncate_text(error, 1024),
                "retryable": retryable,
                "throttled": throttled,
            },
        )
        return data

    async def mark_quarantined(
        self,
        work_id: str,
        lease_token: str,
        *,
        reason: str,
    ) -> dict[str, Any]:
        _, data = await self._post(
            f"/internal/work/{work_id}/quarantined",
            {"lease_token": lease_token, "reason": truncate_text(reason, 1024)},
        )
        return data


@dataclass(frozen=True)
class ExecutionResult:
    """HTTP response status and JSON payload returned for ``POST /tasks/execute``."""

    status_code: int
    body: dict[str, Any]


def _is_rate_limit(exc: BaseException) -> bool:
    return isinstance(exc, RateLimitError) or type(exc).__name__ == "RateLimitError"


class WorkerRunner:
    """Executes one claimed work item through MCP, metered Gemini, and controller lifecycle."""

    def __init__(
        self,
        *,
        controller: WorkerController,
        mcp: MCPClient,
        llm: MeteredLLMClient,
        worker_instance: str | None = None,
        lease_seconds: float = 90.0,
        max_output_tokens: int = 512,
        heartbeat_interval_seconds: float | None = None,
    ) -> None:
        self._controller = controller
        self._mcp = mcp
        self._llm = llm
        self._worker_instance = worker_instance or _default_worker_instance()
        self._max_output_tokens = max(1, int(max_output_tokens))
        if heartbeat_interval_seconds is not None:
            self._heartbeat_interval = max(0.05, float(heartbeat_interval_seconds))
        else:
            self._heartbeat_interval = max(1.0, float(lease_seconds) / 3.0)

    async def _heartbeat_loop(
        self,
        work_id: str,
        lease_token: str,
        stop_event: asyncio.Event,
    ) -> None:
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self._heartbeat_interval)
                return
            except TimeoutError:
                pass
            try:
                res = await self._controller.heartbeat(work_id, lease_token)
                if not res.get("ok", True):
                    _logger.warning("Heartbeat rejected for work_id=%s", work_id)
                    return
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                _logger.warning("Heartbeat failed for work_id=%s: %s", work_id, type(exc).__name__)

    async def _safe_abort(self, turn_id: str) -> None:
        try:
            await self._mcp.abort_turn(turn_id)
        except MCPUnknownTurnError:
            pass
        except Exception as exc:  # noqa: BLE001
            _logger.warning("abort_turn failed for turn_id=%s: %s", turn_id, type(exc).__name__)

    async def _safe_fail(
        self,
        claim: ClaimContext,
        *,
        error: str,
        retryable: bool,
        throttled: bool = False,
    ) -> None:
        try:
            await self._controller.fail(
                claim.work_id,
                claim.lease_token,
                error=truncate_text(error, 1024),
                retryable=retryable,
                throttled=throttled,
            )
        except Exception as exc:  # noqa: BLE001
            _logger.warning(
                "fail() call failed for work_id=%s: %s", claim.work_id, type(exc).__name__
            )

    async def _safe_mark_quarantined(self, claim: ClaimContext, reason: str) -> None:
        try:
            await self._controller.mark_quarantined(
                claim.work_id,
                claim.lease_token,
                reason=truncate_text(reason, 1024),
            )
        except Exception as exc:  # noqa: BLE001
            _logger.warning(
                "mark_quarantined() failed for work_id=%s: %s",
                claim.work_id,
                type(exc).__name__,
            )

    async def _lookup_existing_receipt(self, claim: ClaimContext) -> str | None:
        """Open a throwaway read turn to inspect ``WorkReceipts[work_id]`` and abort it."""
        probe_turn_id: str | None = None
        try:
            beg = await self._mcp.begin_turn(
                agent_id=claim.agent_id,
                run_id=claim.conv_run_id,
                kind="AGENT",
            )
            probe_turn_id = str(beg["turn_id"])
            row = await self._mcp.get_row(probe_turn_id, "WorkReceipts", {"WorkId": claim.work_id})
            if row is not None:
                return str(row.get("RetconStepId") or claim.step_id or "")
            return None
        except Exception as exc:  # noqa: BLE001
            _logger.warning(
                "WorkReceipts probe failed for work_id=%s: %s",
                claim.work_id,
                type(exc).__name__,
            )
            return None
        finally:
            if probe_turn_id is not None:
                await self._safe_abort(probe_turn_id)

    async def execute(self, work_id: str) -> ExecutionResult:
        """Claim and execute ``work_id``, returning an HTTP status code and JSON body."""
        claim_resp = await self._controller.claim(work_id, self._worker_instance)
        action = str(claim_resp.get("action") or "skip")
        reason = claim_resp.get("reason")

        if action == "skip":
            return ExecutionResult(
                200,
                {"status": "skipped", "work_id": work_id, "reason": reason},
            )
        if action == "retry_later":
            return ExecutionResult(
                429,
                {
                    "status": "retry_later",
                    "work_id": work_id,
                    "reason": str(reason or "slots_full"),
                },
            )

        claim_raw = claim_resp.get("claim")
        if not isinstance(claim_raw, Mapping):
            return ExecutionResult(
                500,
                {"status": "error", "work_id": work_id, "error": "missing_claim_payload"},
            )
        claim = ClaimContext.from_dict(claim_raw)

        stop_hb = asyncio.Event()
        hb_task = asyncio.create_task(
            self._heartbeat_loop(claim.work_id, claim.lease_token, stop_hb)
        )
        try:
            if action == "resume_paused":
                return await self._resume_paused(claim)
            if action == "reconcile_commit":
                return await self._reconcile_commit(claim)
            if action == "run":
                return await self._run_new_turn(claim)
            await self._safe_fail(
                claim,
                error=f"unsupported_claim_action: {action}",
                retryable=False,
            )
            return ExecutionResult(
                200,
                {"status": "failed", "work_id": work_id, "error": f"unsupported_action:{action}"},
            )
        finally:
            stop_hb.set()
            hb_task.cancel()
            try:
                await hb_task
            except asyncio.CancelledError:
                pass

    async def _resume_paused(self, claim: ClaimContext) -> ExecutionResult:
        if not claim.turn_id:
            await self._safe_fail(claim, error="missing_turn_id_for_resume", retryable=False)
            return ExecutionResult(
                200,
                {"status": "failed", "work_id": claim.work_id, "error": "missing_turn_id"},
            )
        try:
            commit_res = await self._mcp.commit_turn(claim.turn_id)
        except MCPQuarantinedError as exc:
            await self._safe_mark_quarantined(claim, exc.message)
            return ExecutionResult(
                200,
                {"status": "quarantined", "work_id": claim.work_id, "reason": exc.message},
            )
        except MCPHandoffConsumedError as exc:
            await self._safe_fail(claim, error=exc.message, retryable=False)
            return ExecutionResult(
                200,
                {"status": "handoff_consumed", "work_id": claim.work_id, "error": exc.message},
            )
        except MCPUnknownTurnError as exc:
            await self._safe_fail(
                claim,
                error=f"paused_turn_missing: {exc.message}",
                retryable=False,
            )
            return ExecutionResult(
                200,
                {"status": "failed", "work_id": claim.work_id, "error": "paused_turn_missing"},
            )
        except Exception as exc:  # noqa: BLE001
            await self._safe_fail(claim, error=str(exc), retryable=True)
            return ExecutionResult(
                500,
                {"status": "error", "work_id": claim.work_id, "error": type(exc).__name__},
            )

        step_id = str(commit_res["step_id"])
        await self._controller.finish(
            claim.work_id,
            claim.lease_token,
            step_id=step_id,
            outcome="resumed_committed",
            meta={"turn_id": claim.turn_id},
        )
        return ExecutionResult(
            200,
            {
                "status": "completed",
                "work_id": claim.work_id,
                "step_id": step_id,
                "outcome": "resumed_committed",
            },
        )

    async def _reconcile_commit(self, claim: ClaimContext) -> ExecutionResult:
        if not claim.turn_id:
            await self._safe_fail(claim, error="missing_turn_id_for_reconcile", retryable=False)
            return ExecutionResult(
                200,
                {"status": "failed", "work_id": claim.work_id, "error": "missing_turn_id"},
            )
        try:
            commit_res = await self._mcp.commit_turn(claim.turn_id)
        except MCPQuarantinedError as exc:
            await self._safe_mark_quarantined(claim, exc.message)
            return ExecutionResult(
                200,
                {"status": "quarantined", "work_id": claim.work_id, "reason": exc.message},
            )
        except MCPHandoffConsumedError as exc:
            await self._safe_fail(claim, error=exc.message, retryable=False)
            return ExecutionResult(
                200,
                {"status": "handoff_consumed", "work_id": claim.work_id, "error": exc.message},
            )
        except MCPUnknownTurnError as exc:
            if claim.handoff_id is None:
                receipt_step = await self._lookup_existing_receipt(claim)
                if receipt_step is not None:
                    await self._controller.finish(
                        claim.work_id,
                        claim.lease_token,
                        step_id=receipt_step,
                        outcome="reconciled_from_receipt",
                        meta={"turn_id": claim.turn_id},
                    )
                    return ExecutionResult(
                        200,
                        {
                            "status": "completed",
                            "work_id": claim.work_id,
                            "step_id": receipt_step,
                            "outcome": "reconciled_from_receipt",
                        },
                    )
            await self._safe_fail(
                claim,
                error=f"reconcile_unknown_turn: {exc.message}",
                retryable=False,
            )
            return ExecutionResult(
                200,
                {"status": "failed", "work_id": claim.work_id, "error": "reconcile_unknown_turn"},
            )
        except Exception as exc:  # noqa: BLE001
            # Never abort a turn that is already in COMMITTING state.
            await self._safe_fail(claim, error=str(exc), retryable=True)
            return ExecutionResult(
                500,
                {"status": "error", "work_id": claim.work_id, "error": type(exc).__name__},
            )

        step_id = str(commit_res["step_id"])
        await self._controller.finish(
            claim.work_id,
            claim.lease_token,
            step_id=step_id,
            outcome="reconciled",
            meta={"turn_id": claim.turn_id},
        )
        return ExecutionResult(
            200,
            {
                "status": "completed",
                "work_id": claim.work_id,
                "step_id": step_id,
                "outcome": "reconciled",
            },
        )

    async def _run_new_turn(self, claim: ClaimContext) -> ExecutionResult:
        turn_id: str | None = None
        committing = False
        committed = False
        paused = False
        try:
            beg = await self._mcp.begin_turn(
                agent_id=claim.agent_id,
                run_id=claim.conv_run_id,
                handoff_id=claim.handoff_id,
                kind="AGENT",
            )
            turn_id = str(beg["turn_id"])

            # Atomic deduplication for read-based work items without a handoff (I1).
            if claim.handoff_id is None:
                existing = await self._mcp.get_row(
                    turn_id,
                    "WorkReceipts",
                    {"WorkId": claim.work_id},
                )
                if existing is not None:
                    existing_step = str(existing.get("RetconStepId") or claim.step_id or "")
                    await self._safe_abort(turn_id)
                    turn_id = None
                    await self._controller.finish(
                        claim.work_id,
                        claim.lease_token,
                        step_id=existing_step,
                        outcome="deduplicated",
                        meta={"work_id": claim.work_id},
                    )
                    return ExecutionResult(
                        200,
                        {
                            "status": "deduplicated",
                            "work_id": claim.work_id,
                            "step_id": existing_step,
                            "outcome": "deduplicated",
                        },
                    )

            bind_res = await self._controller.bind_turn(
                claim.work_id,
                claim.lease_token,
                turn_id,
            )
            if not bind_res.get("ok", True):
                await self._safe_abort(turn_id)
                turn_id = None
                return ExecutionResult(
                    200,
                    {"status": "aborted", "work_id": claim.work_id, "reason": "bind_turn_rejected"},
                )

            gemini = MeteredGemini(
                llm=self._llm,
                controller=self._controller,
                work_id=claim.work_id,
                lease_token=claim.lease_token,
                default_max_output_tokens=self._max_output_tokens,
            )

            if claim.role in VIP_ROLES:
                outcome = await run_vip_role(
                    claim=claim,
                    turn_id=turn_id,
                    mcp=self._mcp,
                    gemini=gemini,
                    controller=self._controller,
                )
            elif claim.role in ORDINARY_ROLES:
                outcome = await run_role(
                    claim=claim,
                    turn_id=turn_id,
                    mcp=self._mcp,
                    gemini=gemini,
                )
            else:
                raise ValueError(f"Unknown agent role {claim.role!r}")

            if outcome.outcome == "paused" or claim.pause_after_read:
                if outcome.outcome != "paused":
                    await self._controller.pause(claim.work_id, claim.lease_token, turn_id)
                paused = True
                return ExecutionResult(
                    200,
                    {
                        "status": "paused",
                        "work_id": claim.work_id,
                        "turn_id": turn_id,
                        "outcome": "paused",
                    },
                )

            active_res = await self._controller.assert_active(claim.work_id, claim.lease_token)
            if not active_res.get("active", False):
                reason = str(active_res.get("reason") or "inactive")
                await self._safe_abort(turn_id)
                turn_id = None
                await self._safe_fail(
                    claim,
                    error=f"aborted_before_commit: {reason}",
                    retryable=False,
                )
                return ExecutionResult(
                    200,
                    {"status": "aborted", "work_id": claim.work_id, "reason": reason},
                )

            mark_res = await self._controller.mark_committing(
                claim.work_id,
                claim.lease_token,
                turn_id,
            )
            if not mark_res.get("ok", True):
                await self._safe_abort(turn_id)
                turn_id = None
                return ExecutionResult(
                    200,
                    {
                        "status": "aborted",
                        "work_id": claim.work_id,
                        "reason": "mark_committing_rejected",
                    },
                )
            committing = True

            commit_res = await self._mcp.commit_turn(turn_id)
            committed = True
            step_id = str(commit_res["step_id"])

            await self._controller.finish(
                claim.work_id,
                claim.lease_token,
                step_id=step_id,
                outcome=outcome.outcome,
                meta=outcome.meta,
            )
            return ExecutionResult(
                200,
                {
                    "status": "completed",
                    "work_id": claim.work_id,
                    "step_id": step_id,
                    "outcome": outcome.outcome,
                    "meta": outcome.meta,
                },
            )
        except asyncio.CancelledError:
            raise
        except MCPQuarantinedError as exc:
            if turn_id is not None and not committing and not paused:
                await self._safe_abort(turn_id)
            await self._safe_mark_quarantined(claim, exc.message)
            return ExecutionResult(
                200,
                {"status": "quarantined", "work_id": claim.work_id, "reason": exc.message},
            )
        except MCPHandoffConsumedError as exc:
            if turn_id is not None and not committing and not paused:
                await self._safe_abort(turn_id)
            await self._safe_fail(claim, error=f"handoff_consumed: {exc.message}", retryable=False)
            return ExecutionResult(
                200,
                {"status": "handoff_consumed", "work_id": claim.work_id, "error": exc.message},
            )
        except BudgetExhaustedError as exc:
            if turn_id is not None and not committing and not paused:
                await self._safe_abort(turn_id)
            await self._safe_fail(claim, error=f"budget_or_stopped: {exc.reason}", retryable=False)
            return ExecutionResult(
                200,
                {"status": "stopped", "work_id": claim.work_id, "reason": exc.reason},
            )
        except MCPAuthError as exc:
            if turn_id is not None and not committing and not paused:
                await self._safe_abort(turn_id)
            await self._safe_fail(claim, error=f"mcp_auth_error: {exc.code}", retryable=False)
            return ExecutionResult(
                500,
                {"status": "error", "work_id": claim.work_id, "error": exc.code},
            )
        except ValueError as exc:
            if turn_id is not None and not committing and not paused:
                await self._safe_abort(turn_id)
            await self._safe_fail(claim, error=str(exc), retryable=False)
            return ExecutionResult(
                200,
                {
                    "status": "failed",
                    "work_id": claim.work_id,
                    "error": truncate_text(exc, 400),
                },
            )
        except Exception as exc:
            if _is_rate_limit(exc):
                if turn_id is not None and not committing and not paused:
                    await self._safe_abort(turn_id)
                await self._safe_fail(
                    claim,
                    error=f"rate_limited: {truncate_text(exc, 400)}",
                    retryable=True,
                    throttled=True,
                )
                return ExecutionResult(
                    429,
                    {"status": "throttled", "work_id": claim.work_id, "error": "rate_limited"},
                )
            if turn_id is not None and not committing and not committed and not paused:
                await self._safe_abort(turn_id)
            if not committed:
                retryable = exc.retryable if isinstance(exc, MCPClientError) else True
                await self._safe_fail(claim, error=str(exc), retryable=retryable, throttled=False)
            _logger.exception("Work item %s failed (committing=%s)", claim.work_id, committing)
            return ExecutionResult(
                500,
                {"status": "error", "work_id": claim.work_id, "error": type(exc).__name__},
            )


def create_worker_app(
    runner: WorkerRunner,
    *,
    auth_mode: str = AUTH_MODE_CLOUD_RUN,
    allowed_tasks_sas: frozenset[str] = frozenset(),
    on_shutdown: Callable[[], Awaitable[None]] | None = None,
) -> Starlette:
    """Create the Starlette ASGI application serving ``/health`` and ``/tasks/execute``."""
    if auth_mode not in VALID_AUTH_MODES:
        allowed = ", ".join(sorted(VALID_AUTH_MODES))
        raise ValueError(f"Unsupported auth_mode {auth_mode!r}; expected one of: {allowed}")

    @asynccontextmanager
    async def _lifespan(_app: Starlette):
        try:
            yield
        finally:
            if on_shutdown is not None:
                await on_shutdown()

    async def _health(_request: Request) -> JSONResponse:
        return JSONResponse({"status": "ok"})

    async def _execute_task(request: Request) -> JSONResponse:
        try:
            verify_tasks_caller(
                request.headers,
                auth_mode=auth_mode,
                allowed_emails=allowed_tasks_sas,
            )
        except CallerAuthError as exc:
            return JSONResponse({"error": str(exc)}, status_code=exc.status_code)

        try:
            payload = await request.json()
        except (json.JSONDecodeError, ValueError):
            return JSONResponse({"error": "invalid_json"}, status_code=400)
        if not isinstance(payload, Mapping):
            return JSONResponse({"error": "body_must_be_object"}, status_code=400)
        work_id = payload.get("work_id")
        if not isinstance(work_id, str) or not work_id.strip():
            return JSONResponse({"error": "work_id_required"}, status_code=400)

        try:
            result = await runner.execute(work_id.strip())
        except ControllerClientError as exc:
            _logger.warning("Controller error executing %s: %s", work_id.strip(), exc)
            return JSONResponse(
                {"status": "error", "work_id": work_id.strip(), "error": "controller_unavailable"},
                status_code=500,
            )
        return JSONResponse(result.body, status_code=result.status_code)

    return Starlette(
        routes=[
            Route("/health", _health, methods=["GET"]),
            Route("/tasks/execute", _execute_task, methods=["POST"]),
        ],
        lifespan=_lifespan,
    )


def build_gemini_client(cfg: WorkerConfig) -> MeteredLLMClient:
    """Instantiate the real Vertex AI Gemini client (never falls back to scripted mode)."""
    from retcon_demo.llm import GeminiLLMClient

    client: Any = GeminiLLMClient(
        project=cfg.project,
        model=cfg.gemini_model,
        embedding_model=cfg.embedding_model,
        location=cfg.gemini_location,
        embedding_location=cfg.embedding_location,
        max_attempts=1,
        max_output_tokens=cfg.max_output_tokens,
        disable_client_retries=True,
    )
    return client


def main(argv: list[str] | None = None) -> None:
    """CLI entrypoint for ``retcon-portal-worker``."""
    del argv
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        cfg = WorkerConfig.from_env()
    except ValueError as exc:
        raise SystemExit(f"error: invalid worker configuration: {exc}") from exc

    import uvicorn

    tokens = OIDCTokenProvider(auth_mode=cfg.auth_mode)
    controller = ControllerClient(
        cfg.controller_url,
        auth_mode=cfg.auth_mode,
        timeout=cfg.http_timeout_seconds,
        token_provider=tokens,
    )
    mcp = StreamableHTTPMCPClient(
        cfg.mcp_url,
        auth_mode=cfg.auth_mode,
        timeout=cfg.http_timeout_seconds,
        token_provider=tokens,
    )
    llm = build_gemini_client(cfg)
    runner = WorkerRunner(
        controller=controller,
        mcp=mcp,
        llm=llm,
        worker_instance=cfg.worker_instance,
        lease_seconds=cfg.lease_seconds,
        max_output_tokens=cfg.max_output_tokens,
    )

    async def _shutdown() -> None:
        await mcp.aclose()
        await controller.aclose()

    app = create_worker_app(
        runner,
        auth_mode=cfg.auth_mode,
        allowed_tasks_sas=cfg.allowed_tasks_sas,
        on_shutdown=_shutdown,
    )
    uvicorn.run(app, host=cfg.host, port=cfg.port, log_level="info")


if __name__ == "__main__":
    main(sys.argv[1:])
