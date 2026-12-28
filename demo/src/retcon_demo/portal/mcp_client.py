"""Stateless Streamable HTTP client for ``retcon-mcp`` (M10, D29–D32, I1, I2, I13).

Workers have zero Cloud Spanner IAM and reach all business data, lineage,
handoffs, and escrowed actions exclusively through this client.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import logging
import time
from collections.abc import Callable, Mapping
from typing import Any, NoReturn, Protocol, Self, runtime_checkable

import httpx

AUTH_MODE_CLOUD_RUN = "cloud-run"
AUTH_MODE_NONE = "none"
VALID_AUTH_MODES = frozenset({AUTH_MODE_CLOUD_RUN, AUTH_MODE_NONE})
DEFAULT_MCP_PROTOCOL_VERSION = "2025-03-26"
_TOKEN_REFRESH_MARGIN_SECONDS = 60.0
_DEFAULT_TOKEN_TTL_SECONDS = 2700.0
_CONFLICT_BACKOFF_BASE_SECONDS = 0.05

_logger = logging.getLogger(__name__)


class MCPClientError(RuntimeError):
    """Structured error returned by ``retcon-mcp`` or its HTTP transport."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "MCP_ERROR",
        retryable: bool = False,
        stop: bool = False,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable
        self.stop = stop
        self.message = message


class MCPQuarantinedError(MCPClientError):
    """Turn read or consumed a quarantined step/row (I2); caller must stop, not retry."""

    def __init__(self, message: str = "Turn rejected: input is quarantined") -> None:
        super().__init__(message, code="QUARANTINED", retryable=False, stop=True)


class MCPHandoffConsumedError(MCPClientError):
    """Referenced handoff was already consumed or cancelled; terminal for this work item."""

    def __init__(self, message: str = "Handoff already consumed") -> None:
        super().__init__(message, code="HANDOFF_CONSUMED", retryable=False, stop=True)


class MCPTurnConflictError(MCPClientError):
    """Optimistic concurrency conflict on ``retcon.PendingTurns.Version``; retryable."""

    def __init__(self, message: str = "Concurrent turn state update") -> None:
        super().__init__(message, code="TURN_CONFLICT", retryable=True, stop=False)


class MCPUnknownTurnError(MCPClientError):
    """Turn ID is missing, expired, or owned by a different caller principal."""

    def __init__(self, message: str = "Unknown or expired turn") -> None:
        super().__init__(message, code="UNKNOWN_TURN", retryable=False, stop=False)


class MCPAuthError(MCPClientError):
    """Caller identity is missing, invalid, or forbidden from acting as the requested agent."""

    def __init__(self, message: str, *, code: str = "UNAUTHENTICATED") -> None:
        super().__init__(message, code=code, retryable=False, stop=True)


def raise_for_mcp_error(payload: Mapping[str, Any]) -> NoReturn:
    """Translate a ``retcon-mcp`` structured error payload into a typed exception."""
    code = str(payload.get("error") or "MCP_ERROR")
    message = str(payload.get("message") or code)
    retryable = bool(payload.get("retryable", False))
    stop = bool(payload.get("stop", False))

    if code == "QUARANTINED":
        raise MCPQuarantinedError(message)
    if code == "HANDOFF_CONSUMED":
        raise MCPHandoffConsumedError(message)
    if code == "TURN_CONFLICT":
        raise MCPTurnConflictError(message)
    if code == "UNKNOWN_TURN":
        raise MCPUnknownTurnError(message)
    if code in ("UNAUTHENTICATED", "FORBIDDEN_AGENT"):
        raise MCPAuthError(message, code=code)
    raise MCPClientError(message, code=code, retryable=retryable, stop=stop)


def _table_tool_suffix(table: str) -> str:
    """Match ``retcon_mcp.schema.table_tool_suffix`` (``app.Assets`` -> ``app__Assets``)."""
    return table.replace(".", "__")


def _jwt_expiry_unix(token: str) -> float | None:
    """Extract the unverified ``exp`` claim from a JWT solely for local cache TTL sizing."""
    parts = token.split(".")
    if len(parts) != 3 or not parts[1]:
        return None
    segment = parts[1]
    padded = segment + "=" * (-len(segment) % 4)
    try:
        claims = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
    except (binascii.Error, UnicodeError, ValueError, json.JSONDecodeError):
        return None
    if not isinstance(claims, dict):
        return None
    exp = claims.get("exp")
    if isinstance(exp, (int, float)) and not isinstance(exp, bool):
        return float(exp)
    return None


def _default_fetch_id_token(audience: str) -> str:
    """Fetch a Google OIDC ID token for ``audience`` (sync; run via ``asyncio.to_thread``)."""
    from google.auth.transport.requests import Request
    from google.oauth2 import id_token

    token = id_token.fetch_id_token(Request(), audience)
    if not isinstance(token, str) or not token:
        raise RuntimeError(f"Empty OIDC ID token returned for audience {audience!r}")
    return token


class OIDCTokenProvider:
    """Caches Google OIDC ID tokens per audience with safe pre-expiry refresh."""

    def __init__(
        self,
        *,
        auth_mode: str = AUTH_MODE_CLOUD_RUN,
        token_fetcher: Callable[[str], str] | None = None,
    ) -> None:
        if auth_mode not in VALID_AUTH_MODES:
            allowed = ", ".join(sorted(VALID_AUTH_MODES))
            raise ValueError(f"Unsupported auth_mode {auth_mode!r}; expected one of: {allowed}")
        self._auth_mode = auth_mode
        self._fetcher = token_fetcher or _default_fetch_id_token
        self._cache: dict[str, tuple[str, float]] = {}
        self._lock = asyncio.Lock()

    @property
    def auth_mode(self) -> str:
        return self._auth_mode

    async def get_token(self, audience: str) -> str | None:
        """Return a valid Bearer ID token for ``audience``, or ``None`` when auth is disabled."""
        if self._auth_mode == AUTH_MODE_NONE:
            return None
        now = time.time()
        cached = self._cache.get(audience)
        if cached is not None and cached[1] - _TOKEN_REFRESH_MARGIN_SECONDS > now:
            return cached[0]

        async with self._lock:
            now = time.time()
            cached = self._cache.get(audience)
            if cached is not None and cached[1] - _TOKEN_REFRESH_MARGIN_SECONDS > now:
                return cached[0]
            try:
                token = await asyncio.to_thread(self._fetcher, audience)
            except Exception as exc:
                raise MCPAuthError(
                    f"Failed to mint OIDC ID token for audience {audience!r}: {type(exc).__name__}",
                    code="UNAUTHENTICATED",
                ) from exc
            expiry = _jwt_expiry_unix(token)
            if expiry is None:
                expiry = now + _DEFAULT_TOKEN_TTL_SECONDS
            self._cache[audience] = (token, expiry)
            return token

    def invalidate(self, audience: str) -> None:
        """Drop any cached token for ``audience`` (e.g., after HTTP 401/403)."""
        self._cache.pop(audience, None)


@runtime_checkable
class MCPClient(Protocol):
    """Async interface for interacting with ``retcon-mcp`` turn tools."""

    async def begin_turn(
        self,
        *,
        agent_id: str,
        run_id: str | None = None,
        handoff_id: str | None = None,
        kind: str = "AGENT",
    ) -> dict[str, Any]: ...

    async def commit_turn(self, turn_id: str) -> dict[str, Any]: ...

    async def abort_turn(self, turn_id: str) -> dict[str, Any]: ...

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]: ...

    async def get_row(
        self,
        turn_id: str,
        table: str,
        key: dict[str, Any],
    ) -> dict[str, Any] | None: ...

    async def query_rows(
        self,
        turn_id: str,
        table: str,
        *,
        where: dict[str, Any] | None = None,
        order_by: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]: ...

    async def vector_search(
        self,
        turn_id: str,
        table: str,
        *,
        column: str = "Embedding",
        vector: list[float],
        k: int = 5,
        where: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]: ...

    async def run_named_query(
        self,
        turn_id: str,
        name: str,
        *,
        params: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]: ...

    async def insert_row(
        self,
        turn_id: str,
        table: str,
        row: dict[str, Any],
    ) -> dict[str, Any]: ...

    async def update_row(
        self,
        turn_id: str,
        table: str,
        row: dict[str, Any],
    ) -> dict[str, Any]: ...

    async def send_handoff(
        self,
        turn_id: str,
        *,
        to_agent: str,
        payload: Any,
    ) -> dict[str, Any]: ...

    async def request_action(
        self,
        turn_id: str,
        *,
        action_type: str,
        payload: Any,
    ) -> dict[str, Any]: ...


def _decode_jsonrpc_response(resp: httpx.Response, expected_id: int) -> dict[str, Any]:
    """Parse either ``application/json`` or ``text/event-stream`` Streamable HTTP responses."""
    content_type = resp.headers.get("content-type", "").lower()
    if "text/event-stream" in content_type:
        matched: dict[str, Any] | None = None
        fallback: dict[str, Any] | None = None
        data_lines: list[str] = []

        def _flush() -> None:
            nonlocal matched, fallback
            if not data_lines:
                return
            raw = "\n".join(data_lines).strip()
            data_lines.clear()
            if not raw:
                return
            try:
                obj = json.loads(raw)
            except json.JSONDecodeError:
                return
            if not isinstance(obj, dict):
                return
            if obj.get("id") == expected_id:
                matched = obj
            elif "result" in obj or "error" in obj:
                fallback = obj

        for line in resp.text.splitlines():
            if line == "":
                _flush()
            elif line.startswith("data:"):
                chunk = line[5:].removeprefix(" ")
                data_lines.append(chunk)
        _flush()

        chosen = matched if matched is not None else fallback
        if chosen is None:
            raise MCPClientError(
                "No JSON-RPC message found in MCP SSE response",
                code="PROTOCOL_ERROR",
                retryable=True,
            )
        return chosen

    try:
        parsed = resp.json()
    except (json.JSONDecodeError, ValueError) as exc:
        raise MCPClientError(
            f"Invalid JSON returned by MCP endpoint: {type(exc).__name__}",
            code="PROTOCOL_ERROR",
            retryable=True,
        ) from exc
    if not isinstance(parsed, dict):
        raise MCPClientError(
            f"Expected JSON object from MCP endpoint, got {type(parsed).__name__}",
            code="PROTOCOL_ERROR",
            retryable=False,
        )
    return parsed


def _extract_tool_payload(result: Mapping[str, Any]) -> tuple[bool, dict[str, Any]]:
    """Extract ``(is_error, payload_dict)`` from an MCP ``tools/call`` result object."""
    is_error = bool(result.get("isError", result.get("is_error", False)))
    structured = result.get("structuredContent", result.get("structured_content"))
    if isinstance(structured, Mapping):
        return is_error, dict(structured)

    content = result.get("content")
    if isinstance(content, list):
        for item in content:
            if isinstance(item, Mapping) and item.get("type") == "text":
                text = str(item.get("text") or "").strip()
                if not text:
                    return is_error, {}
                try:
                    decoded = json.loads(text)
                except json.JSONDecodeError:
                    return is_error, {"message": text}
                if isinstance(decoded, Mapping):
                    return is_error, dict(decoded)
                return is_error, {"value": decoded}
    return is_error, {}


class StreamableHTTPMCPClient:
    """Async MCP Streamable HTTP client using stateless JSON-RPC 2.0 over ``httpx``.

    Uses fresh cached OIDC ID tokens on every request, works seamlessly with
    ``retcon-mcp``'s ``stateless_http=True`` endpoint across Cloud Run instances
    (and also supports ``Mcp-Session-Id`` if a server issues one), and retries
    ``TURN_CONFLICT`` on reads and staged mutations.
    """

    def __init__(
        self,
        base_url: str,
        *,
        auth_mode: str = AUTH_MODE_CLOUD_RUN,
        timeout: float = 30.0,
        endpoint_path: str = "/mcp",
        audience: str | None = None,
        max_conflict_retries: int = 3,
        http_client: httpx.AsyncClient | None = None,
        token_provider: OIDCTokenProvider | None = None,
    ) -> None:
        cleaned = base_url.strip().rstrip("/")
        if not cleaned:
            raise ValueError("base_url must be a non-empty URL")
        normalized_path = "/" + endpoint_path.strip().lstrip("/")
        if cleaned.endswith(normalized_path):
            self._endpoint = cleaned
            default_audience = cleaned[: -len(normalized_path)] or cleaned
        else:
            self._endpoint = f"{cleaned}{normalized_path}"
            default_audience = cleaned

        self._audience = (audience or default_audience).rstrip("/")
        self._max_conflict_retries = max(0, int(max_conflict_retries))
        self._tokens = token_provider or OIDCTokenProvider(auth_mode=auth_mode)
        self._owns_client = http_client is None
        self._http = http_client or httpx.AsyncClient(timeout=timeout)
        self._protocol_version = DEFAULT_MCP_PROTOCOL_VERSION
        self._session_id: str | None = None
        self._initialized = False
        self._init_lock = asyncio.Lock()
        self._req_id = 0

    @property
    def endpoint(self) -> str:
        return self._endpoint

    @property
    def audience(self) -> str:
        return self._audience

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._owns_client:
            await self._http.aclose()

    def _next_id(self) -> int:
        self._req_id += 1
        return self._req_id

    async def _build_headers(self, *, include_protocol_version: bool = True) -> dict[str, str]:
        headers = {
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
        }
        if include_protocol_version and self._protocol_version:
            headers["MCP-Protocol-Version"] = self._protocol_version
        if self._session_id:
            headers["Mcp-Session-Id"] = self._session_id
        token = await self._tokens.get_token(self._audience)
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        return headers

    async def _ensure_initialized(self) -> None:
        if self._initialized:
            return
        async with self._init_lock:
            if self._initialized:
                return
            req_id = self._next_id()
            headers = await self._build_headers(include_protocol_version=False)
            payload = {
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "initialize",
                "params": {
                    "protocolVersion": DEFAULT_MCP_PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": {"name": "retcon-portal-worker", "version": "0.1.0"},
                },
            }
            resp = await self._post_checked(headers, payload, label="initialize")
            sid = resp.headers.get("mcp-session-id")
            if sid:
                self._session_id = sid
            msg = _decode_jsonrpc_response(resp, req_id)
            if "error" in msg:
                err = msg["error"]
                detail = err.get("message") if isinstance(err, Mapping) else str(err)
                raise MCPClientError(
                    f"MCP initialize failed: {detail}",
                    code="PROTOCOL_ERROR",
                    retryable=False,
                )
            result = msg.get("result")
            if isinstance(result, Mapping) and isinstance(result.get("protocolVersion"), str):
                self._protocol_version = result["protocolVersion"]

            # Best-effort notifications/initialized per Streamable HTTP spec.
            notif_headers = await self._build_headers(include_protocol_version=True)
            try:
                await self._http.post(
                    self._endpoint,
                    headers=notif_headers,
                    json={"jsonrpc": "2.0", "method": "notifications/initialized"},
                )
            except httpx.HTTPError as exc:
                _logger.debug("Ignoring notifications/initialized error: %s", type(exc).__name__)
            self._initialized = True

    async def _post_checked(
        self,
        headers: dict[str, str],
        payload: dict[str, Any],
        *,
        label: str,
    ) -> httpx.Response:
        try:
            resp = await self._http.post(self._endpoint, headers=headers, json=payload)
        except httpx.HTTPError as exc:
            raise MCPClientError(
                f"MCP {label} transport error: {type(exc).__name__}",
                code="TRANSPORT_ERROR",
                retryable=True,
            ) from exc

        if resp.status_code == 401:
            self._tokens.invalidate(self._audience)
            raise MCPAuthError(f"MCP {label} rejected with HTTP 401", code="UNAUTHENTICATED")
        if resp.status_code == 403:
            self._tokens.invalidate(self._audience)
            raise MCPAuthError(f"MCP {label} rejected with HTTP 403", code="FORBIDDEN_AGENT")
        if resp.status_code != 200:
            raise MCPClientError(
                f"MCP {label} failed with HTTP {resp.status_code}",
                code=f"HTTP_{resp.status_code}",
                retryable=resp.status_code >= 500 or resp.status_code == 429,
            )
        return resp

    async def _call_tool_once(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        await self._ensure_initialized()
        for session_attempt in range(2):
            req_id = self._next_id()
            headers = await self._build_headers(include_protocol_version=True)
            body = {
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "tools/call",
                "params": {"name": name, "arguments": arguments},
            }
            try:
                resp = await self._post_checked(headers, body, label=f"tools/call({name})")
            except MCPClientError as exc:
                if (
                    session_attempt == 0
                    and self._session_id is not None
                    and exc.code in ("HTTP_400", "HTTP_404")
                ):
                    self._session_id = None
                    self._initialized = False
                    await self._ensure_initialized()
                    continue
                raise

            msg = _decode_jsonrpc_response(resp, req_id)
            if "error" in msg:
                err = msg["error"]
                detail = err.get("message") if isinstance(err, Mapping) else str(err)
                raise MCPClientError(
                    f"MCP protocol error calling {name}: {detail}",
                    code="RPC_ERROR",
                    retryable=False,
                )
            result = msg.get("result")
            if not isinstance(result, Mapping):
                raise MCPClientError(
                    f"MCP tools/call({name}) returned invalid result object",
                    code="PROTOCOL_ERROR",
                    retryable=False,
                )
            is_error, payload = _extract_tool_payload(result)
            if is_error:
                raise_for_mcp_error(payload)
            return payload

        raise MCPClientError(f"MCP tools/call({name}) failed", code="MCP_ERROR")  # pragma: no cover

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any],
        *,
        retry_conflicts: bool = False,
    ) -> dict[str, Any]:
        """Invoke a named MCP tool, optionally retrying ``TURN_CONFLICT`` errors."""
        attempts = (self._max_conflict_retries + 1) if retry_conflicts else 1
        for attempt in range(1, attempts + 1):
            try:
                return await self._call_tool_once(name, arguments)
            except MCPTurnConflictError:
                if attempt >= attempts:
                    raise
                await asyncio.sleep(_CONFLICT_BACKOFF_BASE_SECONDS * attempt)
        raise MCPTurnConflictError()  # pragma: no cover

    async def begin_turn(
        self,
        *,
        agent_id: str,
        run_id: str | None = None,
        handoff_id: str | None = None,
        kind: str = "AGENT",
    ) -> dict[str, Any]:
        args: dict[str, Any] = {"agent_id": agent_id, "kind": kind}
        if run_id is not None:
            args["run_id"] = run_id
        if handoff_id is not None:
            args["handoff_id"] = handoff_id
        return await self.call_tool("begin_turn", args, retry_conflicts=False)

    async def commit_turn(self, turn_id: str) -> dict[str, Any]:
        # commit_turn is idempotent per D31; retrying TURN_CONFLICT is safe.
        return await self.call_tool("commit_turn", {"turn_id": turn_id}, retry_conflicts=True)

    async def abort_turn(self, turn_id: str) -> dict[str, Any]:
        return await self.call_tool("abort_turn", {"turn_id": turn_id}, retry_conflicts=False)

    async def get_row(
        self,
        turn_id: str,
        table: str,
        key: dict[str, Any],
    ) -> dict[str, Any] | None:
        res = await self.call_tool(
            f"get_{_table_tool_suffix(table)}",
            {"turn_id": turn_id, "key": key},
            retry_conflicts=True,
        )
        if not res.get("found"):
            return None
        row = res.get("row")
        return dict(row) if isinstance(row, Mapping) else None

    async def query_rows(
        self,
        turn_id: str,
        table: str,
        *,
        where: dict[str, Any] | None = None,
        order_by: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        args: dict[str, Any] = {"turn_id": turn_id, "limit": limit}
        if where is not None:
            args["where"] = where
        if order_by is not None:
            args["order_by"] = order_by
        res = await self.call_tool(
            f"query_{_table_tool_suffix(table)}",
            args,
            retry_conflicts=True,
        )
        rows = res.get("rows") or []
        return [dict(r) for r in rows if isinstance(r, Mapping)]

    async def vector_search(
        self,
        turn_id: str,
        table: str,
        *,
        column: str = "Embedding",
        vector: list[float],
        k: int = 5,
        where: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        args: dict[str, Any] = {
            "turn_id": turn_id,
            "column": column,
            "vector": [float(v) for v in vector],
            "k": int(k),
        }
        if where is not None:
            args["where"] = where
        res = await self.call_tool(
            f"vector_search_{_table_tool_suffix(table)}",
            args,
            retry_conflicts=True,
        )
        rows = res.get("rows") or []
        return [dict(r) for r in rows if isinstance(r, Mapping)]

    async def run_named_query(
        self,
        turn_id: str,
        name: str,
        *,
        params: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        tool_name = name if name.startswith("run_") else f"run_{name}"
        args: dict[str, Any] = {"turn_id": turn_id}
        if params is not None:
            args["params"] = params
        res = await self.call_tool(tool_name, args, retry_conflicts=True)
        rows = res.get("rows") or []
        return [dict(r) for r in rows if isinstance(r, Mapping)]

    async def insert_row(
        self,
        turn_id: str,
        table: str,
        row: dict[str, Any],
    ) -> dict[str, Any]:
        return await self.call_tool(
            f"insert_{_table_tool_suffix(table)}",
            {"turn_id": turn_id, "row": row},
            retry_conflicts=True,
        )

    async def update_row(
        self,
        turn_id: str,
        table: str,
        row: dict[str, Any],
    ) -> dict[str, Any]:
        return await self.call_tool(
            f"update_{_table_tool_suffix(table)}",
            {"turn_id": turn_id, "row": row},
            retry_conflicts=True,
        )

    async def send_handoff(
        self,
        turn_id: str,
        *,
        to_agent: str,
        payload: Any,
    ) -> dict[str, Any]:
        return await self.call_tool(
            "send_handoff",
            {"turn_id": turn_id, "to_agent": to_agent, "payload": payload},
            retry_conflicts=True,
        )

    async def request_action(
        self,
        turn_id: str,
        *,
        action_type: str,
        payload: Any,
    ) -> dict[str, Any]:
        return await self.call_tool(
            "request_action",
            {"turn_id": turn_id, "action_type": action_type, "payload": payload},
            retry_conflicts=True,
        )
