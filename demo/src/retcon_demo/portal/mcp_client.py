"""Stateless Streamable HTTP clients (async and sync) for ``retcon-mcp`` (M10, M13, D29–D32, D38).

Workers and migrated callers hold zero Cloud Spanner IAM and reach all business
data, lineage, and handoffs exclusively through these clients (I1, I2, I13).
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import datetime
import decimal
import itertools
import json
import logging
import math
import re
import threading
import time
import uuid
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
_DURATION_STR_RE = re.compile(r"^(\d+)(ms|s|m|h)$")
_RFC3339_RE = re.compile(
    r"^(?P<year>\d{4})-(?P<month>\d{2})-(?P<day>\d{2})"
    r"[Tt]"
    r"(?P<hour>\d{2}):(?P<minute>\d{2}):(?P<second>\d{2})"
    r"(?:\.(?P<frac>\d{1,9}))?"
    r"(?P<tz>[Zz]|[+-]\d{2}:\d{2})$"
)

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


def _validate_auth_mode(auth_mode: str) -> None:
    if auth_mode not in VALID_AUTH_MODES:
        allowed = ", ".join(sorted(VALID_AUTH_MODES))
        raise ValueError(f"Unsupported auth_mode {auth_mode!r}; expected one of: {allowed}")


def _resolve_endpoint_and_audience(
    base_url: str,
    endpoint_path: str,
    audience: str | None,
) -> tuple[str, str]:
    cleaned = base_url.strip().rstrip("/")
    if not cleaned:
        raise ValueError("base_url must be a non-empty URL")
    normalized_path = "/" + endpoint_path.strip().lstrip("/")
    if cleaned.endswith(normalized_path):
        endpoint = cleaned
        default_audience = cleaned[: -len(normalized_path)] or cleaned
    else:
        endpoint = f"{cleaned}{normalized_path}"
        default_audience = cleaned
    return endpoint, (audience or default_audience).rstrip("/")


def _set_header_case_insensitive(headers: dict[str, str], name: str, value: str) -> None:
    target = name.lower()
    for existing in [k for k in headers if k.lower() == target]:
        del headers[existing]
    headers[name] = value


def _initialize_payload(req_id: int, client_name: str) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "method": "initialize",
        "params": {
            "protocolVersion": DEFAULT_MCP_PROTOCOL_VERSION,
            "capabilities": {},
            "clientInfo": {"name": client_name, "version": "0.1.0"},
        },
    }


def _check_http_status(
    resp: httpx.Response,
    *,
    label: str,
    invalidate_token: Callable[[], None],
) -> httpx.Response:
    if resp.status_code == 401:
        invalidate_token()
        raise MCPAuthError(f"MCP {label} rejected with HTTP 401", code="UNAUTHENTICATED")
    if resp.status_code == 403:
        invalidate_token()
        raise MCPAuthError(f"MCP {label} rejected with HTTP 403", code="FORBIDDEN_AGENT")
    if resp.status_code != 200:
        raise MCPClientError(
            f"MCP {label} failed with HTTP {resp.status_code}",
            code=f"HTTP_{resp.status_code}",
            retryable=resp.status_code >= 500 or resp.status_code == 429,
        )
    return resp


def _format_receive_duration(max_duration: str | float | datetime.timedelta) -> str:
    """Normalize a receive timeout into a Spanner duration literal (e.g. ``'5s'``, ``'500ms'``)."""
    if isinstance(max_duration, str):
        stripped = max_duration.strip()
        match = _DURATION_STR_RE.match(stripped)
        if not match or int(match.group(1)) <= 0:
            raise ValueError(
                f"Invalid max_duration string {max_duration!r}; "
                "expected a positive duration such as '5s', '500ms', '2m', or '1h'"
            )
        return stripped
    if isinstance(max_duration, datetime.timedelta):
        total_seconds = max_duration.total_seconds()
    elif isinstance(max_duration, (int, float)) and not isinstance(max_duration, bool):
        total_seconds = float(max_duration)
    else:
        raise TypeError(f"Unsupported max_duration type: {type(max_duration).__name__}")
    if not math.isfinite(total_seconds):
        raise ValueError("max_duration must be finite")
    total_ms = round(total_seconds * 1000)
    if total_ms <= 0:
        raise ValueError("max_duration must be positive")
    if total_ms % 1000 == 0:
        return f"{total_ms // 1000}s"
    return f"{total_ms}ms"


def _validate_positive_int(name: str, value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


def encode_wire_value(value: Any) -> Any:
    """Encode a Python value into a JSON-safe ``retcon-mcp`` wire value (no client catalog).

    Follows ``docs/contracts.md`` §1: ``bytes`` values must already be valid padded
    standard RFC 4648 base64 (never double-encoded), timezone-aware ``datetime``
    values format to UTC RFC3339Nano ``Z`` (preserving ``.nanosecond`` when present
    and trimming trailing fractional zeros), non-finite floats/``Decimal`` and naive
    ``datetime`` values are rejected, and mapping keys must be ``str`` (preserving
    ``{"$commit_timestamp": True}`` verbatim).
    """
    if value is None or isinstance(value, (str, bool)):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("Non-finite float values (NaN/Inf) are not allowed in MCP payloads")
        return value
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, datetime.datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Naive datetime values are not allowed; use a timezone-aware datetime")
        raw_ns = getattr(value, "nanosecond", None)
        if raw_ns is None or (raw_ns == 0 and value.microsecond != 0):
            nanosecond = value.microsecond * 1000
        else:
            nanosecond = int(raw_ns)
        utc_dt = value.astimezone(datetime.UTC)
        base = (
            f"{utc_dt.year:04d}-{utc_dt.month:02d}-{utc_dt.day:02d}"
            f"T{utc_dt.hour:02d}:{utc_dt.minute:02d}:{utc_dt.second:02d}"
        )
        if nanosecond == 0:
            return f"{base}Z"
        return f"{base}.{nanosecond:09d}".rstrip("0") + "Z"
    if isinstance(value, datetime.date):
        return f"{value.year:04d}-{value.month:02d}-{value.day:02d}"
    if isinstance(value, decimal.Decimal):
        if not value.is_finite():
            raise ValueError("Non-finite Decimal values are not allowed in MCP payloads")
        return str(value)
    if isinstance(value, bytes):
        try:
            decoded = base64.b64decode(value, validate=True)
        except (binascii.Error, ValueError) as exc:
            msg = "BYTES value must be valid padded standard base64 (RFC 4648)"
            raise ValueError(msg) from exc
        return base64.b64encode(decoded).decode("ascii")
    if isinstance(value, Mapping):
        encoded: dict[str, Any] = {}
        for k, v in value.items():
            if not isinstance(k, str):
                raise TypeError(f"JSON object keys must be str, got {type(k).__name__}")
            encoded[k] = encode_wire_value(v)
        return encoded
    if isinstance(value, (list, tuple)):
        return [encode_wire_value(item) for item in value]
    raise TypeError(f"Unsupported MCP wire value type: {type(value).__name__}")


def parse_rfc3339_utc(value: str) -> datetime.datetime:
    """Parse an RFC 3339 timestamp string (up to 9 fractional digits) into a UTC ``datetime``.

    Sub-microsecond nanoseconds are truncated to fit stdlib ``datetime``; callers
    requiring exact nanosecond precision should retain the raw ``commit_ts`` string.
    """
    if not isinstance(value, str):
        raise TypeError(f"Expected RFC 3339 string, got {type(value).__name__}")
    match = _RFC3339_RE.match(value)
    if not match:
        raise ValueError(f"Invalid RFC 3339 timestamp: {value!r}")
    tz_str = match.group("tz")
    if tz_str in ("Z", "z"):
        tzinfo: datetime.tzinfo = datetime.UTC
    else:
        sign = 1 if tz_str[0] == "+" else -1
        tz_hours = int(tz_str[1:3])
        tz_mins = int(tz_str[4:6])
        if tz_hours > 23 or tz_mins > 59:
            raise ValueError(f"Invalid timezone offset in RFC 3339 timestamp: {value!r}")
        tzinfo = datetime.timezone(
            datetime.timedelta(hours=sign * tz_hours, minutes=sign * tz_mins)
        )
    frac = match.group("frac") or ""
    microsecond = int(frac.ljust(9, "0")[:6])
    return datetime.datetime(
        int(match.group("year")),
        int(match.group("month")),
        int(match.group("day")),
        int(match.group("hour")),
        int(match.group("minute")),
        int(match.group("second")),
        microsecond=microsecond,
        tzinfo=tzinfo,
    ).astimezone(datetime.UTC)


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
        _validate_auth_mode(auth_mode)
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


class SyncOIDCTokenProvider:
    """Thread-safe sync cache of Google OIDC ID tokens per audience with pre-expiry refresh."""

    def __init__(
        self,
        *,
        auth_mode: str = AUTH_MODE_CLOUD_RUN,
        token_fetcher: Callable[[str], str] | None = None,
    ) -> None:
        _validate_auth_mode(auth_mode)
        self._auth_mode = auth_mode
        self._fetcher = token_fetcher or _default_fetch_id_token
        self._cache: dict[str, tuple[str, float]] = {}
        self._lock = threading.Lock()

    @property
    def auth_mode(self) -> str:
        return self._auth_mode

    def get_token(self, audience: str) -> str | None:
        """Return a valid Bearer ID token for ``audience``, or ``None`` when auth is disabled."""
        if self._auth_mode == AUTH_MODE_NONE:
            return None
        with self._lock:
            now = time.time()
            cached = self._cache.get(audience)
            if cached is not None and cached[1] - _TOKEN_REFRESH_MARGIN_SECONDS > now:
                return cached[0]
            try:
                token = self._fetcher(audience)
                if not isinstance(token, str) or not token:
                    raise RuntimeError("Empty OIDC ID token returned")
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
        with self._lock:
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

    async def aggregate_rows(
        self,
        turn_id: str,
        table: str,
        op: str,
        *,
        column: str | None = None,
        where: dict[str, Any],
    ) -> dict[str, Any]: ...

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

    async def delete_row(
        self,
        turn_id: str,
        table: str,
        key: dict[str, Any],
    ) -> dict[str, Any]: ...

    async def send_handoff(
        self,
        turn_id: str,
        *,
        to_agent: str,
        payload: Any,
    ) -> dict[str, Any]: ...

    async def receive_handoffs(
        self,
        *,
        to_agent: str | None = None,
        max_duration: str | float | datetime.timedelta = "1s",
        limit: int = 10,
    ) -> list[dict[str, Any]]: ...


@runtime_checkable
class SyncMCPClient(Protocol):
    """Flat 1:1 synchronous interface for interacting with ``retcon-mcp`` turn tools."""

    def begin_turn(
        self,
        *,
        agent_id: str,
        run_id: str | None = None,
        handoff_id: str | None = None,
        kind: str = "AGENT",
    ) -> dict[str, Any]: ...

    def commit_turn(self, turn_id: str) -> dict[str, Any]: ...

    def abort_turn(self, turn_id: str) -> dict[str, Any]: ...

    def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]: ...

    def get_row(
        self,
        turn_id: str,
        table: str,
        key: dict[str, Any],
    ) -> dict[str, Any] | None: ...

    def query_rows(
        self,
        turn_id: str,
        table: str,
        *,
        where: dict[str, Any] | None = None,
        order_by: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]: ...

    def aggregate_rows(
        self,
        turn_id: str,
        table: str,
        op: str,
        *,
        column: str | None = None,
        where: dict[str, Any],
    ) -> dict[str, Any]: ...

    def vector_search(
        self,
        turn_id: str,
        table: str,
        *,
        column: str = "Embedding",
        vector: list[float],
        k: int = 5,
        where: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]: ...

    def run_named_query(
        self,
        turn_id: str,
        name: str,
        *,
        params: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]: ...

    def insert_row(
        self,
        turn_id: str,
        table: str,
        row: dict[str, Any],
    ) -> dict[str, Any]: ...

    def update_row(
        self,
        turn_id: str,
        table: str,
        row: dict[str, Any],
    ) -> dict[str, Any]: ...

    def delete_row(
        self,
        turn_id: str,
        table: str,
        key: dict[str, Any],
    ) -> dict[str, Any]: ...

    def send_handoff(
        self,
        turn_id: str,
        *,
        to_agent: str,
        payload: Any,
    ) -> dict[str, Any]: ...

    def receive_handoffs(
        self,
        *,
        to_agent: str | None = None,
        max_duration: str | float | datetime.timedelta = "1s",
        limit: int = 10,
    ) -> list[dict[str, Any]]: ...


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
        self._endpoint, self._audience = _resolve_endpoint_and_audience(
            base_url, endpoint_path, audience
        )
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
            payload = _initialize_payload(req_id, "retcon-portal-worker")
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

        return _check_http_status(
            resp,
            label=label,
            invalidate_token=lambda: self._tokens.invalidate(self._audience),
        )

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

    async def aggregate_rows(
        self,
        turn_id: str,
        table: str,
        op: str,
        *,
        column: str | None = None,
        where: dict[str, Any],
    ) -> dict[str, Any]:
        args: dict[str, Any] = {"turn_id": turn_id, "op": op, "where": where}
        if column is not None:
            args["column"] = column
        return await self.call_tool(
            f"aggregate_{_table_tool_suffix(table)}",
            args,
            retry_conflicts=True,
        )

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
        # TURN_CONFLICT is raised strictly before SpannerTurnStore._save_state mutates PendingTurns.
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

    async def delete_row(
        self,
        turn_id: str,
        table: str,
        key: dict[str, Any],
    ) -> dict[str, Any]:
        return await self.call_tool(
            f"delete_{_table_tool_suffix(table)}",
            {"turn_id": turn_id, "key": key},
            retry_conflicts=False,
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

    async def receive_handoffs(
        self,
        *,
        to_agent: str | None = None,
        max_duration: str | float | datetime.timedelta = "1s",
        limit: int = 10,
    ) -> list[dict[str, Any]]:
        args: dict[str, Any] = {
            "max_duration": _format_receive_duration(max_duration),
            "limit": _validate_positive_int("limit", limit),
        }
        if to_agent is not None:
            args["to_agent"] = to_agent
        res = await self.call_tool("receive_handoffs", args, retry_conflicts=False)
        handoffs = res.get("handoffs") or []
        return [dict(h) for h in handoffs if isinstance(h, Mapping)]


def _encode_json_body(payload: Mapping[str, Any]) -> bytes:
    return json.dumps(payload, allow_nan=False).encode("utf-8")


class SyncStreamableHTTPMCPClient:
    """Thread-safe sync MCP Streamable HTTP client over a pooled ``httpx.Client``.

    Exposes a flat 1:1 tool surface with no client-side snapshots, turn cache,
    SQL, lineage, or transaction emulation (``docs/contracts.md`` §16.2). Retries
    ``TURN_CONFLICT`` only on reads and idempotent ``commit_turn`` (never on
    staging calls, transport errors, or non-conflict HTTP/MCP failures).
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
        max_connections: int = 64,
        max_keepalive_connections: int = 32,
        auth_header: str = "Authorization",
        extra_headers: Mapping[str, str] | None = None,
        http_client: httpx.Client | None = None,
        token_provider: SyncOIDCTokenProvider | None = None,
        client_name: str = "retcon-client",
    ) -> None:
        self._endpoint, self._audience = _resolve_endpoint_and_audience(
            base_url, endpoint_path, audience
        )
        cleaned_auth_header = auth_header.strip()
        if not cleaned_auth_header:
            raise ValueError("auth_header must be a non-empty header name")
        self._auth_header = cleaned_auth_header
        self._extra_headers = dict(extra_headers) if extra_headers is not None else {}
        self._client_name = client_name.strip() or "retcon-client"
        self._max_conflict_retries = max(0, int(max_conflict_retries))
        self._tokens = token_provider or SyncOIDCTokenProvider(auth_mode=auth_mode)
        self._owns_client = http_client is None
        limits = httpx.Limits(
            max_connections=max_connections,
            max_keepalive_connections=max_keepalive_connections,
        )
        self._http = http_client or httpx.Client(timeout=timeout, limits=limits)
        self._protocol_version = DEFAULT_MCP_PROTOCOL_VERSION
        self._session_id: str | None = None
        self._initialized = False
        self._init_result: dict[str, Any] | None = None
        self._init_lock = threading.Lock()
        self._req_ids = itertools.count(1)

    @property
    def endpoint(self) -> str:
        return self._endpoint

    @property
    def audience(self) -> str:
        return self._audience

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_client:
            self._http.close()

    def _next_id(self) -> int:
        return next(self._req_ids)

    def _build_headers(
        self,
        *,
        include_protocol_version: bool = True,
        protocol_version: str | None = None,
        session_id: str | None = None,
    ) -> dict[str, str]:
        headers = {
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
        }
        for key, value in self._extra_headers.items():
            _set_header_case_insensitive(headers, key, value)
        if include_protocol_version and protocol_version:
            _set_header_case_insensitive(headers, "MCP-Protocol-Version", protocol_version)
        if session_id:
            _set_header_case_insensitive(headers, "Mcp-Session-Id", session_id)
        token = self._tokens.get_token(self._audience)
        if token is not None:
            _set_header_case_insensitive(headers, self._auth_header, f"Bearer {token}")
        return headers

    def _post_checked(
        self,
        headers: dict[str, str],
        body: bytes,
        *,
        label: str,
    ) -> httpx.Response:
        try:
            resp = self._http.post(self._endpoint, headers=headers, content=body)
        except httpx.HTTPError as exc:
            raise MCPClientError(
                f"MCP {label} transport error: {type(exc).__name__}",
                code="TRANSPORT_ERROR",
                retryable=True,
            ) from exc
        return _check_http_status(
            resp,
            label=label,
            invalidate_token=lambda: self._tokens.invalidate(self._audience),
        )

    def _ensure_initialized(self) -> dict[str, Any]:
        with self._init_lock:
            if self._initialized:
                return dict(self._init_result or {})
            req_id = self._next_id()
            headers = self._build_headers(include_protocol_version=False)
            body = _encode_json_body(_initialize_payload(req_id, self._client_name))
            resp = self._post_checked(headers, body, label="initialize")
            sid = resp.headers.get("mcp-session-id") or None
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
            if not isinstance(result, Mapping):
                raise MCPClientError(
                    "MCP initialize returned invalid result object",
                    code="PROTOCOL_ERROR",
                    retryable=False,
                )
            init_result = dict(result)
            proto = init_result.get("protocolVersion")
            protocol_version = proto if isinstance(proto, str) else DEFAULT_MCP_PROTOCOL_VERSION

            # Best-effort notifications/initialized per Streamable HTTP spec.
            notif_headers = self._build_headers(
                include_protocol_version=True,
                protocol_version=protocol_version,
                session_id=sid,
            )
            notif_body = _encode_json_body(
                {"jsonrpc": "2.0", "method": "notifications/initialized"}
            )
            try:
                self._http.post(self._endpoint, headers=notif_headers, content=notif_body)
            except httpx.HTTPError as exc:
                _logger.debug("Ignoring notifications/initialized error: %s", type(exc).__name__)
            self._session_id = sid
            self._protocol_version = protocol_version
            self._init_result = init_result
            self._initialized = True
            return dict(init_result)

    def _snapshot_session(self) -> tuple[str, str | None]:
        with self._init_lock:
            return self._protocol_version, self._session_id

    def _reset_session_if_matches(self, session_id: str) -> None:
        with self._init_lock:
            if self._session_id == session_id:
                self._session_id = None
                self._initialized = False
                self._init_result = None

    def _rpc_call(
        self,
        method: str,
        params: dict[str, Any],
        *,
        label: str,
    ) -> dict[str, Any]:
        self._ensure_initialized()
        for session_attempt in range(2):
            req_id = self._next_id()
            protocol_version, session_id = self._snapshot_session()
            headers = self._build_headers(
                include_protocol_version=True,
                protocol_version=protocol_version,
                session_id=session_id,
            )
            body = _encode_json_body(
                {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params}
            )
            try:
                resp = self._post_checked(headers, body, label=label)
            except MCPClientError as exc:
                if (
                    session_attempt == 0
                    and session_id is not None
                    and exc.code in ("HTTP_400", "HTTP_404")
                ):
                    self._reset_session_if_matches(session_id)
                    self._ensure_initialized()
                    continue
                raise

            msg = _decode_jsonrpc_response(resp, req_id)
            if "error" in msg:
                err = msg["error"]
                detail = err.get("message") if isinstance(err, Mapping) else str(err)
                raise MCPClientError(
                    f"MCP protocol error calling {label}: {detail}",
                    code="RPC_ERROR",
                    retryable=False,
                )
            result = msg.get("result")
            if not isinstance(result, Mapping):
                raise MCPClientError(
                    f"MCP {label} returned invalid result object",
                    code="PROTOCOL_ERROR",
                    retryable=False,
                )
            return dict(result)

        raise MCPClientError(f"MCP {label} failed", code="MCP_ERROR")  # pragma: no cover

    def initialize(self) -> dict[str, Any]:
        """Perform the MCP ``initialize`` handshake once and return its JSON-RPC result dict."""
        return self._ensure_initialized()

    def list_tools(self) -> list[dict[str, Any]]:
        """Return the raw tool definition dicts advertised by ``tools/list``."""
        result = self._rpc_call("tools/list", {}, label="tools/list")
        tools = result.get("tools")
        if not isinstance(tools, list):
            raise MCPClientError(
                "MCP tools/list returned invalid tools list",
                code="PROTOCOL_ERROR",
                retryable=False,
            )
        return [dict(t) for t in tools if isinstance(t, Mapping)]

    def call_tool(
        self,
        name: str,
        arguments: dict[str, Any],
        *,
        retry_conflicts: bool = False,
    ) -> dict[str, Any]:
        """Invoke a named MCP tool, optionally retrying ``TURN_CONFLICT`` errors."""
        if not isinstance(arguments, Mapping):
            raise TypeError(
                f"arguments for tool {name!r} must be a mapping, got {type(arguments).__name__}"
            )
        encoded_args = encode_wire_value(arguments)
        attempts = (self._max_conflict_retries + 1) if retry_conflicts else 1
        for attempt in range(1, attempts + 1):
            try:
                result = self._rpc_call(
                    "tools/call",
                    {"name": name, "arguments": encoded_args},
                    label=f"tools/call({name})",
                )
                is_error, payload = _extract_tool_payload(result)
                if is_error:
                    raise_for_mcp_error(payload)
                return payload
            except MCPTurnConflictError:
                if attempt >= attempts:
                    raise
                time.sleep(_CONFLICT_BACKOFF_BASE_SECONDS * attempt)
        raise MCPTurnConflictError()  # pragma: no cover

    def begin_turn(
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
        return self.call_tool("begin_turn", args, retry_conflicts=False)

    def commit_turn(self, turn_id: str) -> dict[str, Any]:
        # commit_turn is idempotent per D31; retrying TURN_CONFLICT is safe.
        return self.call_tool("commit_turn", {"turn_id": turn_id}, retry_conflicts=True)

    def abort_turn(self, turn_id: str) -> dict[str, Any]:
        return self.call_tool("abort_turn", {"turn_id": turn_id}, retry_conflicts=False)

    def get_row(
        self,
        turn_id: str,
        table: str,
        key: dict[str, Any],
    ) -> dict[str, Any] | None:
        res = self.call_tool(
            f"get_{_table_tool_suffix(table)}",
            {"turn_id": turn_id, "key": key},
            retry_conflicts=True,
        )
        if not res.get("found"):
            return None
        row = res.get("row")
        return dict(row) if isinstance(row, Mapping) else None

    def query_rows(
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
        res = self.call_tool(
            f"query_{_table_tool_suffix(table)}",
            args,
            retry_conflicts=True,
        )
        rows = res.get("rows") or []
        return [dict(r) for r in rows if isinstance(r, Mapping)]

    def aggregate_rows(
        self,
        turn_id: str,
        table: str,
        op: str,
        *,
        column: str | None = None,
        where: dict[str, Any],
    ) -> dict[str, Any]:
        args: dict[str, Any] = {"turn_id": turn_id, "op": op, "where": where}
        if column is not None:
            args["column"] = column
        return self.call_tool(
            f"aggregate_{_table_tool_suffix(table)}",
            args,
            retry_conflicts=True,
        )

    def vector_search(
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
        res = self.call_tool(
            f"vector_search_{_table_tool_suffix(table)}",
            args,
            retry_conflicts=True,
        )
        rows = res.get("rows") or []
        return [dict(r) for r in rows if isinstance(r, Mapping)]

    def run_named_query(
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
        res = self.call_tool(tool_name, args, retry_conflicts=True)
        rows = res.get("rows") or []
        return [dict(r) for r in rows if isinstance(r, Mapping)]

    def insert_row(
        self,
        turn_id: str,
        table: str,
        row: dict[str, Any],
    ) -> dict[str, Any]:
        return self.call_tool(
            f"insert_{_table_tool_suffix(table)}",
            {"turn_id": turn_id, "row": row},
            retry_conflicts=False,
        )

    def update_row(
        self,
        turn_id: str,
        table: str,
        row: dict[str, Any],
    ) -> dict[str, Any]:
        return self.call_tool(
            f"update_{_table_tool_suffix(table)}",
            {"turn_id": turn_id, "row": row},
            retry_conflicts=False,
        )

    def delete_row(
        self,
        turn_id: str,
        table: str,
        key: dict[str, Any],
    ) -> dict[str, Any]:
        return self.call_tool(
            f"delete_{_table_tool_suffix(table)}",
            {"turn_id": turn_id, "key": key},
            retry_conflicts=False,
        )

    def send_handoff(
        self,
        turn_id: str,
        *,
        to_agent: str,
        payload: Any,
    ) -> dict[str, Any]:
        return self.call_tool(
            "send_handoff",
            {"turn_id": turn_id, "to_agent": to_agent, "payload": payload},
            retry_conflicts=False,
        )

    def receive_handoffs(
        self,
        *,
        to_agent: str | None = None,
        max_duration: str | float | datetime.timedelta = "1s",
        limit: int = 10,
    ) -> list[dict[str, Any]]:
        args: dict[str, Any] = {
            "max_duration": _format_receive_duration(max_duration),
            "limit": _validate_positive_int("limit", limit),
        }
        if to_agent is not None:
            args["to_agent"] = to_agent
        res = self.call_tool("receive_handoffs", args, retry_conflicts=False)
        handoffs = res.get("handoffs") or []
        return [dict(h) for h in handoffs if isinstance(h, Mapping)]
