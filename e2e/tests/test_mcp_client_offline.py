"""Offline unit tests for ``retcon_e2e.mcp_client`` (M14.1, D38).

Covers loopback HTTP transport, Cloud Run OIDC audience selection and custom
auth headers, token caching/refresh/invalidation without secret leakage,
structured MCP tool errors, JSON/SSE decoding, ``TURN_CONFLICT`` retry policy,
stateful session re-initialization, wire encoding, thread-safe concurrency,
deterministic shutdown, and client surface isolation (I1, I2, I11, I13).
"""

from __future__ import annotations

import ast
import base64
import datetime
import decimal
import inspect
import json
import sys
import threading
import time
import types
import uuid
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Self

import httpx
import pytest

from retcon_e2e import mcp_client as mcp_client_mod
from retcon_e2e.mcp_client import (
    AUTH_MODE_CLOUD_RUN,
    AUTH_MODE_NONE,
    DEFAULT_MCP_PROTOCOL_VERSION,
    VALID_AUTH_MODES,
    MCPAuthError,
    MCPClientError,
    MCPHandoffConsumedError,
    MCPQuarantinedError,
    MCPTurnConflictError,
    MCPUnknownTurnError,
    SyncOIDCTokenProvider,
    SyncStreamableHTTPMCPClient,
    encode_wire_value,
    raise_for_mcp_error,
)


def _make_jwt(claims: dict[str, Any]) -> str:
    def _b64url(obj: dict[str, Any]) -> str:
        raw = json.dumps(obj, separators=(",", ":")).encode("utf-8")
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")

    return f"{_b64url({'alg': 'RS256', 'typ': 'JWT'})}.{_b64url(claims)}.sig-secret-value"


def _rpc_tool_response(
    req_id: int,
    payload: dict[str, Any],
    *,
    is_error: bool = False,
    sse: bool = False,
    structured: bool = True,
) -> httpx.Response:
    result: dict[str, Any] = {"isError": is_error}
    if structured:
        result["structuredContent"] = payload
    else:
        result["content"] = [{"type": "text", "text": json.dumps(payload)}]
    msg = {"jsonrpc": "2.0", "id": req_id, "result": result}
    if sse:
        body = f": keepalive\nevent: message\ndata: {json.dumps(msg)}\n\n"
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, text=body)
    return httpx.Response(200, headers={"content-type": "application/json"}, json=msg)


def _ok_init_response(req_id: int, *, session_id: str | None = None) -> httpx.Response:
    headers = {"content-type": "application/json"}
    if session_id is not None:
        headers["Mcp-Session-Id"] = session_id
    return httpx.Response(
        200,
        headers=headers,
        json={
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": DEFAULT_MCP_PROTOCOL_VERSION,
                "serverInfo": {"name": "retcon-mcp"},
            },
        },
    )


def test_m14_1_i13_audience_auth_headers_and_token_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """I13: Audience resolution, auth mode validation, OIDC cache, and lazy default fetcher."""
    assert VALID_AUTH_MODES == frozenset({"cloud-run", "none"})

    with pytest.raises(ValueError, match="Unsupported auth_mode"):
        SyncOIDCTokenProvider(auth_mode="invalid")
    with pytest.raises(ValueError, match="Unsupported auth_mode"):
        SyncStreamableHTTPMCPClient("https://mcp.example.test", auth_mode="invalid")
    with pytest.raises(ValueError, match="base_url"):
        SyncStreamableHTTPMCPClient("   ", auth_mode=AUTH_MODE_NONE)
    with pytest.raises(ValueError, match="auth_header"):
        SyncStreamableHTTPMCPClient("http://127.0.0.1:9", auth_mode=AUTH_MODE_NONE, auth_header=" ")

    assert SyncOIDCTokenProvider(auth_mode=AUTH_MODE_NONE).auth_mode == AUTH_MODE_NONE
    assert (
        SyncOIDCTokenProvider(
            auth_mode=AUTH_MODE_NONE,
            token_fetcher=lambda _aud: pytest.fail("AUTH_MODE_NONE must not invoke token_fetcher"),
        ).get_token("https://x")
        is None
    )

    cases = [
        (
            "https://mcp.example.test",
            "/mcp",
            None,
            "https://mcp.example.test/mcp",
            "https://mcp.example.test",
        ),
        (
            "https://mcp.example.test/",
            "/mcp",
            None,
            "https://mcp.example.test/mcp",
            "https://mcp.example.test",
        ),
        (
            "https://mcp.example.test/mcp",
            "/mcp",
            None,
            "https://mcp.example.test/mcp",
            "https://mcp.example.test",
        ),
        (
            "https://mcp.example.test/mcp/",
            "mcp",
            None,
            "https://mcp.example.test/mcp",
            "https://mcp.example.test",
        ),
        (
            "https://mcp.example.test/v2",
            "/v2",
            "https://aud.example.test/",
            "https://mcp.example.test/v2",
            "https://aud.example.test",
        ),
        (
            "https://mcp.example.test",
            "/mcp",
            "   ",
            "https://mcp.example.test/mcp",
            "https://mcp.example.test",
        ),
    ]
    with httpx.Client(transport=httpx.MockTransport(lambda _r: httpx.Response(200))) as http:
        for base_url, path, audience, exp_endpoint, exp_audience in cases:
            with SyncStreamableHTTPMCPClient(
                base_url,
                auth_mode=AUTH_MODE_NONE,
                endpoint_path=path,
                audience=audience,
                http_client=http,
            ) as client:
                assert client.endpoint == exp_endpoint
                assert client.audience == exp_audience

    # Token cache, 60s pre-expiry refresh, opaque fallback TTL, and invalidation.
    now = int(time.time())
    tok_expiring = _make_jwt({"email": "sa@example.test", "exp": now + 10})
    tok_fresh = _make_jwt({"email": "sa@example.test", "exp": now + 3600})
    tok_opaque = "opaque-non-jwt-token"
    tok_bad_jwt = "hdr.!!!not-base64!!!.sig"
    queued = [tok_expiring, tok_fresh, tok_opaque, tok_bad_jwt]
    mint_calls: list[str] = []

    def _fetch(aud: str) -> str:
        mint_calls.append(aud)
        return queued.pop(0)

    provider = SyncOIDCTokenProvider(auth_mode=AUTH_MODE_CLOUD_RUN, token_fetcher=_fetch)
    assert provider.auth_mode == AUTH_MODE_CLOUD_RUN
    assert provider.get_token("https://mcp.example.test") == tok_expiring
    assert provider.get_token("https://mcp.example.test") == tok_fresh
    assert provider.get_token("https://mcp.example.test") == tok_fresh
    provider.invalidate("https://mcp.example.test")
    assert provider.get_token("https://mcp.example.test") == tok_opaque
    assert provider.get_token("https://mcp.example.test") == tok_opaque
    assert provider.get_token("https://mcp-b.example.test") == tok_bad_jwt
    assert mint_calls == [
        "https://mcp.example.test",
        "https://mcp.example.test",
        "https://mcp.example.test",
        "https://mcp-b.example.test",
    ]

    # Empty or raising token fetcher becomes MCPAuthError without leaking secret message.
    empty_provider = SyncOIDCTokenProvider(token_fetcher=lambda _aud: "")
    with pytest.raises(MCPAuthError) as empty_exc:
        empty_provider.get_token("https://mcp.example.test")
    assert empty_exc.value.code == "UNAUTHENTICATED"
    assert empty_exc.value.stop is True

    secret_token = "super-secret-bearer-12345"

    def _boom(_aud: str) -> str:
        raise RuntimeError(f"failed with {secret_token}")

    boom_provider = SyncOIDCTokenProvider(token_fetcher=_boom)
    with pytest.raises(MCPAuthError) as boom_exc:
        boom_provider.get_token("https://mcp.example.test")
    assert boom_exc.value.code == "UNAUTHENTICATED"
    assert "RuntimeError" in str(boom_exc.value)
    assert secret_token not in str(boom_exc.value)

    # Lazy default fetcher delegates to google.oauth2.id_token.fetch_id_token(Request(), audience).
    fetched_args: list[tuple[str, str]] = []

    class _FakeRequest:
        marker = "req-marker"

    def _fake_fetch_id_token(request: Any, audience: str) -> str:
        fetched_args.append((getattr(request, "marker", ""), audience))
        return tok_fresh

    fake_google = types.ModuleType("google")
    fake_auth = types.ModuleType("google.auth")
    fake_transport = types.ModuleType("google.auth.transport")
    fake_requests = types.ModuleType("google.auth.transport.requests")
    fake_requests.Request = _FakeRequest  # type: ignore[attr-defined]
    fake_oauth2 = types.ModuleType("google.oauth2")
    fake_id_token = types.ModuleType("google.oauth2.id_token")
    fake_id_token.fetch_id_token = _fake_fetch_id_token  # type: ignore[attr-defined]
    fake_oauth2.id_token = fake_id_token  # type: ignore[attr-defined]
    for mod_name, mod in (
        ("google", fake_google),
        ("google.auth", fake_auth),
        ("google.auth.transport", fake_transport),
        ("google.auth.transport.requests", fake_requests),
        ("google.oauth2", fake_oauth2),
        ("google.oauth2.id_token", fake_id_token),
    ):
        monkeypatch.setitem(sys.modules, mod_name, mod)

    default_provider = SyncOIDCTokenProvider(auth_mode=AUTH_MODE_CLOUD_RUN)
    assert default_provider.get_token("https://mcp.example.test") == tok_fresh
    assert fetched_args == [("req-marker", "https://mcp.example.test")]


def test_m14_1_i1_i2_i11_i13_lifecycle_structured_errors_sse_and_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """I1, I2, I11, I13: Tool calls, custom auth headers, structured errors, SSE, and retry rules."""
    monkeypatch.setattr(mcp_client_mod, "_CONFLICT_BACKOFF_BASE_SECONDS", 0.0)

    # Direct raise_for_mcp_error mapping.
    with pytest.raises(MCPQuarantinedError) as e_q:
        raise_for_mcp_error({"error": "QUARANTINED", "message": "row poisoned"})
    assert (e_q.value.code, e_q.value.retryable, e_q.value.stop, e_q.value.message) == (
        "QUARANTINED",
        False,
        True,
        "row poisoned",
    )
    with pytest.raises(MCPHandoffConsumedError) as e_h:
        raise_for_mcp_error({"error": "HANDOFF_CONSUMED", "message": "already used"})
    assert (e_h.value.code, e_h.value.retryable, e_h.value.stop) == (
        "HANDOFF_CONSUMED",
        False,
        True,
    )
    with pytest.raises(MCPTurnConflictError) as e_c:
        raise_for_mcp_error({"error": "TURN_CONFLICT"})
    assert (e_c.value.code, e_c.value.retryable, e_c.value.stop) == ("TURN_CONFLICT", True, False)
    with pytest.raises(MCPUnknownTurnError) as e_u:
        raise_for_mcp_error({"error": "UNKNOWN_TURN"})
    assert (e_u.value.code, e_u.value.retryable, e_u.value.stop) == ("UNKNOWN_TURN", False, False)
    for auth_code in ("UNAUTHENTICATED", "FORBIDDEN_AGENT"):
        with pytest.raises(MCPAuthError) as e_a:
            raise_for_mcp_error({"error": auth_code, "message": "denied"})
        assert (e_a.value.code, e_a.value.retryable, e_a.value.stop) == (auth_code, False, True)
    with pytest.raises(MCPClientError) as e_tr:
        raise_for_mcp_error(
            {"error": "TRANSIENT_ERROR", "retryable": True, "stop": False, "message": "retry"}
        )
    assert type(e_tr.value) is MCPClientError
    assert (e_tr.value.code, e_tr.value.retryable, e_tr.value.stop) == (
        "TRANSIENT_ERROR",
        True,
        False,
    )
    with pytest.raises(MCPClientError) as e_def:
        raise_for_mcp_error({})
    assert (e_def.value.code, e_def.value.message) == ("MCP_ERROR", "MCP_ERROR")

    now = int(time.time())
    tok_first = _make_jwt({"email": "sa@example.test", "exp": now + 3600})
    tok_second = _make_jwt({"email": "sa@example.test", "exp": now + 7200})
    queued_tokens = [tok_first, tok_second]
    provider = SyncOIDCTokenProvider(
        auth_mode=AUTH_MODE_CLOUD_RUN,
        token_fetcher=lambda _aud: queued_tokens.pop(0),
    )

    conflict_err = {
        "error": "TURN_CONFLICT",
        "retryable": True,
        "stop": False,
        "message": "version mismatch",
    }
    init_calls = 0
    tool_counts: dict[str, int] = {}
    seen_headers: list[dict[str, str]] = []
    seen_args: list[tuple[str, dict[str, Any]]] = []
    force_conflict: set[str] = set()
    fail_mode: dict[str, str] = {}

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal init_calls
        seen_headers.append({k.lower(): v for k, v in request.headers.items()})
        body = json.loads(request.content.decode("utf-8"))
        method = body.get("method")
        req_id = body.get("id")
        if method == "initialize":
            init_calls += 1
            return _ok_init_response(req_id)
        if method == "notifications/initialized":
            raise httpx.ConnectError("best-effort notification failure")
        if method == "tools/list":
            return httpx.Response(
                200,
                headers={"content-type": "application/json"},
                json={
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "tools": [{"name": "begin_turn", "inputSchema": {"type": "object"}}]
                    },
                },
            )
        assert method == "tools/call"
        name = body["params"]["name"]
        args = body["params"]["arguments"]
        tool_counts[name] = tool_counts.get(name, 0) + 1
        seen_args.append((name, args))

        mode = fail_mode.pop(name, None)
        if mode == "connect":
            raise httpx.ConnectError("network down")
        if mode == "500":
            return httpx.Response(500, text="server error")
        if mode == "429":
            return httpx.Response(429, text="rate limited")
        if mode == "404":
            return httpx.Response(404, text="not found")
        if mode == "401":
            return httpx.Response(401, text=f"unauthorized {tok_first}")
        if mode == "403":
            return httpx.Response(403, text=f"forbidden {tok_second}")
        if mode == "quarantined":
            return _rpc_tool_response(
                req_id,
                {"error": "QUARANTINED", "retryable": False, "stop": True, "message": "poisoned"},
                is_error=True,
                structured=False,
            )
        if mode == "plain_text_err":
            return httpx.Response(
                200,
                headers={"content-type": "application/json"},
                json={
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"isError": True, "content": [{"type": "text", "text": "raw boom"}]},
                },
            )
        if mode == "scalar_text":
            return httpx.Response(
                200,
                headers={"content-type": "application/json"},
                json={
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"isError": False, "content": [{"type": "text", "text": "[1, 2]"}]},
                },
            )
        if mode == "empty_text":
            return httpx.Response(
                200,
                headers={"content-type": "application/json"},
                json={
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"isError": False, "content": [{"type": "text", "text": "   "}]},
                },
            )
        if name in force_conflict:
            return _rpc_tool_response(req_id, conflict_err, is_error=True, sse=True)

        if name == "get_app__Assets":
            if tool_counts[name] == 1:
                return _rpc_tool_response(req_id, conflict_err, is_error=True, sse=True)
            if args["key"]["AssetId"] == "missing":
                return _rpc_tool_response(req_id, {"found": False, "row": None})
            return _rpc_tool_response(
                req_id, {"found": True, "row": {"AssetId": "a1", "State": "ACTIVE"}}, sse=True
            )
        if name == "begin_turn":
            return _rpc_tool_response(
                req_id,
                {
                    "turn_id": "t-1",
                    "agent_id": args["agent_id"],
                    "run_id": args.get("run_id", "r-1"),
                    "turn_seq": 0,
                    "prev_step_id": None,
                },
            )
        if name == "aggregate_Records":
            if not args.get("where"):
                return _rpc_tool_response(
                    req_id,
                    {
                        "error": "UNBOUNDED_QUERY",
                        "retryable": False,
                        "stop": False,
                        "message": "where required",
                    },
                    is_error=True,
                )
            if tool_counts[name] == 1:
                return _rpc_tool_response(req_id, conflict_err, is_error=True)
            return _rpc_tool_response(req_id, {"op": "SUM", "column": "Amount", "value": 42})
        if name == "run_entity_links":
            if tool_counts[name] == 1:
                return _rpc_tool_response(req_id, conflict_err, is_error=True)
            return _rpc_tool_response(
                req_id, {"rows": [{"SrcId": "e1", "DstId": "e2"}], "count": 1}
            )
        if name in ("insert_app__Assets", "update_app__Assets"):
            op = name.split("_", 1)[0].upper()
            return _rpc_tool_response(req_id, {"staged": True, "op": op, "table": "app.Assets"})
        if name == "send_handoff":
            return _rpc_tool_response(req_id, {"handoff_id": "ho-1", "to_agent": args["to_agent"]})
        if name == "commit_turn":
            if tool_counts[name] == 1:
                return _rpc_tool_response(req_id, conflict_err, is_error=True)
            return _rpc_tool_response(
                req_id,
                {
                    "turn_id": args["turn_id"],
                    "step_id": "s-1",
                    "commit_ts": "2026-12-29T12:34:56.123456789Z",
                    "run_id": "r-1",
                    "turn_seq": 0,
                },
            )
        if name == "abort_turn":
            return _rpc_tool_response(req_id, {"turn_id": args["turn_id"], "aborted": True})
        raise AssertionError(f"Unexpected tool: {name}")

    with (
        httpx.Client(transport=httpx.MockTransport(_handler)) as http,
        SyncStreamableHTTPMCPClient(
            "https://mcp.example.test/mcp",
            auth_mode=AUTH_MODE_CLOUD_RUN,
            auth_header="X-Serverless-Authorization",
            extra_headers={"Authorization": "Bearer outer", "x-serverless-authorization": "stale"},
            http_client=http,
            token_provider=provider,
            max_conflict_retries=2,
        ) as client,
    ):
        assert client.initialize() == client.initialize()
        assert init_calls == 1
        assert "mcp-protocol-version" not in seen_headers[0]
        assert seen_headers[0]["x-serverless-authorization"] == f"Bearer {tok_first}"
        assert seen_headers[0]["authorization"] == "Bearer outer"

        assert client.list_tools() == [{"name": "begin_turn", "inputSchema": {"type": "object"}}]
        assert seen_headers[-1]["mcp-protocol-version"] == DEFAULT_MCP_PROTOCOL_VERSION

        begun = client.begin_turn(
            agent_id="worker-1", run_id="r-1", handoff_id="ho-0", kind="IMPORT"
        )
        assert begun["turn_id"] == "t-1"
        assert seen_args[-1][1] == {
            "agent_id": "worker-1",
            "kind": "IMPORT",
            "run_id": "r-1",
            "handoff_id": "ho-0",
        }

        assert client.get_row("t-1", "app.Assets", {"AssetId": "a1"}) == {
            "AssetId": "a1",
            "State": "ACTIVE",
        }
        assert tool_counts["get_app__Assets"] == 2
        assert client.get_row("t-1", "app.Assets", {"AssetId": "missing"}) is None

        assert client.aggregate_rows(
            "t-1", "Records", "SUM", column="Amount", where={"EntityId": "e1"}
        ) == {"op": "SUM", "column": "Amount", "value": 42}
        assert tool_counts["aggregate_Records"] == 2
        with pytest.raises(MCPClientError) as agg_exc:
            client.aggregate_rows("t-1", "Records", "COUNT", where={})
        assert agg_exc.value.code == "UNBOUNDED_QUERY"

        assert client.run_named_query("t-1", "entity_links", params={"eid": "e1"}) == [
            {"SrcId": "e1", "DstId": "e2"}
        ]
        assert client.run_named_query("t-1", "run_entity_links") == [{"SrcId": "e1", "DstId": "e2"}]
        assert tool_counts["run_entity_links"] == 3

        assert client.insert_row("t-1", "app.Assets", {"AssetId": "a2"})["op"] == "INSERT"
        assert client.update_row("t-1", "app.Assets", {"AssetId": "a2"})["op"] == "UPDATE"
        assert client.send_handoff("t-1", to_agent="worker-2", payload={"k": 1}) == {
            "handoff_id": "ho-1",
            "to_agent": "worker-2",
        }

        committed = client.commit_turn("t-1")
        assert committed["commit_ts"] == "2026-12-29T12:34:56.123456789Z"
        assert tool_counts["commit_turn"] == 2
        assert client.abort_turn("t-1") == {"turn_id": "t-1", "aborted": True}

        # Text-content edge payloads.
        fail_mode["begin_turn"] = "plain_text_err"
        with pytest.raises(MCPClientError, match="raw boom"):
            client.call_tool("begin_turn", {"agent_id": "a"})
        fail_mode["begin_turn"] = "scalar_text"
        assert client.call_tool("begin_turn", {"agent_id": "a"}) == {"value": [1, 2]}
        fail_mode["begin_turn"] = "empty_text"
        assert client.call_tool("begin_turn", {"agent_id": "a"}) == {}

        # Exhausted TURN_CONFLICT retries on a read tool.
        before_read = tool_counts["get_app__Assets"]
        force_conflict.add("get_app__Assets")
        try:
            with pytest.raises(MCPTurnConflictError):
                client.get_row("t-1", "app.Assets", {"AssetId": "a1"})
        finally:
            force_conflict.remove("get_app__Assets")
        assert tool_counts["get_app__Assets"] == before_read + 3

        # Zero retries on staging, begin_turn, and abort_turn.
        non_retry_calls: list[tuple[str, Callable[[], Any]]] = [
            (
                "insert_app__Assets",
                lambda: client.insert_row("t-1", "app.Assets", {"AssetId": "x"}),
            ),
            (
                "update_app__Assets",
                lambda: client.update_row("t-1", "app.Assets", {"AssetId": "x"}),
            ),
            ("send_handoff", lambda: client.send_handoff("t-1", to_agent="a", payload={})),
            ("begin_turn", lambda: client.begin_turn(agent_id="a")),
            ("abort_turn", lambda: client.abort_turn("t-1")),
        ]
        for tool_name, fn in non_retry_calls:
            before = tool_counts[tool_name]
            force_conflict.add(tool_name)
            try:
                with pytest.raises(MCPTurnConflictError):
                    fn()
            finally:
                force_conflict.remove(tool_name)
            assert tool_counts[tool_name] == before + 1, f"{tool_name} must not retry"

        # Transport, 500, 429, stateless 404, and QUARANTINED are never retried.
        for mode, exp_code, exp_retryable in (
            ("connect", "TRANSPORT_ERROR", True),
            ("500", "HTTP_500", True),
            ("429", "HTTP_429", True),
            ("404", "HTTP_404", False),
        ):
            before = tool_counts["get_app__Assets"]
            fail_mode["get_app__Assets"] = mode
            with pytest.raises(MCPClientError) as exc:
                client.get_row("t-1", "app.Assets", {"AssetId": "a1"})
            assert exc.value.code == exp_code
            assert exc.value.retryable is exp_retryable
            assert tool_counts["get_app__Assets"] == before + 1

        before_commit = tool_counts["commit_turn"]
        fail_mode["commit_turn"] = "quarantined"
        with pytest.raises(MCPQuarantinedError):
            client.commit_turn("t-1")
        assert tool_counts["commit_turn"] == before_commit + 1

        # 401/403 invalidate cached token and never leak token or body text.
        fail_mode["commit_turn"] = "401"
        with pytest.raises(MCPAuthError) as e401:
            client.commit_turn("t-1")
        assert e401.value.code == "UNAUTHENTICATED"
        assert tok_first not in str(e401.value)

        fail_mode["commit_turn"] = "403"
        with pytest.raises(MCPAuthError) as e403:
            client.commit_turn("t-1")
        assert e403.value.code == "FORBIDDEN_AGENT"
        assert tok_second not in str(e403.value)
        assert queued_tokens == []


def test_m14_1_i1_stateful_session_reinit_and_protocol_errors() -> None:
    """I1: Stateful Mcp-Session-Id re-init on 400/404 and protocol/SSE error handling."""
    session_counter = 0
    next_expire_status: list[int] = [404]

    def _stateful_handler(request: httpx.Request) -> httpx.Response:
        nonlocal session_counter
        body = json.loads(request.content.decode("utf-8"))
        if body.get("method") == "initialize":
            session_counter += 1
            return _ok_init_response(body["id"], session_id=f"sid-{session_counter}")
        if body.get("method") == "notifications/initialized":
            return httpx.Response(202)
        assert request.headers.get("mcp-session-id") == f"sid-{session_counter}"
        if next_expire_status:
            return httpx.Response(next_expire_status.pop(0), text="expired")
        return _rpc_tool_response(body["id"], {"found": True, "row": {"EntityId": "e1"}})

    with (
        httpx.Client(transport=httpx.MockTransport(_stateful_handler)) as http,
        SyncStreamableHTTPMCPClient(
            "http://127.0.0.1:8080", auth_mode=AUTH_MODE_NONE, http_client=http
        ) as client,
    ):
        assert client.get_row("t-1", "Entities", {"EntityId": "e1"}) == {"EntityId": "e1"}
        assert session_counter == 2
        next_expire_status.append(400)
        assert client.get_row("t-1", "Entities", {"EntityId": "e1"}) == {"EntityId": "e1"}
        assert session_counter == 3

    # Persistent HTTP 404 on stateful session re-initializes only once and then raises HTTP_404.
    persistent_inits = 0

    def _always_404_handler(request: httpx.Request) -> httpx.Response:
        nonlocal persistent_inits
        body = json.loads(request.content.decode("utf-8"))
        if body.get("method") == "initialize":
            persistent_inits += 1
            return _ok_init_response(body["id"], session_id=f"sid-p-{persistent_inits}")
        if body.get("method") == "notifications/initialized":
            return httpx.Response(202)
        return httpx.Response(404, text="still missing")

    with (
        httpx.Client(transport=httpx.MockTransport(_always_404_handler)) as http,
        SyncStreamableHTTPMCPClient(
            "http://127.0.0.1:8080", auth_mode=AUTH_MODE_NONE, http_client=http
        ) as client,
        pytest.raises(MCPClientError) as p_exc,
    ):
        client.get_row("t-1", "Entities", {"EntityId": "e1"})
    assert p_exc.value.code == "HTTP_404"
    assert persistent_inits == 2

    # Multi-event SSE picks matching req_id (and handles no-space data: plus CRLF).
    def _sse_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        if body.get("method") == "initialize":
            return _ok_init_response(body["id"])
        if body.get("method") == "notifications/initialized":
            return httpx.Response(202)
        req_id = body["id"]
        other = json.dumps(
            {"jsonrpc": "2.0", "id": req_id + 99, "result": {"structuredContent": {"wrong": True}}}
        )
        target = json.dumps(
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"structuredContent": {"found": True, "row": {"EntityId": "matched"}}},
            }
        )
        sse_body = f"data:not-json\r\n\r\ndata:{other}\r\n\r\ndata: {target}\r\n\r\n"
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, text=sse_body)

    with (
        httpx.Client(transport=httpx.MockTransport(_sse_handler)) as http,
        SyncStreamableHTTPMCPClient(
            "http://127.0.0.1:8080", auth_mode=AUTH_MODE_NONE, http_client=http
        ) as client,
    ):
        assert client.get_row("t-1", "Entities", {"EntityId": "e1"}) == {"EntityId": "matched"}

    # Protocol / JSON-RPC errors.
    def _check_proto_error(
        tool_resp: httpx.Response, expected_code: str, *, call_list: bool = False
    ) -> None:
        def _handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            if body.get("method") == "initialize":
                return _ok_init_response(body["id"])
            if body.get("method") == "notifications/initialized":
                return httpx.Response(202)
            return tool_resp

        with (
            httpx.Client(transport=httpx.MockTransport(_handler)) as http,
            SyncStreamableHTTPMCPClient(
                "http://127.0.0.1:8080", auth_mode=AUTH_MODE_NONE, http_client=http
            ) as client,
        ):
            with pytest.raises(MCPClientError) as exc:
                if call_list:
                    client.list_tools()
                else:
                    client.call_tool("begin_turn", {"agent_id": "a"})
            assert exc.value.code == expected_code

    _check_proto_error(
        httpx.Response(
            200,
            headers={"content-type": "application/json"},
            json={"jsonrpc": "2.0", "id": 1, "error": {"code": -32601, "message": "unknown"}},
        ),
        "RPC_ERROR",
    )
    _check_proto_error(
        httpx.Response(
            200,
            headers={"content-type": "application/json"},
            json={"jsonrpc": "2.0", "id": 1, "result": "bad"},
        ),
        "PROTOCOL_ERROR",
    )
    _check_proto_error(
        httpx.Response(200, headers={"content-type": "application/json"}, text="{not-json"),
        "PROTOCOL_ERROR",
    )
    _check_proto_error(
        httpx.Response(200, headers={"content-type": "application/json"}, json=[1, 2, 3]),
        "PROTOCOL_ERROR",
    )
    _check_proto_error(
        httpx.Response(
            200, headers={"content-type": "text/event-stream"}, text=": only comment\n\n"
        ),
        "PROTOCOL_ERROR",
    )
    _check_proto_error(
        httpx.Response(
            200,
            headers={"content-type": "application/json"},
            json={"jsonrpc": "2.0", "id": 1, "result": {"tools": "bad"}},
        ),
        "PROTOCOL_ERROR",
        call_list=True,
    )

    # Initialize JSON-RPC error and invalid result.
    for init_body in (
        {"jsonrpc": "2.0", "id": 1, "error": {"message": "init boom"}},
        {"jsonrpc": "2.0", "id": 1, "result": "not-a-dict"},
    ):
        with (
            httpx.Client(
                transport=httpx.MockTransport(
                    lambda _r, b=init_body: httpx.Response(
                        200, headers={"content-type": "application/json"}, json=b
                    )
                )
            ) as http,
            SyncStreamableHTTPMCPClient(
                "http://127.0.0.1:8080", auth_mode=AUTH_MODE_NONE, http_client=http
            ) as client,
            pytest.raises(MCPClientError) as exc,
        ):
            client.initialize()
        assert exc.value.code == "PROTOCOL_ERROR"


def test_m14_1_i1_wire_encoding_and_validation_before_send() -> None:
    """I1: Pure-Python wire encoding and pre-send rejection of invalid payloads."""

    class _NanoDatetime(datetime.datetime):
        def __new__(cls, *args: Any, nanosecond: int = 0, **kwargs: Any) -> Self:
            obj = super().__new__(cls, *args, **kwargs)
            obj._nanosecond = nanosecond  # type: ignore[attr-defined]
            return obj

        @property
        def nanosecond(self) -> int:
            return int(self._nanosecond)  # type: ignore[attr-defined]

    from google.api_core import datetime_helpers

    uid = uuid.UUID("550E8400-E29B-41D4-A716-446655440000")
    dt_offset = datetime.datetime(
        2026, 12, 29, 14, 0, 0, 250000, tzinfo=datetime.timezone(datetime.timedelta(hours=2))
    )
    dt_nano = _NanoDatetime(2026, 12, 29, 12, 0, 0, nanosecond=123456789, tzinfo=datetime.UTC)
    dt_spanner_nano = datetime_helpers.DatetimeWithNanoseconds(
        2026,
        12,
        29,
        14,
        0,
        0,
        nanosecond=123456780,
        tzinfo=datetime.timezone(datetime.timedelta(hours=2)),
    )
    dt_whole = datetime.datetime(2026, 12, 29, 12, 0, 0, tzinfo=datetime.UTC)

    assert encode_wire_value(
        {
            "none": None,
            "str": "hi",
            "int": 42,
            "bool": True,
            "float": 1.5,
            "uuid": uid,
            "dt_offset": dt_offset,
            "dt_nano": dt_nano,
            "dt_spanner_nano": dt_spanner_nano,
            "dt_whole": dt_whole,
            "date": datetime.date(2026, 3, 5),
            "dec": decimal.Decimal("12.340"),
            "bytes": b"3q2+7w==",
            "empty_bytes": b"",
            "marker": {"$commit_timestamp": True},
            "seq": (1, uid),
        }
    ) == {
        "none": None,
        "str": "hi",
        "int": 42,
        "bool": True,
        "float": 1.5,
        "uuid": "550e8400-e29b-41d4-a716-446655440000",
        "dt_offset": "2026-12-29T12:00:00.25Z",
        "dt_nano": "2026-12-29T12:00:00.123456789Z",
        "dt_spanner_nano": "2026-12-29T12:00:00.12345678Z",
        "dt_whole": "2026-12-29T12:00:00Z",
        "date": "2026-03-05",
        "dec": "12.340",
        "bytes": "3q2+7w==",
        "empty_bytes": "",
        "marker": {"$commit_timestamp": True},
        "seq": [1, "550e8400-e29b-41d4-a716-446655440000"],
    }

    for bad_val in (
        float("nan"),
        float("inf"),
        float("-inf"),
        decimal.Decimal("NaN"),
        decimal.Decimal("Infinity"),
        datetime.datetime(2026, 1, 1, 0, 0, 0),
        b"not-base64!",
    ):
        with pytest.raises(ValueError):
            encode_wire_value(bad_val)
    with pytest.raises(TypeError):
        encode_wire_value({1: "non-str-key"})
    with pytest.raises(TypeError):
        encode_wire_value(object())

    sent_bodies: list[dict[str, Any]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        if body.get("method") == "initialize":
            return _ok_init_response(body["id"])
        if body.get("method") == "notifications/initialized":
            return httpx.Response(202)
        sent_bodies.append(body)
        return _rpc_tool_response(body["id"], {"found": True, "row": {"EntityId": str(uid)}})

    with (
        httpx.Client(transport=httpx.MockTransport(_handler)) as http,
        SyncStreamableHTTPMCPClient(
            "http://127.0.0.1:8080", auth_mode=AUTH_MODE_NONE, http_client=http
        ) as client,
    ):
        with pytest.raises(TypeError, match="mapping"):
            client.call_tool("insert_Entities", ["not-a-dict"])  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="Non-finite float"):
            client.call_tool("insert_Entities", {"turn_id": "t-1", "row": {"Score": float("nan")}})
        assert sent_bodies == []

        client.get_row("t-1", "Entities", {"EntityId": uid})
        assert sent_bodies[-1]["params"]["arguments"]["key"]["EntityId"] == str(uid)


def test_m14_1_i1_i13_concurrency_single_flight_and_unique_ids() -> None:
    """I1, I13: Single-flight initialize & token fetch plus unique request IDs across 16 threads."""
    lock = threading.Lock()
    init_count = 0
    token_count = 0
    seen_req_ids: list[int] = []
    tok = _make_jwt({"email": "worker@example.test", "exp": int(time.time()) + 3600})

    def _fetch(_aud: str) -> str:
        nonlocal token_count
        with lock:
            token_count += 1
        return tok

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal init_count
        body = json.loads(request.content.decode("utf-8"))
        method = body.get("method")
        if method == "initialize":
            with lock:
                init_count += 1
            return _ok_init_response(body["id"])
        if method == "notifications/initialized":
            return httpx.Response(202)
        with lock:
            seen_req_ids.append(body["id"])
        eid = body["params"]["arguments"]["key"]["EntityId"]
        return _rpc_tool_response(body["id"], {"found": True, "row": {"EntityId": eid}})

    worker_count = 16
    barrier = threading.Barrier(worker_count)
    results: dict[int, dict[str, Any] | None] = {}
    errors: list[Exception] = []

    def _worker(c: SyncStreamableHTTPMCPClient, idx: int) -> None:
        try:
            barrier.wait(timeout=5.0)
            results[idx] = c.get_row(f"t-{idx}", "Entities", {"EntityId": f"e-{idx}"})
        except Exception as exc:  # noqa: BLE001
            with lock:
                errors.append(exc)

    provider = SyncOIDCTokenProvider(auth_mode=AUTH_MODE_CLOUD_RUN, token_fetcher=_fetch)
    with (
        httpx.Client(transport=httpx.MockTransport(_handler)) as http,
        SyncStreamableHTTPMCPClient(
            "https://mcp.example.test",
            auth_mode=AUTH_MODE_CLOUD_RUN,
            http_client=http,
            token_provider=provider,
        ) as client,
    ):
        threads = [threading.Thread(target=_worker, args=(client, i)) for i in range(worker_count)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10.0)

    assert errors == []
    assert init_count == 1
    assert token_count == 1
    assert len(set(seen_req_ids)) == worker_count
    assert all(results[i] == {"EntityId": f"e-{i}"} for i in range(worker_count))


def test_m14_1_i1_loopback_http_and_deterministic_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """I1: Real loopback HTTP transport, pool limits, and deterministic owned vs injected shutdown."""
    captured_limits: list[httpx.Limits | None] = []
    real_client_cls = httpx.Client

    def _recording_client(*args: Any, **kwargs: Any) -> httpx.Client:
        captured_limits.append(kwargs.get("limits"))
        return real_client_cls(*args, **kwargs)

    monkeypatch.setattr(httpx, "Client", _recording_client)

    lock = threading.Lock()
    observed_auth_headers: list[str | None] = []
    observed_client_names: list[str] = []

    class _LoopbackHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            assert self.path == "/mcp"
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            body = json.loads(raw.decode("utf-8"))
            with lock:
                observed_auth_headers.append(self.headers.get("Authorization"))
            method = body.get("method")
            if method == "initialize":
                with lock:
                    observed_client_names.append(body["params"]["clientInfo"]["name"])
                resp_bytes = json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": {"protocolVersion": DEFAULT_MCP_PROTOCOL_VERSION},
                    }
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp_bytes)))
                self.end_headers()
                self.wfile.write(resp_bytes)
                return
            if method == "notifications/initialized":
                self.send_response(202)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            eid = body["params"]["arguments"]["key"]["EntityId"]
            resp_bytes = json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": body["id"],
                    "result": {
                        "isError": False,
                        "structuredContent": {"found": True, "row": {"EntityId": eid}},
                    },
                }
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(resp_bytes)))
            self.end_headers()
            self.wfile.write(resp_bytes)

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _LoopbackHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base_url = f"http://127.0.0.1:{port}"
        with SyncStreamableHTTPMCPClient(base_url, auth_mode=AUTH_MODE_NONE) as client:
            owned_http = client._http
            assert not owned_http.is_closed
            assert client.get_row("t-1", "Entities", {"EntityId": "e-loop"}) == {
                "EntityId": "e-loop"
            }
        assert owned_http.is_closed
        client.close()  # idempotent
        with pytest.raises(RuntimeError, match="closed"):
            client.get_row("t-1", "Entities", {"EntityId": "e-after-close"})

        # Context manager closes owned client on exception too.
        with (
            pytest.raises(KeyError),
            SyncStreamableHTTPMCPClient(base_url, auth_mode=AUTH_MODE_NONE) as exc_client,
        ):
            exc_http = exc_client._http
            raise KeyError("boom")
        assert exc_http.is_closed

        # Injected client stays open after close().
        with real_client_cls() as injected:
            with SyncStreamableHTTPMCPClient(
                base_url, auth_mode=AUTH_MODE_NONE, http_client=injected
            ) as borrowed:
                assert borrowed.get_row("t-1", "Entities", {"EntityId": "e-inj"}) == {
                    "EntityId": "e-inj"
                }
            assert not injected.is_closed
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5.0)

    assert len(captured_limits) == 2
    lim = captured_limits[0]
    assert lim is not None
    assert (lim.max_connections, lim.max_keepalive_connections) == (64, 32)
    assert all(h is None for h in observed_auth_headers)
    assert observed_client_names == ["retcon-e2e-test-client", "retcon-e2e-test-client"]


def test_m14_1_i1_client_surface_and_import_isolation() -> None:
    """I1: Test-only client imports no private engine or demo module and keeps surface minimal."""
    source_path = Path(inspect.getsourcefile(mcp_client_mod) or "")
    tree = ast.parse(source_path.read_text(encoding="utf-8"), filename=str(source_path))
    forbidden_roots = {"retcon", "retcon_sdk", "retcon_mcp", "retcon_demo"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name.split(".")[0] not in forbidden_roots
        elif isinstance(node, ast.ImportFrom) and node.module:
            assert node.module.split(".")[0] not in forbidden_roots

    for omitted_attr in (
        "StreamableHTTPMCPClient",
        "OIDCTokenProvider",
        "MCPClient",
        "SyncMCPClient",
        "parse_rfc3339_utc",
    ):
        assert not hasattr(mcp_client_mod, omitted_attr)

    for omitted_method in ("query_rows", "vector_search", "delete_row", "receive_handoffs"):
        assert not hasattr(SyncStreamableHTTPMCPClient, omitted_method)
