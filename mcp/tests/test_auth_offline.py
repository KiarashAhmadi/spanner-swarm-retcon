"""Offline unit tests for retcon-mcp caller identity binding and auth policy (M9.2, D30, I13)."""

from __future__ import annotations

import base64
import datetime
import json
import logging
import uuid
from collections.abc import Callable
from typing import Any

import anyio
import httpx
import pytest

from retcon_mcp.__main__ import build_parser, main, resolve_auth_mode
from retcon_mcp._internal.catalog import Catalog
from retcon_mcp._internal.types import CommitResult, Handoff
from retcon_mcp.auth import (
    ALLOWED_BOUND_KINDS,
    AUTH_MODE_CLOUD_RUN,
    AUTH_MODE_NONE,
    DEFAULT_PRINCIPAL,
    VALID_AUTH_MODES,
    AgentBinding,
    AuthPolicy,
    ForbiddenAgentError,
    UnauthenticatedError,
    extract_cloud_run_principal,
    log_turn_event,
    parse_agent_bindings,
)
from retcon_mcp.server import RetconMCPServer, create_http_app
from retcon_mcp.turns import TurnMeta, UnknownTurnError

_GOOGLE_STRIPPED_SIG = "SIGNATURE_REMOVED_BY_GOOGLE"


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _make_jwt(
    claims: Any,
    *,
    header: dict[str, Any] | None = None,
    signature: str = _GOOGLE_STRIPPED_SIG,
) -> str:
    hdr = _b64url(json.dumps(header or {"alg": "RS256", "typ": "JWT"}).encode("utf-8"))
    payload = _b64url(json.dumps(claims).encode("utf-8"))
    return f"{hdr}.{payload}.{signature}"


def test_m9_2_i13_constants_and_exception_hierarchy() -> None:
    assert AUTH_MODE_CLOUD_RUN == "cloud-run"
    assert AUTH_MODE_NONE == "none"
    assert VALID_AUTH_MODES == frozenset({"cloud-run", "none"})
    assert DEFAULT_PRINCIPAL == "local"
    assert ALLOWED_BOUND_KINDS == frozenset({"AGENT", "HUMAN", "IMPORT"})
    assert "RETCON" not in ALLOWED_BOUND_KINDS
    assert issubclass(UnauthenticatedError, PermissionError)
    assert issubclass(ForbiddenAgentError, PermissionError)


@pytest.mark.parametrize("scheme", ["Bearer", "bearer", "BEARER", "BeArEr"])
def test_m9_2_i13_extract_valid_jwt_and_normalization(scheme: str) -> None:
    token = _make_jwt(
        {"email": "  Refund-Bot@Example.IAM.gserviceaccount.com  ", "email_verified": True}
    )
    principal = extract_cloud_run_principal({"Authorization": f"{scheme}   {token}  "})
    assert principal == "refund-bot@example.iam.gserviceaccount.com"


def test_m9_2_i13_extract_missing_email_verified_allowed_and_unverified_rejected() -> None:
    token_missing = _make_jwt({"email": "agent@example.com"})
    assert extract_cloud_run_principal({"authorization": f"Bearer {token_missing}"}) == (
        "agent@example.com"
    )

    for bad_verified in (False, None, "true", 1, 0):
        token_bad = _make_jwt({"email": "agent@example.com", "email_verified": bad_verified})
        with pytest.raises(UnauthenticatedError) as exc_info:
            extract_cloud_run_principal({"Authorization": f"Bearer {token_bad}"})
        assert "verified" in str(exc_info.value).lower()
        assert token_bad not in str(exc_info.value)


def test_m9_2_i13_extract_serverless_authorization_precedence() -> None:
    real_token = _make_jwt({"email": "real-caller@example.com", "email_verified": True})
    spoofed_token = _make_jwt({"email": "admin-agent@example.com", "email_verified": True})

    headers = {
        "Authorization": f"Bearer {spoofed_token}",
        "X-Serverless-Authorization": f"Bearer {real_token}",
    }
    assert extract_cloud_run_principal(headers) == "real-caller@example.com"

    # Case-insensitive header name handling.
    headers_mixed = {
        "AUTHORIZATION": f"Bearer {spoofed_token}",
        "x-serverless-authorization": f"bearer {real_token}",
    }
    assert extract_cloud_run_principal(headers_mixed) == "real-caller@example.com"


@pytest.mark.parametrize(
    "bad_serverless",
    [
        "",
        "   ",
        "Basic dXNlcjpwYXNz",
        "Bearer",
        "Bearer not-a-jwt",
        "Bearer a.!!!.c",
    ],
)
def test_m9_2_i13_extract_serverless_authorization_no_fallback_on_invalid(
    bad_serverless: str,
) -> None:
    spoofed_token = _make_jwt({"email": "victim@example.com", "email_verified": True})
    headers = {
        "X-Serverless-Authorization": bad_serverless,
        "Authorization": f"Bearer {spoofed_token}",
    }
    with pytest.raises(UnauthenticatedError) as exc_info:
        extract_cloud_run_principal(headers)
    assert spoofed_token not in str(exc_info.value)
    for token_part in bad_serverless.split()[1:]:
        assert token_part not in str(exc_info.value)


def test_m9_2_i13_extract_rejects_missing_and_malformed_tokens_without_leaking() -> None:
    secret_marker = "SUPER_SECRET_SENTINEL_98765"
    bad_utf8_payload = _b64url(b"\xff\xfe" + secret_marker.encode("ascii"))
    bad_json_payload = _b64url(f"{{broken:{secret_marker}".encode("ascii"))
    list_payload = _b64url(json.dumps([secret_marker]).encode("utf-8"))
    no_email_payload = _b64url(json.dumps({"sub": secret_marker}).encode("utf-8"))
    empty_email_payload = _b64url(
        json.dumps({"email": "   ", "note": secret_marker}).encode("utf-8")
    )
    non_str_email_payload = _b64url(
        json.dumps({"email": 42, "note": secret_marker}).encode("utf-8")
    )

    cases: list[tuple[dict[str, str] | None, str | None]] = [
        (None, None),
        ({}, None),
        ({"X-Other": "value"}, None),
        ({"Authorization": ""}, None),
        ({"Authorization": "   "}, None),
        ({"Authorization": "Bearer"}, None),
        ({"Authorization": f"Basic {secret_marker}"}, secret_marker),
        ({"Authorization": f"Bearer {secret_marker} extra"}, secret_marker),
        ({"Authorization": f"hdr.{no_email_payload}.sig"}, no_email_payload),
        ({"Authorization": f"Bearer {secret_marker}.onlytwo"}, secret_marker),
        ({"Authorization": f"Bearer a.b.c.{secret_marker}"}, secret_marker),
        ({"Authorization": f"Bearer .{no_email_payload}.{secret_marker}"}, secret_marker),
        ({"Authorization": f"Bearer hdr..{secret_marker}"}, secret_marker),
        ({"Authorization": f"Bearer hdr.{no_email_payload}."}, no_email_payload),
        ({"Authorization": f"Bearer hdr.!!!!{secret_marker}!!!!.sig"}, secret_marker),
        ({"Authorization": f"Bearer hdr.a.{secret_marker}"}, secret_marker),
        ({"Authorization": f"Bearer hdr.{bad_utf8_payload}.sig"}, bad_utf8_payload),
        ({"Authorization": f"Bearer hdr.{bad_json_payload}.sig"}, bad_json_payload),
        ({"Authorization": f"Bearer hdr.{list_payload}.sig"}, list_payload),
        ({"Authorization": f"Bearer hdr.{no_email_payload}.sig"}, no_email_payload),
        ({"Authorization": f"Bearer hdr.{empty_email_payload}.sig"}, empty_email_payload),
        ({"Authorization": f"Bearer hdr.{non_str_email_payload}.sig"}, non_str_email_payload),
    ]

    for headers, forbidden_substring in cases:
        with pytest.raises(UnauthenticatedError) as exc_info:
            extract_cloud_run_principal(headers)
        msg = str(exc_info.value)
        assert secret_marker not in msg
        if forbidden_substring is not None:
            assert forbidden_substring not in msg


def test_m9_2_i13_parse_agent_bindings_valid_and_empty() -> None:
    assert parse_agent_bindings(None) == {}
    assert parse_agent_bindings("") == {}
    assert parse_agent_bindings("   \n\t ") == {}
    assert parse_agent_bindings("{}") == {}

    raw = json.dumps(
        {
            " Refund-SA@Proj.iam.gserviceaccount.com ": {
                "agents": [" refund-* ", "triage-1"],
            },
            "operator@example.com": {
                "agents": ["ops-*"],
                "kinds": ["human", "HUMAN", " import "],
            },
        }
    )
    parsed = parse_agent_bindings(raw)
    assert parsed == {
        "refund-sa@proj.iam.gserviceaccount.com": AgentBinding(
            agents=("refund-*", "triage-1"),
            kinds=("AGENT",),
        ),
        "operator@example.com": AgentBinding(
            agents=("ops-*",),
            kinds=("HUMAN", "IMPORT"),
        ),
    }


@pytest.mark.parametrize(
    ("raw", "expected_fragment"),
    [
        ("{not-json", "JSON"),
        ("[]", "object"),
        ('"hello"', "object"),
        ("123", "object"),
        ("null", "object"),
        ('{"": {"agents": ["a"]}}', "non-empty"),
        ('{"   ": {"agents": ["a"]}}', "non-empty"),
        ('{"allUsers": {"agents": ["a"]}}', "public"),
        ('{"allAuthenticatedUsers": {"agents": ["a"]}}', "public"),
        ('{"ALLUSERS@example.com": {"agents": ["a"]}}', "public"),
        ('{"a b@example.com": {"agents": ["a"]}}', "whitespace"),
        ('{"serviceAccount:bot@proj.iam.gserviceaccount.com": {"agents": ["a"]}}', "prefix"),
        ('{"user:alice@example.com": {"agents": ["a"]}}', "prefix"),
        ('{"not-an-email": {"agents": ["a"]}}', "email"),
        ('{"@example.com": {"agents": ["a"]}}', "email"),
        ('{"alice@": {"agents": ["a"]}}', "email"),
        ('{"a@b@c.com": {"agents": ["a"]}}', "email"),
        (
            '{"Alice@example.com": {"agents": ["a"]}, "alice@example.com": {"agents": ["b"]}}',
            "Duplicate",
        ),
        (
            '{"alice@example.com": {"agents": ["a"]}, "alice@example.com": {"agents": ["b"]}}',
            "Duplicate",
        ),
        ('{"alice@example.com": ["a"]}', "object"),
        ('{"alice@example.com": {"agents": ["a"], "extra": true}}', "unknown"),
        ('{"alice@example.com": {}}', "agents"),
        ('{"alice@example.com": {"agents": []}}', "agents"),
        ('{"alice@example.com": {"agents": "a"}}', "agents"),
        ('{"alice@example.com": {"agents": ["   "]}}', "agent"),
        ('{"alice@example.com": {"agents": [123]}}', "agent"),
        ('{"alice@example.com": {"agents": ["a"], "kinds": []}}', "kinds"),
        ('{"alice@example.com": {"agents": ["a"], "kinds": null}}', "kinds"),
        ('{"alice@example.com": {"agents": ["a"], "kinds": "AGENT"}}', "kinds"),
        ('{"alice@example.com": {"agents": ["a"], "kinds": [""]}}', "kind"),
        ('{"alice@example.com": {"agents": ["a"], "kinds": ["RETCON"]}}', "RETCON"),
        ('{"alice@example.com": {"agents": ["a"], "kinds": ["retcon"]}}', "RETCON"),
        ('{"alice@example.com": {"agents": ["a"], "kinds": ["SYSTEM"]}}', "unsupported"),
    ],
)
def test_m9_2_i13_parse_agent_bindings_rejects_invalid(raw: str, expected_fragment: str) -> None:
    with pytest.raises(ValueError) as exc_info:
        parse_agent_bindings(raw)
    assert expected_fragment.lower() in str(exc_info.value).lower()


def test_m9_2_i13_auth_policy_none_mode_allows_everything() -> None:
    policy = AuthPolicy(mode=AUTH_MODE_NONE)
    assert policy.mode == AUTH_MODE_NONE
    assert policy.bindings == {}
    assert policy.authenticate(None) == DEFAULT_PRINCIPAL
    assert policy.authenticate({}) == DEFAULT_PRINCIPAL
    assert policy.allows_agent(DEFAULT_PRINCIPAL, "any-agent")
    assert policy.allows_kind(DEFAULT_PRINCIPAL, "AGENT")
    assert policy.allows_kind(DEFAULT_PRINCIPAL, "RETCON")
    policy.authorize_begin_turn(DEFAULT_PRINCIPAL, "any-agent", "AGENT")
    policy.authorize_handoff_target(DEFAULT_PRINCIPAL, "any-agent")
    policy.authorize_receive_handoffs(DEFAULT_PRINCIPAL, "any-agent")
    policy.authorize_receive_handoffs(DEFAULT_PRINCIPAL, None)


def test_m9_2_i13_auth_policy_validation_and_immutability() -> None:
    with pytest.raises(ValueError):
        AuthPolicy(mode="invalid")

    with pytest.raises(ValueError):
        AuthPolicy(
            mode=AUTH_MODE_CLOUD_RUN,
            bindings={
                "Alice@example.com": AgentBinding(agents=("a",)),
                "alice@example.com": AgentBinding(agents=("b",)),
            },
        )

    policy = AuthPolicy(
        mode=AUTH_MODE_CLOUD_RUN,
        bindings={"Alice@Example.COM": AgentBinding(agents=("refund-*",))},
    )
    assert "alice@example.com" in policy.bindings
    with pytest.raises(TypeError):
        policy.bindings["evil@example.com"] = AgentBinding(agents=("*",))  # type: ignore[index]


def test_m9_2_i13_auth_policy_cloud_run_fails_closed_when_empty() -> None:
    policy = AuthPolicy.from_config(mode=AUTH_MODE_CLOUD_RUN, bindings_json=None)
    token = _make_jwt({"email": "unbound@example.com", "email_verified": True})
    principal = policy.authenticate({"Authorization": f"Bearer {token}"})
    assert principal == "unbound@example.com"

    assert not policy.allows_agent(principal, "refund-1")
    assert not policy.allows_kind(principal, "AGENT")

    with pytest.raises(ForbiddenAgentError) as exc_info:
        policy.authorize_begin_turn(principal, "refund-1", "AGENT")
    assert "refund-1" in str(exc_info.value)

    with pytest.raises(ForbiddenAgentError):
        policy.authorize_handoff_target(principal, "refund-1")

    with pytest.raises(ForbiddenAgentError):
        policy.authorize_receive_handoffs(principal, "refund-1")

    # Unfiltered receive_handoffs relies on caller-side filtering with allows_agent.
    policy.authorize_receive_handoffs(principal, None)


def test_m9_2_i13_auth_policy_glob_kinds_and_handoff_checks() -> None:
    bindings_json = json.dumps(
        {
            "bot@example.com": {"agents": ["refund-*", "triage-?"], "kinds": ["AGENT", "IMPORT"]},
        }
    )
    policy = AuthPolicy.from_config(mode=AUTH_MODE_CLOUD_RUN, bindings_json=bindings_json)

    # Case-sensitive glob matching.
    assert policy.allows_agent("bot@example.com", "refund-1")
    assert policy.allows_agent("BOT@EXAMPLE.COM", "refund-abc")
    assert policy.allows_agent("bot@example.com", "triage-a")
    assert not policy.allows_agent("bot@example.com", "REFUND-1")
    assert not policy.allows_agent("bot@example.com", "triage-ab")
    assert not policy.allows_agent("other@example.com", "refund-1")

    # Kind enforcement (including defense-in-depth against RETCON).
    assert policy.allows_kind("bot@example.com", "AGENT")
    assert policy.allows_kind("bot@example.com", "IMPORT")
    assert not policy.allows_kind("bot@example.com", "HUMAN")
    assert not policy.allows_kind("bot@example.com", "RETCON")

    policy.authorize_begin_turn("bot@example.com", "refund-1", "AGENT")
    policy.authorize_begin_turn("bot@example.com", "refund-1", "IMPORT")

    with pytest.raises(ForbiddenAgentError) as bad_agent:
        policy.authorize_begin_turn("bot@example.com", "REFUND-1", "AGENT")
    assert "REFUND-1" in str(bad_agent.value)

    with pytest.raises(ForbiddenAgentError) as bad_kind:
        policy.authorize_begin_turn("bot@example.com", "refund-1", "HUMAN")
    assert "HUMAN" in str(bad_kind.value)

    with pytest.raises(ForbiddenAgentError) as retcon_kind:
        policy.authorize_begin_turn("bot@example.com", "refund-1", "RETCON")
    assert "RETCON" in str(retcon_kind.value)

    # Even if AgentBinding is constructed directly with RETCON, allows_kind rejects it.
    direct_policy = AuthPolicy(
        mode=AUTH_MODE_CLOUD_RUN,
        bindings={"bot@example.com": AgentBinding(agents=("*",), kinds=("RETCON",))},
    )
    assert not direct_policy.allows_kind("bot@example.com", "RETCON")

    # Handoff authorization.
    policy.authorize_handoff_target("bot@example.com", "refund-2")
    with pytest.raises(ForbiddenAgentError) as bad_handoff:
        policy.authorize_handoff_target("bot@example.com", "billing-1")
    assert "billing-1" in str(bad_handoff.value)

    policy.authorize_receive_handoffs("bot@example.com", None)
    policy.authorize_receive_handoffs("bot@example.com", "refund-2")
    with pytest.raises(ForbiddenAgentError) as bad_recv:
        policy.authorize_receive_handoffs("bot@example.com", "billing-1")
    assert "billing-1" in str(bad_recv.value)


def test_m9_2_i13_log_turn_event_emits_single_line_json(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.INFO, logger="retcon_mcp.audit"):
        log_turn_event(
            "begin_turn",
            principal="bot@example.com",
            agent_id="refund-1",
            run_id="run-123",
            turn_id="turn-456",
        )
        log_turn_event(
            "commit_turn",
            principal="bot@example.com",
            agent_id="refund-1",
            run_id="run-123",
            turn_id="turn-456",
            step_id="step-789",
            status="ok",
        )

    assert len(caplog.records) == 2
    first_msg, second_msg = (r.getMessage() for r in caplog.records)
    assert "\n" not in first_msg
    assert "\n" not in second_msg
    assert json.loads(first_msg) == {
        "event": "begin_turn",
        "principal": "bot@example.com",
        "agent_id": "refund-1",
        "run_id": "run-123",
        "turn_id": "turn-456",
        "status": "ok",
    }
    assert json.loads(second_msg) == {
        "event": "commit_turn",
        "principal": "bot@example.com",
        "agent_id": "refund-1",
        "run_id": "run-123",
        "turn_id": "turn-456",
        "status": "ok",
        "step_id": "step-789",
    }


def _entities_catalog() -> Catalog:
    return Catalog.from_rows(
        [
            ("", "Entities", "EntityId", "STRING(64)", "NO", "NEVER"),
            ("", "Entities", "Label", "STRING(256)", "YES", "NEVER"),
            ("", "Entities", "RetconStepId", "STRING(36)", "YES", "NEVER"),
            ("", "Entities", "RetconCommitTs", "TIMESTAMP", "YES", "NEVER"),
        ],
        [("", "Entities", "EntityId", 1)],
    )


class _StubTurn:
    def get(self, _table: str, key: dict[str, Any]) -> dict[str, Any]:
        return {"EntityId": key["EntityId"], "Label": "ok"}

    def update(self, _table: str, _row: dict[str, Any]) -> None:
        return None


class _StubClient:
    def __init__(self, catalog: Catalog, handoffs: list[Handoff] | None = None) -> None:
        self.catalog = catalog
        self.database = None
        self._handoffs = list(handoffs or [])
        self.receive_calls: list[str | None] = []

    def refresh_catalog(self) -> Catalog:
        return self.catalog

    def receive_handoffs(
        self,
        max_duration: str = "1s",
        *,
        to_agent: str | None = None,
    ) -> list[Handoff]:
        del max_duration
        self.receive_calls.append(to_agent)
        if to_agent is None:
            return list(self._handoffs)
        return [h for h in self._handoffs if h.to_agent == to_agent]


class _StubTurnStore:
    def __init__(self, handoffs: dict[str, Handoff] | None = None) -> None:
        self._handoffs = dict(handoffs or {})
        self.turns: dict[str, TurnMeta] = {}
        self.resolved_handoff_ids: list[str] = []

    def resolve_handoff(self, handoff_id: str) -> Handoff:
        self.resolved_handoff_ids.append(handoff_id)
        if handoff_id not in self._handoffs:
            raise ValueError(f"Handoff {handoff_id!r} not found")
        return self._handoffs[handoff_id]

    def begin_turn(
        self,
        *,
        principal: str = DEFAULT_PRINCIPAL,
        agent_id: str,
        run_id: str | None = None,
        handoff_id: str | None = None,
        handoff: Handoff | None = None,
        kind: str = "AGENT",
    ) -> TurnMeta:
        del handoff_id, handoff
        tid = f"turn-{uuid.uuid4().hex[:8]}"
        meta = TurnMeta(
            turn_id=tid,
            principal=principal,
            agent_id=agent_id,
            run_id=run_id or "run-default",
            turn_seq=0,
            kind=kind,
            prev_step_id=None,
            step_id=f"step-{tid}",
        )
        self.turns[tid] = meta
        return meta

    def _owned(self, turn_id: str, principal: str) -> TurnMeta:
        meta = self.turns.get(turn_id)
        if meta is None or meta.principal != principal:
            raise UnknownTurnError(f"Unknown or closed turn_id: {turn_id!r}")
        return meta

    def run_read(
        self,
        turn_id: str,
        *,
        principal: str = DEFAULT_PRINCIPAL,
        fn: Callable[[Any], Any],
    ) -> Any:
        self._owned(turn_id, principal)
        return fn(_StubTurn())

    def stage_op(
        self,
        turn_id: str,
        *,
        principal: str = DEFAULT_PRINCIPAL,
        apply_fn: Callable[[Any], tuple[dict[str, Any], Any]],
    ) -> Any:
        self._owned(turn_id, principal)
        _, result = apply_fn(_StubTurn())
        return result

    def commit_turn(
        self,
        turn_id: str,
        *,
        principal: str = DEFAULT_PRINCIPAL,
    ) -> tuple[TurnMeta, CommitResult]:
        meta = self._owned(turn_id, principal)
        del self.turns[turn_id]
        return meta, CommitResult(
            step_id=meta.step_id,
            commit_ts=datetime.datetime(2026, 12, 28, 12, 0, 0, tzinfo=datetime.UTC),
        )

    def abort_turn(self, turn_id: str, *, principal: str = DEFAULT_PRINCIPAL) -> None:
        self._owned(turn_id, principal)
        del self.turns[turn_id]


def _decode_mcp_response(resp: httpx.Response) -> dict[str, Any]:
    assert resp.status_code == 200, f"unexpected HTTP {resp.status_code}: {resp.text}"
    ctype = resp.headers.get("content-type", "")
    if ctype.startswith("application/json"):
        return dict(resp.json())
    for line in resp.text.splitlines():
        if line.startswith("data:"):
            raw = line[len("data:") :].strip()
            if not raw:
                continue
            parsed = json.loads(raw)
            if "result" in parsed or "error" in parsed:
                return dict(parsed)
    raise AssertionError(f"No JSON-RPC payload in response: {resp.text!r}")


def test_m9_2_i13_asgi_http_auth_enforcement_and_audit_logs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """I13: End-to-end ASGI streamable HTTP enforcement of headers, bindings, handoffs, and audit logs."""
    ho_alice = Handoff(
        handoff_id="ho-alice",
        step_id="step-src-1",
        to_agent="refund-1",
        payload={"ok": True},
    )
    ho_bob = Handoff(
        handoff_id="ho-bob",
        step_id="step-src-2",
        to_agent="billing-1",
        payload={"secret": "bob"},
    )
    catalog = _entities_catalog()
    fake_client: Any = _StubClient(catalog, handoffs=[ho_alice, ho_bob])
    store = _StubTurnStore(handoffs={"ho-alice": ho_alice, "ho-bob": ho_bob})
    bindings_json = json.dumps(
        {
            "alice@example.com": {"agents": ["refund-*"], "kinds": ["AGENT"]},
            "bob@example.com": {"agents": ["billing-*"], "kinds": ["AGENT", "HUMAN"]},
        }
    )
    auth = AuthPolicy.from_config(mode=AUTH_MODE_CLOUD_RUN, bindings_json=bindings_json)
    srv = RetconMCPServer(
        fake_client,
        catalog=catalog,
        table_policies={},
        turn_store=store,
        auth=auth,
    )
    # refresh() must preserve the AuthPolicy on the rebuilt ToolRegistry.
    srv.refresh()
    assert srv.auth is auth

    app = srv.streamable_http_app(host="0.0.0.0", streamable_http_path="/mcp")
    alice_tok = _make_jwt({"email": "Alice@Example.com", "email_verified": True})
    bob_tok = _make_jwt({"email": "bob@example.com", "email_verified": True})
    unbound_tok = _make_jwt({"email": "stranger@example.com", "email_verified": True})

    async def _run() -> None:
        req_id = 0
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://testserver",
            ) as http,
        ):
            base_headers = {
                "Accept": "application/json, text/event-stream",
                "Content-Type": "application/json",
            }
            init_resp = await http.post(
                "/mcp",
                headers=base_headers,
                json={
                    "jsonrpc": "2.0",
                    "id": 0,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {},
                        "clientInfo": {"name": "test-auth", "version": "0.1"},
                    },
                },
            )
            init_msg = _decode_mcp_response(init_resp)
            proto_ver = init_msg["result"]["protocolVersion"]
            base_headers["MCP-Protocol-Version"] = proto_ver
            notif = await http.post(
                "/mcp",
                headers=base_headers,
                json={"jsonrpc": "2.0", "method": "notifications/initialized"},
            )
            assert notif.status_code in (200, 202)

            async def call(
                name: str,
                arguments: dict[str, Any],
                extra_headers: dict[str, str] | None = None,
            ) -> tuple[bool, dict[str, Any]]:
                nonlocal req_id
                req_id += 1
                hdrs = dict(base_headers)
                if extra_headers:
                    hdrs.update(extra_headers)
                resp = await http.post(
                    "/mcp",
                    headers=hdrs,
                    json={
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "method": "tools/call",
                        "params": {"name": name, "arguments": arguments},
                    },
                )
                msg = _decode_mcp_response(resp)
                result = msg["result"]
                return bool(result.get("isError", False)), json.loads(result["content"][0]["text"])

            # 1. Missing header -> UNAUTHENTICATED (stop: true).
            is_err, body = await call("begin_turn", {"agent_id": "refund-1"})
            assert is_err is True
            assert body["error"] == "UNAUTHENTICATED"
            assert body["retryable"] is False
            assert body["stop"] is True

            # 2. Unbound caller -> FORBIDDEN_AGENT (stop: true), does not resolve handoff.
            is_err, body = await call(
                "begin_turn",
                {"agent_id": "refund-1", "handoff_id": "ho-alice"},
                {"Authorization": f"Bearer {unbound_tok}"},
            )
            assert is_err is True
            assert body["error"] == "FORBIDDEN_AGENT"
            assert body["stop"] is True
            assert store.resolved_handoff_ids == []

            # 3. Spoofed Authorization with real X-Serverless-Authorization -> FORBIDDEN_AGENT.
            is_err, body = await call(
                "begin_turn",
                {"agent_id": "refund-1"},
                {
                    "Authorization": f"Bearer {alice_tok}",
                    "X-Serverless-Authorization": f"Bearer {unbound_tok}",
                },
            )
            assert is_err is True
            assert body["error"] == "FORBIDDEN_AGENT"
            assert body["stop"] is True

            # 4. Bound caller: RETCON and ungranted HUMAN rejected; AGENT succeeds.
            for bad_kind in ("RETCON", "HUMAN"):
                is_err, body = await call(
                    "begin_turn",
                    {"agent_id": "refund-1", "kind": bad_kind},
                    {"Authorization": f"Bearer {alice_tok}"},
                )
                assert is_err is True
                assert body["error"] == "FORBIDDEN_AGENT"
                assert body["stop"] is True

            # Bob has HUMAN granted.
            is_err, bob_turn = await call(
                "begin_turn",
                {"agent_id": "billing-1", "kind": "HUMAN"},
                {"Authorization": f"Bearer {bob_tok}"},
            )
            assert is_err is False
            assert bob_turn["agent_id"] == "billing-1"

            # 5. receive_handoffs filters unfiltered results and rejects unauthorized to_agent.
            is_err, rec = await call(
                "receive_handoffs",
                {},
                {"Authorization": f"Bearer {alice_tok}"},
            )
            assert is_err is False
            assert [h["handoff_id"] for h in rec["handoffs"]] == ["ho-alice"]
            assert rec["count"] == 1

            calls_before = len(fake_client.receive_calls)
            is_err, body = await call(
                "receive_handoffs",
                {"to_agent": "billing-1"},
                {"Authorization": f"Bearer {alice_tok}"},
            )
            assert is_err is True
            assert body["error"] == "FORBIDDEN_AGENT"
            assert body["stop"] is True
            assert len(fake_client.receive_calls) == calls_before

            # 6. begin_turn(handoff_id=...) rejects handoff addressed to unbound agent.
            turns_before = len(store.turns)
            is_err, body = await call(
                "begin_turn",
                {"agent_id": "refund-1", "handoff_id": "ho-bob"},
                {"Authorization": f"Bearer {alice_tok}"},
            )
            assert is_err is True
            assert body["error"] == "FORBIDDEN_AGENT"
            assert body["stop"] is True
            assert len(store.turns) == turns_before

            # 7. Bound handoff succeeds, cross-principal access returns UNKNOWN_TURN, commit logs.
            with caplog.at_level(logging.INFO, logger="retcon_mcp.audit"):
                is_err, alice_turn = await call(
                    "begin_turn",
                    {"agent_id": "refund-1", "run_id": "run-a", "handoff_id": "ho-alice"},
                    {"X-Serverless-Authorization": f"Bearer {alice_tok}"},
                )
                assert is_err is False
                tid = alice_turn["turn_id"]

                for tool, args in (
                    ("get_Entities", {"turn_id": tid, "key": {"EntityId": "e1"}}),
                    ("update_Entities", {"turn_id": tid, "row": {"EntityId": "e1", "Label": "x"}}),
                    ("commit_turn", {"turn_id": tid}),
                    ("abort_turn", {"turn_id": tid}),
                ):
                    is_err, body = await call(tool, args, {"Authorization": f"Bearer {bob_tok}"})
                    assert is_err is True
                    assert body["error"] == "UNKNOWN_TURN"

                is_err, committed = await call(
                    "commit_turn",
                    {"turn_id": tid},
                    {"Authorization": f"Bearer {alice_tok}"},
                )
                assert is_err is False

            audit_events = [json.loads(r.getMessage()) for r in caplog.records]
            assert audit_events == [
                {
                    "event": "begin_turn",
                    "principal": "alice@example.com",
                    "agent_id": "refund-1",
                    "run_id": "run-a",
                    "turn_id": tid,
                    "status": "ok",
                    "step_id": committed["step_id"],
                },
                {
                    "event": "commit_turn",
                    "principal": "alice@example.com",
                    "agent_id": "refund-1",
                    "run_id": "run-a",
                    "turn_id": tid,
                    "status": "ok",
                    "step_id": committed["step_id"],
                },
            ]

    anyio.run(_run)


def test_m9_2_i13_create_http_app_defaults_and_cli_auth_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """I13: create_http_app fails closed (cloud-run) and CLI defaults depend on transport."""
    catalog = _entities_catalog()
    created_clients: list[Any] = []

    def _fake_client_ctor(_project: str, _instance: str, _database: str) -> Any:
        c = _StubClient(catalog)
        created_clients.append(c)
        return c

    monkeypatch.setattr("retcon_mcp.server.Client", _fake_client_ctor)
    srv, _app = create_http_app(project="p", instance="i", database="d")
    assert srv.auth.mode == AUTH_MODE_CLOUD_RUN
    assert srv.auth.bindings == {}
    assert len(created_clients) == 1

    monkeypatch.delenv("RETCON_MCP_AUTH_MODE", raising=False)
    monkeypatch.delenv("RETCON_MCP_AGENT_BINDINGS", raising=False)
    assert resolve_auth_mode(build_parser().parse_args(["--transport", "http"])) == (
        AUTH_MODE_CLOUD_RUN
    )
    assert resolve_auth_mode(build_parser().parse_args(["--transport", "stdio"])) == AUTH_MODE_NONE
    assert (
        resolve_auth_mode(build_parser().parse_args(["--transport", "http", "--auth-mode", "none"]))
        == AUTH_MODE_NONE
    )
    assert (
        resolve_auth_mode(
            build_parser().parse_args(["--transport", "stdio", "--auth-mode", "cloud-run"])
        )
        == AUTH_MODE_CLOUD_RUN
    )

    monkeypatch.setenv("RETCON_MCP_AUTH_MODE", "")
    assert resolve_auth_mode(build_parser().parse_args(["--transport", "http"])) == (
        AUTH_MODE_CLOUD_RUN
    )

    monkeypatch.setenv("RETCON_MCP_AUTH_MODE", "none")
    assert resolve_auth_mode(build_parser().parse_args(["--transport", "http"])) == AUTH_MODE_NONE
    assert (
        resolve_auth_mode(
            build_parser().parse_args(["--transport", "http", "--auth-mode", "cloud-run"])
        )
        == AUTH_MODE_CLOUD_RUN
    )

    monkeypatch.setenv("RETCON_SPANNER_PROJECT", "p")
    monkeypatch.setenv("RETCON_SPANNER_INSTANCE", "i")
    monkeypatch.setenv("RETCON_DATABASE", "d")
    monkeypatch.delenv("RETCON_MCP_AUTH_MODE", raising=False)
    with pytest.raises(SystemExit) as bad_bindings:
        main(["--transport", "http", "--agent-bindings", "{not-json"])
    assert "invalid auth configuration" in str(bad_bindings.value).lower()

    monkeypatch.setenv("RETCON_MCP_AUTH_MODE", "bogus")
    with pytest.raises(SystemExit) as bad_mode:
        main(["--transport", "http"])
    assert "invalid auth configuration" in str(bad_mode.value).lower()
