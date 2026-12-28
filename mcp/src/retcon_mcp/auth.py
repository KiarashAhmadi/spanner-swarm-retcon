"""Caller identity extraction and agent-binding authorization for retcon-mcp (M9.2, D30, I13)."""

from __future__ import annotations

import base64
import binascii
import fnmatch
import json
import logging
import re
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

AUTH_MODE_CLOUD_RUN = "cloud-run"
AUTH_MODE_NONE = "none"
VALID_AUTH_MODES = frozenset({AUTH_MODE_CLOUD_RUN, AUTH_MODE_NONE})
DEFAULT_PRINCIPAL = "local"
ALLOWED_BOUND_KINDS = frozenset({"AGENT", "HUMAN", "IMPORT"})

_ALLOWED_BINDING_KEYS = frozenset({"agents", "kinds"})
_FORBIDDEN_PUBLIC_PREFIXES = ("allusers", "allauthenticatedusers")
_BASE64URL_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_AUDIT_LOGGER_NAME = "retcon_mcp.audit"


class UnauthenticatedError(PermissionError):
    """Raised when a request lacks a valid caller identity in cloud-run auth mode."""


class ForbiddenAgentError(PermissionError):
    """Raised when a verified caller is not authorized for the requested agent or step kind."""


@dataclass(frozen=True)
class AgentBinding:
    """Allowed agent ID glob patterns (case-sensitive) and step kinds for one caller principal."""

    agents: tuple[str, ...]
    kinds: tuple[str, ...] = ("AGENT",)


def _reject_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"Duplicate JSON key in agent bindings: {key!r}")
        obj[key] = value
    return obj


def _normalize_principal_key(raw_key: str) -> str:
    stripped = raw_key.strip()
    if not stripped:
        raise ValueError("Agent binding principal must be a non-empty email string")
    lowered = stripped.lower()
    if lowered.startswith(_FORBIDDEN_PUBLIC_PREFIXES):
        raise ValueError(f"Agent binding principal {stripped!r} cannot be a public IAM principal")
    if any(ch.isspace() for ch in stripped):
        raise ValueError(f"Agent binding principal {stripped!r} must not contain whitespace")
    if ":" in stripped:
        raise ValueError(
            f"Agent binding principal {stripped!r} must be a bare email without an IAM prefix (':')"
        )
    local_part, sep, domain = lowered.partition("@")
    if not sep or not local_part or not domain or "@" in domain:
        raise ValueError(f"Agent binding principal {stripped!r} must be a valid bare email")
    return lowered


def _parse_agents(email: str, raw_agents: Any) -> tuple[str, ...]:
    if not isinstance(raw_agents, list) or len(raw_agents) == 0:
        raise ValueError(f"Agent binding for {email!r} must specify a non-empty 'agents' list")
    agents: list[str] = []
    for item in raw_agents:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(
                f"Agent binding for {email!r} contains an invalid or empty agent pattern"
            )
        agents.append(item.strip())
    return tuple(agents)


def _parse_kinds(email: str, raw_kinds: Any) -> tuple[str, ...]:
    if not isinstance(raw_kinds, list) or len(raw_kinds) == 0:
        raise ValueError(f"Agent binding for {email!r} must specify a non-empty 'kinds' list")
    kinds: list[str] = []
    for item in raw_kinds:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"Agent binding for {email!r} contains an invalid or empty kind")
        normalized = item.strip().upper()
        if normalized == "RETCON":
            raise ValueError(f"Agent binding for {email!r} cannot grant forbidden kind 'RETCON'")
        if normalized not in ALLOWED_BOUND_KINDS:
            allowed = ", ".join(sorted(ALLOWED_BOUND_KINDS))
            raise ValueError(
                f"Agent binding for {email!r} contains unsupported kind {item!r}; "
                f"allowed: {allowed}"
            )
        kinds.append(normalized)
    return tuple(dict.fromkeys(kinds))


def parse_agent_bindings(raw: str | None) -> dict[str, AgentBinding]:
    """Parse ``RETCON_MCP_AGENT_BINDINGS`` JSON into lowercased email -> ``AgentBinding``."""
    if raw is None:
        return {}
    if not isinstance(raw, str):
        raise TypeError("Agent bindings must be a JSON string or None")
    if raw.strip() == "":
        return {}

    try:
        parsed = json.loads(raw, object_pairs_hook=_reject_duplicate_json_keys)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid agent bindings JSON: {exc.msg}") from exc

    if not isinstance(parsed, dict):
        raise ValueError("Agent bindings must be a JSON object")  # noqa: TRY004

    bindings: dict[str, AgentBinding] = {}
    for key, val in parsed.items():
        email = _normalize_principal_key(key)
        if email in bindings:
            raise ValueError(f"Duplicate agent binding principal after normalization: {email!r}")
        if not isinstance(val, dict):
            raise ValueError(f"Agent binding for {email!r} must be a JSON object")  # noqa: TRY004
        unknown_keys = set(val.keys()) - _ALLOWED_BINDING_KEYS
        if unknown_keys:
            joined = ", ".join(sorted(str(k) for k in unknown_keys))
            raise ValueError(f"Agent binding for {email!r} contains unknown keys: {joined}")
        if "agents" not in val:
            raise ValueError(f"Agent binding for {email!r} is missing required 'agents' list")
        agents = _parse_agents(email, val["agents"])
        kinds = _parse_kinds(email, val["kinds"]) if "kinds" in val else ("AGENT",)
        bindings[email] = AgentBinding(agents=agents, kinds=kinds)
    return bindings


def extract_cloud_run_principal(headers: Mapping[str, str] | None) -> str:
    """Extract and normalize the caller email from a Cloud Run-validated ID token (D30).

    Prefers ``X-Serverless-Authorization`` over ``Authorization`` when both are present,
    matching Cloud Run's own validation precedence. If ``X-Serverless-Authorization`` is
    present but empty or malformed, this function fails closed without falling back.
    """
    if headers is None:
        raise UnauthenticatedError("Missing HTTP request headers")

    lowered = {k.lower(): v for k, v in headers.items()}
    if "x-serverless-authorization" in lowered:
        raw_auth = lowered["x-serverless-authorization"]
    elif "authorization" in lowered:
        raw_auth = lowered["authorization"]
    else:
        raise UnauthenticatedError("Missing Authorization header")

    if not isinstance(raw_auth, str):
        raise UnauthenticatedError("Invalid Authorization header")

    parts = raw_auth.strip().split()
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1]:
        raise UnauthenticatedError("Authorization header must use Bearer scheme")

    segments = parts[1].split(".")
    if len(segments) != 3 or any(not seg for seg in segments):
        raise UnauthenticatedError("Malformed ID token")

    payload_b64 = segments[1]
    if not _BASE64URL_RE.fullmatch(payload_b64):
        raise UnauthenticatedError("Invalid ID token encoding")

    padded = payload_b64 + "=" * (-len(payload_b64) % 4)
    try:
        payload_bytes = base64.urlsafe_b64decode(padded.encode("ascii"))
        payload_text = payload_bytes.decode("utf-8")
    except (binascii.Error, UnicodeError, ValueError):
        raise UnauthenticatedError("Invalid ID token encoding") from None

    try:
        claims = json.loads(payload_text)
    except (json.JSONDecodeError, ValueError):
        raise UnauthenticatedError("Invalid ID token payload") from None

    if not isinstance(claims, dict):
        raise UnauthenticatedError("ID token payload must be a JSON object")

    if "email_verified" in claims and claims["email_verified"] is not True:
        raise UnauthenticatedError("Caller email is not verified")

    email = claims.get("email")
    if not isinstance(email, str) or email.strip() == "":
        raise UnauthenticatedError("ID token is missing email claim")

    return email.strip().lower()


class AuthPolicy:
    """Authentication and agent-binding authorization policy for ``retcon-mcp``."""

    def __init__(
        self,
        *,
        mode: str = AUTH_MODE_NONE,
        bindings: Mapping[str, AgentBinding] | None = None,
    ) -> None:
        if mode not in VALID_AUTH_MODES:
            allowed = ", ".join(sorted(VALID_AUTH_MODES))
            raise ValueError(f"Unsupported auth mode {mode!r}; expected one of: {allowed}")
        self._mode = mode
        normalized: dict[str, AgentBinding] = {}
        if bindings is not None:
            for key, binding in bindings.items():
                norm_key = key.strip().lower()
                if norm_key in normalized:
                    raise ValueError(
                        f"Duplicate agent binding principal after normalization: {norm_key!r}"
                    )
                normalized[norm_key] = binding
        self._bindings = normalized

    @classmethod
    def from_config(cls, *, mode: str, bindings_json: str | None = None) -> AuthPolicy:
        """Build an ``AuthPolicy`` from an auth mode string and optional JSON bindings."""
        return cls(mode=mode, bindings=parse_agent_bindings(bindings_json))

    @property
    def mode(self) -> str:
        """Configured auth mode (``cloud-run`` or ``none``)."""
        return self._mode

    @property
    def bindings(self) -> Mapping[str, AgentBinding]:
        """Read-only mapping from normalized caller email to ``AgentBinding``."""
        return MappingProxyType(self._bindings)

    def authenticate(self, headers: Mapping[str, str] | None) -> str:
        """Return the caller principal for ``headers`` (``local`` when auth is disabled)."""
        if self._mode == AUTH_MODE_NONE:
            return DEFAULT_PRINCIPAL
        return extract_cloud_run_principal(headers)

    def _binding_for(self, principal: str) -> AgentBinding | None:
        return self._bindings.get(principal.strip().lower())

    def allows_agent(self, principal: str, agent_id: str) -> bool:
        """Return whether ``principal`` may act as ``agent_id`` (case-sensitive glob)."""
        if self._mode == AUTH_MODE_NONE:
            return True
        binding = self._binding_for(principal)
        if binding is None:
            return False
        return any(fnmatch.fnmatchcase(agent_id, pat) for pat in binding.agents)

    def allows_kind(self, principal: str, kind: str) -> bool:
        """Return whether ``principal`` may start a turn of step ``kind``."""
        if self._mode == AUTH_MODE_NONE:
            return True
        if kind not in ALLOWED_BOUND_KINDS:
            return False
        binding = self._binding_for(principal)
        if binding is None:
            return False
        return kind in binding.kinds

    def authorize_begin_turn(self, principal: str, agent_id: str, kind: str) -> None:
        """Enforce that ``principal`` is bound to both ``agent_id`` and ``kind``."""
        if self._mode == AUTH_MODE_NONE:
            return
        if self._binding_for(principal) is None:
            raise ForbiddenAgentError(f"Caller has no agent binding for agent_id {agent_id!r}")
        if not self.allows_agent(principal, agent_id):
            raise ForbiddenAgentError(f"Caller is not authorized to act as agent_id {agent_id!r}")
        if not self.allows_kind(principal, kind):
            raise ForbiddenAgentError(
                f"Caller is not authorized to start a turn with kind {kind!r}"
            )

    def authorize_handoff_target(self, principal: str, to_agent: str) -> None:
        """Enforce that ``principal`` may consume a handoff addressed to ``to_agent``."""
        if self._mode == AUTH_MODE_NONE:
            return
        if not self.allows_agent(principal, to_agent):
            raise ForbiddenAgentError(
                f"Caller is not authorized to consume handoffs for agent_id {to_agent!r}"
            )

    def authorize_receive_handoffs(self, principal: str, to_agent: str | None) -> None:
        """Enforce authorization when ``receive_handoffs`` filters for a specific ``to_agent``."""
        if self._mode == AUTH_MODE_NONE:
            return
        if to_agent is not None and not self.allows_agent(principal, to_agent):
            raise ForbiddenAgentError(
                f"Caller is not authorized to receive handoffs for agent_id {to_agent!r}"
            )


def log_turn_event(
    event: str,
    *,
    principal: str,
    agent_id: str,
    run_id: str,
    turn_id: str,
    step_id: str | None = None,
    status: str = "ok",
) -> None:
    """Emit a single-line structured JSON audit log entry for a turn lifecycle event."""
    record: dict[str, str] = {
        "event": event,
        "principal": principal,
        "agent_id": agent_id,
        "run_id": run_id,
        "turn_id": turn_id,
        "status": status,
    }
    if step_id is not None:
        record["step_id"] = step_id
    logging.getLogger(_AUDIT_LOGGER_NAME).info(json.dumps(record, separators=(",", ":")))
