"""Fail-closed Cloud Run OIDC caller identity extraction and allowlist checks.

Matches ``retcon_mcp.auth`` (D30): prefers ``X-Serverless-Authorization`` over
``Authorization`` without falling back when present but malformed, requires a
non-empty verified ``email`` claim, and never includes raw tokens in errors.
"""

from __future__ import annotations

import base64
import binascii
import json
import re
from collections.abc import Collection, Mapping

AUTH_MODE_CLOUD_RUN = "cloud-run"
AUTH_MODE_NONE = "none"
DEFAULT_LOCAL_PRINCIPAL = "local"

_BASE64URL_RE = re.compile(r"^[A-Za-z0-9_-]+$")


class UnauthenticatedError(PermissionError):
    """Raised when a request lacks a valid caller identity in cloud-run auth mode."""


class ForbiddenCallerError(PermissionError):
    """Raised when a verified caller email is not in the route's allowed set."""


def extract_cloud_run_principal(headers: Mapping[str, str] | None) -> str:
    """Extract and lowercase the caller email from a Cloud Run-validated ID token."""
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
    if not isinstance(email, str) or not email.strip():
        raise UnauthenticatedError("ID token is missing email claim")

    return email.strip().lower()


def verify_caller(
    headers: Mapping[str, str] | None,
    *,
    auth_mode: str,
    allowed_emails: Collection[str],
) -> str:
    """Authenticate and authorize a request against an allowed service-account email set.

    When ``auth_mode == 'none'``, returns ``'local'`` without checking headers.
    When ``auth_mode == 'cloud-run'``, extracts the verified email and requires it
    to appear in ``allowed_emails`` (empty set fails closed with ``ForbiddenCallerError``).
    """
    if auth_mode == AUTH_MODE_NONE:
        return DEFAULT_LOCAL_PRINCIPAL
    if auth_mode != AUTH_MODE_CLOUD_RUN:
        raise UnauthenticatedError(f"Unsupported auth mode: {auth_mode!r}")

    principal = extract_cloud_run_principal(headers)
    normalized_allowed = {e.strip().lower() for e in allowed_emails if e and e.strip()}
    if principal not in normalized_allowed:
        raise ForbiddenCallerError("Caller is not authorized for this endpoint")
    return principal
