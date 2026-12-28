"""Environment-driven configuration dataclasses for the Cloud Support Portal (M10)."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass

from retcon_demo.llm import DEFAULT_EMBEDDING_MODEL, DEFAULT_GEMINI_MODEL

VALID_AUTH_MODES = frozenset({"cloud-run", "none"})
DEFAULT_MAX_PROMPT_CHARS = 12000


def _env_str(env: Mapping[str, str], key: str, default: str = "") -> str:
    return (env.get(key) or default).strip()


def _env_required(env: Mapping[str, str], key: str) -> str:
    val = (env.get(key) or "").strip()
    if not val:
        raise ValueError(f"Missing required environment variable: {key}")
    return val


def _env_int(env: Mapping[str, str], key: str, default: int, *, minimum: int = 0) -> int:
    raw = (env.get(key) or "").strip()
    if not raw:
        return default
    try:
        val = int(raw, 10)
    except ValueError as exc:
        raise ValueError(f"Invalid integer for {key}: {raw!r}") from exc
    if val < minimum:
        raise ValueError(f"{key} must be >= {minimum}, got {val}")
    return val


def _env_bool(env: Mapping[str, str], key: str, default: bool) -> bool:
    raw = (env.get(key) or "").strip().lower()
    if not raw:
        return default
    if raw in {"1", "true", "yes", "on"}:
        return True
    if raw in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"Invalid boolean for {key}: {raw!r}")


def _env_emails(env: Mapping[str, str], key: str) -> frozenset[str]:
    raw = (env.get(key) or "").strip()
    if not raw:
        return frozenset()
    emails: set[str] = set()
    for part in raw.split(","):
        cleaned = part.strip().lower()
        if cleaned:
            emails.add(cleaned)
    return frozenset(emails)


def _validate_auth_mode(mode: str) -> str:
    normalized = mode.strip().lower()
    if normalized not in VALID_AUTH_MODES:
        allowed = ", ".join(sorted(VALID_AUTH_MODES))
        raise ValueError(f"Unsupported PORTAL_AUTH_MODE {mode!r}; expected one of: {allowed}")
    return normalized


@dataclass(frozen=True)
class ControllerConfig:
    """Configuration for the portal controller service (owns Spanner access)."""

    project: str
    instance: str
    database: str
    host: str = "0.0.0.0"
    port: int = 8080
    auth_mode: str = "cloud-run"
    allowed_web_sas: frozenset[str] = frozenset()
    allowed_worker_sas: frozenset[str] = frozenset()
    allowed_scheduler_sas: frozenset[str] = frozenset()
    allowed_sink_sas: frozenset[str] = frozenset()
    tasks_queue: str = ""
    tasks_sa: str = ""
    worker_url: str = ""
    max_slots: int = 20
    daily_budget: int = 500
    case_budget: int = 10
    rush_budget: int = 120
    vip_budget: int = 40
    rush_duration_seconds: int = 300
    lease_seconds: int = 90
    max_output_tokens: int = 512
    max_prompt_chars: int = DEFAULT_MAX_PROMPT_CHARS
    database_id: str = "support-portal"
    dashboard_url: str = ""
    intake_enabled: bool = True

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> ControllerConfig:
        source = os.environ if env is None else env
        return cls(
            project=_env_required(source, "RETCON_SPANNER_PROJECT"),
            instance=_env_required(source, "RETCON_SPANNER_INSTANCE"),
            database=_env_required(source, "RETCON_DATABASE"),
            host=_env_str(source, "HOST", "0.0.0.0"),
            port=_env_int(source, "PORT", 8080, minimum=1),
            auth_mode=_validate_auth_mode(_env_str(source, "PORTAL_AUTH_MODE", "cloud-run")),
            allowed_web_sas=_env_emails(source, "PORTAL_ALLOWED_WEB_SA"),
            allowed_worker_sas=_env_emails(source, "PORTAL_ALLOWED_WORKER_SA"),
            allowed_scheduler_sas=_env_emails(source, "PORTAL_ALLOWED_SCHEDULER_SA"),
            allowed_sink_sas=_env_emails(source, "PORTAL_ALLOWED_SINK_SA"),
            tasks_queue=_env_str(source, "PORTAL_TASKS_QUEUE"),
            tasks_sa=_env_str(source, "PORTAL_TASKS_SA"),
            worker_url=_env_str(source, "PORTAL_WORKER_URL").rstrip("/"),
            max_slots=_env_int(source, "PORTAL_MAX_SLOTS", 20, minimum=1),
            daily_budget=_env_int(source, "PORTAL_DAILY_BUDGET", 500, minimum=0),
            case_budget=_env_int(source, "PORTAL_CASE_BUDGET", 10, minimum=1),
            rush_budget=_env_int(source, "PORTAL_RUSH_BUDGET", 120, minimum=1),
            vip_budget=_env_int(source, "PORTAL_VIP_BUDGET", 40, minimum=1),
            rush_duration_seconds=_env_int(source, "PORTAL_RUSH_DURATION_SECONDS", 300, minimum=30),
            lease_seconds=_env_int(source, "PORTAL_LEASE_SECONDS", 90, minimum=10),
            max_output_tokens=_env_int(source, "PORTAL_MAX_OUTPUT_TOKENS", 512, minimum=64),
            database_id=_env_str(source, "PORTAL_DATABASE_ID", "support-portal"),
            dashboard_url=_env_str(source, "PORTAL_DASHBOARD_URL").rstrip("/"),
            intake_enabled=_env_bool(source, "PORTAL_INTAKE_ENABLED", True),
        )


@dataclass(frozen=True)
class WorkerConfig:
    """Configuration for the AI worker service (zero Spanner IAM)."""

    controller_url: str
    mcp_url: str
    project: str
    host: str = "0.0.0.0"
    port: int = 8080
    auth_mode: str = "cloud-run"
    allowed_tasks_sas: frozenset[str] = frozenset()
    lease_seconds: int = 90
    gemini_model: str = DEFAULT_GEMINI_MODEL
    gemini_location: str = "global"
    embedding_model: str = DEFAULT_EMBEDDING_MODEL
    embedding_location: str = "europe-west1"
    max_output_tokens: int = 512
    database_id: str = "support-portal"
    dashboard_url: str = ""

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> WorkerConfig:
        source = os.environ if env is None else env
        project = _env_str(source, "GOOGLE_CLOUD_PROJECT") or _env_str(
            source, "RETCON_SPANNER_PROJECT"
        )
        if not project:
            raise ValueError(
                "Missing required environment variable: GOOGLE_CLOUD_PROJECT or "
                "RETCON_SPANNER_PROJECT"
            )
        return cls(
            controller_url=_env_required(source, "PORTAL_CONTROLLER_URL").rstrip("/"),
            mcp_url=_env_required(source, "PORTAL_MCP_URL").rstrip("/"),
            project=project,
            host=_env_str(source, "HOST", "0.0.0.0"),
            port=_env_int(source, "PORT", 8080, minimum=1),
            auth_mode=_validate_auth_mode(_env_str(source, "PORTAL_AUTH_MODE", "cloud-run")),
            allowed_tasks_sas=_env_emails(source, "PORTAL_ALLOWED_TASKS_SA"),
            lease_seconds=_env_int(source, "PORTAL_LEASE_SECONDS", 90, minimum=10),
            gemini_model=_env_str(source, "PORTAL_GEMINI_MODEL")
            or _env_str(source, "RETCON_GEMINI_MODEL")
            or DEFAULT_GEMINI_MODEL,
            gemini_location=_env_str(source, "PORTAL_GEMINI_LOCATION", "global"),
            embedding_model=_env_str(source, "PORTAL_EMBEDDING_MODEL", DEFAULT_EMBEDDING_MODEL),
            embedding_location=_env_str(source, "PORTAL_EMBEDDING_LOCATION", "europe-west1"),
            max_output_tokens=_env_int(source, "PORTAL_MAX_OUTPUT_TOKENS", 512, minimum=64),
            database_id=_env_str(source, "PORTAL_DATABASE_ID", "support-portal"),
            dashboard_url=_env_str(source, "PORTAL_DASHBOARD_URL").rstrip("/"),
        )


@dataclass(frozen=True)
class SinkConfig:
    """Configuration for the HTTP sandbox refund/compensation sink (zero Spanner IAM)."""

    controller_url: str
    host: str = "0.0.0.0"
    port: int = 8080
    auth_mode: str = "cloud-run"
    allowed_dispatcher_sas: frozenset[str] = frozenset()

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> SinkConfig:
        source = os.environ if env is None else env
        return cls(
            controller_url=_env_required(source, "PORTAL_CONTROLLER_URL").rstrip("/"),
            host=_env_str(source, "HOST", "0.0.0.0"),
            port=_env_int(source, "PORT", 8080, minimum=1),
            auth_mode=_validate_auth_mode(_env_str(source, "PORTAL_AUTH_MODE", "cloud-run")),
            allowed_dispatcher_sas=_env_emails(source, "PORTAL_ALLOWED_DISPATCHER_SA"),
        )
