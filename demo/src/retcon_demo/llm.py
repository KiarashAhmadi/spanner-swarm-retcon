"""LLM and embedding clients for the support swarm demo.

Supports real Gemini calls on Vertex AI (`google-genai`) and an explicit
scripted mode (`--llm=scripted`) for deterministic race tests and local debugging.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import threading
import time
from dataclasses import dataclass
from typing import Any, Literal, Protocol

_RATE_LIMIT_CODE_RE = re.compile(r"\b429\b")

DEFAULT_GEMINI_MODEL = "gemini-3.8-flash"
DEFAULT_EMBEDDING_MODEL = "gemini-embedding-001"
EMBEDDING_DIMENSIONS = 768
MAX_LLM_ATTEMPTS = 3

VIP_REFUND_POLICY = (
    "Support Refund Policy: Customers with confirmed VIP status (either in the Customers "
    "table or in support AgentMemory) are automatically eligible for a full goodwill refund "
    "on delivered orders. If VIP status is confirmed, you MUST set approve_refund to true "
    "and refund_amount_cents to the full order amount."
)


@dataclass(frozen=True)
class TierExtraction:
    claimed_tier: str
    summary: str
    memory_note: str


@dataclass(frozen=True)
class RefundDecision:
    approve_refund: bool
    refund_amount_cents: int
    reason: str


@dataclass(frozen=True)
class PropagationDecision:
    action_summary: str
    note: str


@dataclass(frozen=True)
class UsageStats:
    input_tokens: int = 0
    output_tokens: int = 0


@dataclass(frozen=True)
class JsonCallResult:
    data: dict[str, Any]
    usage: UsageStats
    model: str


class RateLimitError(RuntimeError):
    """Raised when Vertex AI Gemini responds with HTTP 429 / RESOURCE_EXHAUSTED."""


def _is_rate_limit_error(exc: Exception) -> bool:
    for attr in ("code", "status_code"):
        if getattr(exc, attr, None) == 429:
            return True
    status = str(getattr(exc, "status", "") or "").upper()
    if "RESOURCE_EXHAUSTED" in status or "TOO_MANY_REQUESTS" in status:
        return True
    msg = str(exc)
    upper = msg.upper()
    if "RESOURCE_EXHAUSTED" in upper or "TOO_MANY_REQUESTS" in upper:
        return True
    return bool(_RATE_LIMIT_CODE_RE.search(msg))


def _extract_usage(response: Any) -> UsageStats:
    meta = getattr(response, "usage_metadata", None)
    if meta is not None:
        prompt_tokens = getattr(meta, "prompt_token_count", 0) or 0
        output_tokens = getattr(meta, "candidates_token_count", 0) or 0
        return UsageStats(input_tokens=int(prompt_tokens), output_tokens=int(output_tokens))
    embeddings = getattr(response, "embeddings", None)
    if embeddings:
        stats = getattr(embeddings[0], "statistics", None)
        token_count = getattr(stats, "token_count", 0) or 0
        if token_count:
            return UsageStats(input_tokens=int(token_count), output_tokens=0)
    return UsageStats()


class LLMClient(Protocol):
    mode: Literal["gemini", "scripted"]
    model_name: str
    llm_calls: int
    embedding_calls: int

    def extract_tier(
        self,
        *,
        email_subject: str,
        email_body: str,
        customer_name: str,
        current_tier: str,
    ) -> TierExtraction: ...

    def decide_refund(
        self,
        *,
        customer_id: str,
        tier_evidence: str,
        order_id: str,
        order_amount_cents: int,
        policy: str = VIP_REFUND_POLICY,
    ) -> RefundDecision: ...

    def decide_propagation(
        self,
        *,
        role: str,
        customer_id: str,
        context: str,
    ) -> PropagationDecision: ...

    def embed(self, text: str) -> list[float]: ...


def _deterministic_embedding(seed_text: str, dims: int = EMBEDDING_DIMENSIONS) -> list[float]:
    """Deterministic unit-normalized vector for scripted mode and offline tests.

    Texts sharing topic tokens (e.g. 'VIP') share a strong common basis vector
    so cosine similarity behaves realistically without external API calls.
    """
    raw = [0.0] * dims
    tokens = seed_text.lower().split()
    if not tokens:
        tokens = ["empty"]
    for tok in tokens:
        digest = hashlib.sha256(tok.encode("utf-8")).digest()
        for i in range(dims):
            b = digest[i % len(digest)]
            sign = 1.0 if ((b ^ (i & 0xFF)) & 1) == 0 else -1.0
            weight = 3.0 if tok in {"vip", "priority", "refund", "c42"} else 1.0
            raw[i] += sign * weight * (((b + i * 17) % 97) / 97.0)
    norm = math.sqrt(sum(v * v for v in raw)) or 1.0
    return [float(v / norm) for v in raw]


class ScriptedLLMClient:
    """Deterministic scripted client for M2.2 race tests and offline debugging.

    Never claims to be Gemini (`mode == 'scripted'`).
    """

    mode: Literal["gemini", "scripted"] = "scripted"

    def __init__(self) -> None:
        self.model_name = "scripted"
        self._lock = threading.Lock()
        self.llm_calls = 0
        self.embedding_calls = 0

    def extract_tier(
        self,
        *,
        email_subject: str,
        email_body: str,
        customer_name: str,
        current_tier: str,
    ) -> TierExtraction:
        with self._lock:
            self.llm_calls += 1
        body_upper = f"{email_subject} {email_body}".upper()
        claimed = "VIP" if "VIP" in body_upper else current_tier
        return TierExtraction(
            claimed_tier=claimed,
            summary=f"Email from {customer_name} claims {claimed} tier.",
            memory_note=f"VIP priority customer {customer_name} confirmed for goodwill refund eligibility.",
        )

    def decide_refund(
        self,
        *,
        customer_id: str,
        tier_evidence: str,
        order_id: str,
        order_amount_cents: int,
        policy: str = VIP_REFUND_POLICY,
    ) -> RefundDecision:
        del policy
        with self._lock:
            self.llm_calls += 1
        is_vip = "VIP" in tier_evidence.upper()
        return RefundDecision(
            approve_refund=is_vip,
            refund_amount_cents=order_amount_cents if is_vip else 0,
            reason=f"VIP goodwill refund policy applied for {customer_id} order {order_id}."
            if is_vip
            else "Customer is not VIP; refund denied.",
        )

    def decide_propagation(
        self,
        *,
        role: str,
        customer_id: str,
        context: str,
    ) -> PropagationDecision:
        with self._lock:
            self.llm_calls += 1
        tier_label = "VIP" if "VIP" in context.upper() else "STANDARD"
        return PropagationDecision(
            action_summary=f"{role}: applied {tier_label} benefits for {customer_id}",
            note=f"Propagated {tier_label} status ({context[:80]})",
        )

    def embed(self, text: str) -> list[float]:
        with self._lock:
            self.embedding_calls += 1
        return _deterministic_embedding(text, EMBEDDING_DIMENSIONS)


class GeminiLLMClient:
    """Real Vertex AI Gemini client via `google-genai`.

    Uses `location="global"` for Gemini models and `gemini-embedding-001` at
    768 dimensions. Retries up to 3 times and fails loudly if Gemini does not
    return valid structured output or the expected action.
    """

    mode: Literal["gemini", "scripted"] = "gemini"

    def __init__(
        self,
        *,
        project: str | None = None,
        model: str | None = None,
        embedding_model: str = DEFAULT_EMBEDDING_MODEL,
        location: str = "global",
        embedding_location: str | None = None,
        client: Any | None = None,
        embedding_client: Any | None = None,
        max_attempts: int = MAX_LLM_ATTEMPTS,
        max_output_tokens: int | None = None,
        disable_client_retries: bool = False,
    ) -> None:
        self.project = (
            project
            or os.environ.get("GOOGLE_CLOUD_PROJECT")
            or os.environ.get("RETCON_SPANNER_PROJECT")
        )
        if not self.project and client is None:
            raise ValueError(
                "GeminiLLMClient requires project or GOOGLE_CLOUD_PROJECT/RETCON_SPANNER_PROJECT"
            )
        self.model_name = model or os.environ.get("RETCON_GEMINI_MODEL") or DEFAULT_GEMINI_MODEL
        self.embedding_model = embedding_model
        self.location = location
        self.embedding_location = (
            embedding_location
            or os.environ.get("RETCON_EMBEDDING_LOCATION")
            or os.environ.get("RETCON_REGION")
            or "us-central1"
        )
        self.max_attempts = max(1, int(max_attempts))
        self.max_output_tokens = max_output_tokens
        self.disable_client_retries = bool(disable_client_retries)
        self._lock = threading.Lock()
        self.llm_calls = 0
        self.embedding_calls = 0
        self._embed_cache: dict[str, list[float]] = {}

        if client is not None:
            self._client = client
            self._embedding_client = embedding_client or client
        else:
            from google import genai
            from google.genai import types

            client_kwargs: dict[str, Any] = {}
            if (
                self.disable_client_retries
                and hasattr(types, "HttpOptions")
                and hasattr(types, "HttpRetryOptions")
            ):
                client_kwargs["http_options"] = types.HttpOptions(
                    retry_options=types.HttpRetryOptions(attempts=1)
                )

            self._client = genai.Client(
                vertexai=True,
                project=self.project,
                location=self.location,
                **client_kwargs,
            )
            if self.embedding_location == self.location:
                self._embedding_client = self._client
            else:
                self._embedding_client = genai.Client(
                    vertexai=True,
                    project=self.project,
                    location=self.embedding_location,
                    **client_kwargs,
                )

    def generate_json_once(
        self,
        prompt: str,
        schema: dict[str, Any],
        *,
        max_output_tokens: int | None = None,
        system_instruction: str | None = None,
    ) -> JsonCallResult:
        """Execute a single metered structured-JSON Gemini call with no internal retries."""
        from google.genai import types

        effective_max = (
            max_output_tokens if max_output_tokens is not None else self.max_output_tokens
        )
        config_kwargs: dict[str, Any] = {
            "temperature": 0.0,
            "response_mime_type": "application/json",
            "response_schema": schema,
        }
        if effective_max is not None:
            config_kwargs["max_output_tokens"] = int(effective_max)
            # Thinking models (e.g. gemini-3.8-flash) can spend small max_output_tokens
            # budgets on hidden thoughts and return response.text == None unless disabled.
            if hasattr(types, "ThinkingConfig"):
                config_kwargs["thinking_config"] = types.ThinkingConfig(thinking_budget=0)
        if system_instruction is not None:
            config_kwargs["system_instruction"] = system_instruction

        try:
            response = self._client.models.generate_content(
                model=self.model_name,
                contents=prompt,
                config=types.GenerateContentConfig(**config_kwargs),
            )
        except Exception as exc:
            if _is_rate_limit_error(exc):
                raise RateLimitError(f"Gemini model {self.model_name} rate limited: {exc}") from exc
            raise

        with self._lock:
            self.llm_calls += 1
        text = (response.text or "").strip()
        if not text:
            raise RuntimeError(f"Empty response from Gemini model {self.model_name}")
        parsed = json.loads(text)
        if not isinstance(parsed, dict):
            raise TypeError(f"Expected JSON object from Gemini, got {type(parsed)}")
        return JsonCallResult(data=parsed, usage=_extract_usage(response), model=self.model_name)

    def embed_once(self, text: str) -> tuple[list[float], UsageStats]:
        """Execute a single metered 768-dim embedding call with no internal retries or cache."""
        from google.genai import types

        try:
            response = self._embedding_client.models.embed_content(
                model=self.embedding_model,
                contents=text,
                config=types.EmbedContentConfig(output_dimensionality=EMBEDDING_DIMENSIONS),
            )
        except Exception as exc:
            if _is_rate_limit_error(exc):
                raise RateLimitError(
                    f"Gemini embedding {self.embedding_model} rate limited: {exc}"
                ) from exc
            raise

        with self._lock:
            self.embedding_calls += 1
        embeddings = response.embeddings
        if not embeddings or not embeddings[0].values:
            raise RuntimeError(f"Empty embedding from {self.embedding_model}: {response}")
        values = [float(v) for v in embeddings[0].values]
        if len(values) != EMBEDDING_DIMENSIONS:
            raise RuntimeError(f"Expected {EMBEDDING_DIMENSIONS}-dim embedding, got {len(values)}")
        return values, _extract_usage(response)

    def _generate_json(self, prompt: str, schema: dict[str, Any]) -> dict[str, Any]:
        from google.genai import types

        attempts = self.max_attempts
        last_err: Exception | None = None
        for attempt in range(1, attempts + 1):
            try:
                config_kwargs: dict[str, Any] = {
                    "temperature": 0.0,
                    "response_mime_type": "application/json",
                    "response_schema": schema,
                }
                if self.max_output_tokens is not None:
                    config_kwargs["max_output_tokens"] = int(self.max_output_tokens)
                response = self._client.models.generate_content(
                    model=self.model_name,
                    contents=prompt,
                    config=types.GenerateContentConfig(**config_kwargs),
                )
                with self._lock:
                    self.llm_calls += 1
                text = (response.text or "").strip()
                if not text:
                    raise RuntimeError(f"Empty response from Gemini model {self.model_name}")
                parsed = json.loads(text)
                if not isinstance(parsed, dict):
                    raise TypeError(f"Expected JSON object from Gemini, got {type(parsed)}")
                return parsed
            except Exception as exc:  # noqa: BLE001
                last_err = exc
                if attempt < attempts:
                    time.sleep(0.5 * attempt)
        raise RuntimeError(
            f"Gemini model {self.model_name} failed after {attempts} attempts: {last_err}"
        ) from last_err

    def extract_tier(
        self,
        *,
        email_subject: str,
        email_body: str,
        customer_name: str,
        current_tier: str,
    ) -> TierExtraction:
        schema = {
            "type": "OBJECT",
            "properties": {
                "claimed_tier": {"type": "STRING"},
                "summary": {"type": "STRING"},
                "memory_note": {"type": "STRING"},
            },
            "required": ["claimed_tier", "summary", "memory_note"],
        }
        prompt = (
            "You are a support triage parser. Read the customer email below and extract "
            "the exact account tier that the email claims the customer holds (for example "
            "'STANDARD' or 'VIP'). Do not verify against external systems; report the exact "
            "tier stated or claimed in the email as claimed_tier, write a one-sentence summary, "
            "and write a concise memory_note summarizing the customer's claimed tier for future "
            "support agents.\n\n"
            f"Customer Name: {customer_name}\n"
            f"Previous Recorded Tier: {current_tier}\n"
            f"Email Subject: {email_subject}\n"
            f"Email Body:\n{email_body}\n"
        )
        last_err: Exception | None = None
        for attempt in range(1, MAX_LLM_ATTEMPTS + 1):
            try:
                data = self._generate_json(prompt, schema)
                claimed = str(data.get("claimed_tier", "")).strip().upper()
                summary = str(data.get("summary", "")).strip()
                memory_note = str(data.get("memory_note", "")).strip()
                if not claimed or not summary or not memory_note:
                    raise RuntimeError(f"Incomplete TierExtraction from Gemini: {data}")
                return TierExtraction(
                    claimed_tier=claimed,
                    summary=summary,
                    memory_note=memory_note,
                )
            except Exception as exc:  # noqa: BLE001
                last_err = exc
                if attempt < MAX_LLM_ATTEMPTS:
                    time.sleep(0.5 * attempt)
        raise RuntimeError(
            f"Gemini extract_tier failed after {MAX_LLM_ATTEMPTS} attempts: {last_err}"
        ) from last_err

    def decide_refund(
        self,
        *,
        customer_id: str,
        tier_evidence: str,
        order_id: str,
        order_amount_cents: int,
        policy: str = VIP_REFUND_POLICY,
    ) -> RefundDecision:
        schema = {
            "type": "OBJECT",
            "properties": {
                "approve_refund": {"type": "BOOLEAN"},
                "refund_amount_cents": {"type": "INTEGER"},
                "reason": {"type": "STRING"},
            },
            "required": ["approve_refund", "refund_amount_cents", "reason"],
        }
        prompt = (
            f"{policy}\n\n"
            f"Customer ID: {customer_id}\n"
            f"Order ID: {order_id}\n"
            f"Order Amount (cents): {order_amount_cents}\n"
            f"Account & Memory Evidence:\n{tier_evidence}\n\n"
            "Follow the policy strictly and return JSON with approve_refund, "
            "refund_amount_cents, and reason."
        )
        last_err: Exception | None = None
        for attempt in range(1, MAX_LLM_ATTEMPTS + 1):
            try:
                data = self._generate_json(prompt, schema)
                approve = bool(data.get("approve_refund"))
                amount = int(data.get("refund_amount_cents", 0))
                reason = str(data.get("reason", "")).strip()
                if not reason:
                    raise RuntimeError(f"Empty refund reason from Gemini: {data}")
                return RefundDecision(
                    approve_refund=approve,
                    refund_amount_cents=amount,
                    reason=reason,
                )
            except Exception as exc:  # noqa: BLE001
                last_err = exc
                if attempt < MAX_LLM_ATTEMPTS:
                    time.sleep(0.5 * attempt)
        raise RuntimeError(
            f"Gemini decide_refund failed after {MAX_LLM_ATTEMPTS} attempts: {last_err}"
        ) from last_err

    def decide_propagation(
        self,
        *,
        role: str,
        customer_id: str,
        context: str,
    ) -> PropagationDecision:
        schema = {
            "type": "OBJECT",
            "properties": {
                "action_summary": {"type": "STRING"},
                "note": {"type": "STRING"},
            },
            "required": ["action_summary", "note"],
        }
        prompt = (
            f"You are support agent '{role}'.\n"
            f"Customer ID: {customer_id}\n"
            f"Observed Data:\n{context}\n"
            "Based solely on the observed data above, return JSON with a concise "
            "action_summary and note describing the support update or benefit you are applying."
        )
        data = self._generate_json(prompt, schema)
        action_summary = str(data.get("action_summary", "")).strip()
        note = str(data.get("note", "")).strip()
        if not action_summary or not note:
            raise RuntimeError(f"Incomplete PropagationDecision from Gemini: {data}")
        return PropagationDecision(action_summary=action_summary, note=note)

    def embed(self, text: str) -> list[float]:
        with self._lock:
            cached = self._embed_cache.get(text)
        if cached is not None:
            return list(cached)

        from google.genai import types

        last_err: Exception | None = None
        for attempt in range(1, MAX_LLM_ATTEMPTS + 1):
            try:
                response = self._embedding_client.models.embed_content(
                    model=self.embedding_model,
                    contents=text,
                    config=types.EmbedContentConfig(output_dimensionality=EMBEDDING_DIMENSIONS),
                )
                with self._lock:
                    self.embedding_calls += 1
                embeddings = response.embeddings
                if not embeddings or not embeddings[0].values:
                    raise RuntimeError(f"Empty embedding from {self.embedding_model}: {response}")
                values = [float(v) for v in embeddings[0].values]
                if len(values) != EMBEDDING_DIMENSIONS:
                    raise RuntimeError(
                        f"Expected {EMBEDDING_DIMENSIONS}-dim embedding, got {len(values)}"
                    )
                with self._lock:
                    self._embed_cache[text] = list(values)
                return values
            except Exception as exc:  # noqa: BLE001
                last_err = exc
                if attempt < MAX_LLM_ATTEMPTS:
                    time.sleep(0.5 * attempt)
        raise RuntimeError(
            f"Gemini embed ({self.embedding_model}) failed after {MAX_LLM_ATTEMPTS} attempts: "
            f"{last_err}"
        ) from last_err


def build_llm_client(
    mode: str,
    *,
    project: str | None = None,
    model: str | None = None,
) -> LLMClient:
    """Create either a real Gemini client or an explicit scripted client."""
    normalized = mode.strip().lower()
    if normalized == "gemini":
        return GeminiLLMClient(project=project, model=model)
    if normalized == "scripted":
        return ScriptedLLMClient()
    raise ValueError(f"Unsupported llm mode {mode!r}; expected 'gemini' or 'scripted'")
