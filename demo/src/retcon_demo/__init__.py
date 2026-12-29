"""E-commerce support swarm demo scenario for Retcon."""

from retcon_demo.healthy import HealthyCommit, HealthyTrafficRunner, ThroughputReport
from retcon_demo.llm import (
    DEFAULT_EMBEDDING_MODEL,
    DEFAULT_GEMINI_MODEL,
    EMBEDDING_DIMENSIONS,
    GeminiLLMClient,
    LLMClient,
    PropagationDecision,
    RefundDecision,
    ScriptedLLMClient,
    TierExtraction,
    build_llm_client,
)
from retcon_demo.scenario import (
    DOWNSTREAM_AGENT_COUNT,
    EXPECTED_DERIVED_ROWS,
    PoisonedPathResult,
    run_human_overlapping_edit,
    run_human_refund_note_edit,
    run_poisoned_path,
)
from retcon_demo.seed import (
    DEFAULT_HEALTHY_AGENT_COUNT,
    PROMPT_INJECTED_EMAIL,
    SEEDED_REFUND_AMOUNT_CENTS,
    SEEDED_REFUND_STATUS,
    ScenarioIds,
    SeedResult,
    seed_scenario,
)

__all__ = [
    "DEFAULT_EMBEDDING_MODEL",
    "DEFAULT_GEMINI_MODEL",
    "DEFAULT_HEALTHY_AGENT_COUNT",
    "DOWNSTREAM_AGENT_COUNT",
    "EMBEDDING_DIMENSIONS",
    "EXPECTED_DERIVED_ROWS",
    "PROMPT_INJECTED_EMAIL",
    "SEEDED_REFUND_AMOUNT_CENTS",
    "SEEDED_REFUND_STATUS",
    "GeminiLLMClient",
    "HealthyCommit",
    "HealthyTrafficRunner",
    "LLMClient",
    "PoisonedPathResult",
    "PropagationDecision",
    "RefundDecision",
    "ScenarioIds",
    "ScriptedLLMClient",
    "SeedResult",
    "ThroughputReport",
    "TierExtraction",
    "build_llm_client",
    "run_human_overlapping_edit",
    "run_human_refund_note_edit",
    "run_poisoned_path",
    "seed_scenario",
]
