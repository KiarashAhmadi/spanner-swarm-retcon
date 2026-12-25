"""Pytest fixtures for e2e integration and demo tests."""

from __future__ import annotations

import os
from dataclasses import dataclass

import pytest


@dataclass(frozen=True)
class SpannerEnv:
    project: str
    instance: str
    database: str


def _require_env(name: str, fallback: str | None = None) -> str:
    val = os.environ.get(name)
    if not val and fallback:
        val = os.environ.get(fallback)
    if not val:
        hint = f"{name} (or {fallback})" if fallback else name
        pytest.fail(
            f"Missing required environment variable {hint}. "
            "Run via `go run ./internal/testdb/withdb -- ...` or set RETCON_TEST_DATABASE."
        )
    return val


@pytest.fixture
def spanner_env() -> SpannerEnv:
    return SpannerEnv(
        project=_require_env("RETCON_SPANNER_PROJECT"),
        instance=_require_env("RETCON_SPANNER_INSTANCE"),
        database=_require_env("RETCON_TEST_DATABASE", fallback="RETCON_DATABASE"),
    )
