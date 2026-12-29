"""Shared pytest configuration and Cloud Spanner integration fixtures."""

from __future__ import annotations

import os
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import pytest


@dataclass(frozen=True)
class SpannerTestConfig:
    """Cloud Spanner connection settings for integration tests."""

    project: str
    instance: str
    database: str


def load_spanner_config() -> SpannerTestConfig:
    """Read required Spanner integration test env vars or raise a clear error."""
    project = os.environ.get("RETCON_SPANNER_PROJECT", "").strip()
    instance = os.environ.get("RETCON_SPANNER_INSTANCE", "").strip()
    database = os.environ.get("RETCON_TEST_DATABASE", "").strip()

    missing = [
        name
        for name, value in (
            ("RETCON_SPANNER_PROJECT", project),
            ("RETCON_SPANNER_INSTANCE", instance),
            ("RETCON_TEST_DATABASE", database),
        )
        if not value
    ]
    if missing:
        joined = ", ".join(missing)
        raise RuntimeError(
            f"Missing required Spanner integration test env var(s): {joined}. "
            "Run via `make check-integration` or "
            "`cd controlplane && go run ./internal/testdb/withdb -- ...`."
        )
    return SpannerTestConfig(project=project, instance=instance, database=database)


def pytest_configure(config: pytest.Config) -> None:
    """Register the integration marker without modifying pyproject.toml."""
    config.addinivalue_line(
        "markers",
        "integration: tests that run against a real Cloud Spanner instance",
    )


@pytest.fixture(scope="session")
def spanner_config() -> SpannerTestConfig:
    """Return validated Cloud Spanner integration test configuration."""
    try:
        return load_spanner_config()
    except RuntimeError as exc:
        pytest.fail(str(exc))


@pytest.fixture(scope="session")
def spanner_database(spanner_config: SpannerTestConfig) -> Iterator[Any]:
    """Open a Cloud Spanner database handle for the session's temporary database."""
    from google.cloud import spanner  # type: ignore[import-not-found]

    client = spanner.Client(project=spanner_config.project)
    instance = client.instance(spanner_config.instance)
    database = instance.database(spanner_config.database)
    try:
        yield database
    finally:
        client.close()
