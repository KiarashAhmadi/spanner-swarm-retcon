"""Smoke tests for Cloud Spanner integration test configuration and connectivity."""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from conftest import load_spanner_config


def test_load_spanner_config_missing_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("RETCON_SPANNER_PROJECT", raising=False)
    monkeypatch.delenv("RETCON_SPANNER_INSTANCE", raising=False)
    monkeypatch.delenv("RETCON_TEST_DATABASE", raising=False)

    with pytest.raises(RuntimeError) as exc_info:
        load_spanner_config()

    msg = str(exc_info.value)
    assert "RETCON_SPANNER_PROJECT" in msg
    assert "RETCON_SPANNER_INSTANCE" in msg
    assert "RETCON_TEST_DATABASE" in msg


@pytest.mark.integration
def test_spanner_smoke_write_and_read(spanner_database: Any) -> None:
    """Write and read a Customers row on the real Cloud Spanner test database."""
    from google.cloud import spanner  # type: ignore[import-not-found]

    customer_id = f"py-smoke-{uuid.uuid4()}"

    with spanner_database.batch() as batch:
        batch.insert(
            table="Customers",
            columns=("CustomerId", "Name", "Email", "Tier", "RetconCommitTs"),
            values=[
                (
                    customer_id,
                    "Python Smoke",
                    "py-smoke@example.com",
                    "STANDARD",
                    spanner.COMMIT_TIMESTAMP,
                )
            ],
        )

    with spanner_database.snapshot() as snapshot:
        rows = list(
            snapshot.read(
                table="Customers",
                columns=("CustomerId", "Name", "Tier"),
                keyset=spanner.KeySet(keys=[[customer_id]]),
            )
        )

    assert rows == [[customer_id, "Python Smoke", "STANDARD"]]
