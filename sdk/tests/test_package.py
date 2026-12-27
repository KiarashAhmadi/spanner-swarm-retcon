"""Smoke test verifying the retcon package and its core modules are importable."""

import retcon
import retcon.committer
import retcon.reader


def test_package_imports() -> None:
    assert retcon.__doc__
    assert retcon.reader.__doc__
    assert retcon.committer.__doc__
