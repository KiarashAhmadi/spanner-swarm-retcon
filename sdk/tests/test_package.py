"""Smoke test verifying the placeholder retcon package is importable."""

import retcon
import retcon.committer
import retcon.reader


def test_package_imports() -> None:
    assert retcon.__doc__
    assert retcon.reader.__doc__
    assert retcon.committer.__doc__
