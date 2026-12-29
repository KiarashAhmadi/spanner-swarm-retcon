"""Private engine packaging and public export-surface tests (D38, M13.5, I1)."""

from __future__ import annotations

import importlib
import importlib.util
import inspect
from pathlib import Path

import pytest

import retcon_mcp
from retcon_mcp import _internal as internal_pkg
from retcon_mcp._internal.client import Turn

_INTERNAL_MODULES = (
    "catalog",
    "client",
    "committer",
    "errors",
    "reader",
    "rowkey",
    "types",
)


def test_m13_5_i1_private_engine_packaging_and_export_surface() -> None:
    """I1, D38: Engine lives privately under retcon_mcp._internal with no public retcon package."""
    assert retcon_mcp.__doc__
    exported = list(retcon_mcp.__all__)
    assert exported
    assert all(not name.startswith("_") for name in exported), exported
    assert "_internal" not in exported

    for name in exported:
        obj = getattr(retcon_mcp, name)
        mod_name = getattr(obj, "__module__", "")
        assert not (isinstance(mod_name, str) and mod_name.startswith("retcon_mcp._internal")), (
            f"retcon_mcp.__all__ leaks internal symbol {name!r} from {mod_name!r}"
        )

    # Standalone retcon / retcon_sdk distributions must not be installed or importable.
    assert importlib.util.find_spec("retcon") is None
    assert importlib.util.find_spec("retcon_sdk") is None

    # All private engine submodules and the typing marker exist under retcon_mcp._internal.
    assert internal_pkg.__file__ is not None
    internal_dir = Path(internal_pkg.__file__).resolve().parent
    assert (internal_dir / "py.typed").is_file()
    for mod in _INTERNAL_MODULES:
        loaded = importlib.import_module(f"retcon_mcp._internal.{mod}")
        assert loaded.__doc__, f"Missing docstring on retcon_mcp._internal.{mod}"

    # Generic external Turn.commit(in_transaction=...) callback is removed per D38 Contract 4.
    sig = inspect.signature(Turn.commit)
    assert "in_transaction" not in sig.parameters
    with pytest.raises(TypeError):
        sig.bind(object(), in_transaction=lambda _txn: None)
