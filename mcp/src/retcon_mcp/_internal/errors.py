"""Exception types raised by the internal Retcon engine."""

from __future__ import annotations


class RetconError(Exception):
    """Base class for all internal Retcon engine errors."""


class QuarantinedError(RetconError):
    """Raised when a read or commit touches a quarantined step, row, or cancelled handoff."""


class UnboundedQueryError(RetconError):
    """Raised when an agent tool attempts an unbounded aggregate or disallowed SQL query (I11)."""


class HandoffConsumedError(RetconError):
    """Raised when a turn attempts to consume a handoff that was already consumed."""


class TransactionStateError(RetconError, RuntimeError):
    """Raised on invalid turn/transaction lifecycle calls (e.g. think() during commit, I3)."""


class DuplicateWriteError(RetconError, ValueError):
    """Raised when a single turn attempts to write the same (table, row_key) more than once."""


class ReadOnlyTableError(RetconError, PermissionError):
    """Raised when an agent attempts to write to a READ_ONLY_TRACKED table (M7.1)."""
