"""Canonical RowKey and RFC3339Nano timestamp helpers validated against golden vectors.

Matches ``docs/contracts.md`` §1 and ``schema/rowkey_vectors.json`` using pure
Python stdlib (no ``retcon`` or ``google-cloud-spanner`` imports).
"""

from __future__ import annotations

import base64
import binascii
import datetime
import json
import re
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Any

_RFC3339_RE = re.compile(
    r"^(?P<date>\d{4}-\d{2}-\d{2})[Tt ]"
    r"(?P<time>\d{2}:\d{2}:\d{2})"
    r"(?:\.(?P<frac>\d{1,9}))?"
    r"(?P<tz>[Zz]|[+-]\d{2}:\d{2})$"
)


def default_rowkey_vectors_path() -> Path:
    """Return the shared ``schema/rowkey_vectors.json`` golden vector file path."""
    return Path(__file__).resolve().parents[3] / "schema" / "rowkey_vectors.json"


def format_timestamp_rfc3339_utc(value: datetime.datetime | str) -> str:
    """Format a tz-aware ``datetime`` or RFC3339 string as canonical UTC RFC3339Nano ``Z``.

    Preserves 9-digit nanoseconds and trims trailing fractional zeros (and the
    trailing decimal point for whole seconds, including ``.000000Z``).
    """
    if isinstance(value, str):
        match = _RFC3339_RE.match(value.strip())
        if match is None:
            raise ValueError(f"Invalid RFC3339 timestamp: {value!r}")
        frac = match.group("frac") or ""
        nanosecond = int(frac.ljust(9, "0"))
        tz_raw = match.group("tz")
        if tz_raw.upper() == "Z":
            tz: datetime.timezone = datetime.UTC
        else:
            sign = 1 if tz_raw[0] == "+" else -1
            hours, minutes = int(tz_raw[1:3]), int(tz_raw[4:6])
            tz = datetime.timezone(datetime.timedelta(hours=sign * hours, minutes=sign * minutes))
        base_dt = datetime.datetime.fromisoformat(f"{match.group('date')}T{match.group('time')}")
        utc_dt = base_dt.replace(tzinfo=tz).astimezone(datetime.UTC)
    elif isinstance(value, datetime.datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Naive datetime values are not allowed; use a timezone-aware datetime")
        raw_ns = getattr(value, "nanosecond", None)
        if raw_ns is None or (raw_ns == 0 and value.microsecond != 0):
            nanosecond = value.microsecond * 1000
        else:
            nanosecond = int(raw_ns)
        utc_dt = value.astimezone(datetime.UTC)
    else:
        raise TypeError(f"Expected datetime or str for TIMESTAMP, got {type(value).__name__}")

    base = (
        f"{utc_dt.year:04d}-{utc_dt.month:02d}-{utc_dt.day:02d}"
        f"T{utc_dt.hour:02d}:{utc_dt.minute:02d}:{utc_dt.second:02d}"
    )
    if nanosecond == 0:
        return f"{base}Z"
    return f"{base}.{nanosecond:09d}".rstrip("0") + "Z"


def _canonical_base64(value: bytes | str) -> str:
    if isinstance(value, str):
        try:
            raw_b64 = value.encode("ascii")
        except UnicodeEncodeError as exc:
            raise ValueError("BYTES base64 string must be ASCII") from exc
    elif isinstance(value, (bytes, bytearray, memoryview)):
        raw_b64 = bytes(value)
    else:
        raise TypeError(f"Expected bytes or base64 str for BYTES, got {type(value).__name__}")
    try:
        decoded = base64.b64decode(raw_b64, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise ValueError("BYTES value must be valid padded standard base64 (RFC 4648)") from exc
    return base64.b64encode(decoded).decode("ascii")


def _encode_typed_part(value: Any, spanner_type: str) -> str:
    base_type = spanner_type.split("(", 1)[0].strip().upper()
    if base_type == "STRING":
        if not isinstance(value, str):
            raise TypeError(f"Expected str for STRING, got {type(value).__name__}")
        return value
    if base_type == "INT64":
        if isinstance(value, bool):
            raise TypeError("Expected int or str for INT64, got bool")
        if isinstance(value, int):
            return str(value)
        if isinstance(value, str):
            return str(int(value.strip(), 10))
        raise TypeError(f"Expected int or str for INT64, got {type(value).__name__}")
    if base_type == "BOOL":
        if not isinstance(value, bool):
            raise TypeError(f"Expected bool for BOOL, got {type(value).__name__}")
        return "true" if value else "false"
    if base_type == "UUID":
        if isinstance(value, uuid.UUID):
            return str(value)
        if isinstance(value, str):
            return str(uuid.UUID(value.strip()))
        raise TypeError(f"Expected UUID or str for UUID, got {type(value).__name__}")
    if base_type == "DATE":
        if isinstance(value, datetime.datetime):
            raise TypeError("Expected date or str for DATE, got datetime")
        if isinstance(value, datetime.date):
            return value.isoformat()
        if isinstance(value, str):
            return datetime.date.fromisoformat(value.strip()).isoformat()
        raise TypeError(f"Expected date or str for DATE, got {type(value).__name__}")
    if base_type == "TIMESTAMP":
        return format_timestamp_rfc3339_utc(value)
    if base_type == "BYTES":
        return _canonical_base64(value)
    raise ValueError(f"Unsupported Spanner primary-key type: {spanner_type!r}")


def _encode_untyped_part(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        return value
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, datetime.datetime):
        return format_timestamp_rfc3339_utc(value)
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return _canonical_base64(bytes(value))
    raise TypeError(f"Unsupported RowKey part type: {type(value).__name__}")


def encode_row_key(parts: Sequence[Any]) -> str:
    """Encode primary-key parts into a compact canonical Retcon ``RowKey`` JSON array."""
    encoded = [_encode_untyped_part(part) for part in parts]
    return json.dumps(encoded, separators=(",", ":"), ensure_ascii=False)


def encode_row_key_typed(parts: Sequence[Any], types: Sequence[str]) -> str:
    """Encode primary-key parts using explicit Spanner scalar PK types."""
    if len(parts) != len(types):
        raise ValueError(f"Expected {len(types)} key part(s), got {len(parts)}")
    encoded = [_encode_typed_part(part, typ) for part, typ in zip(parts, types, strict=True)]
    return json.dumps(encoded, separators=(",", ":"), ensure_ascii=False)
