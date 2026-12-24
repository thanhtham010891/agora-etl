"""JSON encoding and decoding for JSONL files, built on the standard library.

``orjson`` is deliberately not used: as of 3.13.0 it has unpatched
vulnerabilities, including key substitution while parsing untrusted input
(CVE-2026-111182) and heap overflows while serializing (CVE-2026-111186,
CVE-2026-120506). The output format it produced is kept: compact separators,
ISO 8601 dates, and ``null`` for NaN and infinity.
"""

from __future__ import annotations

import dataclasses
import json
import math
from datetime import date, time
from enum import Enum
from typing import Any
from uuid import UUID


def _reject_constant(name: str) -> Any:
    raise ValueError(f"{name} is not valid JSON")


def _to_plain(value: Any) -> Any:
    """Convert a value the encoder does not know, using ``str`` as a last resort."""
    if isinstance(value, (date, time)):
        return value.isoformat()
    if isinstance(value, Enum):
        return value.value
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {
            field.name: getattr(value, field.name)
            for field in dataclasses.fields(value)
            if not field.name.startswith("_")
        }
    return str(value)


def _plain_key(key: Any) -> Any:
    if isinstance(key, Enum):
        key = key.value
    if isinstance(key, float) and not math.isfinite(key):
        return "null"
    if isinstance(key, (date, time, UUID)):
        return _to_plain(key)
    return key


def _normalize(value: Any) -> Any:
    """Replace what the encoder rejects: non-finite floats and rich dict keys."""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if value is None or isinstance(value, (str, int)):
        return value
    if isinstance(value, dict):
        return {_plain_key(key): _normalize(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_normalize(item) for item in value]
    return _normalize(_to_plain(value))


_encode = json.JSONEncoder(
    ensure_ascii=False, allow_nan=False, separators=(",", ":"), default=_to_plain
).encode

loads = json.JSONDecoder(parse_constant=_reject_constant).decode


def dumps(value: Any) -> bytes:
    """Serialize *value* to one line of UTF-8 JSON."""
    try:
        text = _encode(value)
    except (TypeError, ValueError):
        # Rare values only, so ordinary records do not pay for the extra walk.
        text = _encode(_normalize(value))
    return text.encode("utf-8")
