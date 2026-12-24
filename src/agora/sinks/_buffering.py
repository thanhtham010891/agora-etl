"""Shared buffering helper for sinks that convert records before storing them."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from agora.core.writer import WriteResult

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable


def buffer_records(
    records: Iterable[Any],
    convert: Callable[[Any], Any],
    buffer: list[Any],
) -> None | list[WriteResult]:
    """Convert *records* one by one, buffering only those that succeed.

    A record that cannot be converted fails alone instead of blocking the whole
    buffer at flush time. Returns ``None`` when every record was accepted.
    """
    results: list[WriteResult] = []
    failed = False
    for record in records:
        try:
            buffer.append(convert(record))
        except Exception as exc:
            failed = True
            results.append(WriteResult(written=False, errors=[exc]))
        else:
            results.append(WriteResult(written=True))
    return results if failed else None
