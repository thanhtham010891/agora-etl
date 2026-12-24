"""Shared output-file checks for file sinks."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path


def existing_output(path: Path) -> str | None:
    """Return *path* as text when it already holds data."""
    try:
        return str(path) if path.stat().st_size > 0 else None
    except FileNotFoundError:
        return None
