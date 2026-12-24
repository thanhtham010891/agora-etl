"""Per-record type checks for ``ParquetSink``."""

from __future__ import annotations

import math
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from numbers import Real
from typing import Any

_INT64_MIN, _INT64_MAX = -(2**63), 2**63 - 1


class ColumnTypeChecker:
    """Reject a row whose values do not fit the columns seen so far.

    Arrow only reports such a row when the whole batch is converted, by which
    time it blocks every other row. Common scalar types take a pure-Python
    shortcut; everything else is converted once by Arrow to be sure.
    """

    def __init__(self, pa: Any) -> None:
        self._pa = pa
        self._types: dict[str, Any] = {}
        # Python type whose values always fit the column's current Arrow type.
        self._shortcuts: dict[str, type] = {}
        self._safe = {
            str: pa.string(),
            bool: pa.bool_(),
            float: pa.float64(),
            int: pa.int64(),
            date: pa.date32(),
            datetime: pa.timestamp("us"),
        }
        self._locked = False

    def lock(self, schema: Any) -> None:
        """Fix the column types once the file schema is known."""
        if self._locked:
            return
        self._locked = True
        self._shortcuts.clear()
        self._types = {field.name: field.type for field in schema}

    def schema(self, names: list[str]) -> Any:
        """Return the schema that fits every accepted row."""
        return self._pa.schema([(name, self._types.get(name, self._pa.null())) for name in names])

    def check(self, row: dict[str, Any]) -> None:
        """Raise if *row* cannot be stored; otherwise remember its types."""
        changes: dict[str, Any] = {}
        for name, value in row.items():
            if value is None or (self._locked and name not in self._types):
                continue
            kind = type(value)
            if kind is self._shortcuts.get(name):
                if kind is int:
                    if _INT64_MIN <= value <= _INT64_MAX:
                        continue
                elif kind is str:
                    if value.isascii():
                        continue
                elif kind is not datetime or value.tzinfo is None:
                    continue
            changes[name] = (self._resolve(name, value), kind)

        for name, (column_type, kind) in changes.items():
            if self._types.get(name) != column_type:
                self._shortcuts.pop(name, None)
                self._types[name] = column_type
            if self._safe.get(kind) == column_type:
                self._shortcuts[name] = kind

    def _resolve(self, name: str, value: Any) -> Any:
        pa = self._pa
        known = self._types.get(name)
        if self._locked:
            self._convert(name, value, known)
            return known
        inferred = pa.array([value])
        self._reject_loss(name, value, inferred)
        value_type = inferred.type
        if known is None or value_type == known:
            return value_type
        try:
            merged = pa.unify_schemas(
                [pa.schema([(name, known)]), pa.schema([(name, value_type)])],
                promote_options="permissive",
            )
            column_type = merged.field(0).type
        except (pa.ArrowInvalid, pa.ArrowTypeError):
            # Arrow still accepts some mixes, such as midnight in a date column.
            column_type = known
        self._convert(name, value, column_type)
        return column_type

    def _convert(self, name: str, value: Any, column_type: Any) -> None:
        self._reject_loss(name, value, self._pa.array([value], type=column_type))

    @staticmethod
    def _reject_loss(name: str, value: Any, converted: Any) -> None:
        if _loses_data(value, converted[0].as_py()):
            raise ValueError(
                f"Column {name!r} has type {converted.type}, which would silently cut off "
                f"part of {value!r}. Convert the column to one suitable type in row_mapper."
            )


def _loses_data(value: Any, stored: Any) -> bool:
    """Return whether Arrow silently cut *value*, at any nesting level.

    Arrow drops fractions in integer columns, the time of day in date columns,
    and sub-second digits in columns with a coarser unit.
    """
    if value is None or stored is None:
        return False
    if isinstance(value, (Real, Decimal)):
        return not isinstance(stored, (float, Decimal)) and value != math.trunc(value)
    if isinstance(value, (datetime, time)):
        if isinstance(stored, (datetime, time)):
            # Only sub-second digits can be cut; time zones may shift the rest.
            return value.microsecond != stored.microsecond
        return isinstance(value, datetime) and value.time() != time.min
    if isinstance(value, timedelta):
        return bool(value != stored)
    if isinstance(stored, dict) and isinstance(value, dict):
        return any(_loses_data(value.get(key), item) for key, item in stored.items())
    if isinstance(stored, (list, tuple)):
        # Arrow returns maps as lists of pairs, but also accepts dicts for them.
        items = value.items() if isinstance(value, dict) else value
        return any(_loses_data(a, b) for a, b in zip(items, stored, strict=False))
    return False
