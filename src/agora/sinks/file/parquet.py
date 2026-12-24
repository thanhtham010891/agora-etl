"""
agora/sinks/file/parquet.py
===========================
``ParquetSink`` — write records incrementally to a Parquet file.

Requires: `pip install "agora-etl[file]"` (pyarrow)
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import TYPE_CHECKING, Any, Generic, TypeVar, cast

import logstruct

from agora.core.data_plane import DataPlane
from agora.core.sink import BaseSink
from agora.sinks._buffering import buffer_records
from agora.sinks.file._output import existing_output
from agora.sinks.file._parquet_types import ColumnTypeChecker

if TYPE_CHECKING:
    from collections.abc import Callable

    from agora.core.writer import WriteResult

T = TypeVar("T")
logger = logstruct.getLogger(__name__)


class ParquetSink(BaseSink[T], Generic[T]):
    """Write records incrementally to a Parquet file via PyArrow.

    Requires: `pip install "agora-etl[file]"`

    Parameters
    ----------
    path:
        Output file path.
    row_mapper:
        ``(record: T) -> dict`` — converts record to a row dict.
    batch_size:
        Records per write batch (default: 1000).
    compression:
        Parquet compression codec (default: ``"snappy"``).
    """

    sink_name = "parquet"
    accepted_data_planes = (
        DataPlane.PYTHON_ROWS,
        DataPlane.PYTHON_BATCHES,
        DataPlane.ARROW_BATCHES,
    )
    native_data_planes = accepted_data_planes

    def __init__(
        self,
        path: Path | str,
        row_mapper: Callable[[T], dict[str, Any]],
        batch_size: int = 1000,
        compression: str = "snappy",
    ) -> None:
        self._path = Path(path)
        self._row_mapper = row_mapper
        self._batch_size = batch_size
        self._compression = compression
        # Mapped and type-checked rows, so one bad record cannot block the rest.
        self._buffer: list[dict[str, Any]] = []
        self._type_checker: ColumnTypeChecker | None = None
        self._writer: Any = None  # pyarrow.parquet.ParquetWriter
        self._fieldnames: list[str] | None = None
        self._schema: Any | None = None

    def has_pending_writes(self) -> bool:
        # A Parquet file is unreadable until close() writes its footer.
        return bool(self._buffer) or self._writer is not None

    def output_replaced_on_open(self) -> str | None:
        return existing_output(self._path)

    async def write(self, record: T) -> None:
        self._buffer.append(self._convert_record(record, self._checker()))
        if len(self._buffer) >= self._batch_size:
            await self.flush()

    async def write_batch(self, records: list[T]) -> None | list[WriteResult]:
        checker = self._checker()
        results = buffer_records(
            records, lambda record: self._convert_record(record, checker), self._buffer
        )
        if len(self._buffer) >= self._batch_size:
            await self.flush()
        return results

    def _checker(self) -> ColumnTypeChecker:
        if self._type_checker is None:
            try:
                import pyarrow as pa
            except ImportError:
                raise ImportError(
                    "ParquetSink requires pyarrow. Install via: pip install 'agora-etl[file]'"
                ) from None
            self._type_checker = ColumnTypeChecker(pa)
        if self._schema is not None:
            self._type_checker.lock(self._schema)
        return self._type_checker

    def _convert_record(self, record: T, checker: ColumnTypeChecker) -> dict[str, Any]:
        """Map one record, raising here so the error stays on that record."""
        row = self._row_mapper(record)
        checker.check(row)
        return row

    async def flush(self) -> None:
        if not self._buffer:
            return
        rows = list(self._buffer)
        await asyncio.to_thread(self._write_batch, rows)
        del self._buffer[: len(rows)]
        logger.debug("parquet_sink_flush", path=str(self._path), count=len(rows))

    def _write_batch(self, rows: list[dict[str, Any]]) -> None:
        try:
            import pyarrow as pa
            import pyarrow.parquet as _pq
        except ImportError:
            raise ImportError(
                "ParquetSink requires pyarrow. Install via: pip install 'agora-etl[file]'"
            ) from None

        pq = cast("Any", _pq)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        columns = self._rows_to_columns(rows)
        try:
            table = pa.Table.from_pydict(columns, schema=self._schema)
        except (pa.ArrowInvalid, pa.ArrowTypeError):
            if self._schema is not None or self._type_checker is None:
                raise
            # Inference can depend on row order; use the types already checked.
            table = pa.Table.from_pydict(columns, schema=self._type_checker.schema(list(columns)))
        if self._writer is None:
            self._schema = table.schema
            self._writer = pq.ParquetWriter(
                str(self._path), table.schema, compression=self._compression
            )
        self._writer.write_table(table)

    def _rows_to_columns(self, rows: list[dict[str, Any]]) -> dict[str, list[Any]]:
        if self._fieldnames is None:
            self._fieldnames = []
            for row in rows:
                for key in row:
                    if key not in self._fieldnames:
                        self._fieldnames.append(key)

        columns: dict[str, list[Any]] = {name: [] for name in self._fieldnames}
        for row in rows:
            for name in self._fieldnames:
                columns[name].append(row.get(name))
        return columns

    async def write_arrow_batch(self, batch: Any) -> None:
        """Write a ``pa.RecordBatch`` directly — zero row materialization.

        This is the Arrow-native fast path used by the 0.2.0 batch execution
        lane when both source and sink are Arrow-native.  ``row_mapper`` is
        not called; the batch is written as-is to the Parquet file.
        """
        await asyncio.to_thread(self._write_arrow_batch, batch)
        logger.debug("parquet_sink_arrow_flush", path=str(self._path), count=len(batch))

    def _write_arrow_batch(self, batch: Any) -> None:
        try:
            import pyarrow.parquet as _pq
        except ImportError:
            raise ImportError(
                "ParquetSink requires pyarrow. Install via: pip install 'agora-etl[file]'"
            ) from None

        pq = cast("Any", _pq)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        if self._writer is None:
            self._schema = batch.schema
            self._writer = pq.ParquetWriter(
                str(self._path), batch.schema, compression=self._compression
            )
        # write_batch() accepts RecordBatch directly — no Table.from_batches() conversion
        self._writer.write_batch(batch)

    async def close(self) -> None:
        await self.flush()
        if self._writer is not None:
            await asyncio.to_thread(self._writer.close)
            self._writer = None
        logger.info("parquet_sink_closed", path=str(self._path))
