"""Base sink contract for Agora."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from agora.core.data_plane import DataPlane, SinkDataPlaneSpec
from agora.core.sink._support import (
    SinkCapabilities,
    _raise_legacy_sink_flag_error,
    normalized_sink_capabilities,
    sink_data_plane_spec,
)

if TYPE_CHECKING:
    from types import TracebackType

    from agora.core.writer import WriteResult

T = TypeVar("T")


class BaseSink(ABC, Generic[T]):
    """Abstract async sink."""

    sink_name: str = "sink"
    parallel_writes_safe: bool = False
    ordered_writes_required: bool = True
    accepted_data_planes: tuple[DataPlane, ...] = ()
    native_data_planes: tuple[DataPlane, ...] = ()

    @abstractmethod
    async def write(self, record: T) -> None:
        """Persist a single record."""

    async def open(self) -> None:
        """Called once before the pipeline loop starts."""

    def bind_context(self, ctx: Any) -> None:
        """Attach run-scoped context when a sink needs pipeline metadata."""

    def sink_capabilities(self) -> SinkCapabilities:
        """Execution hints used by writer/runtime strategy selection."""
        accepted_planes = self.accepted_data_planes
        native_planes = self.native_data_planes
        batch_writable_native = DataPlane.PYTHON_BATCHES in native_planes
        arrow_passthrough_native = DataPlane.ARROW_BATCHES in native_planes
        if not accepted_planes and not native_planes:
            batch_writable_native = bool(getattr(self, "batch_writable_native", False))
            arrow_passthrough_native = bool(getattr(self, "arrow_passthrough_native", False))
            if batch_writable_native or arrow_passthrough_native:
                _raise_legacy_sink_flag_error(self)
        if not batch_writable_native and type(self).write_batch is not BaseSink.write_batch:
            batch_writable_native = True
        return normalized_sink_capabilities(
            SinkCapabilities(
                batch_writable_native=batch_writable_native,
                arrow_passthrough_native=arrow_passthrough_native,
                parallel_writes_safe=self.parallel_writes_safe,
                ordered_writes_required=self.ordered_writes_required,
                accepted_data_planes=accepted_planes,
                native_data_planes=native_planes,
            ),
            batch_native=batch_writable_native,
            arrow_native=arrow_passthrough_native,
        )

    def data_plane_spec(self) -> SinkDataPlaneSpec:
        """Return the sink-side data-plane contract used by runtime planning."""
        return sink_data_plane_spec(self)

    def has_pending_writes(self) -> bool:
        """Whether accepted records are still held only in memory.

        Sinks that buffer in ``write()`` must override this. While it returns
        ``True`` the runtime withholds checkpoints and success hooks, so a crash
        replays the buffered records instead of skipping them.
        """
        return False

    def output_replaced_on_open(self) -> str | None:
        """Describe existing output this sink would replace, if any.

        The runtime refuses to resume from a checkpoint into such a sink, since
        the replaced records would not be read from the source again.
        """
        return None

    async def write_batch(self, records: list[T]) -> None | list[WriteResult]:
        """Persist a batch of records.

        Return ``None`` when every record was accepted, or one ``WriteResult``
        per record to report failures individually.
        """
        for record in records:
            await self.write(record)
        return None

    async def flush(self) -> None:
        """Flush any buffered data."""

    async def close(self) -> None:
        """Flush and release all resources."""
        await self.flush()

    async def __aenter__(self) -> BaseSink[T]:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.close()
