"""Internal helper components for DLQ and checkpoint side effects."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from agora.core.checkpoint import Checkpoint, CheckpointStore, CheckpointValue, SourceIdentity
from agora.core.dlq import DLQRecord
from agora.core.failures import classify_failure
from agora.core.fencing import assert_run_fence_active
from agora.core.sink._support import sink_has_pending_writes
from agora.core.types import CheckpointFailurePolicy, DLQFailurePolicy

if TYPE_CHECKING:
    from collections.abc import Callable

    from agora.core.context import PipelineContext
    from agora.core.runtime._delivery import CheckpointState
    from agora.core.sink import BaseSink


class _CheckpointSaveError(RuntimeError):
    """Internal terminal marker preserving the original checkpoint-store error."""

    def __init__(self, original: Exception) -> None:
        super().__init__(str(original))
        self.original = original


@dataclass(slots=True)
class DLQWriter:
    """Encapsulate DLQ write side effects for the delivery engine."""

    source_name: str
    current_checkpoint: Callable[[], CheckpointValue]
    dlq_sink: BaseSink[DLQRecord] | None
    dlq_failure_policy: DLQFailurePolicy
    dlq_redactor: Callable[[Any], Any] | None = None

    def _redact(self, value: Any) -> Any:
        if self.dlq_redactor is None:
            return value
        return self.dlq_redactor(value)

    async def write(
        self,
        ctx: PipelineContext,
        stage: str,
        exc: Exception,
        *,
        record: Any = None,
        original_record: Any | None = None,
        processed_record: Any | None = None,
        source: str | None = None,
        checkpoint: Any | None = None,
        middleware: str | None = None,
        sink: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> bool:
        decision = classify_failure(exc)
        decision_data = decision.to_dict()
        _observe_failure_decision(ctx, decision_data)
        log_decision = getattr(ctx.log, "info", ctx.log.warning)
        log_decision(
            "pipeline_failure_decision",
            stage=stage,
            classification=decision.classification.value,
            retryable=decision.retryable,
            dlq_eligible=decision.dlq_eligible,
            alert_severity=decision.alert_severity.value,
        )
        if self.dlq_sink is None:
            return False
        if not decision.dlq_eligible:
            return False

        try:
            await assert_run_fence_active(ctx)
            with ctx.trace_span(
                "dlq.write",
                stage=stage,
                source=source or self.source_name,
                sink=sink or getattr(self.dlq_sink, "sink_name", "dlq"),
            ):
                await self.dlq_sink.write(
                    DLQRecord(
                        pipeline_id=ctx.pipeline_id,
                        run_id=ctx.run_id,
                        stage=stage,
                        error_type=type(exc).__name__,
                        error_message=str(self._redact(str(exc))),
                        record=(
                            self._redact(original_record)
                            if original_record is not None
                            else self._redact(record)
                            if record is not None
                            else self._redact(processed_record)
                        ),
                        source=source or self.source_name,
                        checkpoint=(
                            self._redact(
                                checkpoint if checkpoint is not None else self.current_checkpoint()
                            )
                        ),
                        details=self._redact(
                            _merge_failure_details(
                                decision.to_dict(),
                                getattr(exc, "dlq_details", None),
                            )
                            | (details or {})
                        ),
                        middleware=middleware,
                        sink=sink,
                        original_record=self._redact(original_record),
                        processed_record=self._redact(processed_record),
                    )
                )
                # A buffering DLQ sink has not stored the record yet, and the
                # caller is about to treat it as safely handled.
                if sink_has_pending_writes(self.dlq_sink):
                    await self.dlq_sink.flush()
            return True
        except Exception as exc:
            ctx.metrics.runtime.dlq_failure_count += 1
            ctx.log.exception("pipeline_dlq_write_error", stage=stage, error=str(exc))
            if self.dlq_failure_policy == DLQFailurePolicy.RAISE:
                raise
            return False


def _merge_failure_details(
    decision: dict[str, Any],
    existing_details: Any,
) -> dict[str, Any]:
    """Keep legacy plugin details while reserving a stable failure envelope."""
    if isinstance(existing_details, dict):
        return {**existing_details, "failure": decision}
    if existing_details is None:
        return {"failure": decision}
    return {"failure": decision, "provider_details": existing_details}


def _observe_failure_decision(ctx: PipelineContext, decision: dict[str, Any]) -> None:
    """Update runtime metrics when the active context exposes the public hook."""
    record = getattr(ctx.metrics.runtime, "record_failure_decision", None)
    if callable(record):
        record(decision)


@dataclass(slots=True)
class CheckpointManager:
    """Encapsulate checkpoint persistence policy for the delivery engine."""

    source_name: str
    checkpoint_store: CheckpointStore | None
    checkpoint_failure_policy: CheckpointFailurePolicy
    checkpoint_key: str
    checkpoint_every: int
    source_identity: Callable[[], SourceIdentity | None] | None = None
    # Reports whether the writer still holds accepted records only in memory.
    has_pending_writes: Callable[[], bool] = lambda: False
    deferred: Checkpoint | None = field(default=None, init=False)

    def _take_deferred(self) -> Checkpoint | None:
        """Release the held checkpoint once every record it covers is flushed."""
        if self.deferred is None or self.has_pending_writes():
            return None
        checkpoint, self.deferred = self.deferred, None
        return checkpoint

    async def settle(self, ctx: PipelineContext, checkpoint_state: CheckpointState) -> None:
        """Persist the held checkpoint if the writer no longer buffers records."""
        checkpoint = self._take_deferred()
        if checkpoint is not None:
            await self.persist(ctx, checkpoint_state, checkpoint)

    def prepare(
        self,
        ctx: PipelineContext,
        checkpoint_state: CheckpointState,
        checkpoint_value: CheckpointValue,
    ) -> Checkpoint | None:
        if self.checkpoint_store is None or checkpoint_value is None:
            return None

        checkpoint_state.increment()
        if not checkpoint_state.should_save(checkpoint_value, self.checkpoint_every):
            return self._take_deferred()

        return Checkpoint(
            pipeline_id=ctx.pipeline_id,
            run_id=ctx.run_id,
            source=self.source_name,
            value=checkpoint_value,
            source_identity=self.source_identity() if self.source_identity is not None else None,
        )

    async def persist(
        self,
        ctx: PipelineContext,
        checkpoint_state: CheckpointState,
        checkpoint: Checkpoint,
        *,
        batch_size: int = 1,
    ) -> None:
        if self.has_pending_writes():
            # Saving now would let a crash skip records that exist only in the
            # sink's buffer. Hold the newest position until the sink flushes.
            self.deferred = checkpoint
            return
        self.deferred = None
        t0 = time.monotonic()
        try:
            await assert_run_fence_active(ctx)
            if self.checkpoint_store is None:
                raise RuntimeError("checkpoint_store is None — cannot persist checkpoint")
            with ctx.trace_span(
                "checkpoint.save",
                checkpoint_key=self.checkpoint_key,
                source=self.source_name,
                batch_size=batch_size,
            ):
                await self.checkpoint_store.save(self.checkpoint_key, checkpoint)
        except Exception as exc:
            ctx.metrics.runtime.checkpoint_failure_count += 1
            if self.checkpoint_failure_policy == CheckpointFailurePolicy.LOG_AND_CONTINUE:
                ctx.log.exception(
                    "pipeline_checkpoint_save_error",
                    checkpoint_key=self.checkpoint_key,
                    source=self.source_name,
                )
                checkpoint_state.mark_saved(checkpoint.value)
                return
            raise _CheckpointSaveError(exc) from exc
        checkpoint_state.mark_saved(checkpoint.value)
        ctx.metrics.runtime.checkpoint_save_time_ms += (time.monotonic() - t0) * 1000
        ctx.metrics.last_checkpoint = checkpoint
        ctx.metrics.runtime.checkpoint_save_count += 1
        ctx.metrics.runtime.checkpoint_save_max_batch_size = max(
            ctx.metrics.runtime.checkpoint_save_max_batch_size,
            batch_size,
        )

    async def save(
        self,
        ctx: PipelineContext,
        checkpoint_state: CheckpointState,
        checkpoint_value: CheckpointValue,
    ) -> None:
        checkpoint = self.prepare(ctx, checkpoint_state, checkpoint_value)
        if checkpoint is None:
            return
        await self.persist(ctx, checkpoint_state, checkpoint, batch_size=1)

    async def save_batch(
        self,
        ctx: PipelineContext,
        checkpoint_state: CheckpointState,
        checkpoint_value: CheckpointValue,
        batch_size: int,
    ) -> None:
        if self.checkpoint_store is None or checkpoint_value is None or batch_size <= 0:
            return
        checkpoint_state.increment_by(batch_size)
        if not checkpoint_state.should_save(checkpoint_value, self.checkpoint_every):
            await self.settle(ctx, checkpoint_state)
            return
        checkpoint = Checkpoint(
            pipeline_id=ctx.pipeline_id,
            run_id=ctx.run_id,
            source=self.source_name,
            value=checkpoint_value,
            source_identity=self.source_identity() if self.source_identity is not None else None,
        )
        await self.persist(
            ctx,
            checkpoint_state,
            checkpoint,
            batch_size=batch_size,
        )
