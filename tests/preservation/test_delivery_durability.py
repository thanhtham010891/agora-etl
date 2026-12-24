"""Regression tests: a checkpoint never passes a record that was not delivered."""

from __future__ import annotations

import asyncio
import json
import math
import os
import signal
import subprocess
import sys
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from typing import TYPE_CHECKING, Any
from uuid import UUID

import pytest

from agora import DeliveryConfig, IterableSource, Pipeline
from agora.core.acceleration import AccelerationCapability, acceleration_supports
from agora.core.checkpoint import SourceIdentityMismatchPolicy, SQLiteCheckpointStore
from agora.core.dlq import DLQSink
from agora.core.errors import ResumeOverwriteError
from agora.core.middleware import MapMiddleware, Middleware
from agora.core.sink import BaseSink, SinkFanOut, SinkRouter
from agora.core.source import SourceRecordError
from agora.core.types import SinkFailurePolicy
from agora.middlewares.dedup import DedupMiddleware
from agora.middlewares.dedup.stores.memory import InMemoryStore
from agora.sinks.file.csv import CsvSink
from agora.sinks.file.jsonlines import JsonLinesSink
from agora.sinks.file.parquet import ParquetSink
from agora.sinks.http.webhook import WebhookSink
from agora.sources.file.jsonlines import ArrowJsonLinesSource, JsonLinesSource

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.preservation

ACCELERATION = [
    "off",
    pytest.param(
        "auto",
        marks=pytest.mark.skipif(
            not acceleration_supports(AccelerationCapability.LINEAR_BATCH_BUFFER, mode="auto"),
            reason="agora-etl-rs is not installed",
        ),
    ),
]


class RecordingDLQ(DLQSink):
    def __init__(self) -> None:
        self.ids: list[int] = []

    async def write(self, record: Any) -> None:
        self.ids.append(record.record["id"])


class FlakySink(BaseSink[dict]):
    sink_name = "flaky"

    def __init__(self, *, down: bool = False) -> None:
        self.down = down
        self.ids: list[int] = []
        self.batches: list[int] = []

    async def write(self, record: dict) -> None:
        await self.write_batch([record])

    async def write_batch(self, records: list[dict]) -> None:
        await asyncio.sleep(0)
        if self.down:
            raise ValueError("sink down")
        self.batches.append(len(records))
        self.ids.extend(record["id"] for record in records)


class BufferingSink(BaseSink[dict]):
    """Accept records in memory and store them only on flush."""

    sink_name = "buffering"

    def __init__(self, *, fail_flush: bool = False) -> None:
        self.buffer: list[int] = []
        self.stored: list[int] = []
        self.fail_flush = fail_flush

    def has_pending_writes(self) -> bool:
        return bool(self.buffer)

    async def write(self, record: dict) -> None:
        self.buffer.append(record["id"])

    async def flush(self) -> None:
        if self.fail_flush and self.buffer:
            raise ValueError("flush failed")
        self.stored.extend(self.buffer)
        self.buffer.clear()


def _source(tmp_path: Path, count: int, **kwargs: Any) -> JsonLinesSource[dict]:
    path = tmp_path / "in.jsonl"
    if not path.exists():
        path.write_text("".join(json.dumps({"id": i}) + "\n" for i in range(1, count + 1)))
    return JsonLinesSource(path, row_mapper=lambda row: row, **kwargs)


def _config(tmp_path: Path, **kwargs: Any) -> DeliveryConfig:
    store = SQLiteCheckpointStore(tmp_path / "checkpoint.db")
    return DeliveryConfig(checkpoint=store, checkpoint_key="k", **kwargs)


async def _saved_line(tmp_path: Path) -> int | None:
    store = SQLiteCheckpointStore(tmp_path / "checkpoint.db")
    checkpoint = await store.load("k")
    await store.close()
    return checkpoint.value["line_number"] if checkpoint is not None else None


def _ids(path: Path) -> list[int]:
    return [json.loads(line)["id"] for line in path.read_text().splitlines()]


# --- Dropped records commit in source order ---------------------------------


@pytest.mark.parametrize("acceleration", ACCELERATION)
@pytest.mark.parametrize("interval_ms", [None, 5])
@pytest.mark.parametrize("outcome", ["filtered", "errored"])
async def test_dropped_record_does_not_commit_ahead_of_queued_writes(
    tmp_path: Path, outcome: str, interval_ms: int | None, acceleration: str
) -> None:
    dlq = RecordingDLQ()

    def transform(record: dict) -> dict | None:
        if record["id"] != 6:
            return record
        if outcome == "errored":
            raise ValueError("bad record")
        return None

    def build(sink: FlakySink, **extra: Any) -> Any:
        config = _config(
            tmp_path,
            batch_size=100,
            batch_flush_interval_ms=interval_ms,
            acceleration_mode=acceleration,
            **extra,
        )
        return (
            Pipeline(_source(tmp_path, 6), id="p")
            .pipe(MapMiddleware(transform))
            .build(sink, config=config)
        )

    extra = {"dlq": dlq} if outcome == "errored" else {}
    if outcome == "filtered":
        with pytest.raises(ValueError, match="sink down"):
            await build(FlakySink(down=True)).run()
        assert await _saved_line(tmp_path) is None
        sink = FlakySink()
        await build(sink).run()
        assert sink.ids == [1, 2, 3, 4, 5]
    else:
        # Every record ends in the DLQ, so advancing is correct, in order.
        await build(FlakySink(down=True), **extra).run()
        assert sorted(dlq.ids) == [1, 2, 3, 4, 5, 6]
    assert await _saved_line(tmp_path) == 6


@pytest.mark.parametrize("acceleration", ACCELERATION)
async def test_filtering_does_not_shrink_sink_batches(tmp_path: Path, acceleration: str) -> None:
    sink = FlakySink()
    config = _config(tmp_path, batch_size=10, acceleration_mode=acceleration)
    summary = await (
        Pipeline(_source(tmp_path, 100), id="p")
        .filter(lambda record: record["id"] % 2 == 0)
        .build(sink, config=config)
        .run()
    )
    assert sink.ids == list(range(2, 101, 2))
    assert sink.batches == [10] * 5
    assert (summary.records_written, summary.records_dropped) == (50, 50)
    assert await _saved_line(tmp_path) == 100


async def test_long_run_of_drops_still_advances_the_checkpoint(tmp_path: Path) -> None:
    saved_mid_run: list[int | None] = []

    class Probe(Middleware[dict, dict]):
        name = "probe"

        async def process(self, record: dict, ctx: Any) -> dict | None:
            del ctx
            if record["id"] == 50:
                saved_mid_run.append(await _saved_line(tmp_path))
            return record if record["id"] == 1 else None

    config = _config(tmp_path, batch_size=10, acceleration_mode="off")
    await (
        Pipeline(_source(tmp_path, 50), id="p")
        .pipe(Probe())
        .build(FlakySink(), config=config)
        .run()
    )
    assert saved_mid_run == [49]


# --- Buffered records hold back the checkpoint -------------------------------


def _file_sink(kind: str, path: Path) -> BaseSink[dict]:
    if kind == "jsonl":
        return JsonLinesSink(path, append=True, flush_every=20)
    return CsvSink(path, row_mapper=lambda row: row, append=True, flush_every=20)


def _file_ids(kind: str, path: Path) -> list[int]:
    if kind == "jsonl":
        return _ids(path)
    return [int(line) for line in path.read_text().splitlines()[1:]]


def _crash_pipeline(tmp_path: Path, kind: str, crash_at: int | None) -> Any:
    def crash(record: dict) -> dict:
        if record["id"] == crash_at:
            os.kill(os.getpid(), signal.SIGKILL)
        return record

    return (
        Pipeline(_source(tmp_path, 60), id="p")
        .pipe(MapMiddleware(crash))
        .build(_file_sink(kind, tmp_path / "out"), config=_config(tmp_path))
    )


@pytest.mark.skipif(sys.platform == "win32", reason="requires SIGKILL")
@pytest.mark.parametrize("kind", ["jsonl", "csv"])
async def test_sigkill_then_resume_loses_nothing(tmp_path: Path, kind: str) -> None:
    code = (
        "import asyncio, sys; from pathlib import Path;"
        "from tests.preservation.test_delivery_durability import _crash_pipeline;"
        "asyncio.run(_crash_pipeline(Path(sys.argv[1]), sys.argv[2], 31).run())"
    )
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(["src", "."])}
    result = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-c", code, str(tmp_path), kind],
        capture_output=True,
        env=env,
        check=False,
    )
    assert result.returncode == -signal.SIGKILL, result.stderr.decode()
    assert await _saved_line(tmp_path) == 20

    await _crash_pipeline(tmp_path, kind, None).run()
    assert set(_file_ids(kind, tmp_path / "out")) == set(range(1, 61))
    if kind == "csv":
        assert (tmp_path / "out").read_text().splitlines().count("id") == 1


@pytest.mark.parametrize("batch_size", [1, 4])
async def test_failed_final_flush_does_not_advance_checkpoint(
    tmp_path: Path, batch_size: int
) -> None:
    config = _config(tmp_path, batch_size=batch_size)
    pipeline = Pipeline(_source(tmp_path, 10), id="p").build(
        BufferingSink(fail_flush=True), config=config
    )
    with pytest.raises(ValueError, match="flush failed"):
        await pipeline.run()
    assert await _saved_line(tmp_path) is None

    sink = BufferingSink()
    await Pipeline(_source(tmp_path, 10), id="p").build(sink, config=_config(tmp_path)).run()
    assert sink.stored == list(range(1, 11))
    assert await _saved_line(tmp_path) == 10


async def test_checkpoint_follows_flushes_with_sparse_checkpoint_interval(tmp_path: Path) -> None:
    """A held checkpoint is saved after the flush, even if none is due then."""
    saved: list[int | None] = []

    async def probe(record: dict) -> dict:
        if record["id"] == 25:
            saved.append(await _saved_line(tmp_path))
        return record

    sink = JsonLinesSink(tmp_path / "out.jsonl", append=True, flush_every=20)
    await (
        Pipeline(_source(tmp_path, 30), id="p")
        .pipe(MapMiddleware(probe))
        .build(sink, config=_config(tmp_path, checkpoint_every=7))
        .run()
    )
    assert saved == [14]


async def test_success_hooks_wait_for_flush(tmp_path: Path) -> None:
    """Otherwise a replay would be dropped as a duplicate of a lost record."""
    store = InMemoryStore()
    dedup = DedupMiddleware(key=lambda record: str(record["id"]), store=store)
    pipeline = (
        Pipeline(_source(tmp_path, 5), id="p")
        .pipe(dedup)
        .build(BufferingSink(fail_flush=True), config=_config(tmp_path))
    )
    with pytest.raises(ValueError, match="flush failed"):
        await pipeline.run()
    assert not await store.exists("1")


async def test_parquet_checkpoint_waits_for_the_file_footer(tmp_path: Path) -> None:
    pytest.importorskip("pyarrow")
    saved: list[int | None] = []

    async def probe(record: dict) -> dict:
        saved.append(await _saved_line(tmp_path))
        return record

    sink = ParquetSink(tmp_path / "out.parquet", row_mapper=lambda row: row, batch_size=2)
    await (
        Pipeline(_source(tmp_path, 6), id="p")
        .pipe(MapMiddleware(probe))
        .build(sink, config=_config(tmp_path))
        .run()
    )
    assert set(saved) == {None}
    assert await _saved_line(tmp_path) == 6


def test_writers_report_pending_writes_of_any_sink() -> None:
    buffering = BufferingSink()
    fan_out = SinkFanOut([FlakySink(), buffering])
    router = SinkRouter().route(lambda _record: True, FlakySink()).default(buffering)
    assert not fan_out.has_pending_writes()
    assert not router.has_pending_writes()
    buffering.buffer.append(1)
    assert fan_out.has_pending_writes()
    assert router.has_pending_writes()


async def test_buffering_dlq_is_flushed_before_the_checkpoint(tmp_path: Path) -> None:
    dlq_path = tmp_path / "dlq.jsonl"
    seen: list[bool] = []

    class Store(SQLiteCheckpointStore):
        async def save(self, key: str, checkpoint: Any) -> None:
            seen.append(dlq_path.stat().st_size > 0)
            await super().save(key, checkpoint)

    config = DeliveryConfig(
        checkpoint=Store(tmp_path / "checkpoint.db"),
        checkpoint_key="k",
        dlq=JsonLinesSink(dlq_path, append=True),
    )
    await Pipeline(_source(tmp_path, 1), id="p").build(FlakySink(down=True), config=config).run()
    assert seen == [True]


# --- Resuming must not erase earlier output ----------------------------------


@pytest.mark.parametrize("kind", ["jsonl", "csv", "parquet"])
async def test_resume_refuses_to_overwrite_existing_output(tmp_path: Path, kind: str) -> None:
    path = tmp_path / "out"

    def build(target: Path = path, **source_kwargs: Any) -> Any:
        sink: BaseSink[dict]
        if kind == "jsonl":
            sink = JsonLinesSink(target)
        elif kind == "csv":
            sink = CsvSink(target, row_mapper=lambda row: row)
        else:
            pytest.importorskip("pyarrow")
            sink = ParquetSink(target, row_mapper=lambda row: row)
        source = _source(tmp_path, 6, **source_kwargs)
        return Pipeline(source, id="p").build(sink, config=_config(tmp_path))

    await build().run(max_records=4)
    before = path.read_bytes()
    with pytest.raises(ResumeOverwriteError, match="append=True"):
        await build().run()
    assert path.read_bytes() == before
    assert await _saved_line(tmp_path) == 4

    # A new output path is safe, and so is a source that starts over.
    assert (await build(tmp_path / "out2").run()).records_written == 2
    with (tmp_path / "in.jsonl").open("a") as file:
        file.write('{"id": 7}\n')
    summary = await build(source_identity_mismatch_policy=SourceIdentityMismatchPolicy.RESET).run()
    assert summary.records_written == 7


# --- One bad record does not block its neighbours ----------------------------


@pytest.mark.parametrize("batch_size", [1, 25])
async def test_unserializable_record_is_isolated(tmp_path: Path, batch_size: int) -> None:
    class Unserializable:
        def model_dump(self) -> dict:
            raise TypeError("cannot serialize")

    rows: list[Any] = [{"id": i} for i in range(1, 101)]
    rows[49] = {"id": 50}
    dlq = RecordingDLQ()

    def serialize(record: dict) -> Any:
        return Unserializable().model_dump() if record["id"] == 50 else record

    out = tmp_path / "out.jsonl"
    await (
        Pipeline(IterableSource(rows), id="p")
        .build(
            JsonLinesSink(out, serializer=serialize, flush_every=30),
            config=DeliveryConfig(dlq=dlq, batch_size=batch_size),
        )
        .run()
    )
    assert dlq.ids == [50]
    assert _ids(out) == [i for i in range(1, 101) if i != 50]


async def test_jsonl_rejects_text_its_encoding_cannot_store(tmp_path: Path) -> None:
    sink = JsonLinesSink(tmp_path / "out.jsonl", encoding="latin-1")
    with pytest.raises(UnicodeEncodeError):
        await sink.write({"v": "Trà ế"})
    await sink.write({"v": "é"})
    await sink.close()
    assert (tmp_path / "out.jsonl").read_text(encoding="latin-1") == '{"v":"é"}\n'


# --- The Arrow lane honours the sink failure policy --------------------------


class ArrowSink(JsonLinesSink[dict]):
    """Arrow-native sink that can reject every batch."""

    def __init__(self, path: Path, *, down: bool) -> None:
        super().__init__(path, append=True)
        self.down = down

    async def write_arrow_batch(self, batch: Any) -> None:
        if self.down:
            raise ValueError("sink down")
        await super().write_arrow_batch(batch)


class ArrowRowsSink(FlakySink):
    """Row-only sink, reached through the Arrow lane's fallback write."""


def _arrow_pipeline(tmp_path: Path, sink: Any, stage: str, **config: Any) -> Any:
    from agora.middlewares.arrow import ArrowMapMiddleware

    def transform(batch: Any) -> Any:
        if stage == "middleware":
            raise ValueError("transform failed")
        return batch

    path = tmp_path / "in.jsonl"
    path.write_text("".join(json.dumps({"id": i}) + "\n" for i in range(1, 6)))
    # Keep the source identity stable between runs.
    os.utime(path, (1, 1))
    pipeline: Any = Pipeline(ArrowJsonLinesSource(path), id="p")
    if stage != "passthrough":
        pipeline = pipeline.pipe(ArrowMapMiddleware(transform))
    return pipeline.build(sink, config=_config(tmp_path, **config))


async def _saved(tmp_path: Path) -> bool:
    store = SQLiteCheckpointStore(tmp_path / "checkpoint.db")
    checkpoint = await store.load("k")
    await store.close()
    return checkpoint is not None


@pytest.mark.parametrize("native", [True, False])
@pytest.mark.parametrize("stage", ["passthrough", "write", "middleware"])
async def test_arrow_failure_without_dlq_stops_and_replays(
    tmp_path: Path, stage: str, native: bool
) -> None:
    pytest.importorskip("pyarrow")
    out = tmp_path / "out.jsonl"

    def sink(*, down: bool) -> Any:
        return ArrowSink(out, down=down) if native else ArrowRowsSink(down=down)

    with pytest.raises(ValueError, match=r"sink down|transform failed"):
        await _arrow_pipeline(tmp_path, sink(down=True), stage).run()
    assert not await _saved(tmp_path)

    healthy = sink(down=False)
    retry_stage = "write" if stage == "middleware" else stage
    await _arrow_pipeline(tmp_path, healthy, retry_stage).run()
    assert (_ids(out) if native else healthy.ids) == [1, 2, 3, 4, 5]
    assert await _saved(tmp_path)


@pytest.mark.parametrize("stage", ["passthrough", "write", "middleware"])
@pytest.mark.parametrize("handled_by", ["dlq", "log_and_continue"])
async def test_arrow_failure_continues_when_configured(
    tmp_path: Path, stage: str, handled_by: str
) -> None:
    pytest.importorskip("pyarrow")
    dlq = RecordingDLQ()
    config: dict[str, Any] = (
        {"dlq": dlq}
        if handled_by == "dlq"
        else {"sink_failure_policy": SinkFailurePolicy.LOG_AND_CONTINUE}
    )
    sink = ArrowSink(tmp_path / "out.jsonl", down=True)
    summary = await _arrow_pipeline(tmp_path, sink, stage, **config).run()
    assert summary.records_errored == 5
    assert dlq.ids == ([1, 2, 3, 4, 5] if handled_by == "dlq" else [])
    assert await _saved(tmp_path)


# --- Arrow DLQ records pair each row with its own original -------------------


class FullDLQ(DLQSink):
    def __init__(self) -> None:
        self.records: list[Any] = []

    async def write(self, record: Any) -> None:
        self.records.append(record)


def _keep_even(batch: Any) -> Any:
    import pyarrow as pa

    # A null mask entry drops the row, as pyarrow's filter() does.
    return pa.array([None if i == 5 else i % 2 == 0 for i in batch.column("id").to_pylist()])


def _times_ten(batch: Any) -> Any:
    import pyarrow as pa

    return pa.RecordBatch.from_pydict({"id": [i * 10 for i in batch.column("id").to_pylist()]})


async def _arrow_dlq(tmp_path: Path, *middlewares: Any) -> list[Any]:
    path = tmp_path / "in.jsonl"
    path.write_text("".join(json.dumps({"id": i}) + "\n" for i in range(1, 9)))
    pipeline: Any = Pipeline(ArrowJsonLinesSource(path), id="p")
    for middleware in middlewares:
        pipeline = pipeline.pipe(middleware)
    dlq = FullDLQ()
    sink = ArrowSink(tmp_path / "out.jsonl", down=True)
    await pipeline.build(sink, config=DeliveryConfig(dlq=dlq)).run()
    return dlq.records


async def test_arrow_dlq_pairs_filtered_rows_with_their_originals(tmp_path: Path) -> None:
    pytest.importorskip("pyarrow")
    from agora.middlewares.arrow import ArrowFilterMiddleware, ArrowMapMiddleware

    records = await _arrow_dlq(
        tmp_path,
        ArrowFilterMiddleware(_keep_even),
        ArrowMapMiddleware(_times_ten),
        ArrowFilterMiddleware(lambda b: _above(b, 20)),
    )
    pairs = [(r.replay_payload("pipeline")["id"], r.replay_payload("sink")["id"]) for r in records]
    assert pairs == [(4, 40), (6, 60), (8, 80)]


def _above(batch: Any, limit: int) -> Any:
    import pyarrow as pa

    return pa.array([i > limit for i in batch.column("id").to_pylist()])


@pytest.mark.parametrize("kind", ["map", "unstable_filter"])
async def test_arrow_dlq_never_guesses_an_unknown_original(tmp_path: Path, kind: str) -> None:
    pytest.importorskip("pyarrow")
    import pyarrow as pa

    from agora.middlewares.arrow import ArrowFilterMiddleware, ArrowMapMiddleware

    calls = 0

    def unstable(batch: Any) -> Any:
        nonlocal calls
        calls += 1
        return pa.array([(index + calls) % 2 == 0 for index in range(len(batch))])

    stage = (
        ArrowMapMiddleware(lambda batch: batch.slice(5))
        if kind == "map"
        else ArrowFilterMiddleware(unstable)
    )
    records = await _arrow_dlq(tmp_path, stage)
    expected = [6, 7, 8] if kind == "map" else [2, 4, 6, 8]
    assert [r.replay_payload("sink")["id"] for r in records] == expected
    assert all(r.original_record is None for r in records)
    with pytest.raises(ValueError, match="use sink mode"):
        records[0].replay_payload("pipeline")


@pytest.mark.requires_process_pool
async def test_arrow_dlq_pairs_rows_across_a_pipelined_stage(tmp_path: Path) -> None:
    pytest.importorskip("pyarrow")
    from agora.middlewares.arrow import ArrowFilterMiddleware
    from agora.middlewares.process import ArrowProcessBatchMiddleware

    stage = ArrowProcessBatchMiddleware(_times_ten, max_workers=1, max_in_flight_batches=2)
    records = await _arrow_dlq(
        tmp_path,
        ArrowFilterMiddleware(_keep_even),
        stage,
        ArrowFilterMiddleware(lambda b: _above(b, 20)),
    )
    pairs = [(r.original_record["id"], r.processed_record["id"]) for r in records]
    assert pairs == [(4, 40), (6, 60), (8, 80)]


# --- Every buffering sink isolates a bad record ------------------------------


BAD = object()


def _isolation_sink(kind: str, path: Path, posted: list[Any]) -> BaseSink[dict]:
    if kind == "webhook":
        return _WebhookStub(posted)
    if kind == "csv":
        return CsvSink(path, row_mapper=_strict_row, flush_every=30)
    return ParquetSink(path, row_mapper=_strict_row, batch_size=30)


def _strict_row(record: dict) -> dict:
    if record["v"] is BAD:
        raise ValueError("cannot map")
    return {"id": record["id"], "v": record["v"]}


class _WebhookStub(WebhookSink[dict]):
    def __init__(self, posted: list[Any]) -> None:
        super().__init__("https://example.com", batch_mode=True, flush_every=30)
        self.posted = posted

    async def _post_with_retry(self, payload: Any) -> None:
        self.posted.extend(payload)


def _stored_ids(kind: str, path: Path, posted: list[Any]) -> list[int]:
    if kind == "webhook":
        return [row["id"] for row in posted]
    if kind == "csv":
        return [int(line.split(",")[0]) for line in path.read_text().splitlines()[1:]]
    import pyarrow.parquet as pq

    return pq.read_table(path).column("id").to_pylist()


class _Unprintable:
    def __str__(self) -> str:
        raise ValueError("cannot render")


@pytest.mark.parametrize("batch_size", [1, 25])
@pytest.mark.parametrize("bad_id", [1, 20, 50])
@pytest.mark.parametrize(
    ("kind", "bad_value"),
    [
        ("csv", BAD),
        ("csv", _Unprintable()),
        ("csv", "\ud800"),
        ("webhook", BAD),
        ("webhook", "\ud800"),
        ("parquet", BAD),
        ("parquet", 2**70),
        ("parquet", ["wrong type"]),
    ],
)
async def test_buffering_sinks_isolate_a_bad_record(
    tmp_path: Path, kind: str, bad_value: Any, bad_id: int, batch_size: int
) -> None:
    if kind == "parquet":
        pytest.importorskip("pyarrow")
        if bad_id == 1 and isinstance(bad_value, list):
            pytest.skip("the first record defines the column type")
    rows = [{"id": i, "v": bad_value if i == bad_id else i} for i in range(1, 71)]
    dlq, posted = RecordingDLQ(), []
    path = tmp_path / "out"
    config = DeliveryConfig(dlq=dlq, batch_size=batch_size)
    sink = _isolation_sink(kind, path, posted)
    summary = await Pipeline(IterableSource(rows), id="p").build(sink, config=config).run()
    assert dlq.ids == [bad_id]
    assert summary.records_written == 69
    assert _stored_ids(kind, path, posted) == [i for i in range(1, 71) if i != bad_id]


async def test_parquet_type_check_accepts_what_arrow_can_merge(tmp_path: Path) -> None:
    pq = pytest.importorskip("pyarrow.parquet")
    rows = [
        {"n": 1, "d": date(2020, 1, 1), "s": None, "l": [], "m": {"a": 1}},
        {"n": 2.5, "d": datetime(2020, 1, 2), "s": "é", "l": [1], "m": {"b": "x"}},
        {"n": None, "d": None, "s": "x", "l": None, "m": None, "extra": 1},
    ]
    sink = ParquetSink(tmp_path / "out", row_mapper=lambda row: row, batch_size=3)
    for row in rows:
        await sink.write(row)
    # The schema is locked now: text no longer fits an integer column.
    with pytest.raises(Exception, match=r"(?i)int"):
        await sink.write({"extra": "text"})
    await sink.write({"n": 3, "new_column": "ignored"})
    await sink.close()
    table = pq.read_table(tmp_path / "out")
    assert table.column("n").to_pylist() == [1.0, 2.5, None, 3.0]
    assert table.column("l").to_pylist() == [[], [1], None, None]
    assert table.column("extra").to_pylist() == [None, None, 1, None]


@pytest.mark.parametrize(
    ("whole", "fractional"),
    [
        (1, 1.5),
        (1, Decimal("1.5")),
        ([1], [1, 1.5]),
        ({"a": 1}, {"a": 1.5}),
        ([{"a": [1]}], [{"a": [1.5]}]),
    ],
)
async def test_parquet_rejects_values_it_would_truncate(
    tmp_path: Path, whole: Any, fractional: Any
) -> None:
    pq = pytest.importorskip("pyarrow.parquet")
    rows = [{"id": 1, "v": whole}, {"id": 2, "v": fractional}, {"id": 3, "v": whole}]
    dlq = RecordingDLQ()
    path = tmp_path / "out"
    sink = ParquetSink(path, row_mapper=lambda row: row, batch_size=1)
    await Pipeline(IterableSource(rows), id="p").build(sink, config=DeliveryConfig(dlq=dlq)).run()
    assert dlq.ids == [2]
    assert pq.read_table(path).column("v").to_pylist() == [whole, whole]


async def test_parquet_keeps_whole_floats_and_mixed_first_batches(tmp_path: Path) -> None:
    pq = pytest.importorskip("pyarrow.parquet")

    async def store(values: list[Any], batch_size: int) -> list[Any]:
        path = tmp_path / f"out{batch_size}"
        sink = ParquetSink(path, row_mapper=lambda value: {"v": value}, batch_size=batch_size)
        for value in values:
            await sink.write(value)
        await sink.close()
        return pq.read_table(path).column("v").to_pylist()

    assert await store([1, 2.0, Decimal(3)], 1) == [1, 2, 3]
    assert await store([1, 1.5, 2], 2) == [1.0, 1.5, 2.0]


async def test_parquet_rejects_truncated_map_values(tmp_path: Path) -> None:
    pa = pytest.importorskip("pyarrow")
    schema = pa.schema([("v", pa.map_(pa.string(), pa.int64()))])
    sink = ParquetSink(tmp_path / "out", row_mapper=lambda value: {"v": value})
    await sink.write_arrow_batch(pa.RecordBatch.from_pylist([{"v": [("a", 1)]}], schema=schema))
    with pytest.raises(ValueError, match="cut off part"):
        await sink.write([("a", 1.5)])
    await sink.write([("a", 2)])
    await sink.close()


DAY = date(2020, 1, 1)
MORNING = datetime(2020, 1, 1, 9, 30, 1, 5)


@pytest.mark.parametrize("batch_size", [1, 10])
@pytest.mark.parametrize(
    ("first", "lossy"),
    [
        (DAY, MORNING),
        (DAY, MORNING.replace(tzinfo=UTC)),
        ([DAY], [DAY, MORNING]),
        ({"a": DAY}, {"a": MORNING}),
    ],
)
async def test_parquet_rejects_datetimes_that_would_lose_their_time(
    tmp_path: Path, first: Any, lossy: Any, batch_size: int
) -> None:
    pq = pytest.importorskip("pyarrow.parquet")
    rows = [{"id": 1, "v": first}, {"id": 2, "v": lossy}, {"id": 3, "v": first}]
    dlq = RecordingDLQ()
    path = tmp_path / "out"
    sink = ParquetSink(path, row_mapper=lambda row: row, batch_size=batch_size)
    await Pipeline(IterableSource(rows), id="p").build(sink, config=DeliveryConfig(dlq=dlq)).run()
    assert dlq.ids == [2]
    assert pq.read_table(path).column("v").to_pylist() == [first, first]


async def test_parquet_rejects_a_list_mixing_dates_and_datetimes(tmp_path: Path) -> None:
    pytest.importorskip("pyarrow")
    sink = ParquetSink(tmp_path / "out", row_mapper=lambda row: row)
    with pytest.raises(ValueError, match="cut off part"):
        await sink.write({"v": [DAY, MORNING]})


@pytest.mark.parametrize(
    ("type_name", "exact", "lossy"),
    [
        ("timestamp[s]", datetime(2020, 1, 1, 9, 30), MORNING),
        ("timestamp[ms]", datetime(2020, 1, 1, 9, 30, 0, 7000), MORNING),
        ("time32[ms]", time(9, 30), time(9, 30, 0, 5)),
        ("duration[s]", timedelta(seconds=90), timedelta(microseconds=5)),
    ],
)
async def test_parquet_rejects_subsecond_digits_the_column_cannot_store(
    tmp_path: Path, type_name: str, exact: Any, lossy: Any
) -> None:
    pa = pytest.importorskip("pyarrow")
    schema = pa.schema([("v", pa.type_for_alias(type_name))])
    sink = ParquetSink(tmp_path / "out", row_mapper=lambda value: {"v": value})
    await sink.write_arrow_batch(pa.RecordBatch.from_pylist([{"v": exact}], schema=schema))
    with pytest.raises(ValueError, match="cut off part"):
        await sink.write(lossy)
    await sink.write(exact)
    await sink.close()


async def test_parquet_keeps_lossless_datetimes(tmp_path: Path) -> None:
    pq = pytest.importorskip("pyarrow.parquet")
    from datetime import timezone

    offset = timezone(timedelta(hours=7))
    rows = [
        {"naive": MORNING, "aware": MORNING.replace(tzinfo=UTC), "day": DAY},
        {"naive": MORNING, "aware": MORNING.replace(tzinfo=offset), "day": datetime(2020, 1, 2)},
        {"naive": None, "aware": None, "day": None},
    ]
    for batch_size in (1, 10):
        path = tmp_path / f"out{batch_size}"
        sink = ParquetSink(path, row_mapper=lambda row: row, batch_size=batch_size)
        for row in rows:
            await sink.write(row)
        await sink.close()
        table = pq.read_table(path)
        for name in ("naive", "aware"):
            assert table.column(name).to_pylist() == [row[name] for row in rows]
        assert table.column("day").to_pylist() == [DAY, date(2020, 1, 2), None]


async def test_jsonl_source_does_not_confuse_keys_with_colliding_hashes(tmp_path: Path) -> None:
    # CVE-2026-111182: orjson read the second key as "admin".
    path = tmp_path / "in.jsonl"
    rows = [{"admin": False}, {"group:tkim2bobgfja6gmln7n": True}]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    assert [row async for row in JsonLinesSource(path, lambda row: row).stream()] == rows


@pytest.mark.parametrize("line", ['{"a":NaN}', '{"a":-Infinity}', '{"a":1} x', "[" * 100_000])
async def test_jsonl_source_reports_invalid_lines(tmp_path: Path, line: str) -> None:
    path = tmp_path / "in.jsonl"
    path.write_text(line + "\n")
    with pytest.raises(SourceRecordError):
        _ = [row async for row in JsonLinesSource(path, lambda row: row).stream()]


async def test_jsonl_sink_keeps_its_output_format(tmp_path: Path) -> None:
    class Color(Enum):
        RED = "red"

    @dataclass
    class Point:
        x: int
        when: date

    record = {
        "text": "Nguyễn",
        "at": MORNING.replace(tzinfo=UTC),
        "bad": [math.nan, math.inf, 1.5],
        "color": Color.RED,
        "point": Point(1, DAY),
        "id": UUID(int=5),
        1: None,
        DAY: True,
    }
    path = tmp_path / "out.jsonl"
    sink = JsonLinesSink(path, serializer=lambda row: row)
    await sink.write(record)
    await sink.close()
    assert path.read_text(encoding="utf-8") == (
        '{"text":"Nguyễn","at":"2020-01-01T09:30:01.000005+00:00","bad":[null,null,1.5],'
        '"color":"red","point":{"x":1,"when":"2020-01-01"},'
        '"id":"00000000-0000-0000-0000-000000000005","1":null,"2020-01-01":true}\n'
    )
