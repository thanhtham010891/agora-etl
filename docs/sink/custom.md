# Custom Sink

_Use this when: no built-in or plugin sink matches the destination system._

Custom sinks subclass `BaseSink[T]`.
For extension-author docs, prefer importing sink contracts from
`agora.core.sink` instead of the root `agora` convenience facade.

## Minimum shape

```python
from agora.core.sink import BaseSink


class MySink(BaseSink[dict]):
    sink_name = "my_sink"

    async def open(self) -> None:
        self._client = await connect()

    async def write(self, record: dict) -> None:
        await self._client.send(record)

    async def close(self) -> None:
        await self._client.close()
```

Every sink always accepts Python rows. Additional native planes are optional and
advertised through the sink's public data-plane contract:

```python
from agora.core import DataPlane
from agora.core.sink import sink_data_plane_spec

spec = sink_data_plane_spec(MySink())
assert spec.accepted_planes == (DataPlane.PYTHON_ROWS,)
assert spec.native_planes == (DataPlane.PYTHON_ROWS,)
```

## Native batch support

If the destination can write many records at once, implement `write_batch()`
and advertise batch-native planes explicitly:

```python
from agora.core import DataPlane
from agora.core.sink import BaseSink


class MyBatchSink(BaseSink[dict]):
    sink_name = "my_batch_sink"
    accepted_data_planes = (
        DataPlane.PYTHON_ROWS,
        DataPlane.PYTHON_BATCHES,
    )
    native_data_planes = accepted_data_planes

    async def write_batch(self, records: list[dict]) -> None:
        await self._client.send_many(records)
```

That sink will now advertise:

- `accepted_planes = (python_rows, python_batches)`
- `native_planes = (python_rows, python_batches)`

## Arrow boundary support

If the sink can accept Arrow batches directly at the writer/sink boundary,
implement `write_arrow_batch()` and advertise Arrow in `native_data_planes`:

```python
import pyarrow as pa

from agora.core import DataPlane
from agora.core.sink import BaseSink


class MyArrowSink(BaseSink[dict]):
    sink_name = "my_arrow_sink"
    accepted_data_planes = (
        DataPlane.PYTHON_ROWS,
        DataPlane.PYTHON_BATCHES,
        DataPlane.ARROW_BATCHES,
    )
    native_data_planes = accepted_data_planes

    async def write(self, record: dict) -> None:
        await self._client.send_one(record)

    async def write_batch(self, records: list[dict]) -> None:
        await self._client.send_many(records)

    async def write_arrow_batch(self, batch: pa.RecordBatch) -> None:
        await self._client.send_arrow(batch)
```

When the upstream pipeline is on the Arrow chain:

- sinks with Arrow support receive `RecordBatch`
- sinks without Arrow support are downgraded at the sink boundary

For custom sinks, prefer checking `sink_data_plane_spec(sink)` in tests instead
of asserting only on internal flags. That helper uses the same normalization
path the runtime planner/writer uses.

In `0.4.0`, Agora no longer infers sink planes from legacy bool flags. Declare
`accepted_data_planes` and `native_data_planes` explicitly, and prefer
`sink_data_plane_spec(sink)` in tests.

## Sinks that buffer

When `write()` returns, the runtime treats the record as stored and may save a
checkpoint past it. If your sink keeps records in memory until `flush()`, say so:

```python
class MyBufferedSink(BaseSink[dict]):
    def has_pending_writes(self) -> bool:
        return bool(self._buffer)
```

Without this method, a crash loses the buffered records and the next run skips
them.

A sink that replaces existing output when opened should also override
`output_replaced_on_open()` to return a description of that output, such as its
path. The runtime then refuses to resume a checkpoint into it.

`write_batch()` may return one `WriteResult` per record to report individual
failures. Returning `None` means every record was accepted.

## Practical advice

- make writes idempotent if retries are possible
- use native batch writes when the destination supports them
- test `sink_data_plane_spec()` for every non-row sink
- keep shutdown behavior explicit by flushing or closing resources in `close()`
