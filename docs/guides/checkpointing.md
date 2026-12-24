# Checkpointing

_When to read this: you have a pipeline that reads large files or long streams and you need it to resume from where it left off after a crash or restart._

## What checkpointing does

Without checkpointing, every pipeline run starts from the beginning of its source. If your source is a 10 GB Parquet file and the pipeline crashes at record 800,000, the next run re-reads from record 0.

Checkpointing solves this by periodically saving the source's current position to a store. On the next run, the source loads that position and skips ahead. The position is source-specific — for a file source it might be a byte offset or row index; for a streaming source it might be a cursor or sequence number.

Checkpointing is opt-in. If your source is cheap to re-read (a small API call, an in-memory list), skip it.

## Which sources support it

A source supports checkpointing when it implements the `CheckpointableSource` protocol and sets `supports_checkpoint = True`. The built-in sources that do this are `CsvSource`, `JsonLinesSource`, and `ParquetSource`. For the full per-source resume contract (resume keys, granularity, edge cases), see the [Recovery Support Matrix](recovery-matrix.md).

You can verify at runtime:

```python
from agora.core.checkpoint import is_checkpoint_capable

source = CsvSource("events.csv")
print(is_checkpoint_capable(source))  # True
```

If you pass a checkpoint store to a pipeline whose source returns `False` here, the pipeline logs a warning and runs without checkpointing — it does not raise.

## Inspecting resume state from the CLI

Once a pipeline has written at least one checkpoint, the CLI can explain what
that saved value means in operational terms:

```bash
agora checkpoint inspect nightly_events --store sqlite:/var/lib/myapp/checkpoints.db
```

The output includes:

- the raw saved value
- the saved source identity, when the source supports one; JSON output reports
  `source_identity_status` as `present` or `legacy_or_unavailable`
- whether the source actually supports resume
- the resume key (`row_number`, `line_number`, cursor, and so on)
- the granularity of that key
- the built-in resume behavior that the next run will use

For automation or incident tooling, add `--json`:

```bash
agora checkpoint inspect nightly_events \
  --store sqlite:/var/lib/myapp/checkpoints.db \
  --json
```

For large built-in file sources (`CsvSource`, `JsonLinesSource`,
`ParquetSource`), `agora checkpoint inspect` also warns when the saved offset is
high enough that restart cost may be noticeable. Those sources currently
re-read from the beginning and skip forward to the saved position. The warning
includes the saved offset so operators can estimate how much of the file will
be scanned again before new output appears.

To clear saved progress explicitly:

```bash
agora checkpoint reset nightly_events \
  --store sqlite:/var/lib/myapp/checkpoints.db \
  --yes
```

`agora checkpoint reset --json` is available for scripts that need a structured
confirmation payload.

When a pipeline has failed and there are DLQ records to inspect, use:

```bash
agora diagnose nightly_events \
  --checkpoint-store sqlite:/var/lib/myapp/checkpoints.db \
  --dlq-path /var/lib/myapp/dlq.db
```

`agora diagnose` shows the same resume contract alongside the latest failure
context so operators can tell both _where_ the run stopped and _what_ a resume
will actually do.

For machine-readable incident summaries:

```bash
agora diagnose nightly_events \
  --checkpoint-store sqlite:/var/lib/myapp/checkpoints.db \
  --dlq-path /var/lib/myapp/dlq.db \
  --json
```

## Choosing a store

There are two stores out of the box.

`InMemoryCheckpointStore` keeps the checkpoint in process memory. It survives middleware failures within a run but is lost when the process exits. Use it in tests or for local one-off runs where you want resume behavior within a session but don't need it across restarts.

`SQLiteCheckpointStore` writes to a local SQLite file. It survives process restarts, crashes, and deploys. Use this in production for any pipeline that reads files or long streams.

```python
from agora.core.checkpoint import InMemoryCheckpointStore, SQLiteCheckpointStore

# Production: persists across restarts
store = SQLiteCheckpointStore(path=".agora_checkpoint.db")

# Tests / local dev: in-memory only
store = InMemoryCheckpointStore()
```

The default path for `SQLiteCheckpointStore` is `.agora_checkpoint.db` in the working directory. In production, point it at a stable path outside your deployment directory so it survives redeploys:

```python
from agora.core.checkpoint import SQLiteCheckpointStore

store = SQLiteCheckpointStore(path="/var/lib/myapp/checkpoints.db")
```

## Wiring it into a pipeline

Pass the store and a checkpoint key when building the pipeline. The key is the lookup key in the store — use something stable and unique per pipeline:

```python
from agora import DeliveryConfig
from agora.core.checkpoint import SQLiteCheckpointStore

pipeline = (
    Pipeline(CsvSource("events.csv"), id="nightly_events")
    .build(
        DatabaseSink(db),
        config=DeliveryConfig(
            checkpoint=SQLiteCheckpointStore("/var/lib/myapp/checkpoints.db"),
            checkpoint_key="nightly_events:events_csv",
            checkpoint_every=500,
        ),
    )
)
```

`checkpoint_every=500` means the position is saved every 500 records. Lower values give finer resume granularity at the cost of more I/O. For most file sources, 500–1000 is a reasonable default. If your records are large and writes are slow, go higher.

## Sinks that buffer

Some sinks accept a record into memory and store it later. While such a sink
reports unflushed records, the runtime holds the checkpoint (and source or
dedup acknowledgements) and saves it after the flush. A crash therefore replays
buffered records instead of skipping them.

In practice the checkpoint moves at the slower of `checkpoint_every` and the
sink's own buffer size. For finer resume points, lower the sink's `flush_every`.
`ParquetSink` output is unreadable until the file is closed, so its checkpoint
is saved only when the run ends.

If a buffered flush fails, the run fails and the checkpoint stays where it was.
Records already accepted into the buffer are replayed by the next run; they are
not routed to the DLQ.

Custom and plugin sinks that buffer must implement `has_pending_writes()`. See
[Custom Sink](../sink/custom.md#sinks-that-buffer).

## Resuming into a file sink

A resumed source does not read earlier records again, so the sink must keep
what it already wrote. Use `append=True` with `JsonLinesSink` and `CsvSink`:

```python
JsonLinesSink("output/records.jsonl", append=True)
```

With the default `append=False`, or with `ParquetSink`, resuming onto a
non-empty output file raises `ResumeOverwriteError` before the file is opened.
Either write each run to a new path, or reset the checkpoint to rebuild the
output from the beginning.

## File source identity

Built-in `CsvSource`, `JsonLinesSource`, and `ParquetSource` bind every new
checkpoint to a cheap filesystem identity: canonical file URI, device/inode,
size, and modification timestamp. The resume cursor is used only when that
identity still matches the current file.

The default is fail-closed. Replacing, truncating, or editing the input file
under an existing checkpoint key raises `SourceIdentityMismatchError` before
any record is consumed. This avoids silently applying an old line/row offset to
a new file.

Existing checkpoints from releases before source identity support contain no
identity and are also rejected by default. Choose a migration policy explicitly
when that behavior is intended:

```python
from agora.core.checkpoint import SourceIdentityMismatchPolicy
from agora.sources.file import CsvSource

source = CsvSource(
    "events.csv",
    row_mapper=lambda row: row,
    # Safest migration: re-read the replacement file from the beginning.
    source_identity_mismatch_policy=SourceIdentityMismatchPolicy.RESET,
)
```

- `fail_closed` (default): abort before streaming; reset the checkpoint or
  correct the source.
- `reset`: ignore the saved cursor and start from the beginning. The next
  successful checkpoint binds to the current file identity.
- `allow`: use the saved cursor despite a mismatch. This is an explicit
  operator override and can silently skip or duplicate data; use only when the
  old cursor is known to remain valid.

`source_identity_mismatch_policy=fail_closed` is a source-level safety guard:
it remains fail-closed even when `checkpoint_failure_policy` is
`LOG_AND_CONTINUE`.

The identity is a filesystem fingerprint, not a cryptographic content hash. It
is designed to be O(1) at checkpoint time; applications needing a stronger
content-integrity guarantee should use an immutable input path/version or add a
custom source identity contract.

## Failure policy

By default, a checkpoint store failure (disk full, corrupted DB) raises and stops the pipeline. You can relax this:

```python
from agora import DeliveryConfig
from agora.core import CheckpointFailurePolicy
from agora.core.checkpoint import SQLiteCheckpointStore

pipeline = (
    Pipeline(CsvSource("events.csv"), id="nightly_events")
    .build(
        DatabaseSink(db),
        config=DeliveryConfig(
            checkpoint=SQLiteCheckpointStore("/var/lib/myapp/checkpoints.db"),
            checkpoint_key="nightly_events:events_csv",
            checkpoint_every=500,
            checkpoint_failure_policy=CheckpointFailurePolicy.LOG_AND_CONTINUE,
        ),
    )
)
```

With `LOG_AND_CONTINUE`, checkpoint failures are logged but the pipeline keeps running. The tradeoff: if the store is broken and the pipeline crashes later, the next run starts from the last successfully saved position (which may be far back) or from the beginning.

Use `FAIL_CLOSED` (the default) when correctness matters more than availability. Use `LOG_AND_CONTINUE` when you'd rather process duplicate records than stop entirely.

## How resume works on restart

On each run, the pipeline calls `checkpoint_store.load(key)` before streaming begins. If a checkpoint exists, it calls `source.prepare_resume(checkpoint)`, which positions the source at the saved offset. The source then streams from that point forward.

If no checkpoint exists (first run, or the store was cleared), `prepare_resume` receives `None` and the source starts from the beginning.

This means the first run after a crash re-processes records from the last checkpoint, not from the crash point. If `checkpoint_every=500` and the crash happened at record 1,247, the next run starts at record 1,000. Records 1,000–1,247 are processed again. Design your sink to be idempotent, or use a dedup middleware, if re-processing is a problem.

## Writing a custom checkpointable source

Implement the `CheckpointableSource` protocol. The four things you must provide are `source_name`, `supports_checkpoint`, `current_checkpoint()`, and `prepare_resume()`.

```python
from collections.abc import AsyncGenerator
from agora.core.checkpoint import CheckpointValue, Checkpoint
from agora.core.source import BaseSource


class PaginatedAPISource(BaseSource[dict]):
    source_name = "paginated_api"
    supports_checkpoint = True

    def __init__(self, base_url: str) -> None:
        self._base_url = base_url
        self._cursor: str | None = None

    def current_checkpoint(self) -> CheckpointValue:
        # Return whatever position the source is currently at.
        # Must be JSON-serializable (str, int, float, dict, list, None).
        return {"cursor": self._cursor}

    async def prepare_resume(self, checkpoint: Checkpoint | None) -> None:
        # Called once before streaming starts.
        # Set internal state so stream() picks up from the right place.
        if checkpoint is not None and isinstance(checkpoint.value, dict):
            self._cursor = checkpoint.value.get("cursor")

    async def stream(self) -> AsyncGenerator[dict, None]:
        cursor = self._cursor
        while True:
            params = {"cursor": cursor} if cursor else {}
            page = await fetch_page(self._base_url, params)
            for record in page["items"]:
                self._cursor = record["id"]
                yield record
            cursor = page.get("next_cursor")
            if not cursor:
                break
```

`current_checkpoint()` is called by the runtime every `checkpoint_every` records. Whatever you return here is what gets stored and handed back to `prepare_resume()` on the next run. Keep it small and serializable.
