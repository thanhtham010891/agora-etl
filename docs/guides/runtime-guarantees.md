# Runtime Guarantees

_When to read this: you need to know what the Agora runtime promises so you can build reliable pipelines without reading the source._

This page is the contract for the core `agora-etl` runtime. Other docs link
here when they talk about execution behavior, failure handling, checkpointing,
or replay.

If a behavior is not on this page, treat it as implementation detail. It may
change between minor releases without a deprecation cycle. Behaviors on this
page are part of the public contract and should be safe to build operational
assumptions around.

For the hook-by-hook order of startup, streaming, shutdown, scheduled runs, and
workers, see [Lifecycle](lifecycle.md). This page focuses on the promises that
remain true across those phases.

## Scope of this contract

This page covers the core runtime:

- `Pipeline`
- `BoundPipeline`
- core execution lanes
- checkpoint restore and persistence
- DLQ behavior
- cancellation and shutdown

Plugin-specific behaviors may extend this contract, but they do not weaken the
core guarantees described here unless their docs say so explicitly.

## Terms used on this page

These terms are used precisely:

- **consumed**: the source emitted the record
- **written**: the sink reported a successful write for that record
- **dropped**: the record was intentionally removed from the flow, usually by middleware returning `None`
- **errored**: the record hit an exception in source, middleware, or sink handling
- **handled**: the runtime reached a defined terminal outcome for that record under the active policy, such as written, dropped, or routed to the DLQ

The distinction between **emitted** and **handled** matters because checkpoint
persistence follows handled outcomes, not merely source output.

## Guaranteed startup behavior

### Checkpoint restore happens before source open

If a checkpoint store is configured and the source supports checkpointing,
Agora loads the saved checkpoint and calls `source.prepare_resume(checkpoint)`
before the source context is entered.

This means custom sources should treat `prepare_resume()` as the place where the
resume cursor is restored.

### Middleware startup is ordered and rollback-safe

Middleware `on_start()` hooks run in registration order.

If startup fails partway through:

- the failing middleware is asked to stop
- already-started middlewares are stopped in reverse order
- no records are streamed
- sink open does not begin

### Writer/DLQ open is all-or-nothing at the run boundary

Before streaming begins, Agora opens:

1. the writer
2. the DLQ sink, if configured

If open fails:

- already-opened sinks are closed
- source streaming never begins
- the run fails before any record is consumed

## Guaranteed processing behavior

### Middleware execution order is left to right

Within one record flow, middleware executes in the exact order it was
registered.

If a middleware returns `None`:

- downstream middlewares do not see that record
- the sink does not see that record
- the record counts as dropped
- checkpoint advancement still follows the active checkpoint policy for handled records

If a middleware raises:

- `on_error()` is called on that middleware
- the rest of the chain is skipped for that record
- the runtime applies DLQ routing if configured
- the pipeline continues with the next record only after the record reaches a
  handled terminal outcome under the active policy

### Source order is preserved at the sink boundary

Records are committed to sinks in source order.

This remains true in:

- linear execution
- buffered execution
- batch execution

Buffered execution may process work concurrently internally, but later source
positions do not commit ahead of earlier ones.

Dropped and DLQ-routed records follow the same rule: their checkpoint waits for
earlier records that are still queued for a batch write.

### Lane changes do not weaken correctness guarantees

Batch and Arrow paths may change how data is grouped or represented in memory,
but they do not change the core guarantees around ordering, checkpoint gating,
or fail-closed delivery defaults.

### Prefetch and background source work do not weaken record semantics

Prefetch, background producer threads, and bounded source queues may change
where source work happens, but they do not change the public contract for the
records themselves.

That means:

- prefetched records still arrive at the sink in source order
- prefetch does not authorize duplicate record delivery
- a source failure still surfaces as the terminal run error after any earlier
  already-buffered records are handled in order
- built-in batch sources that use background producers, such as Parquet Arrow
  batch streaming, must not duplicate rows when queue pressure and producer
  timing interact

### Lane semantics matrix

The runtime has more than one execution lane, but the core guarantees do not
fragment by lane. The matrix below is the public contract:

| Guarantee | Linear | Buffered | Batch | Arrow batch chain |
|---|---|---|---|---|
| Source order is preserved at the sink boundary | Yes | Yes | Yes | Yes |
| Checkpoint advancement waits for a handled outcome | Yes | Yes | Yes | Yes |
| `FAIL_CLOSED` sink delivery is the default | Yes | Yes | Yes | Yes |
| Successful DLQ routing keeps the run moving under the active policy | Yes | Yes | Yes | Yes |
| Cancellation/shutdown does not commit later items ahead of earlier ones | Yes | Yes | Yes | Yes |

Notes:

- Arrow execution is still part of the batch lane. Its special property is the
  in-memory representation, not weaker delivery semantics.
- Buffered execution may resolve work concurrently, but commit still follows
  source order.
- Batch and Arrow paths may route middleware failures with lane-specific stage
  metadata such as `batch_middleware`, but checkpoint and delivery rules remain
  aligned to handled outcomes.

### Process-isolated batch middleware keeps the same commit contract

`ProcessBatchMiddleware` runs the batch transform in a separate worker process,
but the commit boundary stays in the main runtime.

That means:

- checkpoint advancement still waits for the downstream write / DLQ outcome
- a raised or timed-out process batch still fails the whole batch
- later batches do not commit ahead of earlier ones
- a timed-out worker pool is recycled before the next batch is accepted
- in ordered pipelined mode, unresolved sibling batches from that recycled
  worker-pool generation are failed rather than committed from stale worker
  state
- on pipeline cancellation or abort, Agora terminates the active process-pool
  generation instead of waiting indefinitely for worker code to return

So process isolation changes where compute happens, not when a batch is
considered durably handled.

## Guaranteed sink and delivery behavior

### Sink failure is fail-closed by default

`SinkFailurePolicy.FAIL_CLOSED` is the default.

Under `FAIL_CLOSED`:

- if sink delivery fails
- and the failure is not successfully routed to the DLQ
- the run stops
- the original sink exception propagates from `pipeline.run()`

The runtime never silently skips an unhandled sink failure under
`FAIL_CLOSED`.

### Delivery capability report is conservative

`Pipeline.explain().to_dict()["delivery"]` reports the resolved delivery
shape before a run. It always reports the core model as `at_least_once`, source
checkpoint/identity support, ordered commit, duplicate possibility, and the
absence of transactional coupling between the checkpoint store and sinks.

Each sink is `idempotency="unknown"` and `replay_safe=false` unless it
explicitly implements the public `delivery_capability()` contract. A pipeline
is reported replay-safe only when checkpointing is enabled, the source
advertises a stable identity for resume validation, and every resolved sink
declares replay safety. This report is diagnostic metadata; it does not
upgrade the core at-least-once guarantee to exactly-once.

### Delivery policy can reject an unsafe composition before execution

`DeliveryPolicy` turns explicit production requirements into a pre-run gate.
It is opt-in, so existing pipelines keep their current behavior. When a policy
does not match, `Pipeline.explain()` lists machine-readable
`delivery.policy_mismatches`, `agora doctor --config` reports them, and
`pipeline.run()` raises before opening the source or sink.

```python
from agora import DeliveryConfig, Pipeline
from agora.core.delivery import DeliveryPolicy

pipeline = Pipeline(source).build(
    sink,
    config=DeliveryConfig(
        checkpoint=checkpoint_store,
        delivery_policy=DeliveryPolicy(
            require_replay_safe=True,
            require_idempotent_sinks=True,
        ),
    ),
)
```

`require_replay_safe=True` requires checkpointing, source identity validation,
and a replay-safe declaration from every resolved sink. A generic sink whose
record key comes from application code must receive an explicit stable-key
contract before it can make that declaration; the runtime never infers key
determinism from an arbitrary callback. Producer retry idempotency or a
transaction that does not include the Agora checkpoint does not satisfy it.
`require_idempotent_sinks=True` also rejects sinks that declare `unknown` or
`none` idempotency.

### Sink failure policy controls whether a failed record is terminal

| Situation | `FAIL_CLOSED` | `LOG_AND_CONTINUE` |
|---|---|---|
| Sink write succeeds | record is written | record is written |
| Sink write fails and DLQ routing succeeds | record is counted errored, run continues | record is counted errored, run continues |
| Sink write fails and DLQ routing does not happen | run stops | record is counted errored, run continues |

### Batch writes preserve per-record outcome handling

When the runtime writes a batch:

- it still expects one delivery outcome per input record
- partial failures are resolved record by record
- checkpoint persistence and DLQ routing remain aligned to those per-record outcomes
- if a whole-batch sink exception is being fanned out through the DLQ and one
  record cannot be routed under `FAIL_CLOSED`, later records in that same
  failed batch do not advance checkpoint or success hooks past the first
  unrouted item

That means a successful record in the same write batch as a failed record can
still be committed and checkpointed under the active policy.

### Source delivery hooks follow durable sink-side handling

If a source implements `delivery_success_callback()`, Agora treats that callback
as a post-delivery hook, not a mere "record was seen" hook.

For sink-side outcomes, this means:

- the callback runs after a successful sink write
- the callback runs after a sink failure that was successfully routed to the DLQ
- the callback does not run for a sink failure that only continues because of
  `SinkFailurePolicy.LOG_AND_CONTINUE` without a DLQ route

This keeps source acknowledgements aligned to durable downstream handling rather
than policy-only continuation.

## Guaranteed checkpoint behavior

### Checkpoint advancement is conservative

The source checkpoint advances only through records that were handled under the
active failure policy.

| Outcome | Checkpoint advances? |
|---|---|
| Sink wrote successfully | Yes |
| Middleware dropped record (returned `None`) | Yes |
| Middleware raised, record routed to DLQ | Yes |
| Middleware raised, DLQ write failed, checkpoint enabled | No — run stops before later checkpoint advance |
| Sink raised, record routed to DLQ | Yes |
| Sink raised, no DLQ, `FAIL_CLOSED` | No |
| Sink raised, no DLQ, `LOG_AND_CONTINUE` | Yes |

The checkpoint never advances past a record whose sink failure was both:

- unhandled
- run-terminal

### Checkpoint save cadence is explicit

Checkpoint persistence happens only when all of these are true:

1. checkpointing is enabled
2. the source supports checkpointing
3. the source reports a checkpoint value
4. the `checkpoint_every` threshold is reached

`checkpoint_every` is therefore a durability tuning knob, not just a
performance knob.

### Checkpoint load failure policy is honored

On startup, checkpoint load and `prepare_resume()` failures follow
`CheckpointFailurePolicy`:

| Policy | Behavior |
|---|---|
| `FAIL_CLOSED` | abort the run |
| `LOG_AND_CONTINUE` | log the failure and continue from scratch |

### Checkpoint save failure policy is honored

During a run, checkpoint save failures follow the same policy:

| Policy | Behavior |
|---|---|
| `FAIL_CLOSED` | abort the run |
| `LOG_AND_CONTINUE` | log the failure and continue processing |

Under `LOG_AND_CONTINUE`, the runtime marks the failed save slot as handled so
it does not retry-storm the same checkpoint write on every following record.

A failed save never rolls back a completed sink write. On restart, records
after the last durable checkpoint are replayed: this can be one linear record
or an entire flushed batch. A fail-closed checkpoint error cancels pending
buffered delivery before later writes/checkpoints can commit. Sinks that cannot
tolerate this duplicate window must provide idempotency/deduplication and
declare an appropriate delivery capability.

### Non-checkpointable sources degrade explicitly

If you pass a checkpoint store to a source that does not explicitly opt into
checkpointing:

- Agora logs `pipeline_checkpoint_unsupported_source`
- the pipeline continues
- no checkpoint load/save occurs for that run

## Guaranteed DLQ behavior

### Middleware and sink failures produce structured DLQ records

When DLQ routing is enabled, Agora writes a `DLQRecord` containing:

- pipeline ID
- run ID
- stage
- error type and message
- source name
- current checkpoint
- original record
- processed record when relevant
- middleware or sink metadata when available

Source-side failures follow the same structured-DLQ contract when the runtime
can identify the failure boundary precisely:

- source stream failures use `stage="source_stream"`
- record-scoped source failures use `stage="source_record"`

In both cases, DLQ routing does not replace the original source exception as
the terminal reason for the run.

### Failure decisions keep retry, DLQ, and alerting aligned

Every failed external operation can carry a machine-readable `FailureDecision`:
classification, retryability, record-DLQ eligibility, alert severity, reason,
and provider details. `RetryPolicy` uses a configured classifier before
retrying; an exhausted backend retry preserves that decision for runtime DLQ
routing and structured logs.

- transient connectivity and timeout failures are retryable and are **not**
  record-DLQ eligible; under `FAIL_CLOSED` they remain terminal if retries are
  exhausted;
- data, serialization, schema, constraint, and type failures are non-retryable
  and record-DLQ eligible;
- authorization failures are non-retryable, excluded from record DLQ, and
  emitted with `critical` alert severity.

When a record is written to a DLQ, `DLQRecord.details["failure"]` contains the
decision. Backend plugins may add namespaced provider details alongside it.
This makes a DLQ entry evidence of a record-level failure, not a way to hide an
unavailable or unauthorized backend.

`PipelineRunSummary.runtime` also retains classification and alert-severity
counts plus the latest decision in machine-readable form. `agora diagnose`
shows the same failure envelope for recent DLQ entries, including legacy-safe
fallback when an older entry has no decision metadata.

### DLQ failure policy is independent and explicit

`DLQFailurePolicy.LOG_ONLY` is the default.

| Policy | Behavior when DLQ write fails |
|---|---|
| `LOG_ONLY` | log the DLQ failure and continue only when later checkpoint state would remain correct |
| `RAISE` | propagate the DLQ failure and stop the run |

This policy applies to the DLQ write itself. It does not retroactively make the
original record successful. In particular, `LOG_ONLY` does not permit the
runtime to advance a checkpoint past a middleware or sink failure that was
neither written downstream nor durably captured in the DLQ.

### DLQ replay acknowledges only after replay succeeds

When replaying from a DLQ-backed source such as `SQLiteDLQSource`, a record is
acknowledged only after replay produces one successful sink write.

If replay fails again:

- the record stays in the DLQ
- it can be replayed again later

## Guaranteed shutdown behavior

### Shutdown preserves the original terminal reason

If a run is cancelled or already failed, cleanup errors are logged and
suppressed so they do not replace the original cancellation or run failure.

This is important operationally: if the real reason was "sink write failed" or
"task was cancelled", Agora preserves that reason instead of masking it behind a
secondary close/flush error.

### Shutdown order is stable

On termination of an active run:

1. source context exits, so `source.close()` runs
2. middleware `on_stop()` hooks run in reverse order
3. DLQ flushes and closes
4. writer flushes and closes
5. checkpoint store closes

### Buffered work does not break ordering during shutdown

A buffered pipeline may abandon pending concurrent work during cancellation, but
it does not commit later results out of order in an attempt to finish faster.

## What is intentionally not guaranteed

### Exactly-once delivery across sinks

Agora delivers at-least-once. If your sink is not idempotent and the process
crashes between a successful sink write and the next persisted checkpoint, the
next run can re-process records since the last saved checkpoint.

Use idempotent sinks, dedup middleware, or application-level keys when
duplicates matter.

### Transactional coupling between sink and checkpoint store

The runtime saves the checkpoint after the sink reports success. There is no
two-phase commit between the sink and the checkpoint store.

### Cross-source ordering

Order is guaranteed within one source stream. The runtime makes no claims about
the relative order of records coming from different sources or different worker
processes.

### A specific resume granularity for every source

Each source defines its own resume value and granularity. The runtime guarantees
that the source's declared checkpoint value is restored as-is. It does not
guarantee that every source resumes by line number, offset, page token, or any
other particular shape.

See the [Recovery Support Matrix](recovery-matrix.md) for per-source behavior.

### Safe execution of untrusted project code or config

Config import references execute trusted project code. Do not load configs,
plugins, or worker modules from sources you do not trust.

### Public-edge hardening for the built-in health server

The built-in health server is intended for private network boundaries and
internal monitoring. It is not a hardened public-edge gateway.

## Backpressure and buffering

`Backpressure.adaptive(...)` monitors writer flush latency and checkpoint save
latency to tune in-flight limits. This is a throughput control mechanism only.

It does not relax:

- source-order guarantees
- checkpoint gating
- sink failure policy
- DLQ semantics

## When this page changes

This contract is part of the public release story. Changes follow these rules:

- Adding a new guarantee is a minor-version change. The new guarantee must ship with at least one preservation test.
- Tightening an existing guarantee (making it stricter) is a minor-version change.
- Loosening or removing a guarantee is a breaking change. It belongs in a major-version bump and must appear in the change log with rationale.

Each guarantee on this page has a backing test in `tests/preservation/test_runtime_guarantees.py`. If a test fails, the guarantee is broken — fix the code, not the test.
