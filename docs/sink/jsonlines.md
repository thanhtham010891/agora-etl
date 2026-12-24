# JsonLinesSink

_Use this when: the output should be append-friendly, easy to inspect, and tool-friendly._

`JsonLinesSink` writes one JSON object per line to a `.jsonl` file.

## Good fits

- archival outputs
- development exports
- downstream tools that already read JSONL

## Characteristics

- straightforward text output
- buffered flush behavior; checkpoints wait for the flush
- a record that cannot be serialized fails alone and can go to the DLQ
- overwrites the file by default; use `append=True` with
  [checkpointing](../guides/checkpointing.md#resuming-into-a-file-sink)
- encodes with Python's standard `json`; `orjson` is not used because of its
  [unpatched vulnerabilities](https://osv.dev/vulnerability/CVE-2026-111182)
- writes compact JSON, dates in ISO 8601, and NaN or infinity as `null`

## Example

```python
from agora.sinks.file.jsonlines import JsonLinesSink

sink = JsonLinesSink(
    path="output/records.jsonl",
    serializer=lambda record: record,
    flush_every=100,
)
```

## When not to use it

If the output is large and analytical, `ParquetSink` is often a better long
term choice.

