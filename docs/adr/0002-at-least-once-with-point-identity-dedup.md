# At-least-once ingestion, deduplicated by point identity

Consumers commit Kafka offsets only after `Append` returns, so a crash between the WAL fsync and the commit replays a batch. `Append` has no idempotency, so duplicates are made harmless by treating (series id, timestamp_ns) as **Point identity** and deduplicating at query time and during compaction.

## Considered Options

- Dedup on the write path: needs a lookup per point on the hot path, which costs the WAL group-commit throughput.
- Commit before `Append`: at-most-once, silently loses points on crash.

## Consequences

Two different values written at the same identity collapse to one; last write wins. Query and compaction must implement the dedup before the Phase 2 gate can pass.
