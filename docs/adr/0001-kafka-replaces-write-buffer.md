# Kafka replaces the in-process write buffer

Adapters publish to a Kafka **Ingest topic** and a separate Go consumer group appends to the storage engine, instead of a bounded in-process buffer returning `ErrBufferFull`. Kafka gives durable backpressure, a visible **Consumer lag** signal for autoscaling, and independent scaling of producers and consumers. This supersedes the earlier "write buffer backpressure" decision and its `TestBackpressure` gate; the Phase 2 gate becomes "lag drains after a spike".

## Considered Options

- Custom bounded channel with `ErrBufferFull` (original plan): simplest, but loses data on process crash and gives nothing to autoscale on.

## Consequences

The storage engine is still a single writer until Phase 4, so it remains the throughput ceiling; scaling consumers only drains lag up to that ceiling.
