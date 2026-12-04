# Micius

A time-series storage engine with Kafka-buffered ingestion, tag-based querying and exactly-once alerting.

## Language

**Data point**:
A single timestamped value belonging to a **Series**.
_Avoid_: sample, metric, event

**Series**:
The stream of **Data points** sharing one metric name and tag set.
_Avoid_: metric, timeseries

**Point identity**:
The pair (series id, timestamp in ns) that makes two **Data points** the same point. A repeated write of the same identity is a duplicate, not a new point.
_Avoid_: point key, dedup key

**Series key**:
The canonical `metric_name,k1=v1,...` string (tags sorted) that names a **Series**. Its hash is the series id.
_Avoid_: series name

**Ingest topic**:
The Kafka topic that holds **Data points** between the adapters and the storage engine. It replaces the in-process write buffer.
_Avoid_: write buffer, queue

**Agent**:
A source-side process that buffers **Data points** for a flush interval and publishes them as one **Ingest batch**. It is identified by an agent id.
_Avoid_: collector, client

**Producer**:
The Go implementation of an **Agent**: it runs the adapters and publishes **Ingest batches** to the **Ingest topic**.
_Avoid_: ingester (an adapter is one source inside a **Producer**)

**Ingest batch**:
One message on the **Ingest topic**: the **Data points** of one **Agent** flush, from many **Series**, keyed by agent id.
_Avoid_: payload, bulk

**Consumer**:
A member of the Go consumer group that reads the **Ingest topic** and appends batches to the storage engine, committing offsets only after the append returns.
_Avoid_: worker, writer

**Consumer lag**:
How far the **Consumer** group's committed offsets trail the end of the **Ingest topic**. It is the backpressure signal and the scaling signal.
_Avoid_: backlog

**Delivery guarantee**:
Every **Data point** published is appended at least once; duplicates are resolved by **Point identity**.
_Avoid_: exactly-once (reserved for alert webhooks)

**Load simulator**:
A stand-in for a fleet of **Agents**, run outside the system under test, that publishes **Ingest batches** at a configurable rate and spike profile.
_Avoid_: loadgen, synthetic adapter, benchmark
