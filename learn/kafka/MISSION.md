# Mission: Kafka for Micius ingestion

## Why
Build Micius Phase 2 myself — a Kafka-buffered ingestion path — so I can show (portfolio) and explain (interviews) real hands-on Kafka work, then carry it into Kubernetes in Phase 2.5.

## Success looks like
- Run and inspect Kafka from the CLI: topics, partitions, groups, lag, offset resets
- Write a franz-go producer and a consumer that commits only after `Append`, with retry + DLQ
- Explain at-least-once, rebalances and lag without notes, using my own system as the example
- Pass the Phase 2 gate tests I wrote myself

## Constraints
- I write all code; Claude teaches and reviews
- Docker Compose only for this mission
- Plan of record: `../../.scratch/phase2-kafka-ingestion/spec.md`

## Out of scope
- Kafka Streams, Connect, Schema Registry, transactions/exactly-once, multi-broker ops
- Kubernetes (next mission)
