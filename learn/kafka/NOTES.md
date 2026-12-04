# Notes

- Learner writes all code and runs all docker/test commands; lessons give instructions, never run them for the learner (CLAUDE.md working style).
- Go level: "some" — can write Go, concurrency patterns and `context` still need care. Strong in Rust; built Micius Phase 1 (WAL, gRPC server).
- Kafka: new.
- Lesson order follows the plan's A0 → A6 steps in `.scratch/phase2-kafka-ingestion/spec.md`.
- Pin `apache/kafka:4.4.0`. The official single-node compose example binds listeners to `localhost` — fine for `docker compose exec` CLI work, but other containers (consumer, loadgen) will need an internal listener. Teach that when the Go clients arrive.
- Console consumer: use `--formatter-property` (`--property` deprecated in trunk; confirm on 4.4 when the learner runs it).
