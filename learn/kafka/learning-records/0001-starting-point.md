# Starting point: new to Kafka, some Go, strong Rust

The learner is new to Kafka, has written some Go (concurrency and `context` need care), and built Micius Phase 1 in Rust (WAL, group commit, tonic gRPC). Start Kafka from first principles, lean on WAL analogies (a partition is an append-only log with offsets, like their WAL with sequence numbers), and teach Go concurrency in context rather than separately.

**Evidence**: stated during the Phase 2 grilling session (2026-12-02); Phase 1 code in `storage-engine/`.
