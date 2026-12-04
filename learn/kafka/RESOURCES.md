# Kafka Resources

## Knowledge

- [Apache Kafka 4.4 — Introduction: Main Concepts and Terminology](https://kafka.apache.org/44/getting-started/introduction/)
  Primary source. Events, topics, partitions, same key → same partition, per-partition ordering. Use for: anything foundational.
- [Apache Kafka 4.4 — Quickstart](https://kafka.apache.org/quickstart)
  Official first-run steps; current release 4.4.0, image `apache/kafka:4.4.0`. Use for: CLI basics.
- [apache/kafka Docker image](https://hub.docker.com/r/apache/kafka)
  Official image docs: scripts live in `/opt/kafka/bin`, single-node KRaft compose example. Use for: Compose setup.
- [Apache Kafka 4.4 — Design: Consumer Position](https://kafka.apache.org/44/design/design/#consumer-position)
  Why a consumer's position is one integer per partition, and how rewinding works. Use for: offsets, commits, replay.
- [Apache Kafka 4.4 — Operations: Managing consumer groups](https://kafka.apache.org/44/operations/basic-kafka-operations/#managing-consumer-groups)
  `kafka-consumer-groups.sh --describe` (CURRENT-OFFSET / LOG-END-OFFSET / LAG) and `--reset-offsets` (dry-run by default). Use for: lag and replay.
- [Apache Kafka 4.4 — Consumer rebalance protocol](https://kafka.apache.org/44/operations/consumer-rebalance-protocol/)
  Use for: rebalances, before the consumer lesson.
- Console tool source: [ConsoleProducer.java](https://github.com/apache/kafka/blob/4.0/tools/src/main/java/org/apache/kafka/tools/ConsoleProducer.java), [ConsoleConsumerOptions.java](https://github.com/apache/kafka/blob/trunk/tools/src/main/java/org/apache/kafka/tools/consumer/ConsoleConsumerOptions.java)
  Authoritative option names: producer `--property parse.key=true`; consumer `--formatter-property` (`--property` deprecated). Use for: CLI flags when docs are unclear.
- [Confluent Developer — Apache Kafka 101](https://developer.confluent.io/courses/apache-kafka/)
  Vendor course, but well made: short videos on topics, partitions, brokers, producers, consumers. Use for: a second explanation of a concept. Skip its Schema Registry/Connect/Flink modules (out of scope).
- [franz-go](https://github.com/twmb/franz-go) and its [producing-and-consuming guide](https://github.com/twmb/franz-go/blob/master/docs/producing-and-consuming.md)
  The chosen Go client. Use for: producer/consumer lessons.

## Wisdom (Communities)

- [Apache Kafka users mailing list](https://kafka.apache.org/community/contact/)
  Official; subscribe via `users-subscribe@kafka.apache.org`. Use for: behaviour questions the docs don't settle.
- [Confluent Community forum](https://forum.confluent.io/)
  Active Discourse forum ("Clients", "Learning Apache Kafka" categories). Note: migrating to an IBM community site.
- [franz-go issues](https://github.com/twmb/franz-go/issues) and the Discord linked from its README
  Use for: client-specific questions. (GitHub Discussions is not enabled.)

## Gaps

- r/apachekafka not verified (couldn't fetch Reddit).
- franz-go example paths for manual-commit and block-rebalance consumers not yet confirmed — check before the consumer lesson.
