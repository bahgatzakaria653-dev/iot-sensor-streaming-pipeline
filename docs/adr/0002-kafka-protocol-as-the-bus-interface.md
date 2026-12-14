# 0002. Keep the Kafka protocol as the ingestion interface

- **Status:** Accepted
- **Date:** 2026-12-14
- **Deciders:** ingestion and integration owners

## Context

Fabric Eventstream can be reached in more than one way. The repository uses its Kafka endpoint on both
sides: `simulator.py` builds a `confluent_kafka.Producer` with `security.protocol=SASL_SSL`,
`sasl.mechanism=PLAIN`, `sasl.username=$ConnectionString`, and the notebook reads with
`spark.readStream.format("kafka")` and the same four options in `load_kafka_options`.

Two other things in the repository depend on this: `kafka/fabric_consume_check.py` reads the stream with
a plain `confluent_kafka.Consumer` (no Spark, no Java), and the local development mode is the same
protocol against `localhost:9092`.

## Decision

The Kafka wire protocol is the interface of the ingestion stage. The producer writes `device_id` as the
message key and one reading as a JSON string as the message value. The consumer reads `value`,
`timestamp`, `partition` and `offset` from the Kafka source and nothing else. Any producer that speaks
Kafka with those credentials can feed the pipeline, and any Kafka consumer can read it.

## Consequences

- The simulator is portable between the local broker and Fabric by changing one flag, `--mode kafka` or
  `--mode fabric`. The same message format works on both.
- No Fabric SDK in the producer and no vendor-specific connector in the notebook. If the platform is
  swapped for Event Hubs or a real Kafka cluster, only the connection settings change.
- Ordering is guaranteed per `device_id` only, because that is the message key. Nothing in the pipeline
  depends on global order: validation is row by row, and the aggregate orders by `event_time`.
- The payload is plain JSON text with no schema registry. There is no broker-side or producer-side
  schema check, so a producer can send anything and the consumer is the only gate. That is why the
  validation rules in `docs/contract.md` are the contract, and why the notebook's self-test exists.
- Offsets are tracked by the Spark **checkpoint** (`Files/checkpoints/iot_ingest_v3`), not by the
  consumer group. `kafka.group.id` is set in `load_kafka_options`, but the read starts at
  `startingOffsets=earliest` and resumes from the checkpoint. Losing or renaming the checkpoint replays
  the stream from the beginning of retention; the `MERGE` keys keep that from duplicating rows.
- The protocol gives no delivery guarantee by itself. `acks=all` and `retries=5` on the local producer
  mean "delivered to the broker", not "processed once"; see `docs/adr/0003`.

## Alternatives considered

- **Eventstream's native source connectors, with the simulator writing over HTTP or to a file.** Rejected:
  it would tie the producer to Fabric and break the local development mode, and it loses per-device
  ordering by key.
- **The Eventstream's built-in transformation / a Fabric pipeline instead of a Spark job.** Rejected:
  the validation rules and the alert cooldown are real code with a self-test; expressing them in a
  point-and-click layer would make them untestable and unversioned.
- **A schema registry (Avro or Protobuf) on top of Kafka.** Rejected for now: it needs a registry the
  Fabric Eventstream does not offer, and the message is produced by one known script, so the schema is
  enforced by the validator and the self-test instead of by the wire format.
