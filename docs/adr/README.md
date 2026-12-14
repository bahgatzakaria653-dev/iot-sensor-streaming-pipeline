# Architecture decisions

One file per decision, numbered in the order they were recorded. Each one states the context, the
decision, the consequences and the alternatives that were considered.

| # | Decision |
|---|---|
| [0001](0001-fabric-eventstream-over-local-kafka.md) | Run the bus on a Microsoft Fabric Eventstream, not a local Docker Kafka |
| [0002](0002-kafka-protocol-as-the-bus-interface.md) | Keep the Kafka protocol as the ingestion interface |
| [0003](0003-delivery-guarantees.md) | At-least-once delivery, made safe by MERGE on natural keys and a checkpoint |
| [0004](0004-late-data-and-120s-watermark.md) | 120 seconds of lateness, used as both the rejection limit and the watermark |
| [0005](0005-delta-live-postgres-parquet-archive.md) | Delta tables in the Lakehouse are the live store; Postgres and Parquet are the archive |
| [0006](0006-one-minute-aggregate-as-its-own-query.md) | Build the one-minute aggregate as its own streaming query, not inside `process_batch` |

The data contract that these decisions support is [../contract.md](../contract.md).
