# docs

Documentation for the pipeline. Start with the contract; everything else explains one part of it.

| Document | What it answers |
|---|---|
| [contract.md](contract.md) | What a message is, what a valid event guarantees, the nine rejection reasons in their fixed order, and what a rejected message keeps |
| [event_schema.md](event_schema.md) | Field-by-field reference: types, units, the sensors each machine has, thresholds, status, the deliberately broken messages |
| [data_quality.md](data_quality.md) | The validation rules, the duplicate and cooldown rules, and how the rules are tested |
| [storage_design.md](storage_design.md) | Where the data lives: the live Delta tables, the PostgreSQL archive, the Parquet archive, and what is only a snapshot |
| [faults.md](faults.md) | Every fault the simulator can produce: how to trigger it, what it looks like on the wire, where it lands, and what the dashboard shows |
| [demo-run-sheet.md](demo-run-sheet.md) | The timed live-demo script: what to open, what to say, the numbers to point at, and what to do when something misbehaves |
| [adr/](adr/) | Six architecture decisions, one file each, with consequences and alternatives |
| `architecture.png` | The architecture diagram used in the main README |

## Decisions

| # | Decision |
|---|---|
| [0001](adr/0001-fabric-eventstream-over-local-kafka.md) | Run the bus on a Microsoft Fabric Eventstream, not a local Docker Kafka |
| [0002](adr/0002-kafka-protocol-as-the-bus-interface.md) | Keep the Kafka protocol as the ingestion interface |
| [0003](adr/0003-delivery-guarantees.md) | At-least-once delivery, made safe by MERGE on natural keys and a checkpoint |
| [0004](adr/0004-late-data-and-120s-watermark.md) | 120 seconds of lateness, used as both the rejection limit and the watermark |
| [0005](adr/0005-delta-live-postgres-parquet-archive.md) | Delta tables in the Lakehouse are the live store; Postgres and Parquet are the archive |
| [0006](adr/0006-one-minute-aggregate-as-its-own-query.md) | Build the one-minute aggregate as its own streaming query, not inside `process_batch` |

## Documentation that lives with its code

| Folder | Document |
|---|---|
| `../generator/` | Simulator options, machines and failure scenarios |
| `../processing/` | The notebook, its tables and how to run it |
| `../kafka/` | Eventstream setup, the `.env` variables and the read-back check |
| `../dashboard/` | The Power BI report, its pages and how to open it |
| `../storage/` | The PostgreSQL schema and the CSV loading steps |
