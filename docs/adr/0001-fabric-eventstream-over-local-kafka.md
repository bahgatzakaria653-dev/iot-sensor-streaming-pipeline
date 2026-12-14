# 0001. Run the bus on a Microsoft Fabric Eventstream, not a local Docker Kafka

- **Status:** Accepted
- **Date:** 2026-12-14
- **Deciders:** ingestion and integration owners

## Context

The pipeline needs a message bus between the simulator and the stream-processing job. The repository
was built with a local one: `docker-compose.yml` starts `apache/kafka:3.8.0` on `localhost:9092`, the
simulator has a `--mode kafka` that writes to topic `iot.raw`, and `.env.example` carries
`KAFKA_BOOTSTRAP_SERVERS` and `KAFKA_TOPIC`.

A local broker only exists on the laptop that runs it. The Spark job runs in a Fabric notebook, which
cannot reach `localhost` on a student's machine, and the dashboard has to read the same data. A local
Kafka would have forced either a public tunnel from the laptop or a Spark job running outside Fabric.

## Decision

The bus is a **Fabric Eventstream**, used through its Kafka endpoint:

- The Eventstream has a **custom endpoint source** that the simulator writes to
  (`python simulator.py --mode fabric`).
- The same Eventstream has a **custom endpoint destination** named `spark_reader` that the notebook
  reads from, with its own bootstrap server, topic and consumer group.
- Connection details live in environment variables (`FABRIC_BOOTSTRAP_SERVERS`, `FABRIC_TOPIC`,
  `FABRIC_CONNECTION_STRING`) for the producer and in `Files/fabric_kafka.json` in the Lakehouse for the
  consumer. `fabric_kafka.json` is in `.gitignore`.
- The local Kafka stays in the repository as a development option only, behind `--mode kafka`, and is
  described as such in `kafka/README.md`.

Everything runs inside one Fabric workspace: the Eventstream, the Lakehouse and the notebook.

## Consequences

- Nothing has to be reachable from the internet except Fabric itself. The simulator is the only process
  outside the platform, and it only makes outbound connections.
- The whole pipeline lives in one capacity, so it stops when the Fabric trial capacity ends. The README
  already lists this: notebooks stop working when the trial ends. A local Kafka would have survived
  that.
- The project depends on Fabric's Eventstream behaving like Kafka: SASL over TLS with the connection
  string as the password, which is what `load_kafka_options` and `fabric_config_from_env` both assume.
  If the Eventstream changes that authentication scheme, both sides need editing.
- Ingestion is a platform component, so there is no broker configuration of our own: no partition count
  to choose, no retention to tune, no broker logs to read when a message is missing. Debugging means
  the Eventstream preview, `kafka/fabric_consume_check.py`, and the notebook.
- `.env.example` was not updated with the `FABRIC_*` variables and still lists only Postgres, Grafana
  and Kafka settings. That is a documentation bug, not a design one; the variables are documented in
  `kafka/README.md` section 2.

## Alternatives considered

- **Local Kafka in Docker, Spark running locally.** Rejected: it needs Java and a PySpark install on a
  student laptop, and the Fabric Lakehouse could not be the store, so the dashboard would have to read
  a local file.
- **Local Kafka in Docker, exposed through a tunnel to Fabric.** Rejected: a tunnel that has to stay up
  during a demo is a failure mode with no upside, and it publishes a port on a personal machine.
- **Azure Event Hubs with its own SDK.** Rejected: it needs a separate Azure subscription and a second
  authentication model, for the same result as the Eventstream the workspace already provides.
- **Self-managed Kafka on a cloud VM.** Rejected: paying for and operating a broker to move five
  messages a second.
