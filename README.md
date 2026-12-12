# Real-Time IoT Sensor Data Pipeline

A streaming data pipeline for a simulated factory. Ten industrial machines send sensor readings continuously. The pipeline ingests them in near real time, validates them, detects threshold violations, aggregates readings over time windows, stores everything in the cloud, and shows live machine status on a dashboard.

DEPI Graduation Capstone, Project 4.

> **All data is simulated.** The operating ranges are engineering assumptions, partly informed by public datasets. They are not measurements from a real factory.

## Architecture

![Architecture](docs/architecture.png)

Everything runs in Microsoft Fabric except the simulator, which runs as a Python script on a laptop.

| Layer | Tool | What it does |
|---|---|---|
| Data source | Python simulator (`generator/`) | Produces readings for 10 machines, each with its own sensors, including abnormal and deliberately broken messages |
| Ingestion | Fabric Eventstream (Kafka protocol) | Receives the events through a custom endpoint source |
| Processing | PySpark Structured Streaming, in a Fabric notebook (`processing/`) | Validation, duplicate removal, alerts, 1-minute aggregates |
| Storage | Fabric Lakehouse, Delta tables (Parquet files) | Clean events, rejected events, alerts and aggregates, with full history |
| Dashboard | Power BI, on the Lakehouse SQL analytics endpoint | Live machine status, alerts and data quality |

## How it works

1. The simulator sends one JSON message per machine every 2 seconds to the Eventstream, using the Kafka protocol.
2. A Spark notebook reads the events from a custom endpoint destination of the same Eventstream.
3. Every message gets a validation result. Valid readings go to `clean_events`, broken ones to `rejected_events` with a reason.
4. Readings above a warning or critical limit create rows in `alerts` (at most one per machine, sensor, severity and minute).
5. Valid readings are aggregated per machine and minute into `agg_1min`.
6. Power BI reads the tables and refreshes automatically.

## Repository structure

```
generator/    Python simulator, tests, sensor_thresholds.csv
kafka/        Eventstream setup notes and a script that checks events can be read back
processing/   Spark notebook for Fabric
dashboard/    Power BI dashboard (in progress)
storage/      Storage notes
docs/         Architecture, event schema, data-quality rules, demo script
```

`docker-compose.yml` starts a local Kafka for development only. The PostgreSQL and Grafana services in that file are not part of the current design.

## The four tables

| Table | What it holds | Key |
|---|---|---|
| `clean_events` | Every reading that passed validation, with its sensor values and recomputed `status` | `event_id` |
| `rejected_events` | Every reading that failed, with the reason and the raw JSON | `kafka_partition`, `kafka_offset` |
| `alerts` | One row per machine, sensor, severity and minute that crossed a limit | `device_id`, `sensor`, `severity`, `alert_minute` |
| `agg_1min` | Per machine and minute: reading count, alert count, and average, minimum and maximum of each sensor | `window_start`, `device_id` |

`agg_1min` is built by a second stream that reads `clean_events` with a 2-minute watermark, so it sits a couple of minutes behind the newest reading by design.

## Demo

A three-minute screen recording of the pipeline running end to end: the notebook started from the top, the simulator sending readings, the tables growing, and an abnormal event on `M-004` detected and written to `alerts`.

[Watch the demo recording](https://drive.google.com/file/d/1w0-g_tSvHN6WtikyJXMdhkfb5n2qjAc9/view?usp=sharing)

## Quick start

1. **Fabric:** create an Eventstream with a custom endpoint **source** and a custom endpoint **destination** (see [kafka/README.md](kafka/README.md)), and a Lakehouse.
2. **Simulator:** put the source connection details in your `.env` file, then:
   ```
   cd generator
   pip install -r requirements-fabric.txt
   python simulator.py --mode fabric
   ```
3. **Spark notebook:** follow [processing/README.md](processing/README.md).
4. **Dashboard:** connect Power BI to the Lakehouse SQL analytics endpoint.

Never commit `.env` or `fabric_kafka.json`: they contain connection strings, which are passwords.

## Documentation

| Document | Content |
|---|---|
| [docs/event_schema.md](docs/event_schema.md) | Fields, units, machines and sensors, deliberately broken messages |
| [docs/data_quality.md](docs/data_quality.md) | Validation rules, rejection reasons, how they are tested |
| [generator/README.md](generator/README.md) | Simulator options and failure scenarios |
| [processing/README.md](processing/README.md) | Notebook, tables and how to run it |

## Status

| Component | Status |
|---|---|
| Simulator | Done, unit tests pass |
| Eventstream ingestion | Done |
| Spark processing | Done, self-test passes, verified on Fabric |
| Storage (Lakehouse) | Done |
| Dashboard (Power BI) | In progress |
| Data-quality rules | Done |
| Demo of abnormal-event detection | Done, recorded (see [Demo](#demo)) |

## Known limitations

- The Fabric trial capacity is time-limited, and notebooks stop working when it ends. Keep the code in this repository.
- Events arrive only while the simulator is running.
- Threshold values are assumptions for the simulation.
- `n_alerts` in `agg_1min` is counted per batch, so a fault that lasts across several batches is counted again.

## Team

| Member | Responsibility | Name |
|---|---|---|
| 1 | Data source and simulator | |
| 2 | Ingestion (Eventstream) | |
| 3 | Spark processing | |
| 4 | Storage | |
| 5 | Dashboard | |
| 6 | Integration and testing | |

## References

- AI4I 2020 Predictive Maintenance Dataset (UCI Machine Learning Repository)
- Condition Monitoring of Hydraulic Systems (UCI Machine Learning Repository)
- MetroPT-3 Dataset (UCI Machine Learning Repository)
