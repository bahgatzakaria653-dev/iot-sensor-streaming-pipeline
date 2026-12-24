<p align="center">
  <img src="docs/brand/banner.png" alt="MachinePulse: real-time IoT monitoring for 10 factory machines" width="100%">
</p>

<p align="center">
  <a href="https://github.com/bahgatzakaria653-dev/iot-sensor-streaming-pipeline/actions/workflows/tests.yml"><img src="https://github.com/bahgatzakaria653-dev/iot-sensor-streaming-pipeline/actions/workflows/tests.yml/badge.svg" alt="tests"></a>
  <img src="https://img.shields.io/badge/Python-3-1E1B33?logo=python&amp;logoColor=FFD43B" alt="Python 3">
  <img src="https://img.shields.io/badge/Microsoft-Fabric-1E1B33?logo=microsoft&amp;logoColor=29B5E8" alt="Microsoft Fabric">
  <img src="https://img.shields.io/badge/Apache-Kafka-1E1B33?logo=apachekafka&amp;logoColor=white" alt="Apache Kafka">
  <img src="https://img.shields.io/badge/PySpark-1E1B33?logo=apachespark&amp;logoColor=E25A1C" alt="PySpark">
  <img src="https://img.shields.io/badge/Delta%20Lake-1E1B33" alt="Delta Lake">
  <img src="https://img.shields.io/badge/Power%20BI-1E1B33" alt="Power BI">
</p>

<p align="center">
  <b><a href="#screenshots">Screenshots</a></b> ·
  <b><a href="#architecture">Architecture</a></b> ·
  <b><a href="#how-it-works">How it works</a></b> ·
  <b><a href="#validation">Validation</a></b> ·
  <b><a href="#the-four-tables">The four tables</a></b> ·
  <b><a href="#quick-start">Quick start</a></b> ·
  <b><a href="#demo">Demo</a></b> ·
  <b><a href="#documentation">Documentation</a></b>
</p>

# MachinePulse: Real-Time IoT Monitoring System

A streaming data pipeline for a simulated factory. Ten industrial machines send sensor readings continuously. The pipeline ingests them in near real time, validates them, detects threshold violations, aggregates readings over time windows, stores everything in the cloud, and shows live machine status on a dashboard.

DEPI Graduation Capstone, Project 4.

> **All data is simulated.** The operating ranges are engineering assumptions, partly informed by public datasets. They are not measurements from a real factory.

<p align="center">
  <img src="docs/brand/pipeline.png" alt="The pipeline in one line: Python simulator, Fabric Eventstream, PySpark notebook, Lakehouse, Power BI" width="100%">
</p>

<p align="center">
  10 machines · 8 sensors · 1 message per machine every 2 s · 4 Delta tables · 9 validation rules · 4 dashboard pages
</p>

## Screenshots

The Fleet Overview page of the Power BI report, refreshed on 12 Dec 2026:

![Fleet Overview page of the Power BI dashboard](dashboard/Fleet%20Overview.png)

| Home | Sensor Analytics | Machine Detail |
|---|---|---|
| ![Home page](dashboard/Home.png) | ![Sensor Analytics page](dashboard/Sensor%20Analytics.png) | ![Machine Detail page](dashboard/Machine%20Detail.png) |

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

The whole pipeline on one page: [Infographic.png](Infographic.png).

## How it works

1. The simulator sends one JSON message per machine every 2 seconds to the Eventstream, using the Kafka protocol.
2. A Spark notebook reads the events from a custom endpoint destination of the same Eventstream.
3. Every message gets a validation result. Valid readings go to `clean_events`, broken ones to `rejected_events` with a reason.
4. Readings above a warning or critical limit create rows in `alerts` (at most one per machine, sensor, severity and minute).
5. Valid readings are aggregated per machine and minute into `agg_1min`.
6. Power BI reads the tables and refreshes automatically on the Fleet Overview page.

The event format, the field types and the nine rejection reasons are specified in
[docs/contract.md](docs/contract.md).

## Validation

Every message is parsed and checked before anything is written. The rules run in this order, and the first one that fails decides the reason:

| # | `reason` | What it catches |
|---|---|---|
| 1 | `parse_error` | text that is not JSON |
| 2 | `missing_field` | no `event_id`, `device_id` or `timestamp` |
| 3 | `bad_timestamp` | a time that does not parse |
| 4 | `unknown_device` | a device that is not in `sensor_thresholds.csv` |
| 5 | `null_sensor` | an installed sensor missing from the message |
| 6 | `bad_type` | a value that is not a number |
| 7 | `out_of_range` | a value outside the sensor's physical range |
| 8 | `bad_status` | a `status` that is not `RUNNING`, `WARNING` or `FAULT` |
| 9 | `late_event` | a reading that reached Kafka more than 120 seconds late |

A rejected message is not thrown away. `rejected_events` keeps the reason, the Kafka partition and offset, and the message exactly as it arrived in `raw_json`, so it can be read, fixed and replayed. The full contract, including why the rules run in this order, is in [docs/contract.md](docs/contract.md).

## Tech stack

| Component | Version or file | Where it is used |
|---|---|---|
| Python 3 | `generator/requirements.txt` | The simulator |
| `confluent-kafka` | `generator/requirements-fabric.txt` | Sending to the Fabric Eventstream (`--mode fabric`) |
| `kafka-python` | `generator/requirements.txt` | Sending to a local Kafka (`--mode kafka`) |
| `python-dotenv` | `generator/requirements-fabric.txt` | Reading the `FABRIC_*` variables from `.env` |
| PySpark Structured Streaming | The Fabric notebook runtime | `processing/IoT_Spark_Processing.ipynb` |
| Delta Lake | Written through the notebook | The four Lakehouse tables |
| Microsoft Fabric | Eventstream + Lakehouse + notebook | The whole pipeline except the simulator |
| Power BI Desktop | `dashboard/IoT Project.pbix` | The dashboard |
| PostgreSQL 16 | `docker-compose.yml`, `storage/init/01_tables.sql` | The archive copy, local only |
| Docker Compose | `docker-compose.yml` | Local Kafka, Postgres and Grafana for development |
| `pandas`, `pyarrow`, `psycopg` | Installed by hand, see `storage/README.md` | `storage/archive_to_parquet.py` |

## Repository structure

```
generator/    Python simulator, tests, sensor_thresholds.csv
kafka/        Eventstream setup notes and a script that checks events can be read back
processing/   Spark notebook for Fabric
dashboard/    Power BI report and page screenshots
storage/      PostgreSQL schema, Parquet archive script, notes
docs/         Contract, architecture, event schema, data-quality rules, storage design, ADRs
```

`docker-compose.yml` starts a local Kafka, PostgreSQL and Grafana for development only. The pipeline does
not use them: the bus is the Fabric Eventstream, the store is the Lakehouse, and the dashboard is Power BI.

## The four tables

| Table | What it holds | Key |
|---|---|---|
| `clean_events` | Every reading that passed validation, with its sensor values and recomputed `status` | `event_id` |
| `rejected_events` | Every reading that failed, with the reason and the raw JSON | `kafka_partition`, `kafka_offset` |
| `alerts` | One row per machine, sensor, severity and minute that crossed a limit | `device_id`, `sensor`, `severity`, `alert_minute` |
| `agg_1min` | Per machine and minute: reading count, alert count, and average, minimum and maximum of each sensor | `window_start`, `device_id` |

`agg_1min` is built by a second stream that reads `clean_events` with a 2-minute watermark, so it sits a couple of minutes behind the newest reading by design.

## Why the design holds up

| | |
|---|---|
| **Nothing broken gets in** | Nine rules run before a row is written. A message that fails keeps its reason and its raw JSON in `rejected_events`, so it can be read, fixed and replayed. See [docs/contract.md](docs/contract.md). |
| **Nothing is counted twice** | A repeated `event_id` is dropped by the `MERGE`, and delivery is at-least-once made safe on natural keys. See [docs/adr/0003](docs/adr/0003-delivery-guarantees.md). |
| **Late data has a rule** | A reading that reaches Kafka more than 120 seconds after its event time is rejected, and each 1-minute aggregate is written once, after its window closes. See [docs/adr/0004](docs/adr/0004-late-data-and-120s-watermark.md). |
| **One table per question** | Clean readings, rejected readings, alerts and aggregates are separate tables, so the dashboard reads clean rows only. |

## Quick start

You need a Fabric workspace with a capacity or trial, and Python on the machine that runs the simulator.

1. **Fabric, ingestion:** create an Eventstream with a custom endpoint **source** and a custom endpoint **destination** (see [kafka/README.md](kafka/README.md)).
2. **Fabric, storage:** create a Lakehouse in the same workspace, then upload `generator/sensor_thresholds.csv` and your `fabric_kafka.json` to its `Files/`.
3. **Simulator:** copy `.env.example` to `.env`, fill in the three `FABRIC_*` values from the Eventstream source's Kafka tab, then:
   ```
   cd generator
   pip install -r requirements-fabric.txt
   python simulator.py --mode fabric
   ```
4. **Notebook:** attach the Lakehouse, open `processing/IoT_Spark_Processing.ipynb`, run the self-test, then the one-batch cell, then the two stream cells. Follow [processing/README.md](processing/README.md).
5. **Dashboard:** open `dashboard/IoT Project.pbix` in Power BI Desktop, point the Lakehouse connection at your workspace, and refresh. See [dashboard/README.md](dashboard/README.md).

Never commit `.env` or `fabric_kafka.json`: they contain connection strings, which are passwords.

## Demo

A three-minute screen recording of the pipeline running end to end: the notebook started from the top, the simulator sending readings, the tables growing, and an abnormal event on `M-004` detected and written to `alerts`.

[Watch the demo recording](https://drive.google.com/file/d/1w0-g_tSvHN6WtikyJXMdhkfb5n2qjAc9/view?usp=sharing)

## Documentation

| Document | Content |
|---|---|
| [docs/contract.md](docs/contract.md) | The data contract: fields, types, guarantees, the nine rejection reasons and their order |
| [docs/event_schema.md](docs/event_schema.md) | Fields, units, machines and sensors, deliberately broken messages |
| [docs/data_quality.md](docs/data_quality.md) | Validation rules, rejection reasons, how they are tested |
| [docs/storage_design.md](docs/storage_design.md) | The live Delta path, the Postgres archive and the Parquet archive |
| [docs/faults.md](docs/faults.md) | Every fault the simulator can produce, how to trigger it, and where it lands |
| [docs/demo-run-sheet.md](docs/demo-run-sheet.md) | The timed run sheet for the live demo |
| [docs/adr/](docs/adr/) | Six architecture decisions, with their consequences and alternatives |
| [generator/README.md](generator/README.md) | Simulator options and failure scenarios |
| [processing/README.md](processing/README.md) | Notebook, tables and how to run it |
| [dashboard/README.md](dashboard/README.md) | The Power BI report, its pages and how to open it |
| [kafka/README.md](kafka/README.md) | Eventstream setup and the read-back check |
| [storage/README.md](storage/README.md) | Postgres schema, loading CSVs, the Parquet archive |

## Status

| Component | Status |
|---|---|
| Simulator | Done, unit tests pass |
| Eventstream ingestion | Done |
| Spark processing | Done, self-test passes, verified on Fabric |
| Storage (Lakehouse) | Done |
| Dashboard (Power BI) | Done, four pages, screenshots in `dashboard/` |
| Data-quality rules | Done |
| Demo of abnormal-event detection | Done, recorded (see [Demo](#demo)) |
| Postgres and Parquet archive | Done as a manual snapshot, see [docs/storage_design.md](docs/storage_design.md) |

## Known limitations

- The Fabric trial capacity is time-limited, and notebooks stop working when it ends. Keep the code in this repository.
- Events arrive only while the simulator is running.
- Threshold values are assumptions for the simulation.
- `n_alerts` in `agg_1min` is counted per batch, so a fault that lasts across several batches is counted again.
- Delivery is at-least-once, made safe by `MERGE` on natural keys. The pipeline does not claim exactly-once processing or crash safety; see [docs/adr/0003](docs/adr/0003-delivery-guarantees.md).
- The Postgres copy of the tables is a manual snapshot, not a live replica; see [docs/storage_design.md](docs/storage_design.md).

## References

- AI4I 2020 Predictive Maintenance Dataset (UCI Machine Learning Repository)
- Condition Monitoring of Hydraulic Systems (UCI Machine Learning Repository)
- MetroPT-3 Dataset (UCI Machine Learning Repository)

<p align="center"><sub>MachinePulse · DEPI graduation capstone, Project 4 · Microsoft Fabric, Eventstream, PySpark, Delta Lake, Power BI</sub></p>
