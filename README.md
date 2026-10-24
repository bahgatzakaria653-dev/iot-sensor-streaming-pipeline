# SmartSense: Real-Time IoT Sensor Data Pipeline

A streaming data pipeline that ingests simulated IoT sensor events from factory machines, processes them in near real time, detects abnormal readings, stores historical data, and exposes live operational metrics on a dashboard.

## Problem

A manufacturing company receives continuous sensor readings from its machines. It needs to detect abnormal readings and monitor machine conditions as they happen, without waiting for an overnight batch process.

## Architecture

![Architecture diagram](docs/architecture.png)

Sensor events flow from the Python generator into Kafka, are validated and analysed by Spark Structured Streaming (threshold detection and time-window aggregation), stored in PostgreSQL with a Parquet archive for history, and displayed live in Grafana.

## Event schema

| Field | Description |
|---|---|
| `device_id` | Unique machine / sensor identifier |
| `timestamp` | Event time (ISO 8601) |
| `temperature` | Temperature reading |
| `pressure` | Pressure reading |
| `vibration` | Vibration reading |
| `status` | Machine status (`RUNNING`, `IDLE`, `WARNING`, `FAULT`, `STOPPED`) |

## Tech stack

| Layer | Technology |
|---|---|
| Event generator | Python |
| Ingestion | Apache Kafka |
| Processing | PySpark Structured Streaming |
| Storage | PostgreSQL + Parquet archive |
| Dashboard | Grafana |
| Environment | Docker / docker-compose |
| Collaboration | Git, GitHub |

## Repository structure

```
.
├── generator/     # IoT event simulator (producer to Kafka)
├── processing/    # PySpark streaming jobs (validation, thresholds, windows)
├── storage/       # Database schema and historical data queries
├── dashboard/     # Grafana provisioning and dashboard definitions
├── docs/          # Architecture diagram and documentation
├── docker-compose.yml
└── .env.example
```

## Getting started

Prerequisites: Docker, Python 3.10+, Git.

```bash
git clone https://github.com/bahgatzakaria653-dev/iot-sensor-streaming-pipeline.git
cd iot-sensor-streaming-pipeline

cp .env.example .env
docker compose up -d
```

This starts Kafka (port 9092), PostgreSQL (port 5432), and Grafana (port 3000).

Run instructions for the generator, the streaming jobs, and the dashboard will be added to this README as each component is built.

## Data-quality rules

Invalid records (missing fields, wrong types, impossible values, unknown status, duplicates) are routed to a separate `rejected` table with a rejection reason. Valid records with unusually high or low readings are kept and raise an alert. The full rule list will be documented here once implemented.

## Roadmap

- [x] Project structure and local environment (Docker Compose)
- [ ] Event generator and Kafka producer
- [ ] Streaming processing: validation, threshold detection, windowed aggregation
- [ ] Storage layer and data-quality rules
- [ ] Live dashboard
- [ ] Abnormal-event demo and documentation
- [ ] Optional: compare current machine behavior against historical performance
