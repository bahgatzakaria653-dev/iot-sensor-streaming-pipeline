# SmartSense: Real-Time IoT Sensor Data Pipeline

A streaming data pipeline that ingests simulated IoT sensor events from factory machines, processes them in near real time, detects abnormal readings, stores historical data, and exposes live operational metrics on a dashboard.

> **Status:** project setup (week 1 of a 4-week plan). See [`docs/`](docs/) for the full implementation plan.

## Problem

A manufacturing company receives continuous sensor readings from its machines. It needs to detect abnormal readings and monitor machine conditions as they happen, without waiting for an overnight batch process.

## Architecture

```
┌────────────────┐   ┌─────────┐   ┌──────────────────────────┐   ┌──────────────────────┐   ┌─────────┐
│ Event          │   │         │   │ Spark Structured         │   │ PostgreSQL           │   │         │
│ Generator      │──▶│  Kafka  │──▶│ Streaming                │──▶│  - raw / clean       │──▶│ Grafana │
│ (Python)       │   │         │   │  - validation            │   │  - rejected          │   │         │
└────────────────┘   └─────────┘   │  - threshold detection   │   │  - alerts            │   └─────────┘
                                   │  - windowed aggregation  │   │  - aggregates        │
                                   └──────────────────────────┘   │ Parquet archive      │
                                                                  └──────────────────────┘
```

An architecture diagram will be added to [`docs/`](docs/) during week 4.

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
├── docs/          # Project plan, architecture diagram, notes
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

- [ ] Week 1: environment setup, event generator, Kafka producer
- [ ] Week 2: streaming processing (validation, threshold detection, windowed aggregation)
- [ ] Week 3: storage layer, data-quality rules, live dashboard
- [ ] Week 4: architecture diagram, abnormal-event demo, documentation
- [ ] Optional: compare current machine behavior against historical performance

## Team

Graduation project team of six. Add member names here.
