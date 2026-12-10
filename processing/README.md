# IoT Sensor Stream Processing

This module implements the IoT data processing pipeline using PySpark on Microsoft Fabric.

It consumes sensor events through the Kafka-compatible endpoint of Microsoft Fabric Eventstream, validates incoming messages, detects abnormal readings, and stores the results in Delta tables in the Fabric Lakehouse.

## Architecture

```text
IoT Simulator
     |
     v
Microsoft Fabric Eventstream
     |
     v
Kafka-compatible endpoint
     |
     v
PySpark Structured Streaming
     |
     +----> JSON Parsing & Validation
     |
     +----> Rejected Events
     |
     +----> Clean Events
     |
     +----> Alerts
     |
     +----> 1-Minute Aggregations
     |
     v
Microsoft Fabric Lakehouse (Delta Tables)
```

## Requirements

- Microsoft Fabric workspace with an attached Lakehouse.
- Fabric notebook with PySpark support.
- Kafka-compatible Eventstream endpoint.
- `sensor_thresholds.csv`.
- A private `fabric_kafka.json` configuration file.

## Configuration

Upload the following files to the Lakehouse `Files/` directory:

- `sensor_thresholds.csv`
- `fabric_kafka.json`

The Kafka configuration file must contain:

- `bootstrap_servers`
- `topic`
- `connection_string`
- `consumer_group`

**Security:** Keep `fabric_kafka.json` out of GitHub. Never commit connection strings, SAS keys, passwords, or other credentials.

## Running the Notebook

1. Open `IoT_Spark_Processing_v2.ipynb` in Microsoft Fabric.
2. Attach the `IoT_Lakehouse` Lakehouse.
3. Confirm that the required configuration files exist under `Files/`.
4. Run the notebook cells in order.
5. Run the self-test section to verify the validation and alert rules.
6. Run the optional single-batch test if Kafka connectivity needs to be checked.
7. Start the Structured Streaming query.
8. Monitor the query and inspect the output tables.
9. Stop the query when processing is complete or when continuous ingestion is not needed.

The streaming query uses a checkpoint directory to track Kafka processing progress. Do not delete or reuse an existing checkpoint after changing the processing logic without reviewing the implications.

## Output Tables

| Table | Description |
|---|---|
| `clean_events` | Validated sensor events |
| `rejected_events` | Invalid events and their rejection reasons |
| `alerts` | Warning and critical sensor alerts |
| `agg_1min` | One-minute sensor statistics per device |

## Implemented Features

- Kafka-based event ingestion.
- Explicit JSON schema parsing.
- Required-field, timestamp, device, sensor-type, and physical-range validation.
- Rejected-event quarantine.
- Event deduplication using Delta MERGE.
- Rule-based warning and critical alerts.
- One-minute event-time aggregations.
- Self-tests covering ten validation scenarios.

## Current Scope

The notebook currently writes to Microsoft Fabric Lakehouse Delta tables.

PostgreSQL integration and dedicated historical Raw/Processed Parquet sinks are not implemented in this notebook and remain pending project integration.
