# IoT Data Quality Rules

This document describes the data validation, rejection, alerting, and deduplication rules implemented in the PySpark processing notebook.

## 1. Expected Event Structure

Each incoming JSON event is expected to contain:

- `event_id`
- `device_id`
- `machine_type`
- `timestamp`
- `status`
- Sensor readings supported by the device.

The pipeline supports the following sensor fields:

- `temperature`
- `vibration`
- `pressure`
- `rpm`
- `current`
- `voltage`
- `flow_rate`
- `torque`

Sensor availability and acceptable physical ranges are defined in `sensor_thresholds.csv`.

## 2. Validation Rules

Incoming JSON messages are parsed using an explicit schema. Sensor values are initially read as strings so that invalid data types can be detected before conversion.

A record receives a rejection reason when it violates a validation rule.

| Rejection reason | Rule |
|---|---|
| `parse_error` | The message is invalid JSON or cannot be parsed correctly. |
| `missing_field` | `event_id`, `device_id`, or `timestamp` is missing. |
| `bad_timestamp` | The timestamp cannot be converted to a valid timestamp. |
| `unknown_device` | The device does not exist in the threshold configuration. |
| `null_sensor` | A sensor installed on the device has a missing reading. |
| `bad_type` | An installed sensor reading cannot be converted to a numeric value. |
| `out_of_range` | A sensor reading is outside its configured physical minimum or maximum. |
| `late_event` | The Kafka ingestion timestamp is more than 120 seconds after the event timestamp. |

The first matching validation rule determines the rejection reason.

## 3. Rejected Events

Invalid records are stored in the `rejected_events` Delta table.

The table includes:

- `kafka_partition`
- `kafka_offset`
- `kafka_time`
- `reason`
- `device_id`
- `raw_json`

The Kafka partition and offset are used as the MERGE key to avoid inserting the same Kafka record more than once.

## 4. Alert Rules

Valid sensor readings are compared with the configured warning and critical thresholds.

| Severity | Condition |
|---|---|
| `WARNING` | A reading exceeds a warning high limit or falls below a warning low limit. |
| `CRITICAL` | A reading exceeds a critical high limit or falls below a critical low limit. |

Critical conditions take priority over warning conditions.

A sensor without a configured threshold is not evaluated against that threshold.

Alerts are stored in the `alerts` Delta table with the event ID, device ID, event timestamp, sensor name, observed value, and severity.

## 5. Deduplication

The pipeline uses Delta Lake MERGE operations to maintain idempotent writes.

| Target table | Deduplication key |
|---|---|
| `clean_events` | `event_id` |
| `rejected_events` | `kafka_partition`, `kafka_offset` |
| `alerts` | `event_id`, `sensor` |
| `agg_1min` | `device_id`, `window_start` |

The aggregation table uses matched-row updates so that existing minute-level results can be refreshed.

The current implementation uses key-based deduplication through Delta MERGE. It does not currently implement Spark event-time watermark-based deduplication.

## 6. Aggregation Rules

Valid events are grouped into one-minute event-time windows for each device.

The `agg_1min` table contains:

- `window_start`
- `window_end`
- `device_id`
- `n_events`
- Average value for each supported sensor.
- Maximum value for each supported sensor.

A sensor that is not available on a particular device may have a NULL aggregate value.

## 7. Testing

The notebook includes a self-test with ten scenarios:

1. Normal event.
2. Warning-level reading.
3. Critical-level reading.
4. Physical range violation.
5. Invalid sensor data type.
6. Missing installed sensor reading.
7. Unknown device.
8. Missing required field.
9. Invalid timestamp.
10. Invalid JSON.

The test checks both rejection reasons and expected alert severities.

**Expected result:**

```text
Self-test passed: all 10 validation cases and the alerts are correct.
```

## 8. Data Storage

Validated events, rejected events, alerts, and minute-level aggregates are currently stored as Delta tables in Microsoft Fabric Lakehouse.

Dedicated PostgreSQL integration and separate historical Raw/Processed Parquet sinks are outside the current notebook implementation.
