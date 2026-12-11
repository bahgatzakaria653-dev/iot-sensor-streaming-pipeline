# Data quality rules

Every message that reaches the stream-processing notebook gets a `reason`. A message with no reason is valid and goes to `clean_events`. A message with a reason goes to `rejected_events` together with the raw text and the Kafka position, so nothing disappears silently.

The code is in `processing/IoT_Spark_Processing.ipynb` (`parse_and_validate`).

## Rules

The rules are checked in this order. The first one that fails decides the reason.

| # | Reason | Check | Simulator case that triggers it |
|---|---|---|---|
| 1 | `parse_error` | The message is not valid JSON | `malformed_json` |
| 2 | `missing_field` | `event_id`, `device_id` or `timestamp` is missing | none (covered by the self-test) |
| 3 | `bad_timestamp` | The timestamp cannot be read (expected `2026-12-06T04:00:00.000Z`) | `bad_timestamp` |
| 4 | `unknown_device` | `device_id` is not in `sensor_thresholds.csv` | `unknown_device_id` |
| 5 | `null_sensor` | A sensor that the machine has is `null` or missing | `null_active_sensor` |
| 6 | `bad_type` | A sensor value is not a number | `wrong_data_type` |
| 7 | `out_of_range` | A value is outside the physically possible range of the sensor | `impossible_value` |
| 8 | `bad_status` | `status` is not `RUNNING`, `WARNING` or `FAULT` | none (covered by the self-test) |
| 9 | `late_event` | The message reached Kafka more than 120 seconds after the event time | `late_event` |

A sensor that the machine does not have is `null` in every message. This is normal and is not an error: the list of sensors per machine comes from `sensor_thresholds.csv`.

## Duplicates

The simulator sometimes sends the same message twice. `clean_events` is written with a `MERGE` on `event_id`, so the second copy is dropped. Duplicates are not recorded in `rejected_events`.

## Dangerous reading or broken data?

These are different cases and are handled differently:

| Case | Example | Result |
|---|---|---|
| Valid reading above a warning or critical limit | temperature 97 | stored in `clean_events` and raises an alert |
| Reading outside the physical range | temperature 900 | rejected as `out_of_range` |

## Status

`status` in `clean_events` is recomputed from the thresholds: `FAULT` if any sensor passes a critical limit, `WARNING` if any passes a warning limit, otherwise `RUNNING`. The value in the message is not trusted.

## Alerts

Each sensor that passes a warning or critical limit creates one row in `alerts`. To avoid flooding the table, only the first reading of each machine, sensor, severity and minute is kept.

## How the rules are tested

The notebook has a self-test that runs without Kafka. It checks 13 messages: a normal one, a warning, a critical reading, a reading with a stale `status`, and one example for each rejection reason, plus a duplicate and a late event. It also checks the recomputed status and that the alert cooldown keeps one row. The notebook stops with a clear message if any result differs from the expected one.

## Results of a run on Fabric

| Reason | Count |
|---|---|
| `bad_type` | 13 |
| `null_sensor` | 10 |
| `unknown_device` | 9 |
| `out_of_range` | 9 |
| `bad_timestamp` | 7 |
| `late_event` | 6 |
| `parse_error` | 5 |

`clean_events` held 3183 valid readings at the time. This is one run with the simulator's default settings, so the numbers vary from run to run.

## Limits

- The threshold values are assumptions for the simulation, partly informed by public datasets.
- `late_event` compares with the time the message reached Kafka, not with the time of processing.
