# Event Schema

> **Status: in use.** This document describes what the simulator sends and how the stream-processing
> notebook (`processing/IoT_Spark_Processing.ipynb`) reads it. The full agreement between the two, with
> the validation rules and what a rejected message keeps, is [contract.md](contract.md); this page is the
> field reference.

## 1. Where events are sent

The bus is a **Microsoft Fabric Eventstream**, used through its Kafka endpoint. The simulator writes to
the Eventstream's custom endpoint **source**, and the notebook reads from its custom endpoint
**destination** named `spark_reader`.

| Setting | Value |
|---|---|
| Bus | Fabric Eventstream, Kafka protocol |
| Producer | `python simulator.py --mode fabric`, with `confluent-kafka` |
| Broker, topic | the Eventstream source's **Kafka** tab, **SAS Key Authentication**: bootstrap server, topic name, connection string |
| Producer credentials | `FABRIC_BOOTSTRAP_SERVERS`, `FABRIC_TOPIC`, `FABRIC_CONNECTION_STRING` in `.env`; the producer connects with `SASL_SSL` + `PLAIN`, username `$ConnectionString`, password = the connection string |
| Consumer | the Eventstream destination `spark_reader`, read by the notebook with `spark.readStream.format("kafka")` |
| Consumer credentials | `Files/fabric_kafka.json` in the Lakehouse: `bootstrap_servers`, `topic`, `connection_string`, `consumer_group` |
| Message key | `device_id` |
| Message value | JSON, one reading per message, UTF-8 |

Neither the connection string nor `fabric_kafka.json` belongs in the repository; both are passwords.
`fabric_kafka.json` is in `.gitignore`.

**Local development path.** A Kafka in Docker is kept for working without Fabric: `docker-compose.yml`
starts `apache/kafka:3.8.0` on `localhost:9092`, `kafka/README.md` shows how to create the topic
`iot.raw` with 3 partitions, and `python simulator.py --mode kafka` writes to it. That path is for
development only. It is not what the notebook reads, and it is not reachable from Fabric.

## 2. One reading

```json
{"event_id": "5d0b2c67-6564-4547-aa89-32dbd0c2ab8f", "device_id": "M-001",
 "machine_type": "CNC Milling Machine", "timestamp": "2026-11-30T20:22:46.017Z",
 "temperature": 72.58, "vibration": 1.65, "pressure": null, "rpm": 1482,
 "current": null, "voltage": null, "flow_rate": null, "torque": 41.2, "status": "RUNNING"}
```

| Field | Type | Meaning | Unit |
|---|---|---|---|
| `event_id` | string (UUID) | Unique ID of the reading, used to detect duplicates | - |
| `device_id` | string | Machine ID, `M-001` to `M-010` | - |
| `machine_type` | string | Machine name. Descriptive only; the notebook never checks it | - |
| `timestamp` | string | Reading time, UTC, ISO-8601 with milliseconds and a trailing `Z` | - |
| `temperature` | number | Temperature | C |
| `vibration` | number | Vibration | mm/s |
| `pressure` | number | Pressure | bar |
| `rpm` | integer | Rotation speed | RPM |
| `current` | number | Electric current | A |
| `voltage` | number | Voltage | V |
| `flow_rate` | number | Flow rate | L/min |
| `torque` | number | Torque | Nm |
| `status` | string | `RUNNING`, `WARNING` or `FAULT` | - |

## 3. Sensors per machine

Every message contains all fields. A sensor that the machine does not have is `null`.

| Machine | Type | Sensors |
|---|---|---|
| M-001 | CNC Milling Machine | temperature (C), vibration (mm/s), rpm (RPM), torque (Nm) |
| M-002 | Centrifugal Water Pump | pressure (bar), flow_rate (L/min), temperature (C), vibration (mm/s) |
| M-003 | Rotary Screw Air Compressor | pressure (bar), temperature (C), current (A), vibration (mm/s) |
| M-004 | 3-Phase Induction Motor | current (A), voltage (V), temperature (C), vibration (mm/s), rpm (RPM) |
| M-005 | Industrial Steam Boiler | temperature (C), pressure (bar), flow_rate (L/min) |
| M-006 | Hydraulic Press Machine | pressure (bar), temperature (C), vibration (mm/s), current (A) |
| M-007 | Industrial Cooling Chiller | temperature (C), pressure (bar), flow_rate (L/min), current (A) |
| M-008 | Heavy-Duty Conveyor Belt | rpm (RPM), current (A), vibration (mm/s), temperature (C) |
| M-009 | Industrial Exhaust Fan / Blower | vibration (mm/s), rpm (RPM), current (A), temperature (C) |
| M-010 | Automated Packaging Unit | temperature (C), pressure (bar), rpm (RPM), voltage (V) |

**Meaning of `null`:**
- A sensor that is **not installed** on the machine is `null`. This is normal.
- A sensor that **is installed** but arrives as `null` or as text is a **broken reading**.

So the processing job must know which sensors each machine has. Use `generator/sensor_thresholds.csv` for that.

## 4. Thresholds

`generator/sensor_thresholds.csv` lists, for each machine and sensor: the normal range, warning limits, critical limits, the unit, and the physically possible range (a value outside it is broken data, not a dangerous reading). It is generated from the simulator code with `python simulator.py --export-config` (run inside `generator/`), so do not edit it by hand. It has 40 rows: one per machine and sensor, four on most machines, five on M-004 and three on M-005.

The numbers are assumptions made for simulation. Some are informed by public datasets and some are estimates. They are not measurements from a real factory.

## 5. Status

The simulator sets `status` to the worst state among the machine's sensors: `FAULT` if any sensor passes its critical limit, `WARNING` if any passes its warning limit, otherwise `RUNNING`.

The processing notebook does **not** trust this field. It recomputes the status from the thresholds, and only checks that the message carries one of the three allowed words (otherwise the message is rejected as `bad_status`).

## 6. Deliberately broken messages

The simulator sometimes sends bad data on purpose, to prove that validation works downstream. The processing notebook puts every rejected message in `rejected_events` with a reason. The rules and their order are in [data_quality.md](data_quality.md).

| Simulator case | What is sent | Result in the notebook |
|---|---|---|
| `malformed_json` | Text that is not valid JSON | rejected: `parse_error` |
| `bad_timestamp` | `timestamp` is `"not-a-time"` | rejected: `bad_timestamp` |
| `late_event` | `timestamp` is 5 minutes in the past | rejected: `late_event` |
| `null_active_sensor` | An installed sensor is `null` | rejected: `null_sensor` |
| `wrong_data_type` | A sensor value is text instead of a number | rejected: `bad_type` |
| `impossible_value` | A sensor value of `9999.9` | rejected: `out_of_range` |
| `unknown_device_id` | `device_id` is `M-999` | rejected: `unknown_device` |
| duplicate | The exact same message is sent twice (same `event_id`) | the second copy is dropped and not recorded |

The notebook also has the rules `missing_field` and `bad_status`. The simulator never produces them, and the notebook's self-test covers them.

Each of these cases is one of seven choices made at random when the simulator decides to send a broken record, so a run shows a mix of them rather than all seven in a fixed order.

## 7. Decisions

**Decided**
- **Wide format:** one column per sensor, `null` for a sensor the machine does not have. The notebook is built on it.
- **Maximum lateness:** a message that reaches Kafka more than 120 seconds after its event time is rejected as `late_event`.
- **Sensors per machine differ on purpose.** The project description asks for temperature, pressure and vibration, but a machine carries the sensors a machine of its type really has. Seven machines are missing at least one of the three: pressure is missing on M-001, M-004, M-008 and M-009, and vibration is missing on M-005, M-007 and M-010. That is documented as intentional in `generator/README.md`, and the notebook reads the sensor list from `sensor_thresholds.csv` instead of assuming all eight sensors exist.
- **Status values are fixed at three.** `STATUSES` in the notebook holds `RUNNING`, `WARNING`, `FAULT`, and anything else is `bad_status`. Adding `IDLE` or `MAINTENANCE` means changing `STATUSES` in the notebook and the simulator together.

**Still open**
1. **The Eventstream's partition count and retention are not written down anywhere.** The local topic has 3 partitions; the Eventstream's own settings live in the workspace, and nobody recorded them. This matters if the simulator is restarted and the reader has to replay.
2. **Whether the Eventstream keeps the deliberately broken messages intact** (invalid JSON, wrong types) is
   still listed as unconfirmed in `kafka/README.md`, but `data_quality.md` records a run on Fabric that
   counted 5 `parse_error` and 13 `bad_type` rejections, so the broken messages do reach the notebook. The
   line in `kafka/README.md` is out of date, not the behaviour.
