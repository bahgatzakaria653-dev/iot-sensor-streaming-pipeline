# IoT Simulator

A Python simulator for a small factory of **10 industrial machines**. Each machine has its own set of sensors, and every 2 seconds the simulator produces one reading per machine. It can print readings to the screen or send them to Apache Kafka (topic `iot.raw`).

> **All data is simulated.** The operating ranges are engineering assumptions, partly informed by public datasets. They are not measurements from a real factory.

## Machines

| ID | Machine | Sensors |
|---|---|---|
| M-001 | CNC Milling Machine | temperature, vibration, rpm, torque |
| M-002 | Centrifugal Water Pump | pressure, flow_rate, temperature, vibration |
| M-003 | Rotary Screw Air Compressor | pressure, temperature, current, vibration |
| M-004 | 3-Phase Induction Motor | current, voltage, temperature, vibration, rpm |
| M-005 | Industrial Steam Boiler | temperature, pressure, flow_rate |
| M-006 | Hydraulic Press Machine | pressure, temperature, vibration, current |
| M-007 | Industrial Cooling Chiller | temperature, pressure, flow_rate, current |
| M-008 | Heavy-Duty Conveyor Belt | rpm, current, vibration, temperature |
| M-009 | Industrial Exhaust Fan / Blower | vibration, rpm, current, temperature |
| M-010 | Automated Packaging Unit | temperature, pressure, rpm, voltage |

A sensor that does not exist on a machine is sent as `null`. That is normal, not an error.

## Quick start

```
pip install -r requirements.txt
python simulator.py
```

The requirements are only needed for Kafka mode. Stop the simulator with `Ctrl + C`; it prints a short summary when it stops.

## Options

All options are optional.

| Option | Description |
|---|---|
| `--mode console\|kafka` | Print to the screen (default) or send to Kafka |
| `--broker` | Kafka address (default `localhost:9092`) |
| `--topic` | Kafka topic (default `iot.raw`) |
| `--interval` | Seconds between rounds (default `2`) |
| `--rounds` | Stop after N rounds (default `0` = run forever) |
| `--seed` | Fixed random seed for repeatable output |
| `--demo M-001` | Make one machine heat up slowly, recover, and repeat (for demos) |
| `--trigger jam:M-004` | Start a failure scenario immediately (see below) |
| `--spike-rate` | Chance of a single-sensor spike (default `0.005`) |
| `--scenario-rate` | Chance of a failure scenario starting (default `0.0005`) |
| `--bad-rate` | Chance of a deliberately broken record (default `0.015`) |
| `--export-config` | Write `sensor_thresholds.csv` and exit |

Examples:

```
python simulator.py --demo M-001
python simulator.py --trigger pressure_drop:M-003
python simulator.py --mode kafka
python simulator.py --rounds 5 --interval 0 --seed 1
```

## Example reading

```json
{"event_id": "5d0b2c67-6564-4547-aa89-32dbd0c2ab8f", "device_id": "M-001",
 "machine_type": "CNC Milling Machine", "timestamp": "2026-11-30T20:22:46.017Z",
 "temperature": 72.58, "vibration": 1.65, "pressure": null, "rpm": 1482,
 "current": null, "voltage": null, "flow_rate": null, "torque": 41.2, "status": "RUNNING"}
```

| Field | Meaning | Unit |
|---|---|---|
| `event_id` | Unique ID (UUID), used to detect duplicates | - |
| `device_id` | Machine ID, `M-001` to `M-010` | - |
| `machine_type` | Machine name | - |
| `timestamp` | Reading time, UTC, ISO-8601 with milliseconds | - |
| `temperature` | Temperature | °C |
| `vibration` | Vibration | mm/s |
| `pressure` | Pressure | bar |
| `rpm` | Rotation speed | RPM |
| `current` | Electric current | A |
| `voltage` | Voltage | V |
| `flow_rate` | Flow rate | L/min |
| `torque` | Torque | Nm |
| `status` | `RUNNING`, `WARNING` or `FAULT` | - |

`status` is the worst state among the machine's sensors: `FAULT` if any sensor passes its critical limit, `WARNING` if any passes its warning limit, otherwise `RUNNING`.

More detail: [docs/event_schema.md](../docs/event_schema.md).

## How readings behave

- **Normal operation:** each value wobbles around the middle of its normal range and is gently pulled back to it, so readings change smoothly instead of jumping randomly.
- **Spikes:** rarely, one sensor jumps into the warning or critical zone for a single reading.
- **Failure scenarios** (rare, or started with `--trigger`):

| Scenario | What happens | Machines |
|---|---|---|
| `drift` | Temperature (and vibration, if present) climbs slowly until Warning, then Critical, then recovers | All |
| `pressure_drop` | Pressure falls below the critical limit, flow drops, current rises | M-002, M-003, M-006 |
| `jam` | RPM drops while current and torque surge | M-004, M-008 |

## Deliberately broken records

To prove that validation works downstream, the simulator sometimes sends bad data:

| Type | Description |
|---|---|
| `malformed_json` | Text that is not valid JSON |
| `bad_timestamp` | Timestamp is `"not-a-time"` |
| `late_event` | Timestamp 5 minutes in the past |
| `null_active_sensor` | A sensor that exists on the machine is `null` |
| `wrong_data_type` | A sensor value is text instead of a number |
| `impossible_value` | A sensor value of `9999.9` |
| `unknown_device_id` | Device ID `M-999` |
| duplicate | The exact same record is sent twice (same `event_id`) |

## Thresholds file

`sensor_thresholds.csv` lists, for every machine and sensor, the normal range, warning limits, critical limits, and the physically possible range. The stream-processing job should read this file so the simulator and the pipeline use the same numbers. It is generated from the code:

```
python simulator.py --export-config
```

Do not edit it by hand.

## Tests

```
python -m unittest -v
```

The tests check that threshold limits are consistent, that normal operation raises no false alarms, that each machine sends only its own sensors, that every scenario has the expected effect, and that the thresholds file is complete.

## Files

| File | Purpose |
|---|---|
| `simulator.py` | The simulator |
| `test_simulator.py` | Unit tests |
| `sensor_thresholds.csv` | Sensor limits for the whole pipeline |
| `requirements.txt` | Python dependencies (`kafka-python`) |

## Known limitations

- Kafka mode has not yet been tested against a running Kafka broker. Console mode and the unit tests have been tested.
- Threshold values are assumptions for simulation. Each one should be documented as dataset-informed or estimated.
- Timestamps are UTC. The dashboard should convert them to local time for display.
- Seven machines do not have all of temperature, pressure and vibration. This is intentional because real machines carry different sensors.
