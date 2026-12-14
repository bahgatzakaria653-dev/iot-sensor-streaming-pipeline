# Faults

> **Status: in use.** What the simulator can break on purpose, how to trigger each one, what it looks like
> on the wire, where it lands, and what the dashboard shows while it happens. Every trigger here is a real
> flag or constant in `generator/simulator.py`; every rejection reason is a real branch of
> `parse_and_validate` in `processing/IoT_Spark_Processing.ipynb`.

The point of this page is that nothing in the pipeline is trusted because it looked fine once. Each fault
answers a different question: does validation reject bad data, does the cooldown stop an alert flood, does
a duplicate stay a duplicate, does a machine crossing a limit reach the dashboard.

## What can be triggered on demand

| Fault | On demand? | How |
|---|---|---|
| Single-sensor spike | No, rate only | `--spike-rate`, default `0.005` |
| `drift` scenario | Yes | `--trigger drift:M-001`, or `--demo M-001` to repeat it forever |
| `pressure_drop` scenario | Yes | `--trigger pressure_drop:M-002` (also M-003, M-006) |
| `jam` scenario | Yes | `--trigger jam:M-004` (also M-008) |
| Any random scenario | No, rate only | `--scenario-rate`, default `0.0005` |
| Broken record (7 kinds) | No, rate only | `--bad-rate`, default `0.015`; `--bad-rate 0` turns it off |
| Duplicate message | No | `DUPLICATE_PROBABILITY = 0.01`, a constant, not a flag |
| Wrong status word | Never | The simulator cannot produce one; see the last section |

Rates are per machine per round, and a round is one reading from each of the 10 machines every
`--interval` seconds (default 2). So with the defaults, in one round the simulator expects 0.05 spikes,
0.15 broken records, 0.1 duplicates and 0.005 scenarios: roughly one broken record every 13 seconds, one
duplicate every 20 seconds, one spike every 40 seconds, and one unplanned scenario every 7 minutes.
Averages, not schedules. Use `--seed` when you want a rehearsal to repeat exactly.

## 1. Single-sensor spike

**Trigger.** `--spike-rate 0.05` makes spikes ten times more likely. There is no flag that spikes a named
machine or a named sensor.

**What it looks like.** A normal reading, except one field sits above its warning limit or above its
critical limit. Real output from the simulator, `--spike-rate 0.005`, machine M-004:

```json
{"event_id": "71df6904-1017-4718-953e-032a10c03c76", "device_id": "M-004",
 "machine_type": "3-Phase Induction Motor", "timestamp": "2026-12-14T03:09:19.163Z",
 "temperature": 68.38, "vibration": 1.53, "pressure": null, "rpm": 1468,
 "current": 30.86, "voltage": 394.39, "flow_rate": null, "torque": null, "status": "FAULT"}
```

`current` is 30.86 A against a critical limit of 30.0 A for M-004, so the simulator's own `status` says
`FAULT`. Note `torque` is `null`: M-004 has no torque sensor, and that is normal, not a fault.

**Where it lands.** `clean_events` (it is a valid reading), plus one row in `alerts` with
`sensor = current`, `severity = CRITICAL`. If the spike sits between the warning and critical limits it is
`WARNING` instead. `status` in `clean_events` is recomputed by the notebook, not copied.

**On the dashboard.** The total-alerts card and its critical count go up on Fleet Overview, the machine
appears with a `CRITICAL` badge in the telemetry snapshot, and the alerts-by-machine bar grows. On Machine
Details, the sensor's distance-to-limit bar is at 100% or beyond, and the reading shows in latest alerts.

**Presenter line.** "That is one reading, one sensor, and one alert row: the spike does not become a flood
because the alert is keyed to the machine, sensor, severity and minute."

## 2. Named failure scenarios

`--trigger KIND:DEVICE` starts a scenario immediately and prints `[INFO] Scenario 'jam' started on M-004`.
The scenario ramps up, holds, and recovers on its own, so it is the only fault with a visible beginning and
end. Length is `ramp x 2 + hold` rounds, which at the default 2-second interval is:

| Scenario | Allowed machines | Rounds up / hold / down | Wall clock | What it moves |
|---|---|---|---|---|
| `drift` | every machine (all ten have a temperature sensor) | 20 / 8 / 20 | about 96 s | temperature and vibration climb to 1.04x the critical limit |
| `pressure_drop` | M-002, M-003, M-006 | 3 / 8 / 3 | about 28 s | pressure falls to 0.88x the critical low limit, flow drops, current rises |
| `jam` | M-004, M-008 | 2 / 8 / 2 | about 24 s | rpm drops to 0.88x the critical low limit, current and torque surge |

`--demo M-001` is the drift scenario with a shorter ramp (12 up, 6 hold, 12 down, about 60 s) that restarts
forever on that machine, which is what you want for a looped demo. A `--trigger` for a scenario the machine
cannot have is refused with a warning that lists the ones it can.

**Where it lands.** Every reading of the scenario is valid, so it lands in `clean_events`, and it produces
`alerts` rows for each sensor and severity it crosses, at most one per minute each. `agg_1min` records the
excursion in `min_<sensor>` and `max_<sensor>` for the affected minutes, which is what the sensor trend
draws.

**On the dashboard.** Fleet Overview flips the machine to `WARNING` and then `FAULT`. Machine Details shows
the distance-to-limit bars climbing and turning amber, and its alert count splitting into critical and
warning. Sensor Analytics shows the excursion as a peak in the trend band, about two to three minutes after
it happened.

**Presenter line.** "This is the fault we rehearsed: a jam on M-004, rpm down, current and torque up, and it
recovers by itself after twelve rounds."

## 3. Broken records

`--bad-rate` decides how often the simulator damages a record, and then picks one of seven kinds at random.
You cannot choose which kind, only how often. Set `--bad-rate 0` to send nothing but valid readings.

| Kind | What is sent | Lands in `rejected_events` as |
|---|---|---|
| `malformed_json` | the text `{broken json` | `parse_error` |
| `bad_timestamp` | `"timestamp": "not-a-time"` | `bad_timestamp` |
| `late_event` | `"timestamp"` five minutes in the past | `late_event` |
| `null_active_sensor` | an installed sensor set to `null` | `null_sensor` |
| `wrong_data_type` | an installed sensor set to `"SENSOR_ERROR"` | `bad_type` |
| `impossible_value` | an installed sensor set to `9999.9` | `out_of_range` |
| `unknown_device_id` | `"device_id": "M-999"` | `unknown_device` |

Real output for four of them, from the simulator:

```
{broken json

{"event_id": "696b05d4-f63b-4b8e-89ab-8b8df8d78442", "device_id": "M-005", "machine_type": "Industrial Steam Boiler",
 "timestamp": "2026-12-14T03:09:21.666Z", "temperature": "SENSOR_ERROR", "vibration": null, "pressure": 8.46,
 "rpm": null, "current": null, "voltage": null, "flow_rate": 98.64, "torque": null, "status": "RUNNING"}

{"event_id": "bcc07caa-9088-4716-9495-1bdb869d8f2c", "device_id": "M-001", "machine_type": "CNC Milling Machine",
 "timestamp": "2026-12-14T03:09:19.110Z", "temperature": 73.79, "vibration": 1.88, "pressure": null, "rpm": 1457,
 "current": null, "voltage": null, "flow_rate": null, "torque": 9999.9, "status": "RUNNING"}

{"event_id": "e7b58177-7785-490f-99f0-1f2dd3395f36", "device_id": "M-999", "machine_type": "CNC Milling Machine",
 "timestamp": "2026-12-14T03:09:19.106Z", "temperature": 72.02, "vibration": 1.96, "pressure": null, "rpm": 1479,
 "current": null, "voltage": null, "flow_rate": null, "torque": 42.58, "status": "RUNNING"}
```

Three details are worth saying out loud during a demo. The `SENSOR_ERROR` record still carries
`"status": "RUNNING"`, because the simulator works out the status before it damages the value. The
`9999.9` record is a torque value on M-001, which really has a torque sensor, so it is broken data and not
a dangerous reading. And the `M-999` record has a plausible temperature, which is exactly the point: it is
rejected because the machine does not exist, not because the number looks odd.

**Where it lands.** `rejected_events`, with the reason, the Kafka partition and offset, the time it arrived,
the device it claimed (null when the JSON did not parse) and the raw text. Nothing reaches `clean_events`,
`alerts` or `agg_1min`.

**On the dashboard.** The rejected-events card on Fleet Overview grows, and the alert count does not. That
contrast is the whole argument: bad data is visible, counted, and did not become an alert.

**Presenter line.** "Every one of those is counted on the rejected card, with its reason and the original
text kept, so nothing disappears quietly."

## 4. Duplicate message

**Trigger.** There is no flag. `DUPLICATE_PROBABILITY = 0.01` sends the same record twice, immediately, with
the same `event_id`. To make duplicates certain for a demo, that constant has to be raised, which is a code
change, not a command.

**What it looks like.** Two identical JSON documents in a row, same `event_id`, same timestamp, same values.

**Where it lands.** `clean_events` once. The second copy is dropped by the `MERGE` on `event_id`. It is not
written to `rejected_events`, because nothing was wrong with it.

**On the dashboard.** Nothing changes, and that is the demonstration: the clean-events count is a count of
readings, not of messages.

**Presenter line.** "That message arrived twice and the table still holds one row, because the write is a
merge on the event id."

## 5. Late reading

**Trigger.** Part of the broken-record pool (`late_event`, one of the seven kinds), so only through
`--bad-rate`. A late reading is sent with a timestamp 300 seconds old.

**Where it lands.** `rejected_events` as `late_event`. The limit is `LATE_SECONDS = 120`, so 300 seconds is
well past it. Nothing reaches `clean_events`, which also means nothing reaches `agg_1min`.

**On the dashboard.** Rejected-events card only. If you are on Sensor Analytics, the reading is missing from
the trend, by design.

**Presenter line.** "Five minutes late is rejected rather than guessed into a window that has already been
written."

## 6. Missing sensor

**Trigger.** Also part of the broken-record pool (`null_active_sensor`): the simulator sets one sensor the
machine really has to `null`.

**Where it lands.** `rejected_events` as `null_sensor`. The distinction that matters: `null` on a sensor the
machine does not have is normal and passes, `null` on a sensor it does have is a broken reading.

**On the dashboard.** Rejected-events card only.

**Presenter line.** "A null on a sensor the machine does not have is fine, and the same null on a sensor it
does have is rejected, because the thresholds file says which sensors each machine carries."

## 7. Wrong status

**Trigger.** None. The simulator cannot send a status outside `RUNNING`, `WARNING`, `FAULT`: it computes the
word from the thresholds with `evaluate_sensor_state`, so it is always one of the three. `bad_status` exists
in the notebook for a producer that is not this simulator.

The related case, a stale status, is also impossible to deliver as a valid reading: the simulator computes
`status` before it damages a value, so any record whose status no longer matches its values is also a record
that gets rejected for the damaged value. The notebook's self-test covers the stale case directly: a reading
at 100 C arrives saying `RUNNING` and is stored as `FAULT`.

**Presenter line.** "We do not trust the status field at all, we recompute it, and the self-test proves it
with a reading that arrives saying RUNNING at a critical temperature."

## 8. Faults that are not the simulator's job

| Fault | How it shows up | Where to look |
|---|---|---|
| The laptop clock drifts more than 120 seconds | Every reading is rejected as `late_event` and `clean_events` stops growing | `SELECT reason, count(*) FROM rejected_events GROUP BY reason`; check the machine's clock |
| A message is never delivered to the Eventstream | `[ERROR] Delivery failed:` printed by the simulator, at most three times, then counted in `delivery["failed"]` | the simulator's round line: `delivered N, failed M` |
| The notebook stops | No new rows in any table; the queries report `active: False` with an exception | notebook section 11 |
| The capacity ends | The notebook will not start at all | Fabric workspace settings |

None of these are injected on purpose. They are the failures that happen by accident, which is why the
simulator prints its delivery counts every round and the notebook has a monitoring cell.
