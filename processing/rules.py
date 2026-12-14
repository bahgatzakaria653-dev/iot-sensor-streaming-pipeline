"""Reference rules for the pipeline: validation, status, alerts and the alert cooldown.

WHAT THIS IS
    A pure-Python implementation of the two rule sets that live in
    ``processing/IoT_Spark_Processing.ipynb``:

    * the nine rejection rules of ``parse_and_validate``, in their fixed priority order;
    * the status recomputation and the alert construction of ``make_alerts``, including the
      null-limit handling and the one-row-per-machine-sensor-severity-minute cooldown.

    It needs no Spark, no Kafka, no Fabric and no network, so it runs in CI and it can be read
    by someone who wants to know what the pipeline actually decides.

WHAT THIS IS NOT
    * It is not what the pipeline runs. The notebook runs its own Spark expressions inside Fabric
      and does not import this file: the notebook has to keep working from a Lakehouse with no
      repository next to it. This module is the readable statement of the same rules.
    * It is not a second source of truth for the constants. ``tests/test_notebook_parity.py``
      fails if this file and the notebook disagree about the rule order, the sensor list, the
      status words, ``LATE_SECONDS``, the alert key, the limit column suffixes, or the condition
      each rule is built from. That test is the only thing keeping the two in step, so do not
      edit one side without the other.
    * It is not a delivery guarantee. One message in, one verdict out. Duplicate ``event_id``
      values are dropped by the ``MERGE`` on ``clean_events``, not here, and the streams are
      at-least-once (see ``docs/adr/0003-delivery-guarantees.md``).
    * It does not read or write Delta, and it does not deduplicate, aggregate or checkpoint.

USAGE
    from rules import load_device_rules, validate, make_alerts, apply_cooldown

    devices = load_device_rules("generator/sensor_thresholds.csv")
    verdict = validate(raw_json, devices, kafka_time)
    if verdict.reason is None:
        alerts = apply_cooldown(make_alerts(verdict))
"""
from __future__ import annotations

import csv
import json
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, NamedTuple, Optional

# ---------------------------------------------------------------------------
# Constants. These must match the notebook exactly; the parity test checks it.
# ---------------------------------------------------------------------------

SENSORS = ["temperature", "vibration", "pressure", "rpm", "current", "voltage", "flow_rate", "torque"]
STATUSES = ["RUNNING", "WARNING", "FAULT"]

#: A reading that reaches Kafka more than this many seconds after it happened is late.
LATE_SECONDS = 120

#: The nine rejection reasons, in the order the notebook tests them. First failure wins.
REASON_ORDER = [
    "parse_error",
    "missing_field",
    "bad_timestamp",
    "unknown_device",
    "null_sensor",
    "bad_type",
    "out_of_range",
    "bad_status",
    "late_event",
]

SEVERITY_CRITICAL = "CRITICAL"
SEVERITY_WARNING = "WARNING"

#: The columns that make one alert unique: machine, sensor, severity and the minute it belongs to.
ALERT_KEYS = ["device_id", "sensor", "severity", "alert_minute"]

#: How the thresholds CSV names each limit, and the column suffix the notebook pivots it into.
LIMIT_SUFFIXES = {
    "physical_min": "pmin",
    "physical_max": "pmax",
    "warn_low": "wl",
    "warn_high": "wh",
    "crit_low": "cl",
    "crit_high": "ch",
}

#: The fields of one message, as the notebook's schema declares them.
EVENT_FIELDS = ["event_id", "device_id", "machine_type", "timestamp", "status"] + SENSORS

#: Internal marker for "the field was absent, or present but not a number".
MISSING = object()

_TIMESTAMP = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})\.(\d{3})(Z|[+-]\d{2}:?\d{2})$"
)


class Limits(NamedTuple):
    """The six limits of one sensor on one machine. ``None`` means the limit is not set."""

    pmin: Optional[float]
    pmax: Optional[float]
    wl: Optional[float]
    wh: Optional[float]
    cl: Optional[float]
    ch: Optional[float]


class DeviceRules(NamedTuple):
    """One machine: its name and the limits of every sensor it actually carries."""

    device_id: str
    machine_type: str
    limits: Dict[str, Limits]


class Verdict(NamedTuple):
    """The result of validating one message.

    ``reason`` is ``None`` for a valid message. ``values`` holds a float for every sensor the
    machine carries that parsed as a number, and ``None`` for every other sensor.
    """

    reason: Optional[str]
    event_id: Optional[str]
    device_id: Optional[str]
    machine_type: Optional[str]
    event_time: Optional[datetime]
    status: Optional[str]
    values: Dict[str, Optional[float]]
    limits: Dict[str, Limits]
    raw: str


# ---------------------------------------------------------------------------
# Thresholds
# ---------------------------------------------------------------------------

def _number(text: Any) -> Optional[float]:
    if text is None:
        return None
    text = str(text).strip()
    if text == "":
        return None
    return float(text)


def load_device_rules(path: str) -> Dict[str, DeviceRules]:
    """Read ``sensor_thresholds.csv`` into one ``DeviceRules`` per machine.

    The file is generated by the simulator (``python simulator.py --export-config``), so the
    pipeline and the simulator use the same numbers. A sensor that has no row for a machine is a
    sensor that machine does not carry.
    """
    limits: Dict[str, Dict[str, Limits]] = {}
    names: Dict[str, str] = {}
    with open(path, newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            device = row["device_id"]
            names[device] = row["machine_type"]
            limits.setdefault(device, {})[row["sensor"]] = Limits(
                pmin=_number(row["physical_min"]),
                pmax=_number(row["physical_max"]),
                wl=_number(row["warn_low"]),
                wh=_number(row["warn_high"]),
                cl=_number(row["crit_low"]),
                ch=_number(row["crit_high"]),
            )
    return {
        device: DeviceRules(device_id=device, machine_type=names[device], limits=limits[device])
        for device in limits
    }


# ---------------------------------------------------------------------------
# Parsing helpers
# ---------------------------------------------------------------------------

def parse_event_time(text: Any) -> Optional[datetime]:
    """Parse the event timestamp the way the notebook's format string does.

    The notebook uses ``to_timestamp(col, "yyyy-MM-dd'T'HH:mm:ss.SSSX")``: milliseconds, and
    either ``Z`` or a numeric offset. This is deliberately strict about that shape; a timestamp
    in any other shape is ``bad_timestamp``.
    """
    if not isinstance(text, str):
        return None
    match = _TIMESTAMP.match(text)
    if not match:
        return None
    body, zone = text[:23], match.group(8)
    parsed = datetime.strptime(body, "%Y-%m-%dT%H:%M:%S.%f")
    if zone == "Z":
        return parsed.replace(tzinfo=timezone.utc)
    sign = 1 if zone[0] == "+" else -1
    digits = zone[1:].replace(":", "")
    offset = timedelta(hours=int(digits[:2]), minutes=int(digits[2:]))
    return parsed.replace(tzinfo=timezone(sign * offset))


def _as_text(value: Any) -> Optional[str]:
    """A text field, the way a string-typed JSON field arrives. Objects and arrays are null."""
    if value is None or isinstance(value, (dict, list)):
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _as_number(value: Any) -> Any:
    """A sensor value: a float, ``MISSING`` when absent, or ``None`` when it is not a number.

    ``None`` covers text that does not parse, and booleans: ``json true`` is not a measurement.
    An object or an array counts as absent, which is what the notebook's permissive JSON parse
    does with a value of the wrong shape.
    """
    if value is None or isinstance(value, (dict, list)):
        return MISSING
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


# ---------------------------------------------------------------------------
# The nine rules
# ---------------------------------------------------------------------------

def recompute_status(values: Dict[str, Optional[float]], limits: Dict[str, Limits]) -> str:
    """The worst state among the machine's sensors. The value the message carried is not used."""
    status = "RUNNING"
    for sensor in SENSORS:
        limit = limits.get(sensor)
        value = values.get(sensor)
        if limit is None or value is None:
            continue
        if (limit.ch is not None and value > limit.ch) or (limit.cl is not None and value < limit.cl):
            return "FAULT"
        if (limit.wl is not None and value < limit.wl) or (limit.wh is not None and value > limit.wh):
            status = "WARNING"
    return status


def validate(raw_json: str, devices: Dict[str, DeviceRules], kafka_time: datetime) -> Verdict:
    """Run the nine rules over one raw message and return the verdict.

    ``kafka_time`` is when the message reached the broker, and it must be timezone aware (a naive
    value is read as UTC). Lateness is measured against it, not against the time of processing.
    """
    if kafka_time.tzinfo is None:
        kafka_time = kafka_time.replace(tzinfo=timezone.utc)

    empty = Verdict(None, None, None, None, None, None, {}, {}, raw_json)

    # 1. parse_error
    try:
        payload = json.loads(raw_json)
    except (ValueError, TypeError):
        return empty._replace(reason="parse_error")
    if not isinstance(payload, dict):
        return empty._replace(reason="parse_error")

    event_id = _as_text(payload.get("event_id"))
    device_id = _as_text(payload.get("device_id"))
    timestamp = _as_text(payload.get("timestamp"))
    machine_type = _as_text(payload.get("machine_type"))
    status_text = _as_text(payload.get("status"))
    event_time = parse_event_time(timestamp)

    values: Dict[str, Optional[float]] = {}
    parsed: Dict[str, Any] = {}
    for sensor in SENSORS:
        parsed[sensor] = _as_number(payload.get(sensor))

    base = empty._replace(
        event_id=event_id, device_id=device_id, machine_type=machine_type,
        event_time=event_time, values=values,
    )

    # 2. missing_field
    if event_id is None or device_id is None or timestamp is None:
        return base._replace(reason="missing_field")

    # 3. bad_timestamp
    if event_time is None:
        return base._replace(reason="bad_timestamp")

    # 4. unknown_device
    device = devices.get(device_id)
    if device is None:
        return base._replace(reason="unknown_device")

    limits = device.limits
    base = base._replace(limits=limits)

    # 5. null_sensor: a sensor the machine carries must be there.
    for sensor in SENSORS:
        if sensor in limits and parsed[sensor] is MISSING:
            return base._replace(reason="null_sensor")

    # 6. bad_type: it must be a number.
    for sensor in SENSORS:
        if sensor in limits and parsed[sensor] is None:
            return base._replace(reason="bad_type")

    # 7. out_of_range: inside what the sensor could physically produce.
    for sensor in SENSORS:
        limit = limits.get(sensor)
        value = parsed[sensor]
        if limit is None or value is MISSING or value is None:
            continue
        if (limit.pmin is not None and value < limit.pmin) or (limit.pmax is not None and value > limit.pmax):
            return base._replace(reason="out_of_range")

    # 8. bad_status: one of the three words, even though the value is recomputed anyway.
    if status_text is None or status_text not in STATUSES:
        return base._replace(reason="bad_status")

    # 9. late_event
    if (kafka_time - event_time).total_seconds() > LATE_SECONDS:
        return base._replace(reason="late_event")

    for sensor in SENSORS:
        value = parsed[sensor]
        values[sensor] = None if value is MISSING else value
    return base._replace(reason=None, status=recompute_status(values, limits))


# ---------------------------------------------------------------------------
# Alerts
# ---------------------------------------------------------------------------

def severity_for(value: Optional[float], limit: Limits) -> Optional[str]:
    """``CRITICAL``, ``WARNING`` or ``None`` for one value against one sensor's limits.

    A limit that is not set is ignored, so a sensor with no ``warn_low`` can never raise a
    low-side warning. Critical wins when a value is over both limits.
    """
    if value is None:
        return None
    if (limit.ch is not None and value > limit.ch) or (limit.cl is not None and value < limit.cl):
        return SEVERITY_CRITICAL
    if (limit.wh is not None and value > limit.wh) or (limit.wl is not None and value < limit.wl):
        return SEVERITY_WARNING
    return None


def alert_minute(event_time: datetime) -> datetime:
    """The minute an alert belongs to: ``date_trunc("minute", event_time)``."""
    return event_time.replace(second=0, microsecond=0)


def make_alerts(verdict: Verdict) -> List[Dict[str, Any]]:
    """One alert per sensor that crossed a warning or critical limit, in ``SENSORS`` order.

    A rejected message produces no alerts. The returned rows are the pre-cooldown rows: feed them
    to :func:`apply_cooldown` to get what the pipeline would write.
    """
    if verdict.reason is not None or verdict.event_time is None:
        return []
    minute = alert_minute(verdict.event_time)
    rows: List[Dict[str, Any]] = []
    for sensor in SENSORS:
        limit = verdict.limits.get(sensor)
        if limit is None:
            continue
        value = verdict.values.get(sensor)
        severity = severity_for(value, limit)
        if severity is None:
            continue
        rows.append({
            "event_id": verdict.event_id,
            "device_id": verdict.device_id,
            "event_time": verdict.event_time,
            "sensor": sensor,
            "value": value,
            "severity": severity,
            "alert_minute": minute,
        })
    return rows


def cooldown_key(alert: Dict[str, Any]) -> tuple:
    """The four columns that make one alert unique, in ``ALERT_KEYS`` order."""
    return tuple(alert[key] for key in ALERT_KEYS)


def apply_cooldown(alerts: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Keep the first alert of each key, ordered by ``(event_time, event_id)``.

    This is the notebook's window function: a machine that stays over its limit for ten minutes
    writes ten rows, not one per reading. The notebook applies the same key again in the ``MERGE``,
    which is what makes the cooldown hold across batches.
    """
    ordered = sorted(alerts, key=lambda alert: (alert["event_time"], str(alert["event_id"])))
    seen = set()
    kept = []
    for alert in ordered:
        key = cooldown_key(alert)
        if key in seen:
            continue
        seen.add(key)
        kept.append(alert)
    return kept
