"""The nine rejection rules, their order, and the status the notebook recomputes."""
from datetime import timedelta

import pytest

import rules
from helpers import MISSING


def verdict_for(raw, devices, kafka_time):
    return rules.validate(raw, devices, kafka_time)


# ---------------------------------------------------------------------------
# One case per rule, plus the cases where the rule must not fire.
# The last column is how many seconds after the event time the message reached Kafka.
# ---------------------------------------------------------------------------
CASES = [
    # valid readings
    ("normal", {}, None, 0),
    ("warning_reading", {"temperature": 90.0}, None, 0),
    ("critical_reading", {"temperature": 100.0}, None, 0),
    ("stale_status_is_still_valid", {"temperature": 100.0, "status": "RUNNING"}, None, 0),
    ("absent_sensor_is_not_a_fault", {"pressure": None}, None, 0),
    ("on_time_at_exactly_the_limit", {}, None, rules.LATE_SECONDS),

    # 1 parse_error
    ("not_json", None, "parse_error", 0),

    # 2 missing_field
    ("missing_event_id", {"event_id": MISSING}, "missing_field", 0),
    ("missing_device_id", {"device_id": MISSING}, "missing_field", 0),
    ("missing_timestamp", {"timestamp": MISSING}, "missing_field", 0),

    # 3 bad_timestamp
    ("timestamp_not_a_time", {"timestamp": "NOT_A_DATE"}, "bad_timestamp", 0),
    ("timestamp_wrong_separator", {"timestamp": "2026-12-06 04:00:00"}, "bad_timestamp", 0),
    ("timestamp_without_millis", {"timestamp": "2026-12-06T04:00:00Z"}, "bad_timestamp", 0),

    # 4 unknown_device
    ("unknown_device", {"device_id": "M-999"}, "unknown_device", 0),

    # 5 null_sensor
    ("installed_sensor_null", {"vibration": None}, "null_sensor", 0),
    ("installed_sensor_missing", {"vibration": MISSING}, "null_sensor", 0),

    # 6 bad_type
    ("sensor_text", {"temperature": "abc"}, "bad_type", 0),
    ("sensor_error_string", {"temperature": "SENSOR_ERROR"}, "bad_type", 0),
    ("sensor_boolean", {"temperature": True}, "bad_type", 0),
    ("sensor_empty_string", {"temperature": ""}, "bad_type", 0),

    # 7 out_of_range
    ("above_physical_max", {"temperature": 350.0}, "out_of_range", 0),
    ("impossible_value", {"torque": 9999.9}, "out_of_range", 0),
    ("below_physical_min", {"temperature": -60.0}, "out_of_range", 0),

    # 8 bad_status
    ("status_idle", {"status": "IDLE"}, "bad_status", 0),
    ("status_missing", {"status": MISSING}, "bad_status", 0),

    # 9 late_event
    ("late_by_five_minutes", {}, "late_event", 300),
    ("late_by_one_second_over", {}, "late_event", rules.LATE_SECONDS + 1),
]


@pytest.mark.parametrize("name,changes,expected,late_seconds", CASES, ids=[c[0] for c in CASES])
def test_reason(name, changes, expected, late_seconds, event_json, devices, utc):
    raw = '{"event_id": "T9", BROKEN_JSON}' if changes is None else event_json(**changes)
    kafka_time = utc("2026-12-06T04:00:00.000Z") + timedelta(seconds=late_seconds)
    verdict = verdict_for(raw, devices, kafka_time)
    assert verdict.reason == expected, f"{name}: expected {expected}, got {verdict.reason}"


@pytest.mark.parametrize(
    "raw",
    [
        '{"event_id": "T9", BROKEN_JSON}',
        "",
        "not json at all",
        "[]",
        "null",
        "42",
    ],
    ids=["broken", "empty", "prose", "array", "null", "number"],
)
def test_parse_error_covers_everything_that_is_not_an_object(raw, devices, utc):
    assert rules.validate(raw, devices, utc("2026-12-06T04:00:00.000Z")).reason == "parse_error"


# ---------------------------------------------------------------------------
# Order: the first rule that fails decides the reason.
# ---------------------------------------------------------------------------
ORDER_CASES = [
    ("parse_error_before_late", None, "parse_error", 300),
    ("missing_field_before_bad_timestamp", {"timestamp": MISSING, "device_id": "M-999"}, "missing_field", 0),
    ("bad_timestamp_before_unknown_device", {"timestamp": "NOT_A_DATE", "device_id": "M-999"}, "bad_timestamp", 0),
    ("unknown_device_before_null_sensor", {"device_id": "M-999", "vibration": None}, "unknown_device", 0),
    ("null_sensor_before_bad_type", {"vibration": None, "temperature": "abc"}, "null_sensor", 0),
    ("bad_type_before_out_of_range", {"temperature": "abc", "torque": 9999.9}, "bad_type", 0),
    ("out_of_range_before_bad_status", {"temperature": 9999.9, "status": "IDLE"}, "out_of_range", 0),
    ("bad_status_before_late", {"status": "IDLE"}, "bad_status", 300),
    ("late_is_checked_last", {"temperature": 100.0}, "late_event", 300),
]


@pytest.mark.parametrize("name,changes,expected,late_seconds", ORDER_CASES, ids=[c[0] for c in ORDER_CASES])
def test_first_failed_rule_wins(name, changes, expected, late_seconds, event_json, devices, utc):
    raw = '{"event_id": "T9", BROKEN_JSON}' if changes is None else event_json(**changes)
    kafka_time = utc("2026-12-06T04:00:00.000Z") + timedelta(seconds=late_seconds)
    assert rules.validate(raw, devices, kafka_time).reason == expected


def test_every_reason_is_reachable(devices, utc):
    """Each of the nine reasons must have at least one case above that produces it."""
    produced = {expected for _, _, expected, _ in CASES if expected is not None}
    assert produced == set(rules.REASON_ORDER)


# ---------------------------------------------------------------------------
# Status is recomputed from the thresholds, never copied from the message.
# ---------------------------------------------------------------------------
STATUS_CASES = [
    ("running", {}, "RUNNING"),
    ("warning", {"temperature": 90.0}, "WARNING"),
    ("critical", {"temperature": 100.0}, "FAULT"),
    ("dangerous_but_valid", {"temperature": 97.0}, "FAULT"),
    ("stale_running_at_critical", {"temperature": 100.0, "status": "RUNNING"}, "FAULT"),
    ("stale_fault_when_healthy", {"status": "FAULT"}, "RUNNING"),
]


@pytest.mark.parametrize("name,changes,expected", STATUS_CASES, ids=[c[0] for c in STATUS_CASES])
def test_status_is_recomputed(name, changes, expected, event_json, devices, utc):
    verdict = rules.validate(event_json(**changes), devices, utc("2026-12-06T04:00:00.000Z"))
    assert verdict.reason is None
    assert verdict.status == expected


def test_status_on_another_machine_uses_its_own_limits(event_json, devices, utc):
    """M-004 has a 30 A critical limit on current; M-003 a 44 A one."""
    m004 = event_json(event_id="S1", device_id="M-004", machine_type="3-Phase Induction Motor",
                      voltage=395.0, current=31.0, torque=MISSING)
    assert rules.validate(m004, devices, utc("2026-12-06T04:00:00.000Z")).status == "FAULT"

    m004_warning = event_json(event_id="S2", device_id="M-004", machine_type="3-Phase Induction Motor",
                              voltage=395.0, current=26.0, torque=MISSING)
    assert rules.validate(m004_warning, devices, utc("2026-12-06T04:00:00.000Z")).status == "WARNING"


def test_verdict_carries_the_fields_the_tables_need(event_json, devices, utc):
    verdict = rules.validate(event_json(), devices, utc("2026-12-06T04:00:00.000Z"))
    assert verdict.event_id == "T0"
    assert verdict.device_id == "M-001"
    assert verdict.machine_type == "CNC Milling Machine"
    assert verdict.event_time.isoformat() == "2026-12-06T04:00:00+00:00"
    assert set(verdict.values) == set(rules.SENSORS)
    assert verdict.values["pressure"] is None
    assert verdict.values["temperature"] == 75.0
    assert set(verdict.limits) == {"temperature", "vibration", "rpm", "torque"}
