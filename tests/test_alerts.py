"""Alert construction: null limits, critical over warning, and the cooldown key."""
import rules
from helpers import MISSING

KAFKA = "2026-12-06T04:00:00.000Z"


def alerts_for(raw, devices, kafka_time):
    verdict = rules.validate(raw, devices, kafka_time)
    assert verdict.reason is None, f"expected a valid reading, got {verdict.reason}"
    return verdict, rules.make_alerts(verdict)


def test_no_alert_for_a_healthy_reading(event_json, devices, utc):
    verdict, alerts = alerts_for(event_json(), devices, utc(KAFKA))
    assert verdict.status == "RUNNING"
    assert alerts == []


def test_critical_reading_produces_one_row(event_json, devices, utc):
    verdict, alerts = alerts_for(event_json(event_id="A1", temperature=100.0), devices, utc(KAFKA))
    assert verdict.status == "FAULT"
    assert [(a["sensor"], a["severity"], a["value"]) for a in alerts] == [("temperature", "CRITICAL", 100.0)]


def test_critical_wins_when_a_value_is_over_both_limits(event_json, devices, utc):
    """100 C is over the 95 C critical limit and over the 85 C warning limit: one row, CRITICAL."""
    _, alerts = alerts_for(event_json(temperature=100.0), devices, utc(KAFKA))
    assert len(alerts) == 1
    assert alerts[0]["severity"] == rules.SEVERITY_CRITICAL


def test_warning_reading_produces_one_row(event_json, devices, utc):
    _, alerts = alerts_for(event_json(temperature=90.0), devices, utc(KAFKA))
    assert [(a["sensor"], a["severity"]) for a in alerts] == [("temperature", rules.SEVERITY_WARNING)]


def test_several_sensors_can_alert_at_once(event_json, devices, utc):
    """90 C and 4 mm/s are both warnings on M-001; the rows come back in SENSORS order."""
    _, alerts = alerts_for(event_json(temperature=90.0, vibration=4.0), devices, utc(KAFKA))
    assert [a["sensor"] for a in alerts] == ["temperature", "vibration"]
    assert {a["severity"] for a in alerts} == {rules.SEVERITY_WARNING}


# ---------------------------------------------------------------------------
# A limit that is not set must never fire.
# ---------------------------------------------------------------------------
def test_unset_low_limits_never_fire(event_json, devices, utc):
    """M-001 temperature has no warn_low and no crit_low, so a low value is not an alert."""
    limit = devices["M-001"].limits["temperature"]
    assert limit.wl is None and limit.cl is None
    verdict, alerts = alerts_for(event_json(temperature=50.0), devices, utc(KAFKA))
    assert verdict.status == "RUNNING"
    assert alerts == []


def test_low_side_alert_uses_the_low_limits(event_json, devices, utc):
    """M-005 flow_rate: warn_low 75, crit_low 60, no high limits."""
    limit = devices["M-005"].limits["flow_rate"]
    assert (limit.wl, limit.cl) == (75.0, 60.0)
    assert limit.wh is None and limit.ch is None

    row = dict(event_id="F1", device_id="M-005", machine_type="Industrial Steam Boiler",
               temperature=175.0, pressure=9.0, flow_rate=70.0, vibration=MISSING,
               rpm=MISSING, torque=MISSING, current=MISSING, voltage=MISSING)
    _, alerts = alerts_for(event_json(**row), devices, utc(KAFKA))
    assert [(a["sensor"], a["severity"]) for a in alerts] == [("flow_rate", rules.SEVERITY_WARNING)]

    row["flow_rate"] = 55.0
    _, alerts = alerts_for(event_json(**row), devices, utc(KAFKA))
    assert [(a["sensor"], a["severity"]) for a in alerts] == [("flow_rate", rules.SEVERITY_CRITICAL)]


def test_a_sensor_the_machine_lacks_never_alerts(event_json, devices, utc):
    """M-001 has no pressure sensor, so pressure cannot raise anything however it is set."""
    verdict, alerts = alerts_for(event_json(pressure=None), devices, utc(KAFKA))
    assert "pressure" not in verdict.limits
    assert alerts == []


def test_rejected_message_produces_no_alerts(event_json, devices, utc):
    verdict = rules.validate(event_json(temperature=9999.9), devices, utc(KAFKA))
    assert verdict.reason == "out_of_range"
    assert rules.make_alerts(verdict) == []


# ---------------------------------------------------------------------------
# Row shape and the cooldown key.
# ---------------------------------------------------------------------------
def test_alert_row_has_the_columns_the_table_expects(event_json, devices, utc):
    _, alerts = alerts_for(event_json(temperature=100.0), devices, utc(KAFKA))
    row = alerts[0]
    assert set(row) == {"event_id", "device_id", "event_time", "sensor", "value", "severity", "alert_minute"}
    assert rules.cooldown_key(row) == ("M-001", "temperature", "CRITICAL", row["alert_minute"])


def test_alert_minute_is_the_start_of_the_minute(event_json, devices, utc):
    raw = event_json(timestamp="2026-12-06T04:07:59.999Z", temperature=100.0)
    _, alerts = alerts_for(raw, devices, utc("2026-12-06T04:07:59.999Z"))
    assert alerts[0]["alert_minute"].isoformat() == "2026-12-06T04:07:00+00:00"


def test_cooldown_keeps_one_row_per_minute(event_json, devices, utc):
    """Two critical readings of the same sensor in the same minute: one row, the earlier one."""
    first = rules.validate(event_json(event_id="C1", timestamp="2026-12-06T04:00:05.000Z", temperature=100.0),
                           devices, utc("2026-12-06T04:00:05.000Z"))
    second = rules.validate(event_json(event_id="C2", timestamp="2026-12-06T04:00:50.000Z", temperature=101.0),
                            devices, utc("2026-12-06T04:00:50.000Z"))
    kept = rules.apply_cooldown(rules.make_alerts(first) + rules.make_alerts(second))
    assert len(kept) == 1
    assert kept[0]["event_id"] == "C1"


def test_cooldown_allows_a_new_row_in_a_new_minute(event_json, devices, utc):
    first = rules.validate(event_json(event_id="C1", timestamp="2026-12-06T04:00:59.000Z", temperature=100.0),
                           devices, utc("2026-12-06T04:00:59.000Z"))
    second = rules.validate(event_json(event_id="C2", timestamp="2026-12-06T04:01:01.000Z", temperature=100.0),
                            devices, utc("2026-12-06T04:01:01.000Z"))
    kept = rules.apply_cooldown(rules.make_alerts(first) + rules.make_alerts(second))
    assert [a["event_id"] for a in kept] == ["C1", "C2"]


def test_cooldown_separates_severities(event_json, devices, utc):
    """A warning and a critical in the same minute are two different keys."""
    warning = rules.validate(event_json(event_id="W1", timestamp="2026-12-06T04:00:10.000Z", temperature=90.0),
                             devices, utc("2026-12-06T04:00:10.000Z"))
    critical = rules.validate(event_json(event_id="C1", timestamp="2026-12-06T04:00:40.000Z", temperature=100.0),
                              devices, utc("2026-12-06T04:00:40.000Z"))
    kept = rules.apply_cooldown(rules.make_alerts(warning) + rules.make_alerts(critical))
    assert [a["severity"] for a in kept] == ["WARNING", "CRITICAL"]


def test_cooldown_separates_machines_and_sensors(event_json, devices, utc):
    one = rules.validate(event_json(event_id="M1", timestamp="2026-12-06T04:00:10.000Z", temperature=100.0),
                         devices, utc("2026-12-06T04:00:10.000Z"))
    other = rules.validate(
        event_json(event_id="M2", device_id="M-004", machine_type="3-Phase Induction Motor",
                   timestamp="2026-12-06T04:00:20.000Z", temperature=100.0, voltage=395.0,
                   current=20.0, torque=MISSING),
        devices, utc("2026-12-06T04:00:20.000Z"))
    kept = rules.apply_cooldown(rules.make_alerts(one) + rules.make_alerts(other))
    assert len(kept) == 2
    assert {a["device_id"] for a in kept} == {"M-001", "M-004"}


def test_cooldown_key_is_the_merge_key(devices):
    """The four columns of the cooldown are exactly the columns the MERGE uses."""
    assert rules.ALERT_KEYS == ["device_id", "sensor", "severity", "alert_minute"]
