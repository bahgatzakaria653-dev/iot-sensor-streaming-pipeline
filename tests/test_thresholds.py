"""The thresholds file, checked against the simulator that generates it."""
import csv

import rules
from helpers import THRESHOLDS


def rows():
    with open(THRESHOLDS, newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def test_file_shape():
    data = rows()
    assert len(data) == 40, "one row per machine and sensor"
    assert set(data[0]) == {
        "device_id", "machine_type", "sensor", "unit", "normal_min", "normal_max",
        "warn_low", "warn_high", "crit_low", "crit_high", "physical_min", "physical_max",
    }
    assert set(rules.LIMIT_SUFFIXES) <= set(data[0])


def test_sensor_counts_per_machine():
    """40 rows over 10 machines: four sensors on most, five on M-004, three on M-005."""
    per_device = {}
    for row in rows():
        per_device.setdefault(row["device_id"], []).append(row["sensor"])
    assert len(per_device) == 10
    assert sum(len(sensors) for sensors in per_device.values()) == 40
    assert {device: len(sensors) for device, sensors in per_device.items()} == {
        "M-001": 4, "M-002": 4, "M-003": 4, "M-004": 5, "M-005": 3,
        "M-006": 4, "M-007": 4, "M-008": 4, "M-009": 4, "M-010": 4,
    }
    for device, sensors in per_device.items():
        assert len(set(sensors)) == len(sensors), device
        assert set(sensors) <= set(rules.SENSORS), device


def test_sensor_names_are_the_ones_the_rules_know():
    assert {row["sensor"] for row in rows()} == set(rules.SENSORS)


def test_limits_are_consistent():
    for row in rows():
        where = f"{row['device_id']}/{row['sensor']}"
        pmin, pmax = float(row["physical_min"]), float(row["physical_max"])
        assert pmin < pmax, where
        for name in ("warn_low", "warn_high", "crit_low", "crit_high"):
            if row[name] == "":
                continue
            value = float(row[name])
            assert pmin <= value <= pmax, f"{where}: {name} {value} outside the physical range"
        if row["warn_high"] and row["crit_high"]:
            assert float(row["warn_high"]) < float(row["crit_high"]), where
        if row["warn_low"] and row["crit_low"]:
            assert float(row["crit_low"]) < float(row["warn_low"]), where


def test_thresholds_match_the_simulator():
    """The file is generated from the simulator, so the numbers must still agree."""
    import simulator

    data = rows()
    assert {row["device_id"] for row in data} == set(simulator.MACHINES_CONFIG)

    for row in data:
        device = row["device_id"]
        spec = simulator.MACHINES_CONFIG[device]
        assert row["machine_type"] == spec["machine_type"]
        assert row["sensor"] in spec["sensors"]

        normal_min, normal_max, warn_low, warn_high, crit_low, crit_high = spec["sensors"][row["sensor"]]
        expected = {
            "normal_min": normal_min, "normal_max": normal_max,
            "warn_low": warn_low, "warn_high": warn_high,
            "crit_low": crit_low, "crit_high": crit_high,
        }
        for column, value in expected.items():
            written = "" if row[column] == "" else float(row[column])
            assert written == ("" if value is None else float(value)), f"{device}/{row['sensor']} {column}"

        pmin, pmax = simulator.PHYSICAL_RANGES[row["sensor"]]
        assert float(row["physical_min"]) == pmin
        assert float(row["physical_max"]) == pmax


def test_loaded_rules_match_the_file(devices):
    """load_device_rules must keep every machine, and only the sensors it carries."""
    assert set(devices) == {row["device_id"] for row in rows()}
    assert set(devices["M-001"].limits) == {"temperature", "vibration", "rpm", "torque"}
    assert set(devices["M-005"].limits) == {"temperature", "pressure", "flow_rate"}
    assert devices["M-001"].limits["temperature"].ch == 95.0
    assert devices["M-001"].limits["temperature"].wl is None
