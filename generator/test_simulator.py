"""Run with:  python -m unittest -v      (no extra installs needed)"""
import csv
import os
import random
import re
import tempfile
import unittest

import simulator as S

CORE_KEYS = ["event_id", "device_id", "machine_type", "timestamp", "temperature", "vibration",
             "pressure", "rpm", "current", "voltage", "flow_rate", "torque", "status"]


def reset(spike=0.0, scenario=0.0):
    S.sensor_state.clear()
    S.active_scenarios.clear()
    S.recent_event_ids.clear()
    S.stats.clear()
    S.DEMO_DEVICE = None
    S.SPIKE_PROBABILITY = spike
    S.SCENARIO_PROBABILITY = scenario
    random.seed(11)


class ConfigTests(unittest.TestCase):
    def test_ten_machines(self):
        self.assertEqual(len(S.MACHINES_CONFIG), 10)

    def test_threshold_order_is_consistent(self):
        for dev, spec in S.MACHINES_CONFIG.items():
            for sensor, (n_min, n_max, w_low, w_high, c_low, c_high) in spec["sensors"].items():
                self.assertLess(n_min, n_max, f"{dev} {sensor}")
                if w_high is not None:
                    self.assertGreaterEqual(w_high, n_max, f"{dev} {sensor}")
                if c_high is not None and w_high is not None:
                    self.assertGreater(c_high, w_high, f"{dev} {sensor}")
                if w_low is not None:
                    self.assertLessEqual(w_low, n_min, f"{dev} {sensor}")
                if c_low is not None and w_low is not None:
                    self.assertLess(c_low, w_low, f"{dev} {sensor}")

    def test_every_sensor_has_unit_and_physical_range(self):
        for spec in S.MACHINES_CONFIG.values():
            for sensor in spec["sensors"]:
                self.assertIn(sensor, S.UNITS)
                self.assertIn(sensor, S.PHYSICAL_RANGES)


class ReadingTests(unittest.TestCase):
    def test_schema_and_nulls(self):
        reset()
        for dev, spec in S.MACHINES_CONFIG.items():
            r = S.generate_machine_reading(dev)
            self.assertEqual(list(r.keys()), CORE_KEYS)
            for sensor in S.ALL_POSSIBLE_SENSORS:
                if sensor in spec["sensors"]:
                    self.assertIsInstance(r[sensor], (int, float), f"{dev} {sensor}")
                else:
                    self.assertIsNone(r[sensor], f"{dev} {sensor}")

    def test_timestamp_format(self):
        reset()
        r = S.generate_machine_reading("M-001")
        self.assertRegex(r["timestamp"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")

    def test_no_false_alarms_without_anomalies(self):
        reset()
        for _ in range(500):
            for dev in S.MACHINES_CONFIG:
                self.assertEqual(S.generate_machine_reading(dev)["status"], "RUNNING")

    def test_values_stay_inside_physical_range(self):
        reset(spike=0.05, scenario=0.01)
        for _ in range(300):
            for dev in S.MACHINES_CONFIG:
                r = S.generate_machine_reading(dev)
                for sensor, (lo, hi) in S.PHYSICAL_RANGES.items():
                    if r[sensor] is not None:
                        self.assertTrue(lo <= r[sensor] <= hi, f"{dev} {sensor} {r[sensor]}")


class ScenarioTests(unittest.TestCase):
    def run_scenario(self, dev, kind):
        reset()
        for _ in range(10):
            S.generate_machine_reading(dev)
        S.start_scenario(dev, kind)
        sc = S.active_scenarios[dev]
        total = sc["ramp"] * 2 + sc["hold"]
        statuses = [S.generate_machine_reading(dev) for _ in range(total)]
        return statuses

    def test_drift_reaches_fault_then_ends(self):
        out = self.run_scenario("M-001", "drift")
        self.assertIn("WARNING", [r["status"] for r in out])
        self.assertIn("FAULT", [r["status"] for r in out])
        self.assertNotIn("M-001", S.active_scenarios)

    def test_pressure_drop_lowers_pressure(self):
        out = self.run_scenario("M-003", "pressure_drop")
        self.assertLess(min(r["pressure"] for r in out), 5.0)      # critical low limit
        self.assertGreater(max(r["current"] for r in out), 44.0)   # critical high limit

    def test_jam_drops_rpm_and_raises_current(self):
        out = self.run_scenario("M-004", "jam")
        self.assertLess(min(r["rpm"] for r in out), 1350)
        self.assertGreater(max(r["current"] for r in out), 30.0)

    def test_scenarios_only_on_allowed_machines(self):
        self.assertEqual(S.eligible_scenarios("M-004"), ["drift", "jam"])
        self.assertEqual(S.eligible_scenarios("M-002"), ["drift", "pressure_drop"])
        self.assertEqual(S.eligible_scenarios("M-010"), ["drift"])


class CorruptionTests(unittest.TestCase):
    def test_corrupted_records_differ_from_valid(self):
        reset()
        for _ in range(400):
            good = S.generate_machine_reading("M-003")
            bad = S.inject_corrupted_reading(good)
            self.assertTrue(isinstance(bad, str) or bad != good)
        kinds = {k for k in S.stats if k.startswith("corrupt_")}
        self.assertEqual(len(kinds), 7)


class FabricConfigTests(unittest.TestCase):
    ENV = {"FABRIC_BOOTSTRAP_SERVERS": "example.servicebus.windows.net:9093",
           "FABRIC_TOPIC": "es_test", "FABRIC_CONNECTION_STRING": "Endpoint=sb://x/;Key=1"}

    def test_config_values(self):
        conf, topic = S.fabric_config_from_env(self.ENV)
        self.assertEqual(topic, "es_test")
        self.assertEqual(conf["security.protocol"], "SASL_SSL")
        self.assertEqual(conf["sasl.mechanism"], "PLAIN")
        self.assertEqual(conf["sasl.username"], "$ConnectionString")
        self.assertEqual(conf["sasl.password"], self.ENV["FABRIC_CONNECTION_STRING"])

    def test_missing_values_are_reported_by_name_only(self):
        env = dict(self.ENV)
        del env["FABRIC_TOPIC"]
        with self.assertRaises(ValueError) as ctx:
            S.fabric_config_from_env(env)
        self.assertIn("FABRIC_TOPIC", str(ctx.exception))
        self.assertNotIn("Endpoint=", str(ctx.exception))


class ExportTests(unittest.TestCase):
    def test_export_has_one_row_per_machine_sensor(self):
        path = os.path.join(tempfile.mkdtemp(), "t.csv")
        S.export_config(path)
        with open(path, encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        expected = sum(len(s["sensors"]) for s in S.MACHINES_CONFIG.values())
        self.assertEqual(len(rows), expected)
        self.assertIn("physical_max", rows[0])


if __name__ == "__main__":
    unittest.main()
