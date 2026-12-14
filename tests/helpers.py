"""Paths and shared values for the tests, kept out of conftest so test modules can import them."""
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
PROCESSING = REPO_ROOT / "processing"
GENERATOR = REPO_ROOT / "generator"
NOTEBOOK = PROCESSING / "IoT_Spark_Processing.ipynb"
THRESHOLDS = GENERATOR / "sensor_thresholds.csv"

#: Sentinel for "this field is not in the message at all".
MISSING = "__missing__"

#: The message the notebook's self-test starts from, unchanged.
BASE_EVENT = {
    "event_id": "T0",
    "device_id": "M-001",
    "machine_type": "CNC Milling Machine",
    "timestamp": "2026-12-06T04:00:00.000Z",
    "status": "RUNNING",
    "temperature": 75.0,
    "vibration": 2.0,
    "rpm": 1500,
    "torque": 40.0,
}
