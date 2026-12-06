"""
Industrial IoT Simulator - 10 machines, each with its own sensors.

Run it:   python simulator.py                      (prints readings on screen)
Demo:     python simulator.py --demo M-001         (one machine heats up slowly)
Kafka:    python simulator.py --mode kafka         (needs Kafka running + pip install kafka-python)
Fabric:   python simulator.py --mode fabric        (Microsoft Fabric Eventstream; needs .env + pip install -r requirements-fabric.txt)
Trigger:  python simulator.py --trigger jam:M-004  (start a failure scenario: drift | pressure_drop | jam)
Export:   python simulator.py --export-config      (writes sensor_thresholds.csv for Spark / the database)
"""
import argparse
import csv
import json
import os
import random
import time
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone

try:
    SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
except NameError:                 # e.g. Google Colab
    SCRIPT_DIR = os.getcwd()


# ==============================================================================
MODE = "console"              # "console" = print on screen | "kafka" = local Kafka | "fabric" = Fabric Eventstream
DEMO_DEVICE = None            # e.g. "M-001": that machine heats up slowly, again and again
KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "iot.raw"

INTERVAL_SECONDS = 2.0        # seconds between rounds (one reading per machine per round)
SPIKE_PROBABILITY = 0.005     # chance per machine per round of ONE sensor jumping
SCENARIO_PROBABILITY = 0.0005 # chance per machine per round of starting a failure scenario
BAD_DATA_PROBABILITY = 0.015  # chance of a deliberately broken record (tests validation)
DUPLICATE_PROBABILITY = 0.01  # chance of sending the same record twice


# For each sensor: (normal_min, normal_max, warn_low, warn_high, crit_low, crit_high)
# None = no limit on that side. Values marked [Estimated] in the spec are assumptions.
# ==============================================================================
MACHINES_CONFIG = {
    "M-001": {"machine_type": "CNC Milling Machine", "sensors": {
        "temperature": (65.0, 80.0, None, 85.0, None, 95.0),
        "vibration":   (1.0, 2.5, None, 3.5, None, 5.0),
        "rpm":         (1400, 1600, 1250, 1750, 1100, 1900),
        "torque":      (35.0, 48.0, None, 55.0, None, 65.0)}},
    "M-002": {"machine_type": "Centrifugal Water Pump", "sensors": {
        "pressure":    (5.5, 6.8, 4.5, 7.5, 3.5, 8.5),
        "flow_rate":   (180, 220, 150, 240, 120, 260),
        "temperature": (45.0, 60.0, None, 70.0, None, 85.0),
        "vibration":   (1.2, 2.8, None, 4.0, None, 6.0)}},
    "M-003": {"machine_type": "Rotary Screw Air Compressor", "sensors": {
        "pressure":    (7.0, 8.5, 6.0, 9.2, 5.0, 10.0),
        "temperature": (75.0, 90.0, None, 98.0, None, 110.0),
        "current":     (28.0, 34.0, None, 38.0, None, 44.0),
        "vibration":   (1.5, 3.0, None, 4.2, None, 6.0)}},
    "M-004": {"machine_type": "3-Phase Induction Motor", "sensors": {
        "current":     (18.0, 22.0, None, 25.0, None, 30.0),
        "voltage":     (380, 410, 360, 425, 340, 440),
        "temperature": (60.0, 78.0, None, 85.0, None, 100.0),
        "vibration":   (0.8, 2.0, None, 3.2, None, 4.8),
        "rpm":         (1450, 1500, 1400, None, 1350, None)}},
    "M-005": {"machine_type": "Industrial Steam Boiler", "sensors": {
        "temperature": (165.0, 185.0, None, 195.0, None, 210.0),
        "pressure":    (8.0, 10.0, 6.5, 11.2, 5.0, 12.5),
        "flow_rate":   (90, 115, 75, None, 60, None)}},
    "M-006": {"machine_type": "Hydraulic Press Machine", "sensors": {
        "pressure":    (140.0, 165.0, 125.0, 180.0, 100.0, 200.0),
        "temperature": (40.0, 55.0, None, 65.0, None, 75.0),
        "vibration":   (2.0, 3.8, None, 5.0, None, 7.0),
        "current":     (40.0, 50.0, None, 56.0, None, 65.0)}},
    "M-007": {"machine_type": "Industrial Cooling Chiller", "sensors": {
        "temperature": (6.0, 10.0, None, 13.0, None, 17.0),
        "pressure":    (3.0, 4.2, 2.4, 5.0, 1.8, 6.0),
        "flow_rate":   (240, 280, 210, None, 180, None),
        "current":     (32.0, 38.0, None, 43.0, None, 50.0)}},
    "M-008": {"machine_type": "Heavy-Duty Conveyor Belt", "sensors": {
        "rpm":         (55, 65, 45, 72, 35, 80),
        "current":     (10.0, 14.0, None, 17.0, None, 21.0),
        "vibration":   (1.0, 2.2, None, 3.5, None, 5.0),
        "temperature": (45.0, 60.0, None, 70.0, None, 85.0)}},
    "M-009": {"machine_type": "Industrial Exhaust Fan / Blower", "sensors": {
        "vibration":   (1.5, 3.0, None, 4.5, None, 6.5),
        "rpm":         (1150, 1250, 1050, 1320, 950, 1400),
        "current":     (14.0, 17.5, None, 20.0, None, 24.0),
        "temperature": (50.0, 65.0, None, 75.0, None, 88.0)}},
    "M-010": {"machine_type": "Automated Packaging Unit", "sensors": {
        "temperature": (145.0, 160.0, 135.0, 170.0, 125.0, 180.0),
        "pressure":    (5.0, 6.2, 4.2, 6.8, 3.5, 7.5),
        "rpm":         (80, 95, 65, 105, 50, 115),
        "voltage":     (220, 235, 205, 245, 190, 255)}},
}

ALL_POSSIBLE_SENSORS = ["temperature", "vibration", "pressure", "rpm",
                        "current", "voltage", "flow_rate", "torque"]

UNITS = {"temperature": "C", "vibration": "mm/s", "pressure": "bar", "rpm": "RPM",
         "current": "A", "voltage": "V", "flow_rate": "L/min", "torque": "Nm"}

# Physically possible range of each sensor type (anything outside = broken data, not a real reading)
PHYSICAL_RANGES = {"temperature": (-50, 300), "vibration": (0, 50), "pressure": (0, 400),
                   "rpm": (0, 6000), "current": (0, 500), "voltage": (0, 1000),
                   "flow_rate": (0, 2000), "torque": (0, 500)}

# Failure scenarios from the spec: (rounds to build up, rounds to hold)
SCENARIO_TIMING = {"drift": (20, 8), "pressure_drop": (3, 8), "jam": (2, 8)}


# ==============================================================================
sensor_state = {}      # (device, sensor) -> last value (readings move smoothly)
active_scenarios = {}  # device -> running failure scenario
recent_event_ids = []
stats = Counter()


def now_iso(offset_seconds=0):
    t = datetime.now(timezone.utc) + timedelta(seconds=offset_seconds)
    return t.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def evaluate_sensor_state(val, rules):
    _, _, w_low, w_high, c_low, c_high = rules
    if (c_low is not None and val < c_low) or (c_high is not None and val > c_high):
        return "FAULT"
    if (w_low is not None and val < w_low) or (w_high is not None and val > w_high):
        return "WARNING"
    return "RUNNING"


def next_value(device_id, sensor, rules):
    """Normal behaviour: the value wobbles around the middle of the normal range,
    and is slowly pulled back to it (so it does not jump randomly)."""
    n_min, n_max = rules[0], rules[1]
    mean = (n_min + n_max) / 2.0
    std = (n_max - n_min) / 6.0
    prev = sensor_state.get((device_id, sensor), mean)
    val = prev + (mean - prev) * 0.15 + random.gauss(0, std * 0.5)
    sensor_state[(device_id, sensor)] = val
    return val


def push_high(rules):
    return rules[5] * 1.04 if rules[5] is not None else rules[1] * 1.3


def push_low(rules):
    return rules[4] * 0.88 if rules[4] is not None else rules[0] * 0.6

# Failure scenarios (section 3 of the spec)
#   drift          : temperature (and vibration) slowly climb until Warning then Critical
#   pressure_drop  : pressure falls below the critical limit while current spikes
#   jam            : RPM drops while current / torque surge
# ------------------------------------------------------------------------------
# Which machines can have which scenario (as written in the spec, section 3)
SCENARIO_MACHINES = {
    "pressure_drop": ["M-002", "M-003", "M-006"],   # pump, compressor, hydraulic press
    "jam":           ["M-004", "M-008"],            # motor, conveyor
}


def eligible_scenarios(device_id):
    s = MACHINES_CONFIG[device_id]["sensors"]
    out = []
    if "temperature" in s:
        out.append("drift")                          # every machine can slowly overheat
    for kind, devices in SCENARIO_MACHINES.items():
        if device_id in devices:
            out.append(kind)
    return out


def scenario_targets(kind, sensors):
    t = {}
    if kind == "drift":
        for name in ("temperature", "vibration"):
            if name in sensors:
                t[name] = push_high(sensors[name])
    elif kind == "pressure_drop":
        t["pressure"] = push_low(sensors["pressure"])
        if "flow_rate" in sensors:                   # less pressure = less flow
            t["flow_rate"] = push_low(sensors["flow_rate"])
        if "current" in sensors:                     # motor works harder
            t["current"] = push_high(sensors["current"])
    elif kind == "jam":
        t["rpm"] = push_low(sensors["rpm"])
        for name in ("current", "torque"):
            if name in sensors:
                t[name] = push_high(sensors[name])
    return t


def start_scenario(device_id, kind, ramp=None, hold=None):
    d_ramp, d_hold = SCENARIO_TIMING[kind]
    ramp = ramp or d_ramp
    hold = hold or d_hold
    active_scenarios[device_id] = {
        "kind": kind, "step": 0, "ramp": ramp, "hold": hold,
        "targets": scenario_targets(kind, MACHINES_CONFIG[device_id]["sensors"])}
    stats["scenario_" + kind] += 1


def scenario_progress(sc):
    """0..1: build up, hold at 1, then recover."""
    step, ramp, hold = sc["step"], sc["ramp"], sc["hold"]
    if step < ramp:
        return (step + 1) / ramp
    if step < ramp + hold:
        return 1.0
    return max(0.0, 1.0 - (step - ramp - hold + 1) / ramp)


def maybe_start_scenario(device_id):
    if device_id in active_scenarios:
        return
    if DEMO_DEVICE and device_id == DEMO_DEVICE:
        if "temperature" in MACHINES_CONFIG[device_id]["sensors"]:
            start_scenario(device_id, "drift", ramp=12, hold=6)   # repeats forever
        return
    if random.random() < SCENARIO_PROBABILITY:
        start_scenario(device_id, random.choice(eligible_scenarios(device_id)))


# One reading
# ------------------------------------------------------------------------------
def generate_machine_reading(device_id):
    spec = MACHINES_CONFIG[device_id]
    sensors_spec = spec["sensors"]
    is_demo = DEMO_DEVICE is not None and device_id == DEMO_DEVICE

    maybe_start_scenario(device_id)
    sc = active_scenarios.get(device_id)
    progress = scenario_progress(sc) if sc else 0.0

    spike_sensor = None
    if not is_demo and random.random() < SPIKE_PROBABILITY:
        spike_sensor = random.choice(list(sensors_spec.keys()))

    readings = {s: None for s in ALL_POSSIBLE_SENSORS}
    overall_status = "RUNNING"

    for sensor_name, rules in sensors_spec.items():
        n_min, n_max, w_low, w_high, c_low, c_high = rules
        val = next_value(device_id, sensor_name, rules)

        if sc and sensor_name in sc["targets"]:
            val = val + (sc["targets"][sensor_name] - val) * progress

        if sensor_name == spike_sensor:
            if c_high is not None and (c_low is None or random.random() > 0.5):
                val = random.uniform(w_high if w_high is not None else n_max, c_high * 1.12)
            elif c_low is not None:
                val = random.uniform(c_low * 0.85, w_low if w_low is not None else n_min)

        val = int(round(val)) if sensor_name == "rpm" else round(val, 2)
        readings[sensor_name] = val

        state = evaluate_sensor_state(val, rules)
        if state == "FAULT":
            overall_status = "FAULT"
        elif state == "WARNING" and overall_status != "FAULT":
            overall_status = "WARNING"

    if sc:
        sc["step"] += 1
        if sc["step"] >= sc["ramp"] * 2 + sc["hold"]:
            del active_scenarios[device_id]

    event_id = str(uuid.uuid4())
    recent_event_ids.append(event_id)
    if len(recent_event_ids) > 60:
        recent_event_ids.pop(0)

    return {
        "event_id": event_id,
        "device_id": device_id,
        "machine_type": spec["machine_type"],
        "timestamp": now_iso(),
        **readings,
        "status": overall_status,
    }

# Deliberately broken records (to prove the validation step works)
# Returns a dict, or a broken string for the "malformed_json" case.
# ------------------------------------------------------------------------------
def inject_corrupted_reading(valid_record):
    bad = valid_record.copy()
    active = [k for k in ALL_POSSIBLE_SENSORS if bad[k] is not None]
    target = random.choice(active)
    issue = random.choice(["null_active_sensor", "impossible_value", "wrong_data_type",
                           "unknown_device_id", "bad_timestamp", "late_event", "malformed_json"])
    stats["corrupt_" + issue] += 1
    if issue == "null_active_sensor":
        bad[target] = None
    elif issue == "impossible_value":
        bad[target] = 9999.9
    elif issue == "wrong_data_type":
        bad[target] = "SENSOR_ERROR"
    elif issue == "unknown_device_id":
        bad["device_id"] = "M-999"
    elif issue == "bad_timestamp":
        bad["timestamp"] = "not-a-time"
    elif issue == "late_event":
        bad["timestamp"] = now_iso(offset_seconds=-300)   # 5 minutes old
    elif issue == "malformed_json":
        return "{broken json"
    return bad


# Export thresholds so Spark / the database use the SAME numbers as the simulator
# ------------------------------------------------------------------------------
def export_config(path="sensor_thresholds.csv"):
    cols = ["device_id", "machine_type", "sensor", "unit", "normal_min", "normal_max",
            "warn_low", "warn_high", "crit_low", "crit_high", "physical_min", "physical_max"]
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(cols)
        for dev, spec in MACHINES_CONFIG.items():
            for sensor, r in spec["sensors"].items():
                pmin, pmax = PHYSICAL_RANGES[sensor]
                w.writerow([dev, spec["machine_type"], sensor, UNITS[sensor]]
                           + ["" if x is None else x for x in r] + [pmin, pmax])
    print(f"[INFO] Wrote {path}")


def fabric_config_from_env(env=None):
    """Connection details for a Microsoft Fabric Eventstream (custom endpoint, Kafka protocol).
    Values come from environment variables (normally from the .env file), never from the code."""
    env = os.environ if env is None else env
    names = ["FABRIC_BOOTSTRAP_SERVERS", "FABRIC_TOPIC", "FABRIC_CONNECTION_STRING"]
    values = {n: (env.get(n) or "").strip() for n in names}
    missing = [n for n in names if not values[n]]
    if missing:
        raise ValueError("Missing in .env: " + ", ".join(missing))
    conf = {
        "bootstrap.servers": values["FABRIC_BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "$ConnectionString",
        "sasl.password": values["FABRIC_CONNECTION_STRING"],
        "client.id": "iot-simulator",
    }
    return conf, values["FABRIC_TOPIC"]

# ==============================================================================
def main():
    global MODE, DEMO_DEVICE, SPIKE_PROBABILITY, SCENARIO_PROBABILITY, BAD_DATA_PROBABILITY
    ap = argparse.ArgumentParser(description="Industrial IoT simulator")
    ap.add_argument("--mode", choices=["console", "kafka", "fabric"], default=MODE)
    ap.add_argument("--demo", default=DEMO_DEVICE, help="device id to heat up on purpose, e.g. M-001")
    ap.add_argument("--interval", type=float, default=INTERVAL_SECONDS)
    ap.add_argument("--broker", default=KAFKA_BROKER)
    ap.add_argument("--topic", default=KAFKA_TOPIC)
    ap.add_argument("--rounds", type=int, default=0, help="stop after N rounds (0 = run forever)")
    ap.add_argument("--seed", type=int, default=None, help="fixed seed = repeatable output")
    ap.add_argument("--spike-rate", type=float, default=SPIKE_PROBABILITY)
    ap.add_argument("--scenario-rate", type=float, default=SCENARIO_PROBABILITY)
    ap.add_argument("--bad-rate", type=float, default=BAD_DATA_PROBABILITY)
    ap.add_argument("--trigger", default=None, metavar="KIND:DEVICE",
                    help="start a failure scenario at once, e.g. jam:M-004, pressure_drop:M-003, drift:M-007")
    ap.add_argument("--export-config", action="store_true", help="write sensor_thresholds.csv and exit")
    args, _ = ap.parse_known_args()      # ignores extra arguments (works in Colab too)

    if args.export_config:
        export_config(os.path.join(SCRIPT_DIR, "sensor_thresholds.csv"))
        return
    if args.seed is not None:
        random.seed(args.seed)

    MODE, DEMO_DEVICE = args.mode, args.demo
    SPIKE_PROBABILITY, SCENARIO_PROBABILITY, BAD_DATA_PROBABILITY = \
        args.spike_rate, args.scenario_rate, args.bad_rate
    if DEMO_DEVICE and DEMO_DEVICE not in MACHINES_CONFIG:
        print(f"[WARN] Unknown demo device {DEMO_DEVICE}; ignoring it.")
        DEMO_DEVICE = None

    if args.trigger:
        try:
            kind, dev = args.trigger.split(":")
            if dev in MACHINES_CONFIG and kind in eligible_scenarios(dev):
                start_scenario(dev, kind)
                print(f"[INFO] Scenario '{kind}' started on {dev}")
            else:
                print(f"[WARN] '{args.trigger}' is not allowed. Allowed for {dev}: "
                      f"{eligible_scenarios(dev) if dev in MACHINES_CONFIG else 'unknown device'}")
        except ValueError:
            print("[WARN] --trigger must look like jam:M-004")

    producer = None
    if MODE == "kafka":
        try:
            from kafka import KafkaProducer
        except ImportError:
            print("[ERROR] kafka-python is not installed. Run:  pip install kafka-python")
            return

        def to_bytes(v):
            return v.encode("utf-8") if isinstance(v, str) else json.dumps(v).encode("utf-8")

        try:
            producer = KafkaProducer(bootstrap_servers=args.broker, acks="all", retries=5,
                                     key_serializer=lambda k: k.encode("utf-8"),
                                     value_serializer=to_bytes)
        except Exception as e:                       # e.g. NoBrokersAvailable
            print(f"[ERROR] Cannot connect to Kafka at {args.broker}: {e}")
            print("        Is Kafka running?  Try:  docker compose ps")
            return
        print(f"[INFO] Connected to Kafka at {args.broker} | topic '{args.topic}'")
    elif MODE == "fabric":
        try:
            from dotenv import load_dotenv
            load_dotenv()
        except ImportError:
            print("[WARN] python-dotenv is not installed; using system environment variables only.")
        try:
            from confluent_kafka import Producer
        except ImportError:
            print("[ERROR] confluent-kafka is not installed. Run:  pip install -r requirements-fabric.txt")
            return
        try:
            fabric_conf, args.topic = fabric_config_from_env()
        except ValueError as e:
            print(f"[ERROR] {e}")
            return
        producer = Producer(fabric_conf)
        print(f"[INFO] Sending to Fabric Eventstream | topic '{args.topic}' (Ctrl+C to stop)")
    else:
        print("[INFO] Starting 10-machine IoT simulator in CONSOLE mode (Ctrl+C to stop)...")

    delivery = Counter()

    def on_delivery(err, msg):
        if err is not None:
            delivery["failed"] += 1
            if delivery["failed"] <= 3:
                print(f"[ERROR] Delivery failed: {err}")
        else:
            delivery["delivered"] += 1

    def emit(device_id, record):
        if MODE == "fabric":
            payload = record if isinstance(record, str) else json.dumps(record)
            try:
                producer.produce(args.topic, key=device_id, value=payload, on_delivery=on_delivery)
            except BufferError:                      # local queue is full: let it drain, then retry
                producer.poll(1)
                producer.produce(args.topic, key=device_id, value=payload, on_delivery=on_delivery)
            producer.poll(0)
        elif producer:
            producer.send(args.topic, key=device_id, value=record)
        else:
            print(record if isinstance(record, str) else json.dumps(record))

    n = 0
    try:
        while args.rounds == 0 or n < args.rounds:
            for device_id in MACHINES_CONFIG:
                record = generate_machine_reading(device_id)
                is_demo = DEMO_DEVICE is not None and device_id == DEMO_DEVICE
                if not is_demo and random.random() < BAD_DATA_PROBABILITY:
                    record = inject_corrupted_reading(record)
                else:
                    stats["status_" + record["status"]] += 1
                emit(device_id, record)
                if isinstance(record, dict) and random.random() < DUPLICATE_PROBABILITY:
                    emit(device_id, record)          # exact duplicate (same event_id)
                    stats["duplicates"] += 1
            if MODE == "fabric":
                producer.flush(10)
                print(f"[INFO] Round {n + 1}: delivered {delivery['delivered']}, failed {delivery['failed']} so far")
            elif producer:
                producer.flush()
                print(f"[INFO] Round {n + 1}: sent {len(MACHINES_CONFIG)} events to '{args.topic}'")
            else:
                print("-" * 75)
            n += 1
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\n[INFO] Simulator stopped safely.")
    finally:
        if producer:
            if MODE == "fabric":
                producer.flush(10)
            else:
                producer.close()
        if stats:
            print("[INFO] Summary:", dict(sorted(stats.items())))


if __name__ == "__main__":
    main()
