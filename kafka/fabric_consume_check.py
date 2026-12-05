"""
Checks that events reach your Fabric Eventstream and can be READ through its Kafka endpoint.
No Spark and no Java needed - just Python.

Setup: add these to your .env file (values come from the Eventstream's custom endpoint DESTINATION,
Kafka tab -> SAS Key Authentication; the consumer group is on the Basic page):
  FABRIC_CONSUME_BOOTSTRAP_SERVERS=...
  FABRIC_CONSUME_TOPIC=...
  FABRIC_CONSUME_CONNECTION_STRING="..."
  FABRIC_CONSUME_GROUP=...          (optional)

Install: pip install confluent-kafka python-dotenv
Run:     python fabric_consume_check.py             (waits up to 30 seconds, prints what arrives)
         python fabric_consume_check.py --seconds 60 --max-messages 50
Start the simulator in another window:  python simulator.py --mode fabric
"""
import argparse
import json
import os
import time
from collections import Counter

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    print("[WARN] python-dotenv is not installed; using system environment variables only.")

ap = argparse.ArgumentParser()
ap.add_argument("--seconds", type=int, default=30, help="how long to wait for messages")
ap.add_argument("--max-messages", type=int, default=20, help="stop after this many messages")
args, _ = ap.parse_known_args()


def config_from_env(env=None):
    env = os.environ if env is None else env
    names = ["FABRIC_CONSUME_BOOTSTRAP_SERVERS", "FABRIC_CONSUME_TOPIC", "FABRIC_CONSUME_CONNECTION_STRING"]
    values = {n: (env.get(n) or "").strip() for n in names}
    missing = [n for n in names if not values[n]]
    if missing:
        raise ValueError("Missing in .env: " + ", ".join(missing))
    conf = {
        "bootstrap.servers": values["FABRIC_CONSUME_BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "$ConnectionString",
        "sasl.password": values["FABRIC_CONSUME_CONNECTION_STRING"],
        "group.id": (env.get("FABRIC_CONSUME_GROUP") or "").strip() or "fabric-consume-check",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "session.timeout.ms": 30000,
    }
    return conf, values["FABRIC_CONSUME_TOPIC"]


def main():
    try:
        from confluent_kafka import Consumer
    except ImportError:
        raise SystemExit("[ERROR] confluent-kafka is not installed. Run:  pip install confluent-kafka python-dotenv")
    try:
        conf, topic = config_from_env()
    except ValueError as e:
        raise SystemExit(f"[ERROR] {e}")

    consumer = Consumer(conf)
    consumer.subscribe([topic])
    print(f"[INFO] Listening on '{topic}' for up to {args.seconds}s (max {args.max_messages} messages)...")
    counts = Counter()
    deadline = time.time() + args.seconds
    try:
        while time.time() < deadline and counts["messages"] < args.max_messages:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                counts["errors"] += 1
                print(f"[ERROR] {msg.error()}")
                continue
            counts["messages"] += 1
            raw = msg.value().decode("utf-8", errors="replace")
            try:
                e = json.loads(raw)
                print(f"{e.get('device_id')}  {e.get('status')}  {e.get('timestamp')}")
            except (ValueError, AttributeError):
                counts["not_json"] += 1
                print(f"NOT VALID JSON: {raw[:60]}")
    finally:
        consumer.close()
    print("[INFO] Done:", dict(counts) or "no messages arrived")
    if not counts["messages"]:
        print("[HINT] Nothing arrived. Is the simulator running (python simulator.py --mode fabric)? "
              "Is the Eventstream published and the destination connected?")


if __name__ == "__main__":
    main()
