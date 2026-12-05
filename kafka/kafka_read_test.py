"""
First Spark test: read the simulator's messages from Kafka and print them.
This proves the Spark <-> Kafka connection works. It does NOT validate or store anything yet.

Before running:
  1. Kafka is running and the simulator is sending:  python simulator.py --mode kafka
  2. Java 17 (or 11) is installed:                    java -version
  3. PySpark is installed:                            pip install pyspark

Run:   python kafka_read_test.py                    (local Kafka)
       python kafka_read_test.py --source fabric    (Microsoft Fabric Eventstream, see below)
Stop:  Ctrl + C

For --source fabric, add these to your .env file (never commit it). Get the values from the Eventstream's
custom endpoint DESTINATION -> Kafka tab -> SAS Key Authentication:
  FABRIC_CONSUME_BOOTSTRAP_SERVERS=...
  FABRIC_CONSUME_TOPIC=...
  FABRIC_CONSUME_CONNECTION_STRING="..."
  FABRIC_CONSUME_GROUP=...      (optional: the consumer group shown on the Basics page)
The first run downloads the Kafka connector from the internet, so it takes a minute.
"""
import argparse
import os

import pyspark
from pyspark.sql import SparkSession

ap = argparse.ArgumentParser()
ap.add_argument("--broker", default="localhost:9092")
ap.add_argument("--topic", default="iot.raw")
ap.add_argument("--from-beginning", action="store_true", help="read old messages too")
ap.add_argument("--source", choices=["local", "fabric"], default="local")
args, _ = ap.parse_known_args()

kafka_options = {"kafka.bootstrap.servers": args.broker, "subscribe": args.topic}
if args.source == "fabric":
    try:
        from dotenv import load_dotenv
        load_dotenv()
    except ImportError:
        print("[WARN] python-dotenv is not installed (pip install python-dotenv); using system environment only.")
    names = ["FABRIC_CONSUME_BOOTSTRAP_SERVERS", "FABRIC_CONSUME_TOPIC", "FABRIC_CONSUME_CONNECTION_STRING"]
    missing = [n for n in names if not (os.environ.get(n) or "").strip()]
    if missing:
        raise SystemExit("[ERROR] Missing in .env: " + ", ".join(missing))
    connection = os.environ["FABRIC_CONSUME_CONNECTION_STRING"].strip()
    kafka_options = {
        "kafka.bootstrap.servers": os.environ["FABRIC_CONSUME_BOOTSTRAP_SERVERS"].strip(),
        "subscribe": os.environ["FABRIC_CONSUME_TOPIC"].strip(),
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": ("org.apache.kafka.common.security.plain.PlainLoginModule required "
                                   'username="$ConnectionString" password="' + connection + '";'),
    }
    group = (os.environ.get("FABRIC_CONSUME_GROUP") or "").strip()
    if group:
        kafka_options["kafka.group.id"] = group
    args.topic = kafka_options["subscribe"]

# The Kafka connector must match the installed Spark version.
# Spark 3.x uses Scala 2.12, Spark 4.x uses Scala 2.13.
spark_version = pyspark.__version__
scala = "2.13" if int(spark_version.split(".")[0]) >= 4 else "2.12"
connector = f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{spark_version}"
print(f"[INFO] Spark {spark_version} -> using connector {connector}")

spark = (SparkSession.builder
         .appName("kafka-read-test")
         .config("spark.jars.packages", connector)
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

reader = spark.readStream.format("kafka")
for key, value in kafka_options.items():
    reader = reader.option(key, value)
raw = reader.option("startingOffsets", "earliest" if args.from_beginning else "latest").load()

# Kafka gives key and value as bytes: turn them into text so we can read them.
messages = raw.selectExpr("CAST(key AS STRING) AS device_key",
                          "CAST(value AS STRING) AS json_text",
                          "partition", "offset")

query = (messages.writeStream
         .format("console")
         .option("truncate", "false")
         .option("numRows", 20)
         .start())
print(f"[INFO] Reading topic '{args.topic}' ({args.source}). Press Ctrl+C to stop.")
query.awaitTermination()
