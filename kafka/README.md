# Kafka and ingestion

The simulator sends sensor events to a **Microsoft Fabric Eventstream** using the Kafka protocol. Spark reads them back from the same Eventstream, inside a Fabric notebook. A local Kafka in Docker is kept as a development option (see the end of this file).

**Owner:** Member 2

```
generator/simulator.py --mode fabric  ->  Eventstream (custom endpoint source)
                                              |
                                              +--> custom endpoint destination "spark_reader"  ->  Spark notebook (see processing/)
```

## Files

| File | Purpose |
|---|---|
| `fabric_consume_check.py` | Checks that events can be read back from the Eventstream (Python only, no Spark or Java) |
| `../generator/simulator.py` | The producer (`--mode fabric` sends to Fabric, `--mode kafka` sends to a local Kafka) |
| `../docker-compose.yml` | Local Kafka for development |

## 1. Set up the Eventstream (in Fabric)

1. In a Fabric workspace on a capacity or trial, create an **Eventstream**.
2. Add a **Custom endpoint** as a **source**, then **Publish**.
3. Select the source, open the **Kafka** tab, then **SAS Key Authentication**. Copy the bootstrap server, topic name and connection string.
4. Add a **Custom endpoint** as a **destination** (named `spark_reader`), connect it to the stream, and **Publish**. Its Kafka tab gives the values for reading, and its Basic page gives the consumer group.

## 2. Configure your `.env` file

Put these in the `.env` file in the repository root. **Never commit `.env`**: the connection strings are passwords.

| Variable | Used for |
|---|---|
| `FABRIC_BOOTSTRAP_SERVERS`, `FABRIC_TOPIC`, `FABRIC_CONNECTION_STRING` | Sending (source) |
| `FABRIC_CONSUME_BOOTSTRAP_SERVERS`, `FABRIC_CONSUME_TOPIC`, `FABRIC_CONSUME_CONNECTION_STRING`, `FABRIC_CONSUME_GROUP` | Reading (destination) |

Put the connection string between double quotes. If a key is ever leaked, regenerate it in Fabric.

## 3. Send events

```
cd generator
pip install -r requirements-fabric.txt
python simulator.py --mode fabric --rounds 3 --interval 0 --bad-rate 0
```

Expected output: `delivered 10`, `20`, `30` and `failed 0`. Then run it without `--rounds` to keep sending. In Fabric, select the Eventstream node and choose the JSON format to preview the events.

## 4. Check that events can be read

With the simulator running in another terminal:

```
cd kafka
pip install confluent-kafka python-dotenv
python fabric_consume_check.py --seconds 40
```

It prints one line per event (`device_id status timestamp`) and a summary at the end.

## Message format

| Part | Value |
|---|---|
| Key | `device_id` |
| Value | JSON, one reading per message |

Fields and meaning: [docs/event_schema.md](../docs/event_schema.md). Spark reads these messages in a Fabric notebook: see [processing/](../processing/).

## Status

| Item | Status |
|---|---|
| Simulator sends to the Eventstream, events visible in the preview | Verified |
| Spark notebook reads from the Eventstream (memory sink) | Verified |
| `fabric_consume_check.py` | Written, not yet run on the real Eventstream |

## Known limitations

- The Fabric trial capacity is time-limited, and notebooks stop working when it ends. Keep all code in this repository.
- It is not yet confirmed how the Eventstream and the Lakehouse handle the deliberately broken messages (invalid JSON, wrong types). Test with `--bad-rate 0` first, then increase it.
- Events arrive only while the simulator is running.

## Local alternative (development only)

Run Kafka in Docker from the repository root. This Kafka is reachable only from the same machine, not from Fabric or other computers.

```
docker compose up -d kafka
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic iot.raw --partitions 3 --bootstrap-server localhost:9092
cd generator
python simulator.py --mode kafka
```

Stop it with `docker compose stop kafka`.
