# Kafka and ingestion

Apache Kafka runs from the main `docker-compose.yml` in the root of this repository. It receives the simulator's events in the topic `iot.raw`.

**Owner:** Member 2

## Start

Run these commands from the repository root. Docker Desktop must be running.

```
docker compose up -d kafka
docker compose ps
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic iot.raw --partitions 3 --bootstrap-server localhost:9092
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

`docker compose up -d kafka` starts only Kafka, without Postgres or Grafana.

## Check that messages arrive

Terminal 1 (watch the topic):

```
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --topic iot.raw --from-beginning --bootstrap-server localhost:9092
```

Terminal 2 (send events from the simulator):

```
cd generator
pip install -r requirements.txt
python simulator.py --mode kafka
```

JSON events should appear in terminal 1. Stop the simulator with `Ctrl + C`.

## Connection details for other components

| Setting | Value |
|---|---|
| Broker | `localhost:9092` |
| Topic | `iot.raw` |
| Message key | `device_id` |
| Message value | JSON, one event per message |

## Stop

```
docker compose stop kafka
```

Use `docker compose down` to remove the container too. After `down` the topic must be created again.

## Status

Verified locally: simulator messages arrive in `iot.raw`.

## Open question

`.env.example` contains `KAFKA_TOPIC=sensor-events`, but the simulator and these instructions use `iot.raw`. The team should agree on one topic name before the stream-processing job is built.
