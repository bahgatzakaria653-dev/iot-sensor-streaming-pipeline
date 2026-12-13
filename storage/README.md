# storage

PostgreSQL schema, Parquet archive, and the scripts that load and archive data.

## What is here

| Path | Purpose |
|---|---|
| `init/01_tables.sql` | Creates the 4 tables. Runs automatically the first time the Postgres container is created. |
| `archive_to_parquet.py` | Exports data from Postgres to Parquet files in `data/bronze` and `data/silver`. |
| `../data/bronze`, `../data/silver` | Parquet archive folders (contents are git-ignored, only `.gitkeep` is tracked). |

## Tables

| Table | Holds | Primary key |
|---|---|---|
| `clean_events` | Valid readings (one column per sensor, `NULL` if the machine does not have it) | `event_id` |
| `rejected_events` | Invalid messages with the rejection reason and raw JSON | `(kafka_partition, kafka_offset)` |
| `alerts` | Readings that passed a warning or critical limit | `(event_id, sensor)` |
| `agg_1min` | Per-machine, per-minute average / min / max of every sensor | `(window_start, device_id)` |

The primary keys make UPSERT possible:

```sql
INSERT INTO alerts (...) VALUES (...)
ON CONFLICT (event_id, sensor) DO NOTHING;
```

## Run Postgres locally

Prerequisites: Docker Desktop running, and a `.env` file (copy `.env.example`).

```powershell
copy .env.example .env
docker compose up -d postgres
docker compose ps
```

Check the tables:

```powershell
docker compose exec postgres psql -U iot_user -d iot_pipeline -c "\dt"
```

Connection details (local, from `.env.example`): host `localhost`, port `5432`, database `iot_pipeline`, user `iot_user`.
Never commit real passwords or cloud credentials. Keep them in `.env`.

> The files in `init/` run only when the database is created for the first time.
> After changing `01_tables.sql`, recreate the database (this deletes its data):
> `docker compose down -v` then `docker compose up -d postgres`.

## Load the sample CSV files

The handoff CSVs (from the Spark/Fabric export) can be loaded with `docker cp` and `\copy`.
Example for one table (repeat for `rejected_events`, `alerts`, `agg_1min`):

```powershell
docker cp "<path>\clean_events.csv" iot-postgres:/tmp/clean_events.csv
docker compose exec postgres psql -U iot_user -d iot_pipeline -c "\copy clean_events FROM '/tmp/clean_events.csv' WITH (FORMAT csv, HEADER true)"
```

Expected row counts for the export snapshot:

| Table | Rows |
|---|---|
| `clean_events` | 4108 |
| `rejected_events` | 63 |
| `alerts` | 27 |
| `agg_1min` | 130 |

## Parquet archive (Bronze / Silver / Gold)

| Layer | Where | Content |
|---|---|---|
| Bronze | `data/bronze/rejected_events` | Raw JSON of rejected messages, as received |
| Silver | `data/silver/clean_events` | Validated readings, partitioned by date |
| Gold | Postgres: `alerts`, `agg_1min` | Alerts and aggregates ready for the dashboard |

Create the archive:

```powershell
pip install pandas pyarrow "psycopg[binary]"
python storage/archive_to_parquet.py
```

Read it back:

```python
import pandas as pd
df = pd.read_parquet("data/silver/clean_events")
print(len(df))
```

## Cloud

Postgres on Azure (Azure Database for PostgreSQL, Flexible Server) is planned so Spark on Fabric can write to it.
Steps and connection details will be added here once the server exists (without passwords).
