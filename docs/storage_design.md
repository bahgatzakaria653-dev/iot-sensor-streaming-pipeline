# Storage design

> **Status: in use.** One live store, one archive. The decisions behind this are in
> [adr/0005](adr/0005-delta-live-postgres-parquet-archive.md); this page is how the pieces fit.

## 1. The live store: four Delta tables in the Lakehouse

Everything the pipeline reads and writes at runtime is a Delta table in the Fabric Lakehouse. The
notebook creates them with `CREATE TABLE IF NOT EXISTS ... USING DELTA` from the `TABLES` dict, so
running it twice does not touch existing tables.

| Table | One row per | Key the `MERGE` uses | Written by |
|---|---|---|---|
| `clean_events` | valid reading | `event_id` | ingestion stream, `whenNotMatchedInsertAll` |
| `rejected_events` | rejected message | `kafka_partition`, `kafka_offset` | ingestion stream, insert only |
| `alerts` | machine, sensor, severity and minute | `device_id`, `sensor`, `severity`, `alert_minute` | ingestion stream, insert only |
| `agg_1min` | machine and 1-minute window | none, the aggregate stream appends | aggregate stream |

Two streams write here, with separate checkpoints (`iot_ingest_v3`, `iot_agg_v3`). The ingestion stream
writes the first three tables inside `process_batch`, in that order; the aggregate stream reads
`clean_events` and appends to `agg_1min`. Nothing else writes to the Lakehouse.

Readers: Power BI through the Lakehouse SQL analytics endpoint, and the aggregate stream, which reads
`clean_events` as a stream. The notebook's own monitoring cells count the tables directly.

Delta gives three things this project needs and a plain Parquet folder does not: `MERGE` on a key, a
schema the notebook can query as a table, and a table a streaming query can read incrementally.

## 2. The PostgreSQL archive

`storage/init/01_tables.sql` defines the same four tables for PostgreSQL 16. `docker-compose.yml` starts
the container with `storage/init` mounted at `/docker-entrypoint-initdb.d`, so the script runs the first
time the database is created, and takes its credentials from `POSTGRES_USER`, `POSTGRES_PASSWORD` and
`POSTGRES_DB` in `.env`.

**This database is not written by the pipeline.** Data gets in by hand: the four tables are exported
from the Lakehouse as CSV, copied into the container, and loaded with `\copy`. The exact commands and
one snapshot's row counts (4108 clean, 63 rejected, 27 alerts, 130 aggregate rows) are in
[../storage/README.md](../storage/README.md).

So the Postgres copy is a **snapshot of one moment**, not a replica. It is as fresh as the last load.
Nothing reconciles it with the Lakehouse, and no query in the project reads it.

### The keys do not fully agree

| Table | Delta key | Postgres primary key | Match |
|---|---|---|---|
| `clean_events` | `event_id` | `event_id` | yes |
| `rejected_events` | `kafka_partition`, `kafka_offset` | `kafka_partition`, `kafka_offset` | yes |
| `agg_1min` | `window_start`, `device_id` | `window_start`, `device_id` | yes |
| `alerts` | `device_id`, `sensor`, `severity`, `alert_minute` | `event_id`, `sensor` | **no** |

The `alerts` mismatch is real and has consequences. In Delta, one minute holds at most one row per
machine, sensor and severity, because that is the cooldown. In Postgres the primary key is
`(event_id, sensor)`, which allows several rows for the same machine, sensor and minute, one per
reading. The Postgres table therefore cannot express the cooldown, and the same export loaded into it
can hold more alert rows than the Lakehouse does. Loading the same CSV twice does stop at that primary
key, but two different readings that raise the same alert in the same minute both land as separate rows,
so the cooldown is not represented at all.

Fixing it means changing the primary key in `01_tables.sql` to
`(device_id, sensor, severity, alert_minute)` and recreating the database: the files in `init/` only run
when the database is created, so `docker compose down -v` then `docker compose up -d postgres` is the
only way to apply it. That deletes whatever is in there.

## 3. The Parquet archive

`storage/archive_to_parquet.py` reads Postgres and writes Parquet under `data/`:

| Layer | Path | Content |
|---|---|---|
| Bronze | `data/bronze/rejected_events/rejected_events.parquet` | Rejected messages with their raw JSON, as received |
| Silver | `data/silver/clean_events/` | Validated readings, one folder per event date |
| Gold | Postgres: `alerts`, `agg_1min` | Alerts and aggregates, left in the database |

Three things about this script are worth knowing:

- It reads **Postgres**, not the Lakehouse. It is a third copy of a snapshot of a snapshot, and it
  inherits the `alerts` key mismatch above.
- Every run deletes `data/silver/clean_events` first (`shutil.rmtree`) and writes it again, so the
  archive is a snapshot and reruns do not stack up. Bronze is a single Parquet file that each run
  overwrites, so it is a snapshot too.
- It exports only `clean_events` and `rejected_events`. `alerts` and `agg_1min` never reach Parquet.

`data/bronze` and `data/silver` are git-ignored apart from their `.gitkeep` files, so the archive never
lands in the repository.

## 4. What is not built

- **Spark does not write to Postgres.** There is no JDBC write in the notebook. The path from the
  Lakehouse to Postgres is a manual CSV export and `\copy`.
- **There is no scheduled export.** Nothing runs `archive_to_parquet.py` on a timer.
- **Postgres on Azure is planned, not built.** `storage/README.md` describes Azure Database for
  PostgreSQL Flexible Server so Spark could write to it directly. If that happens, Postgres becomes a
  second live store and [adr/0005](adr/0005-delta-live-postgres-parquet-archive.md) has to be revisited.
- **Grafana is unused.** `docker-compose.yml` starts a Grafana container and `.env.example` carries its
  admin credentials, but the repository holds no dashboards for it. The dashboard is the Power BI report
  in `dashboard/`.

## 5. If the archive needs to be real

The smallest honest change is to export from the Lakehouse instead of from Postgres: read the four Delta
tables and write Parquet straight to `data/`, which removes one copy and the key mismatch. After that,
fixing `01_tables.sql` and reloading gives a Postgres copy that matches Delta row for row. Both are
changes to `storage/`, and neither touches the streaming pipeline.
