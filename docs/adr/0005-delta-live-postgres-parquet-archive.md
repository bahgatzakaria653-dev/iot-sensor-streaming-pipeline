# 0005. Delta tables in the Lakehouse are the live store; Postgres and Parquet are the archive

- **Status:** Accepted
- **Date:** 2026-12-14
- **Deciders:** storage owner, with the processing and dashboard owners

## Context

The repository contains two storage designs, from two stages of the project.

**The live one.** The notebook creates four Delta tables in the Fabric Lakehouse with
`CREATE TABLE IF NOT EXISTS ... USING DELTA` from the `TABLES` dict: `clean_events`, `rejected_events`,
`alerts`, `agg_1min`. The streams write to them with `MERGE` and `append`. Power BI reads them through the
Lakehouse SQL analytics endpoint, and the README says everything runs in Fabric except the simulator.

**The older one.** `storage/init/01_tables.sql` defines the same four tables in PostgreSQL 16, started by
`docker-compose.yml` with `storage/init` mounted as an init directory, configured from
`POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` in `.env`. `storage/README.md` explains loading CSV
exports of the four tables into it with `\copy`, and gives row counts for one snapshot (4108, 63, 27, 130).
`storage/archive_to_parquet.py` then reads Postgres and writes a Parquet archive into `data/bronze`
(raw rejected messages) and `data/silver` (clean readings partitioned by date), with Postgres holding
`alerts` and `agg_1min` as the "gold" layer.

The README already states the truth about the second one: "The PostgreSQL and Grafana services in that
file are not part of the current design."

## Decision

The Lakehouse Delta tables are the **only live store**. Everything that reads current data reads Delta:
the aggregate stream reads `clean_events`, Power BI reads all four tables.

PostgreSQL and the Parquet archive stay in the repository as an **archive and handoff path**, fed by hand
from CSV exports of the Delta tables. They are not written by the pipeline and they are not in the path
of any live query. The dashboard is Power BI, not Grafana; the Grafana service in `docker-compose.yml`
has no dashboards defined anywhere in the repository.

## Consequences

- One writer, one reader, one source of truth. There is no dual write, so there is no reconciliation
  problem between two live stores.
- The Postgres copy is a snapshot of one moment, not a replica. It is as fresh as the last manual
  `\copy`, and the row counts in `storage/README.md` are a record of one such snapshot. Nothing in the
  pipeline keeps it current.
- **The two schemas have already drifted, and the `alerts` table is where it shows.**
  `storage/init/01_tables.sql` gives `alerts` the primary key `(event_id, sensor)`, while the notebook's
  `ALERT_KEYS` and `MERGE` use `(device_id, sensor, severity, alert_minute)`. A minute in which a machine
  crosses a limit therefore holds one row in Delta and can hold several in Postgres, and the Postgres
  table cannot express the cooldown. `clean_events`, `rejected_events` and `agg_1min` keys do match.
  Fixing this means changing `01_tables.sql` and recreating the database (`docker compose down -v`), which
  the README already warns about.
- The Parquet archive inherits that drift, because it is exported from Postgres and not from the
  Lakehouse. `archive_to_parquet.py` also rewrites `data/silver/clean_events` from scratch on every run
  (`shutil.rmtree` then `to_parquet`), so it is a snapshot too, and it exports only `clean_events` and
  `rejected_events`; `alerts` and `agg_1min` never reach Parquet.
- The storage stage of the project still has something to show: a relational schema with keys and upsert
  semantics, a documented load path, and a layered Parquet archive. That was the point of keeping it.
- Two stores mean two places where a column can be added. The Delta tables have evolved (the notebook's
  reset note mentions new columns in `clean_events`, `alerts` and `agg_1min`); `01_tables.sql` has to be
  edited by hand to follow, and nothing checks that it did.
- Postgres on Azure (Flexible Server) is described in `storage/README.md` as planned, with Spark writing
  to it directly. That would turn Postgres into a second live store and reopen this decision.

## Alternatives considered

- **PostgreSQL as the live store, written by Spark over JDBC.** This is the original design in
  `docker-compose.yml` and `01_tables.sql`. Rejected: a JDBC write per micro-batch cannot do the Delta
  `MERGE` on `event_id`, so duplicate handling and the alert cooldown would move into SQL the notebook
  does not have; it also puts a database outside Fabric in the path of every batch, and Power BI would
  read across two systems.
- **Dual write, Delta and Postgres from the same batch.** Rejected: two writes per batch that can fail
  independently, with no transaction across them, for a copy nothing queries live.
- **Lakehouse only, delete the Postgres and Parquet work.** Rejected: it throws away a completed part of
  the project, and the archive path is the only thing that shows the data outside Fabric.
- **Parquet archive exported from the Lakehouse instead of Postgres.** Better, and it would remove one
  copy and the schema drift. Not done: `archive_to_parquet.py` already exists against Postgres, and
  exporting from the Lakehouse needs the export step inside Fabric rather than a local script.
