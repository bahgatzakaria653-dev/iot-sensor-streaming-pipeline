"""Export Postgres data to the Parquet archive.

Bronze: raw JSON of rejected messages  -> data/bronze/rejected_events
Silver: validated readings (by date)   -> data/silver/clean_events

Run from the project root:
    python storage/archive_to_parquet.py

Connection settings come from environment variables or the local .env file
(POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_DB). Optional: POSTGRES_HOST, POSTGRES_PORT.
For a cloud database set POSTGRES_HOST (and POSTGRES_SSLMODE=require).
"""
import os
import shutil
from pathlib import Path

import pandas as pd
import psycopg

ROOT = Path(__file__).resolve().parent.parent


def load_env(path=ROOT / ".env"):
    """Read KEY=VALUE lines from .env (only fills variables that are not already set)."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())


def connect():
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        sslmode=os.getenv("POSTGRES_SSLMODE", "prefer"),
    )


def read_table(conn, table):
    with conn.cursor() as cur:
        cur.execute(f"SELECT * FROM {table}")
        columns = [c.name for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=columns)


def main():
    load_env()
    with connect() as conn:
        clean = read_table(conn, "clean_events")
        rejected = read_table(conn, "rejected_events")

    # Silver: clean readings, one folder per day
    silver_dir = ROOT / "data" / "silver" / "clean_events"
    shutil.rmtree(silver_dir, ignore_errors=True)  # each run is a fresh snapshot, so reruns do not duplicate rows
    silver_dir.mkdir(parents=True, exist_ok=True)
    if not clean.empty:
        clean["event_date"] = pd.to_datetime(clean["event_time"]).dt.date.astype(str)
        clean.to_parquet(silver_dir, partition_cols=["event_date"], index=False)
    print(f"silver/clean_events: {len(clean)} rows")

    # Bronze: raw rejected messages
    bronze_dir = ROOT / "data" / "bronze" / "rejected_events"
    bronze_dir.mkdir(parents=True, exist_ok=True)
    if not rejected.empty:
        rejected.to_parquet(bronze_dir / "rejected_events.parquet", index=False)
    print(f"bronze/rejected_events: {len(rejected)} rows")

    # Read back to verify
    if not clean.empty:
        check = pd.read_parquet(silver_dir)
        print(f"read back silver: {len(check)} rows (should equal {len(clean)})")


if __name__ == "__main__":
    main()
