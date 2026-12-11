-- IoT Monitoring Pipeline
-- PostgreSQL table definitions based on the Spark schemas supplied by the project team.
-- Run this script in the target PostgreSQL database (for example: iot_monitoring).

CREATE TABLE IF NOT EXISTS clean_events (
    event_id       TEXT,
    device_id      TEXT,
    machine_type   TEXT,
    event_time     TIMESTAMP,
    kafka_time     TIMESTAMP,
    status         TEXT,
    n_alerts       BIGINT,
    temperature    DOUBLE PRECISION,
    vibration      DOUBLE PRECISION,
    pressure       DOUBLE PRECISION,
    rpm            DOUBLE PRECISION,
    current        DOUBLE PRECISION,
    voltage        DOUBLE PRECISION,
    flow_rate      DOUBLE PRECISION,
    torque         DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS rejected_events (
    kafka_partition INTEGER,
    kafka_offset    BIGINT,
    kafka_time      TIMESTAMP,
    reason          TEXT,
    device_id       TEXT,
    raw_json        TEXT
);

CREATE TABLE IF NOT EXISTS alerts (
    event_id      TEXT,
    device_id     TEXT,
    event_time    TIMESTAMP,
    sensor        TEXT,
    value         DOUBLE PRECISION,
    severity      TEXT,
    alert_minute  TIMESTAMP
);

CREATE TABLE IF NOT EXISTS agg_1min (
    window_start       TIMESTAMP,
    window_end         TIMESTAMP,
    device_id          TEXT,
    n_events           BIGINT,
    n_alerts           BIGINT,

    avg_temperature    DOUBLE PRECISION,
    min_temperature    DOUBLE PRECISION,
    max_temperature    DOUBLE PRECISION,

    avg_vibration      DOUBLE PRECISION,
    min_vibration      DOUBLE PRECISION,
    max_vibration      DOUBLE PRECISION,

    avg_pressure       DOUBLE PRECISION,
    min_pressure       DOUBLE PRECISION,
    max_pressure       DOUBLE PRECISION,

    avg_rpm            DOUBLE PRECISION,
    min_rpm            DOUBLE PRECISION,
    max_rpm            DOUBLE PRECISION,

    avg_current        DOUBLE PRECISION,
    min_current        DOUBLE PRECISION,
    max_current        DOUBLE PRECISION,

    avg_voltage        DOUBLE PRECISION,
    min_voltage        DOUBLE PRECISION,
    max_voltage        DOUBLE PRECISION,

    avg_flow_rate      DOUBLE PRECISION,
    min_flow_rate      DOUBLE PRECISION,
    max_flow_rate      DOUBLE PRECISION,

    avg_torque         DOUBLE PRECISION,
    min_torque         DOUBLE PRECISION,
    max_torque         DOUBLE PRECISION
);

-- Intentionally no primary keys or unique constraints are defined yet.
-- Confirm the actual uniqueness rules and duplicate-handling strategy before adding them.
