# 0003. At-least-once delivery, made safe by MERGE on natural keys and a checkpoint

- **Status:** Accepted
- **Date:** 2026-12-14
- **Deciders:** processing owner

## Context

Spark Structured Streaming gives at-least-once processing by default: a micro-batch can be replayed
after a failure, so the same rows can reach a write twice. The notebook writes to four Delta tables, and
a wrong choice here shows up as duplicated readings or duplicated alerts in a demo.

The actual machinery, from `processing/IoT_Spark_Processing.ipynb`:

- the stream runs `foreachBatch(process_batch)` every 10 seconds with
  `maxOffsetsPerTrigger=5000` and `checkpointLocation = Files/checkpoints/iot_ingest_v3`;
- inside one batch, `process_batch` performs **three separate MERGE writes**, in this order:
  `rejected_events` on `(kafka_partition, kafka_offset)`, `clean_events` on `event_id`, then `alerts` on
  `(device_id, sensor, severity, alert_minute)`;
- before any write, `alerts` is filtered with a `left_anti` join against the current `alerts` table, so
  only alerts that are really new survive, and `n_alerts` in `clean_events` counts those new rows only;
- the 1-minute aggregate is a second query with its own checkpoint,
  `Files/checkpoints/iot_agg_v3`, and it only ever appends.

## Decision

Accept **at-least-once** processing, and make it harmless with idempotent upserts:

1. Every table has a natural key that a replay cannot violate, and every write is a Delta `MERGE` on
   that key. `upsert()` uses `whenNotMatchedInsertAll()`, so a replayed row is skipped instead of
   inserted twice.
2. Offsets come from the Spark checkpoint, not from a consumer group commit, so a restart resumes where
   the last completed batch ended.
3. The alert cooldown is enforced in two places: inside the batch by a window function, and across
   batches by the `left_anti` join before the MERGE. A replayed batch therefore finds its alerts already
   in the table and adds none.
4. Write order is deliberate: `clean_events` before `alerts`. If a batch dies between the two writes,
   the alerts are still missing, so the retry computes them again and inserts them. The reverse order
   would leave clean rows pointing at alerts that were never written.

The project does **not** claim exactly-once processing, and does not claim crash safety. It claims that
replaying a batch does not duplicate a row that already carries its key.

## Consequences

- A crash between the three MERGEs leaves a partial batch: rejected messages and clean readings written,
  alerts not yet. Nothing repairs that except the retry, which Spark performs on restart. If the stream is
  never restarted, the alerts for that batch are simply missing, and nothing in the repository detects the
  gap. `clean_events.n_alerts` for those readings says a number of alerts that the `alerts` table does not
  contain.
- The three writes are three separate transactions. There is no atomic batch across tables and no Delta
  `txnAppId`/`txnVersion` idempotency in play. `MERGE` is what makes a replay safe, not a transaction log.
- `clean_events` is insert-only on its key: `upsert()` is called without `update=True`, so a later reading
  that reuses an existing `event_id` is ignored, not corrected. The `event_id` is a UUID4, so this only
  matters if a producer reuses IDs.
- `n_alerts` is counted per batch, not per minute. A fault that stays over its limit across several
  10-second batches is counted again in each of them, so `agg_1min.n_alerts` can exceed the number of rows
  in `alerts` for that minute. This is a known limitation, listed in `processing/README.md`; it is an
  over-count of a derived number, not a duplicated alert.
- `agg_1min` appends. Its safety comes from its own checkpoint: the aggregate query never rewrites a
  window it already wrote. If `AGG_CHECKPOINT` is changed while `agg_1min` keeps its rows, the new run
  starts over and the windows it emits again are appended a second time. The reset instructions in
  section 2 of the notebook (drop the tables, then use new checkpoint folders) exist for that reason.
- Recovery is manual and visible: section 8 of the notebook (one batch, up to 200 messages) shows the full
  error that a running stream hides, and section 11 prints the table counts and the reasons. There is no
  alerting on the pipeline itself.

## Alternatives considered

- **Kafka transactions with `read_committed` on the reader.** Rejected: it gives exactly-once between
  Kafka and the checkpoint, not between three Delta tables, and it needs a transactional producer and
  consumer settings the Eventstream path does not use.
- **Delta idempotent writes (`txnAppId` + `txnVersion`) on the batch.** Rejected: it protects a single
  write against a replay, which the `MERGE` already does, and it still cannot make three tables atomic.
- **One wide MERGE writing all four tables.** Not possible: they are different tables with different keys.
- **Land the raw messages in a bronze Delta table first, then rebuild the four tables in batch.** That is
  the honest way to get exactly-once and replayability, and it is what a production version would do.
  Rejected for this project: it doubles the storage and adds a third streaming query, and the demo does
  not need to rebuild history. `rejected_events.raw_json` already keeps the broken messages.
