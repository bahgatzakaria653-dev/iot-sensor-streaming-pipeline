# 0006. Build the one-minute aggregate as its own streaming query, not inside `process_batch`

- **Status:** Accepted
- **Date:** 2026-12-14
- **Deciders:** processing owner

## Context

`agg_1min` holds, per machine and per 1-minute window: `n_events`, `n_alerts`, and the average, minimum
and maximum of each of the eight sensors. It has to be built from validated readings only, and it has to
survive readings that arrive a little out of order.

The obvious place to build it is inside `process_batch`, which already has the clean readings of the
batch in hand. That is not possible without giving up the window: `foreachBatch` runs a **batch** job, so a
`withWatermark` inside it has no memory from one micro-batch to the next. Each 10-second batch would
aggregate only the readings inside itself, and a 1-minute window would be assembled from six unrelated
partial answers, with no way to know when a window is complete.

## Decision

The aggregate is a second Structured Streaming query, defined in section 10 of the notebook:

```python
agg_stream = (spark.readStream.table("clean_events")
              .withWatermark("event_time", WATERMARK)
              .groupBy(F.window("event_time", "1 minute").alias("w"), "device_id")
              .agg(...)
              .select(...))

agg_writer = (agg_stream.writeStream.format("delta").outputMode("append")
              .option("checkpointLocation", AGG_CHECKPOINT))
agg_writer = agg_writer.trigger(availableNow=True) if not ALWAYS_ON else agg_writer.trigger(processingTime="10 seconds")
agg_query = agg_writer.toTable("agg_1min")
```

It reads the **table** `clean_events` as a stream, not the Kafka source, so it can only ever see readings
that already passed validation and de-duplication. It has its own checkpoint, `iot_agg_v3`, separate from
the ingestion checkpoint `iot_ingest_v3`. Windows are 1 minute, the watermark is 120 seconds, and the
output mode is append: a window is written once, when the watermark passes its end.

## Consequences

- State lives across batches, which is what makes a 1-minute window correct. The watermark advances with
  the stream instead of restarting every 10 seconds.
- The two stages fail independently. If the aggregate query dies, ingestion keeps writing `clean_events`
  and the aggregate catches up from its checkpoint when it restarts. If ingestion dies, the aggregate
  simply has nothing new to read. A problem in one does not corrupt the other's position.
- The pipeline now has two queries to start and two to stop (`query` and `agg_query`, section 12 of the
  notebook). Starting only the first gives clean tables and an empty `agg_1min`, which is a realistic way
  to lose ten minutes before a demo.
- The aggregate is 2 to 3 minutes behind the newest reading, because a window is only written after the
  120-second watermark passes it. This is a property of the design, not a bug; the README says so.
- Because it reads a Delta table, the aggregate sees `clean_events` through its own checkpoint. The
  ingestion `MERGE` is insert-only, so a new version of the table only ever adds rows and the aggregate
  does not re-read old ones. A change to `clean_events` that rewrote existing rows (an `UPDATE`, or a
  `MERGE ... whenMatchedUpdate`) would be seen by the aggregate as new data.
- The aggregate inherits the `n_alerts` limitation: it sums a column that is counted per batch, so a fault
  spanning several batches inflates `n_alerts` for that minute even though `alerts` holds one row.
- `agg_1min` is append-only, so a correction means recomputing from `clean_events`, not editing a window.
  Its own checkpoint protects it from rewriting a window, and also means a fresh checkpoint starts a
  fresh run rather than rebuilding history.
- With `ALWAYS_ON = False`, section 10 waits for the ingestion query to finish (`query.awaitTermination()`)
  before the aggregate starts, so a one-shot run aggregates everything the ingestion just wrote and then
  stops.

## Alternatives considered

- **Aggregate inside `process_batch`, grouping the batch's own rows by minute.** Simplest to write, and
  wrong: no cross-batch state, no watermark, partial windows, and a window would be written several times.
- **Maintain the window by hand in a Delta table (read, merge, write) inside `process_batch`.** Rejected:
  it re-implements stateful streaming with a read-modify-write per batch, which is exactly what `MERGE`
  and a watermark already do correctly, and it would put the aggregate in the ingestion path.
- **A scheduled batch job that recomputes `agg_1min` from `clean_events` every few minutes.** It would be
  idempotent and easy to reason about, but it is not streaming, it needs a scheduler the project does not
  have, and the dashboard would go stale between runs.
- **Let Power BI aggregate the readings itself.** Rejected: the aggregate is a required output table, and
  a dashboard that sums 3,000+ readings per refresh is slower and hides the streaming work.
