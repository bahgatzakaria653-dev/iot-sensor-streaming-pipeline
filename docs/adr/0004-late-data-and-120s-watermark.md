# 0004. 120 seconds of lateness, used as both the rejection limit and the watermark

- **Status:** Accepted
- **Date:** 2026-12-14
- **Deciders:** processing owner

## Context

Readings carry their own event time in `timestamp`, and they can arrive out of order or late: the
simulator runs on a laptop over a home connection, and the Eventstream buffers. Two numbers in the
notebook decide what happens to a late reading:

- `LATE_SECONDS = 120`, used by the `late_event` validation rule:
  `unix_timestamp(kafka_time) - unix_timestamp(event_time) > 120`;
- `WATERMARK = f"{LATE_SECONDS} seconds"`, used by the aggregate query:
  `.withWatermark("event_time", WATERMARK)` before `groupBy(window("event_time", "1 minute"), "device_id")`.

They are the same constant on purpose, and the notebook says so in a comment: a reading that reaches
Kafka more than 120 seconds after it happened is already rejected as `late_event`, so waiting 120 seconds
in the aggregate never drops a reading that validation kept.

## Decision

Lateness is measured against `kafka_time`, the time the message reached the broker, not against the time
the notebook processes it. A reading later than 120 seconds is rejected with `late_event` and stored in
`rejected_events` with its raw JSON. The aggregate waits the same 120 seconds on `event_time` and writes
each 1-minute window once, in append mode, when the watermark has passed the window end.

## Consequences

- `agg_1min` is 2 to 3 minutes behind the newest reading, by design. A dashboard that shows the aggregate
  is showing the recent past; the live numbers come from `clean_events` and `alerts`.
- A backlog does not become a wave of `late_event` rejections: starting the notebook an hour after the
  simulator does not reject an hour of data, because lateness is measured at the broker.
- The other side of that choice: the simulator's clock is the only clock that matters. `now_iso()` builds
  the timestamp from `datetime.now(timezone.utc)` on the laptop. A laptop clock more than 120 seconds
  behind the broker makes every reading look early, and one more than 120 seconds ahead makes every
  reading look late, which rejects the entire stream as `late_event`. Nothing in the pipeline detects a
  skewed clock; the symptom is a `rejected_events` table where every row says `late_event`.
- The `late_event` case the simulator injects on purpose (`timestamp = now_iso(offset_seconds=-300)`) is
  five minutes old, four times the limit, so it is rejected on any reasonable clock.
- The aggregate's guarantee has one edge. The comment says waiting 120 seconds never drops a reading
  validation keeps, and that holds while readings are processed roughly in the order they arrive. A
  reading accepted at the broker within 120 seconds can still reach the aggregate after its window has
  closed, if a long backlog pushes the watermark past it. The window is then written without that
  reading, and nothing reopens it. The aggregate is append-only; a correction would need a batch job over
  `clean_events`.
- 120 seconds also sets the price of a restart: the aggregate query can only emit a window once the
  watermark has advanced, so a demo started cold shows nothing in `agg_1min` until at least two minutes of
  readings have flowed.
- The watermark advances on the maximum `event_time` across the whole stream, not per machine. One machine
  with a fast clock moves the watermark for every machine.

## Alternatives considered

- **No watermark, aggregate over all state.** Rejected: unbounded state in a notebook on a shared trial
  capacity, and windows that are never final.
- **`withWatermark` plus `outputMode("update")` and `allowedLateness`.** Rejected: it keeps state longer
  and rewrites rows, which turns `agg_1min` into an upsert table and needs a key and a `MERGE` for a
  benefit no one asked for.
- **A 5-minute watermark.** Rejected: it would accept late readings that validation already rejects, and
  it adds three more minutes of lag to every dashboard number.
- **Measure lateness against processing time instead of `kafka_time`.** Rejected: it makes the notebook's
  own restart look like bad data, and it is the classic way to reject a whole backlog.
