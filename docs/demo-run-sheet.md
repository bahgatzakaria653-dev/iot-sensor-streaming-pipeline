# Demo run sheet

> A ten-minute live demo of the pipeline, in the order it should happen. Times are elapsed, not clock
> times. The numbers in square brackets are the ones to point at.

## Read this first: the dashboard trails

`agg_1min` is built by a stream that waits **120 seconds** on `event_time` before it writes a window, so
anything drawn from the aggregate is **two to three minutes behind** the newest reading. That is the
design, not a stall. When the instructor asks why a number did not move, the answer is the watermark.

What moves fast and what does not:

| On the dashboard | Read from | How fresh |
|---|---|---|
| Active machines, clean events, total alerts, rejected events | `clean_events`, `alerts`, `rejected_events` | one batch, so within about 10 seconds, then the page refreshes itself every 30 seconds |
| Machines telemetry snapshot, latest alerts, alert counts | `alerts`, `clean_events` | as above |
| Sensor trend, average / peak / lowest, distance-to-limit bars | `agg_1min` | two to three minutes behind |

So the fault demo and the KPI cards are the live part; the trend and the averages are the part you look at
after a pause, which is a good reason to put the fault early and come back to the trend later.

## Before you start

Fifteen minutes before, with the machine already on the network:

1. **Start the simulator about ten minutes early**, so there is data in the tables before anyone walks in:
   ```
   cd generator
   python simulator.py --mode fabric
   ```
   The first line should say `[INFO] Sending to Fabric Eventstream | topic '<topic>'`, and each round line
   should say `delivered N, failed 0`.
2. **Run the notebook from the top**: attach the Lakehouse, run the self-test (it must print
   `Self-test passed`), run the one-batch cell, then start both streams. Two queries, not one: ingestion and
   `agg_1min`.
3. **Leave the aggregate two to three minutes** to fill `agg_1min`, then check section 11 of the notebook:
   both queries `active: True`, four table counts above zero.
4. **Open Power BI** on the Fleet Overview page and refresh. Confirm the latest-telemetry box is moving.
5. **Four things open, nothing else**: the notebook, the Power BI report, the repository page on GitHub,
   and one terminal showing the simulator. Close the browser tabs and the chat windows.
6. **No secrets on screen.** No `.env`, no `fabric_kafka.json`, no connection string in a notebook cell.
   If the terminal shows one, clear the scrollback.
7. **Decide who holds the mouse.** One person drives; the others talk. Handing the mouse back and forth
   costs a minute and looks unsure.

## The run sheet

| Time | Show | Say | Point at |
|---|---|---|---|
| 0:00 | Nothing yet, just talk | One sentence on the problem: ten machines, one reading each every two seconds, and nobody watching them | - |
| 0:30 | `docs/architecture.png` or the slide | The five stages, in order: simulator, Eventstream, notebook, Lakehouse, Power BI | [the five rows of the layer table] |
| 1:15 | The simulator terminal | What a reading is, and that it is one JSON message per machine with a key of `device_id` | [the round line: 10 machines, delivered, failed 0] |
| 2:00 | One raw message, from the Eventstream preview or `docs/event_schema.md` | The thirteen fields, the eight sensors, and that a `null` sensor means the machine does not have it | [40 rows in the thresholds file, four sensors on most machines] |
| 2:45 | The notebook, section 2 | Four Delta tables, created if they do not exist, with the key of each | [4 tables] |
| 3:15 | The notebook, section 4 | Every message gets a `reason`, and null means valid. The nine rules, in order, first failure wins | [9 rules] |
| 4:00 | The notebook, section 6 | The self-test: thirteen cases, a duplicate, a stale status and the cooldown, with no Kafka needed | [`Self-test passed`] |
| 4:45 | The notebook, section 8 | One batch before streaming, because a running stream hides the error a batch shows | [the batch line: messages, rejected, clean, alerts] |
| 5:15 | The notebook, section 9 and 10 | Two streams, two checkpoints, and the 120-second watermark on the aggregate | [two queries, both active] |
| 5:45 | **The fault demo** | See below: pick one scenario and let it run | [the machine's status changing] |
| 6:45 | Power BI, Fleet Overview | The four cards, the alert share by sensor, the per-machine bars, the telemetry snapshot | [10 machines, clean events, total alerts, rejected events] |
| 7:45 | Power BI, Machine Details | Pick the machine you just broke: status, alert count, distance to limit per sensor, latest alerts | [the amber bar, the alert count split] |
| 8:30 | Power BI, Sensor Analytics | The trend and the min-max band, two to three minutes behind, which is the watermark | [the lag, stated out loud] |
| 9:15 | Back to the notebook, section 11 | Counts and reasons, then the honest limits: at-least-once, no exactly-once claim, `n_alerts` per batch | [reasons table] |
| 9:45 | Close | What would come next: a bronze table for replay, a real archive, alerting on the pipeline itself | - |

## The fault demo, in the middle

Do this at about 5:45, because the aggregate needs two to three minutes to show it and you want that time
to pass while you talk about something else.

Pick the scenario by what the machine can do:

```
python simulator.py --mode fabric --trigger jam:M-004
python simulator.py --mode fabric --trigger pressure_drop:M-003
python simulator.py --mode fabric --demo M-001
```

Run **one** simulator. If one is already running, stop it with `Ctrl + C` and start it again with the flag;
two instances send two readings per machine per round and make every number on screen wrong.

- `jam:M-004` runs about 24 seconds: rpm down, current and torque up.
- `pressure_drop:M-003` runs about 28 seconds: pressure down, flow down, current up.
- `--demo M-001` runs about 60 seconds and repeats forever, which is the safest one to leave running.

Then say, in this order: what you triggered, what the sensor values are doing, that the reading is still
**valid** (a dangerous value is not bad data), and that the alert is one row per machine, sensor, severity
and minute. Show the `alerts` rows for that machine, then the machine's status on the dashboard. Full detail
per fault is in [faults.md](faults.md).

If you would rather show rejection than detection, raise the broken-record rate instead:
`python simulator.py --mode fabric --bad-rate 0.2` sends about two broken records per round, and the
rejected-events card on Fleet Overview climbs within one batch.

## Numbers worth having in your head

| Number | Where it comes from |
|---|---|
| 10 machines, 8 sensor types, 40 rows of thresholds (four sensors on most machines, five on M-004, three on M-005) | `simulator.py`, `sensor_thresholds.csv` |
| about 300 readings a minute | 10 machines every 2 seconds |
| 9 rejection reasons, in a fixed order | `parse_and_validate` |
| 4 tables, 4 keys | section 2 of the notebook |
| 10-second batches, 5000 messages per batch maximum | section 9 of the notebook |
| 120-second watermark, 2 to 3 minutes of lag | `LATE_SECONDS`, `WATERMARK` |
| one alert per machine, sensor, severity and minute | `ALERT_KEYS` |

Do not quote a row count you have not read off the screen in front of you. Counts change every round, and
the numbers in the README are from an older run.

## If something goes wrong

| Symptom | Do this |
|---|---|
| No new rows in any table | Check the simulator terminal first: is it still running, does the round line still say `delivered N, failed 0` |
| A query shows `active: False` | Section 11 prints `q.exception()`. Read it out loud rather than hiding it, then re-run section 8 to get the full error |
| `agg_1min` is empty | It needs two to three minutes of readings and both streams running. Keep talking, come back to it |
| The dashboard numbers are frozen | Fleet Overview refreshes every 30 seconds by itself; the other pages need a manual Refresh |
| A table write fails after an upgrade | The table has new columns. Run the reset in section 2, then use new checkpoint folder names |
| Kafka authentication error | Wrong connection string or consumer group. It is in `fabric_kafka.json` or `.env`, not in the notebook |
| The notebook will not start at all | The Fabric capacity or trial has ended. Nothing in the notebook fixes that |

## What not to say

- Not "exactly-once". The pipeline is at-least-once, made safe by `MERGE` on natural keys.
- Not "crash safe". A crash between the three writes in one batch leaves a partial batch until the retry.
- Not "real factory data". Every number is simulated, and the limits are assumptions.
- Not "the dashboard is live to the second". It trails by two to three minutes on the aggregate pages, and
  by up to 30 seconds on Fleet Overview.

## After the demo

Stop both queries (section 12 of the notebook) and the simulator. A running stream keeps using capacity,
and the trial capacity is time-limited.
