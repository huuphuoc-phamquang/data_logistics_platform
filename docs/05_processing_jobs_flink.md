# 05. Processing Jobs — Flink (rubric rows 21-25, rubric B26)

Two Flink SQL jobs read the same Kafka topic (`traffic_events`, Avro via
Schema Registry). They are the "baseline" and "optimized" halves of this
document:

| Job | File | Role |
|---|---|---|
| Baseline | [`pipelines/flink_jobs/kafka_to_iceberg.sql`](../pipelines/flink_jobs/kafka_to_iceberg.sql) | pure pass-through append into `bronze.traffic_events` |
| Optimized | [`pipelines/flink_jobs/traffic_window_agg.sql`](../pipelines/flink_jobs/traffic_window_agg.sql) | dedup + watermark + windowed aggregation into `silver.fact_traffic_window` |

All numbers below are measured from the actual running jobs (verified
2026-07-22, `bronze.traffic_events` = 497,515 rows = 497,515 Kafka messages,
same run that also produced [`quality_report.md`](quality_report.md)'s
traffic-stream numbers), not estimated.

## 1. Baseline (without optimization, row 21)

`kafka_to_iceberg.sql` reads the Kafka topic and inserts every record into
`bronze.traffic_events` untouched - no watermark, no window, no dedup. This
is intentional: Bronze is meant to be a raw, unmodified copy of the source
(see [`09_documentation_schema_design.md`](09_documentation_schema_design.md) -
"bronze stream is append-only, dedup happens downstream").

**Cost of doing nothing else:** every problem the generator injects into the
stream (duplicates, late/out-of-order arrivals, incident bursts) passes
straight through, unmeasured and unhandled:

| Metric | Baseline (`bronze.traffic_events`) |
|---|---|
| Rows written | 497,515 |
| Kafka messages read | 497,515 |
| Duplicates removed | 0 (100% pass through) |
| Late-arrival handling | none - consumer just reads in Kafka order |
| Burst visibility | none - one row per event, no aggregation to reveal the ~10x spike |

![Baseline job graph: Source -> IcebergStreamWriter, no operators in between](img/01-baseline-job-graph.png)

Baseline job graph (`localhost:8084`, job Overview). Exactly one operator
chain between Kafka and Iceberg - nothing sits between source and sink to
catch duplicates, late data, or bursts. (This snapshot was taken early in a
fresh run, hence the low `Records Sent`; the final row count for a full run
is the 497,515 in the table above, not this in-flight number.)

## 2. Optimized job: `traffic_window_agg.sql`

Same Kafka source, three things added:

```sql
CREATE TABLE kafka_traffic_events (
  ...
  event_time AS TO_TIMESTAMP(REPLACE(event_timestamp, 'T', ' ')),
  WATERMARK FOR event_time AS event_time - INTERVAL '20' MINUTE
) WITH (...);

CREATE VIEW deduped_events AS
SELECT event_id, event_time, region, congestion_level, incident_type
FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proctime() ASC) AS rn
  FROM kafka_traffic_events
)
WHERE rn = 1;

SELECT region, window_start, window_end,
       COUNT(*) AS event_count,
       AVG(congestion_level) AS avg_congestion,
       SUM(CASE WHEN incident_type <> 'none' THEN 1 ELSE 0 END) AS incident_event_count,
       ...
FROM TABLE(TUMBLE(TABLE deduped_events, DESCRIPTOR(event_time), INTERVAL '15' MINUTES))
GROUP BY region, window_start, window_end;
```

### 2.1 Window processing (row 25, rubric B44/45)

The `TABLE(TUMBLE(...))` windowing table-valued function above is the
Window-processing deliverable: 15-minute tumbling windows per `region`,
matching the generator's own `traffic_window_minutes: 15`
(`generator/config/generator_config.yaml`). Each window row carries
`event_count`, `avg_congestion`, and `incident_event_count` - that's where
burst becomes visible (§2.2) and is also the basis for a future
feature-store signal (rolling congestion per region).

![LocalWindowAggregate operator in the running job graph, Low Watermark 1763853900000](img/02-1-window-local-aggregate.png)

The job graph physically shows `Deduplicate[4] -> Calc[5] ->
LocalWindowAggregate[6]` as its own operator - Flink compiled the SQL's
dedup and windowing into distinct, inspectable pipeline stages, not just
query-plan concepts. `Low Watermark: 1763853900000` on the operator box is
the same watermark value measured in §2.3, confirming this operator is the
one actually gating on event-time. The stats table below it: source emits
497,515 records in (matches the raw Kafka/baseline count), this operator
receives all 497,515 and forwards 410,664 partially-aggregated window
records downstream - the volume drop here is Flink's local
pre-aggregation, not the final dedup count (that's measured precisely via
SQL in §2.4: 487,588 distinct `event_id`s).

### 2.2 Handle burst with explanation (row 22)

**Problem, as seen in the data:** the generator injects incidents that make
a region emit `traffic_burst_multiplier`× more readings for the duration of
the incident (`generator/src/swiftroute_gen/streaming/traffic.py`, "bursts:
incident windows emit extra rapid update events" - see
[`03_data_generator_streaming.md`](03_data_generator_streaming.md)). In the
baseline job this is invisible - it's just more rows, indistinguishable
from normal traffic in the raw stream.

**What the windowed job shows, measured:**

| Window kind | Windows | avg `event_count` | max `event_count` |
|---|---|---|---|
| Normal | 402,071 (97.9%) | 1 | 1 |
| Incident (`incident_event_count > 0`) | 8,549 (2.1%) | 9 | 10 |

The aggregation turns "more rows scattered across the stream" into a single
number per window that spikes ~9-10x exactly during incidents - a
downstream consumer (or an alert) can threshold on `event_count` per window
directly, something not possible against the raw pass-through table.

![GlobalWindowAggregate operator metrics, numRecordsIn/numRecordsOut, Low Watermark 1763853900000](img/02-2-burst-global-aggregate.png)

`GlobalWindowAggregate[8]` - where per-region windows are finalized -
selected in the Flink UI's Metrics tab, `numRecordsIn`/`numRecordsOut`
charted live. The stats table shows this operator receiving 410,664
records from the local pre-aggregation stage and forwarding a much smaller
number of finalized window rows to the sink: the many-events-per-burst
pattern from §2.2's table (up to 10 events/window during an incident) has
already been collapsed to 1 output row/region/window by the time it
reaches this point - exactly the "aggregation absorbs the burst before it
reaches storage" behavior the measured table above quantifies.

### 2.3 Handle late arrival with explanation (row 23)

**Problem:** `generator_config.yaml`'s `late_delay_min_max_minutes: [5, 60]`
- some events arrive up to 60 minutes after their `event_timestamp`, worse
during rush hour/incidents (`late_arrival_rate_peak: 18%` vs `baseline: 6%`).

**Design choice:** the watermark is bounded at 20 minutes
(`event_time - INTERVAL '20' MINUTE`), not 60. Waiting for the slowest
possible straggler on every window would make the pipeline's output
permanently an hour behind - not acceptable for anything meant to feed
near-real-time features. The tradeoff: events arriving later than the
watermark are silently excluded from their window (Flink's default TVF
window behavior - no error, the row is just never counted).

**Measured cost of that tradeoff:**

| Stage | Events |
|---|---|
| Raw Kafka messages / baseline bronze rows | 497,515 |
| After dedup (event_id) | 487,588 |
| After dedup + 20-min watermark bound (final window totals) | 487,554 |
| Dropped for arriving > 20 min late | 34 (0.007% of deduped stream) |

Only 34 events (out of ~87K late-flagged events in the source) actually
land outside a 20-minute bound - most "late" arrivals in the generator's
[5, 60] minute range cluster well under 20 minutes, so a 20-minute
watermark captures the vast majority while keeping window output current
within ~20 minutes of wall-clock/event-time. This number (34, not "some")
is what makes the 20-minute choice defensible rather than arbitrary - it
was picked, then measured, then kept because the loss was negligible.

![Source operator Metrics tab, currentOutputWatermark = 1763853900000](img/02-3-watermark-metric.png)

Source operator (`Calc[2]`), Metrics tab, metric
`0.Calc[2].currentOutputWatermark` in Numeric mode: **1763853900000** ms =
`2025-11-22 23:25:00` UTC - a timestamp inside the generator's simulated
data timeline, not a wall-clock time (the whole ~500K-event backlog was
replayed in minutes, not over 540 real days). This confirms the watermark
tracks the data's own `event_time` field, which is exactly what makes the
20-minute bound in this job meaningful: it bounds lateness relative to
when the *data* claims an event happened, not when Flink happened to read
it off Kafka. (The dedicated Watermarks tab does not populate for this
SQL/Table-API source - see §3.1 - the Metrics tab is the workaround.)

### 2.4 Handle other streaming problem with explanation (row 24)

**Duplicates** (the other explicitly-injected stream problem,
`duplicate_rate_stream: 2%` - provider retries resend the same `event_id`
1-3 minutes later): handled by the `ROW_NUMBER() OVER (PARTITION BY
event_id ORDER BY proctime() ASC) = 1` pattern in `deduped_events`.
`proctime()` (not event-time) is deliberate - a duplicate is a
delivery-layer problem (the same payload sent twice), not a business-time
concern, so whichever copy arrives first is kept.

Measured: 497,515 raw rows → 487,588 distinct `event_id`s, i.e. 9,927
duplicates removed (1.995% - matches the configured 2% almost exactly).

**Sensor gaps** (`sensor_gap_rate: 1%` - some region-windows have no reading
at all): not something Flink can "handle" by inventing data that was never
sent. The windowed table simply has no row for that `(region, window)` pair
- the correct behavior is for a downstream consumer to tolerate a missing
reading rather than assume zero congestion. This is already how DP3's
as-of join is written (`pipelines/spark_jobs/dp3_features.py`) - it looks
for the most recent reading at-or-before pickup time rather than requiring
an exact window match, so a gap just means falling back slightly further
back in time, not a null/crash. See
[`09_documentation_schema_design.md`](09_documentation_schema_design.md) §6
for the feature store this feeds.

## 3. Operational lessons (found via the Flink UI itself)

Not generator-injected problems - two real infra failures hit while building
this pipeline, kept here since "UI shows the symptom, real cause is one
level deeper" is the exact debugging pattern the rubric asks for.

### 3.1 Metrics/Checkpoints/Watermarks tabs all empty - jar shadowing

Metrics/Checkpoints/Watermarks tabs went silently blank for a running job.
`GET /jobs/:id/checkpoints` surfaced the real error:
`NoSuchMethodError: ...Percentile.withNaNStrategy(...)`. Same family as the
`jline` issue in `kafka_to_iceberg.sql`: `commons-math3-3.1.1.jar` in the
Maven-resolved closure (`infra/flink_jars/`) shadowed Flink's own bundled
`commons-math3`, breaking its metrics registry wholesale. **Fix**: delete
`infra/flink_jars/resolved/commons-math3-3.1.1.jar`, restart the
jobmanager/taskmanager, resubmit. Verified: `GET /jobs/:id/checkpoints` and
`.../metrics` both return real data afterward.

### 3.2 Checkpoint storage size cap - crash-loop

The first run of `traffic_window_agg.sql` crash-looped
(RUNNING → RESTARTING every ~15s). Exceptions tab: `Exceeded checkpoint
tolerable failure threshold`; real cause one level deeper in the TaskManager
log: `Size of the state is larger than the maximum permitted memory-backed
state. Size=14632867, maxSize=5242880`. Flink's default checkpoint storage
is memory-backed, capped at 5 MB - the dedup operator's per-`event_id`
state blew past it in under a minute replaying the ~500K-event backlog.
**Fix**: filesystem-backed storage + a state TTL so it doesn't grow forever:

```sql
SET 'state.checkpoints.dir' = 'file:///tmp/flink-checkpoints';
SET 'table.exec.state.ttl' = '30 min';  -- 10 min headroom over the 20-min watermark bound
```

**Before** (crash-loop reproduced deliberately, job `fact_traffic_window_crashtest`):

![Exceptions tab showing CheckpointFailureManager / Exceeded checkpoint tolerable failure threshold](img/03-2-checkpoint-crash-exception.png)

**After** (same config + the two `SET` statements above):

![Checkpoints Overview: Triggered 76, Completed 76, Failed 0, latest checkpoint 17.7 MB](img/03-2-checkpoint-fixed-overview.png)

![Checkpoints History: 10 consecutive checkpoints, all COMPLETED, stable at 17.7 MB each](img/03-2-checkpoint-fixed-history.png)

76/76 checkpoints completed, 0 failed, stable at 17.7 MB across the last 10
checkpoints (not growing) - the state TTL doing its job: state that can no
longer affect an open window gets cleared instead of accumulating.

## 4. Verification

Prerequisite (§3.1): `commons-math3-3.1.1.jar` must not be present in
`infra/flink_jars/resolved/`, or UI/REST observability silently breaks for
both jobs below (the jobs themselves still run and write correct data
either way).

```bash
# Baseline: Kafka -> Iceberg bronze.traffic_events
docker exec flink-jobmanager /opt/flink/bin/sql-client.sh -f /opt/flink_jobs/kafka_to_iceberg.sql

# Optimized: Kafka -> Dedup + 20m Watermark + 15m Window Agg -> Iceberg silver.fact_traffic_window
docker exec flink-jobmanager /opt/flink/bin/sql-client.sh -f /opt/flink_jobs/traffic_window_agg.sql
```

Both jobs were executed against the active Kafka/Flink/Iceberg stack (`infra/docker-compose.kafka.yml` + `generator/docker-compose.yml`); all numbers reported in this document were verified via direct `SELECT COUNT(*)` and `GROUP BY` queries on the resulting Iceberg tables.
