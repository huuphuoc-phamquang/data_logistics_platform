# 03. Data Generator — Streaming Data Problems (rubric rows 11-14)

Domain overview, offline/streaming classification criterion, and generator
configuration are documented once in
[`02_data_generator_offline.md`](02_data_generator_offline.md) - this file
covers only the streaming (traffic) source design.

## 1. Streaming Dataset Design (Traffic Conditions)

### 1.1 Schema

Grain: **one event per region per 15-minute window**.

| Column | Meaning |
|---|---|
| event_id | identifier (duplicates share it) |
| event_timestamp | window START (event time) |
| created_ts | system arrival time (processing time) |
| region | 1 of 8 |
| congestion_level | mean congestion in window, 0.0–1.0 |
| incident_type | accident / roadwork / closure / none |
| incident_severity | 1–3, null when no incident |

Design decisions:
- `incident_type` carries the discrete incident signal (accident, roadwork, closure) to capture abnormal road events.
- **Emission semantics**: a window aggregate can only be emitted after the window closes → `created_ts` = window END + ingest delay.
- congestion_level = hourly baseline curve (double peak 07–09 / 16–19) + winter offset + noise, boosted by active weather (coupling: snow→congestion, an intentional multicollinearity) and active incidents. Incidents persist: accident 1–6 windows, closure 8–48, roadwork 16–96.

### 1.2 Injected streaming data problems

| Problem | Mechanism | Parameters |
|---|---|---|
| **Late arrivals** (row 12) | ingest overload during rush hours / active incidents - same root cause as bursts | baseline 6%, peak 18%, delay 5–60 min |
| Out-of-order | emergent consequence of late arrivals (never injected directly; measured ~10%) | - |
| **Bursts** (row 11) | incident windows emit ~10x rapid update events | ×10 |
| **Duplicates** (row 13) | provider retry, same event_id, 1–3 min later | 2% |
| Sensor gaps | whole region-windows silently missing | 1% |

See [`quality_report.md`](quality_report.md) §2 for every problem
re-measured from the actual output files, and
[`05_processing_jobs_flink.md`](05_processing_jobs_flink.md) for how each of
these is handled downstream by the Flink jobs.

### 1.3 File layout (replayable stream)

`traffic/date=YYYY-MM-DD/hour=HH.jsonl` - each file contains what arrived (**by created_ts**) during that hour, in arrival order. Replaying files in name order reproduces the stream exactly, including late events landing in a later file than their event_timestamp suggests. `pipelines/streaming/produce_traffic_events.py` replays these files onto Kafka - see [`05_processing_jobs_flink.md`](05_processing_jobs_flink.md).

## 2. Using generator configuration (row 14)

Streaming parameters (`traffic_window_minutes`, `traffic_burst_multiplier`,
`late_arrival_rate_baseline`/`_peak`, `late_delay_min_max_minutes`,
`duplicate_rate_stream`, `sensor_gap_rate`) live in the same
`generator/config/generator_config.yaml` described in
[`02_data_generator_offline.md`](02_data_generator_offline.md) §5 - one
config file drives both offline and streaming generation.

## 3. Streaming Feature Engineering

From the jsonl stream, as-of by `created_ts`:

| Feature | Technique | Captures |
|---|---|---|
| f_origin_congestion_at_pickup | as-of join: filter `created_ts <= pickup_ts`, take latest `event_timestamp` | current state as known |
| f_origin_congestion_30m_avg | rolling window | short-term trend, de-noised |
| f_origin_congestion_same_hour_yesterday | lag-24h | recurring/persistent problems |
| f_congestion_delta_vs_yesterday | derived difference | abnormality vs the usual level (per-shipment PSI analogue) |
| f_route_incident_active | incident_type at pickup | discrete cause |

See [`09_documentation_schema_design.md`](09_documentation_schema_design.md) §6 for the implemented feature store (`feat.feat_shipment_traffic`).
