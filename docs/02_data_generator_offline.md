# 02. Data Generator — Offline Data Problems (rubric rows 5-10)

## 1. Domain Overview

This project simulates **SwiftRoute Logistics**, a UK parcel delivery network (8 regions, 8 carriers, 40 routes). The downstream AI goal is to predict **delivery delay risk at pickup time**, so Operations can intervene on the top-15% riskiest shipments.

The generator produces:

- **Offline historical/reference data** (Parquet, `generator/data/offline/`): shipments, routes, carriers, weather events
- **Streaming real-time events** (JSON lines, `generator/data/streaming/traffic/`): regional traffic conditions, one file per simulated hour - see [`03_data_generator_streaming.md`](03_data_generator_streaming.md)

The schema and target statistics reflect realistic logistics domain relationships (e.g. carrier reliability vs. delay rate $r = -0.957$) used as **generation rules**, guaranteeing the downstream ML task remains learnable. A calibration check (§7 below) verifies this empirically.

### 1.1 Offline vs streaming classification

The classification criterion is **record production cadence**, not perceived importance:

| Source | Path | Rationale |
|---|---|---|
| shipments, carriers, routes | offline/batch | transactions + stable reference entities; no fixed emission cadence |
| weather_events | offline/batch | each row only becomes meaningful once the episode CLOSES (finalized `end_date`); backfilled per episode |
| traffic | streaming | new record per region every 15 minutes, indefinitely - no natural stopping point (see [`03_data_generator_streaming.md`](03_data_generator_streaming.md)) |

**Assumption (weather):** `weather_events` is a finalized/closed historical reference - each row is a completed episode, backfilled after it ends. A live production system would keep an open record (`end_date` null) until closure (SCD2-style); out of scope here.

---

## 2. Offline Dataset Design

### 2.1 Tables, grain, and model role

| Table | Model role | Grain | Key Columns |
|-------|-----------|-------|------------|
| shipments | **fact** | one per shipment | shipment_id (PK), pickup_ts, origin_region, dest_region, service_tier, carrier_id (FK), route_id (FK), weight_kg, volume_cm3, declared_value, is_business, is_delayed (label), created_ts |
| carriers | dimension | one per carrier (8) | carrier_id (PK), carrier_name, reliability_score, max_daily_capacity, tier_coverage, n_active_routes, base_cost, surcharge_rate, payment_terms |
| routes | dimension | one per origin-dest route (40) | route_id (PK), origin_region, dest_region, distance_km, n_depot_hops, n_major_cities_on_route, historical_delay_rate, avg_transit_days |
| weather_events | **fact** (independent) | one per weather episode | weather_event_id (PK), region, event_type, severity (1-3), start_date, end_date |

Notable modeling point: this is **not a pure star schema** - `weather_events` is a second, independent fact table. Facts join to facts via a business condition (region match + `start_date <= pickup_date <= end_date`, a **non-equi join**), not via a fixed foreign key.

Column decisions worth recording:
- `carriers.base_cost / surcharge_rate / payment_terms` are **commercial attributes** for business-impact analysis, not delay predictors.
- `carriers.max_daily_capacity` is a static capacity ceiling; the *derived* `capacity_utilisation` (shipments/day ÷ ceiling) is deliberately deferred as a computed feature - it cannot be a static column because it depends on generated shipment volume.
- `routes.n_major_cities_on_route` measures traffic exposure - mechanistically distinct from `n_depot_hops` (internal handling complexity); both kept as candidates for feature selection.

### 2.2 Generation rules (realism decisions)

- **Carrier reliability** = fixed quantiles of a right-skewed Beta(5,2) on [0.55, 0.97] → most carriers good, thin bad tail. Quantiles (not random draws) guarantee spread across seeds. The observed floor (~0.73) is intentional **survivorship**: truly bad carriers get dropped by the business before appearing in current data.
- **Route geography**: distances derive from coarse UK region centroids × road winding factor (1.2–1.4) + noise - so London→South_East is short and London→Scotland is long. Distances are map-consistent but not survey-accurate (**assumption**: the model consumes distance as a number, not coordinates).
- **Structural route risk**: `historical_delay_rate = f(distance, hops, major_cities) + noise` - NOT independent random. A clustering analysis must be able to rediscover the long-haul-risky structure. Trade-off: this plants multicollinearity (corr ~0.76–0.87 after noise tuning) - a deliberate feature-selection challenge.
- **Weather conditioning**: event types depend on season × region (snow: winter + northern regions only; flood: Wales/South_West; high_wind: year-round) - plants a region×season interaction.

### 2.3 Injected offline data problems

| Problem | Mechanism | Parameters |
|---|---|---|
| **Skew** (row 5) | hub-corridor oversampling (London/South_East) | 45% of shipments (measured 44.8%, see [`quality_report.md`](quality_report.md) §1.2) |
| **High cardinality** (row 6) | unique shipment_id | ~12,000 |
| **Schema evolution** (row 7) | `declared_value`, `is_business` null before cutover (columns did not exist) | first ~40% of timeline |
| Missing (MAR) | `weight_kg` AND `volume_cm3` null **together** - rushed express pickups skip the measuring step; missingness depends on an observed variable (service_tier) | baseline 1.5%, express 6% |
| **Duplicates** (row 8) | full-row re-ingestion with later `created_ts` | 1.5% |

The two missingness mechanisms are deliberately different: schema evolution (structural, time-based) vs MAR (behavioral, tier-based). See [`quality_report.md`](quality_report.md) §1 for every problem re-measured from the actual output files (this is also where the row-5 "capture generator output" screenshot belongs - see the open item noted there).

---

## 3. Label Generation (delay signal)

`is_delayed ~ Bernoulli(p)` with a log-odds model; the intercept is **auto-calibrated by bisection** so the overall delay rate hits ~12%:

| Driver | Contribution | Calibrated outcome |
|---|---|---|
| carrier reliability | 16.0 × (1 − reliability) | best 3.8% vs worst 35.5%; carrier-level corr −0.965 |
| weather at origin/dest | ×[2.8, 4.5, 7.0] by severity | winter 20.6% vs rest 9.4% (with winter ×2.0) |
| true congestion at pickup | 3.4 × congestion | - |
| distance | 2.8 × normalized distance | 8.5% → 27.6% gradient |
| service tier | express ×2.4, economy ×0.70 | express 15.1% vs economy 11.8% |
| out-of-coverage | ×1.5 | 28.8% vs 10.2% |

### 3.1 Ground truth vs system knowledge (asymmetry)

- **Labels use traffic GROUND TRUTH at event time** (`_traffic_ground_truth.parquet`, generator-internal): real congestion delays real trucks whether or not the report reached the system.
- **Features must use the jsonl stream filtered by `created_ts <= pickup_ts`** (what the system knew) - see [`03_data_generator_streaming.md`](03_data_generator_streaming.md).

Late-arriving reports therefore hide part of the true signal from any model - intentional, realistic **irreducible noise**. The Bayes ceiling (§4 below) quantifies it.

### 3.2 Out-of-coverage overflow

`tier_coverage` is a **declared specialty, not a hard constraint**: 12% of shipments overflow to a carrier that does not cover their tier (subcontracting under capacity pressure), taking a ×1.5 delay-odds penalty (inexperience). This decision:
- restored the express > economy ordering that carrier-quality confounding had reversed (a measured Simpson-style effect: economy rides cheap carriers),
- creates a strong derived signal (28.8% vs 10.2%) - `is_out_of_coverage` is computable from a shipments×carriers join and is deliberately **not stored** in the raw fact table.

---

## 4. Calibration Check

`python -m swiftroute_gen.calibration_check` (time-based 80/20 split, Logistic Regression):
- **Bayes ceiling** (AUC of true probabilities vs sampled labels - the hard upper bound): **0.852**, tuned iteratively 0.748 → 0.830 → 0.852 by strengthening signal coefficients.
- Val AUC **0.843**, Recall@Top-15% **55.8%** - confirming the generated data provides realistic predictive difficulty.

   ![calibration_check.py output: train AUC 0.855, val AUC 0.8434, standardized coefficients per signal](img/calibration_check.png)

   Coefficient signs/magnitudes match the label model by design, not by
   coincidence: `reliability_score` is by far the strongest (−0.969, higher
   reliability → less delay), followed by `congestion_at_pickup` (+0.763)
   and `distance_km` (+0.648) - the three signals the design doc treats as
   primary. `weight_kg` at +0.002 is effectively noise, correctly reflecting
   that weight was never wired into the label model as a delay driver.

---

## 5. Generator Configuration (row 9)

All parameters live in [`generator/config/generator_config.yaml`](../generator/config/generator_config.yaml) - every value maps to a decision in this document (and in [`03_data_generator_streaming.md`](03_data_generator_streaming.md) for streaming parameters). `random_seed: 42` makes every run reproducible. Drift hooks (`drift_carrier_degradation`, `drift_route_closure`) are declared but OFF.

Generation order (dependency chain - labels need every upstream signal):

```
carriers ─┐
routes  ──┼─► traffic stream ─► shipments
weather ──┘
```

---

## 6. Store data for later Bronze ingest (row 10)

Generated offline tables (and the streaming files, see
[`03_data_generator_streaming.md`](03_data_generator_streaming.md)) are
uploaded to MinIO bucket `src-logistics-offline` by
`generator/src/swiftroute_gen/load_to_source.py`, simulating another
department's storage that DP1 pulls from - see
[`generator_usage.md`](generator_usage.md) for setup/usage and
[`quality_report.md`](quality_report.md) for the measured outputs.

---

## 7. Known limitations / scope boundaries

- Weather episodes are finalized retrospectively (no open records).
- Distances are map-consistent, not survey-accurate; no intra-region geography.
- Worst-carrier delay (35.5%) overshoots the original ~28% target - accepted side effect of raising the reliability coefficient for AUC calibration; ordering and correlation targets still hold.
- Traffic ground truth parquet is generator-internal only; consumers must treat the jsonl stream as the sole traffic source (see [`03_data_generator_streaming.md`](03_data_generator_streaming.md)).
