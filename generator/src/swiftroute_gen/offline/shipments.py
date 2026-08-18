"""Generate the shipments fact table (grain: one row per shipment) - LAST in
the dependency chain, because the label needs every upstream signal.

Label model (design doc Section 2.2)
------------------------------------
is_delayed ~ Bernoulli(p) with log-odds:

    logit(p) = intercept
             + reliability_coef * (1 - reliability_score)      # strongest
             + log(weather_odds[severity])   if active weather at origin/dest
             + log(winter_multiplier)        if pickup month in Nov-Feb
             + congestion_coef * true_congestion_at_pickup(origin)
             + distance_coef * normalized_distance
             + log(tier_multiplier)          express > standard > economy

The intercept is auto-calibrated (bisection) so the overall delay rate hits
target_delay_rate (~12%), preserving the class imbalance from the DSAI study.

IMPORTANT asymmetry: labels use traffic GROUND TRUTH at event time
(_traffic_ground_truth.parquet) - real congestion delays real trucks whether
or not the report reached our system. Features (built later, Section 02+)
must instead use the hourly jsonl stream filtered by created_ts <= pickup_ts.
Late-arriving reports therefore hide part of the true signal from the model:
intentional, realistic irreducible noise.

Injected data problems
----------------------
- MAR missing: weight_kg AND volume_cm3 null together (rushed express
  pickups skip the measuring step): 1.5% baseline, 6% express.
- Schema evolution: declared_value / is_business are null before the
  cutover date (columns did not exist yet).
- Duplicates: 1.5% of rows re-ingested with a later created_ts.
- Skew: ~45% of shipments ride London/South_East corridors.
"""

import numpy as np
import pandas as pd

from swiftroute_gen.utils import DATA_DIR, get_rng, load_config

HUB_REGIONS = {"London", "South_East"}
WINTER_MONTHS = {11, 12, 1, 2}

# pickup volume by hour (business-hours heavy)
PICKUP_HOURS = np.arange(6, 21)
PICKUP_HOUR_WEIGHTS = np.array([1, 2, 4, 5, 5, 4, 4, 4, 4, 4, 5, 4, 3, 2, 1], dtype=float)


def _sample_pickups(config: dict, rng: np.random.Generator) -> pd.Series:
    start = pd.Timestamp(config["start_date"])
    n = config["n_shipments"]
    day_offsets = rng.integers(0, config["days_history"], size=n)
    hours = rng.choice(PICKUP_HOURS, size=n, p=PICKUP_HOUR_WEIGHTS / PICKUP_HOUR_WEIGHTS.sum())
    minutes = rng.integers(0, 60, size=n)
    return pd.Series(
        start
        + pd.to_timedelta(day_offsets, unit="D")
        + pd.to_timedelta(hours, unit="h")
        + pd.to_timedelta(minutes, unit="m"),
        name="pickup_ts",
    )


def _assign_routes(routes: pd.DataFrame, config: dict, rng: np.random.Generator) -> pd.DataFrame:
    """Pick a route per shipment with corridor skew (hub routes oversampled)."""
    n = config["n_shipments"]
    is_hub = routes["origin_region"].isin(HUB_REGIONS) | routes["dest_region"].isin(HUB_REGIONS)
    hub_ids = routes.index[is_hub].to_numpy()
    other_ids = routes.index[~is_hub].to_numpy()

    take_hub = rng.random(n) < config["skew_corridor_share"]
    idx = np.where(take_hub, rng.choice(hub_ids, size=n), rng.choice(other_ids, size=n))
    return routes.loc[idx].reset_index(drop=True)


def _assign_carriers(tiers: np.ndarray, carriers: pd.DataFrame, config: dict,
                     rng: np.random.Generator) -> tuple[pd.DataFrame, np.ndarray]:
    """Pick a carrier per shipment.

    tier_coverage is a DECLARED SPECIALTY, not a hard constraint: with
    out_of_coverage_rate probability the shipment overflows to a carrier
    that does NOT cover its tier (subcontracting under capacity pressure).
    Returns (carrier rows, is_out_of_coverage flag) - the flag feeds an
    extra delay-odds multiplier (inexperienced carrier for that tier).
    """
    covers = {
        tier: carriers.index[carriers["tier_coverage"].str.contains(tier)].to_numpy()
        for tier in np.unique(tiers)
    }
    not_covers = {
        tier: carriers.index[~carriers["tier_coverage"].str.contains(tier)].to_numpy()
        for tier in np.unique(tiers)
    }
    overflow = rng.random(len(tiers)) < config["out_of_coverage_rate"]
    idx = np.array([
        rng.choice(not_covers[t]) if (o and len(not_covers[t]) > 0) else rng.choice(covers[t])
        for t, o in zip(tiers, overflow)
    ])
    is_out = np.array([
        t not in carriers.loc[i, "tier_coverage"] for t, i in zip(tiers, idx)
    ])
    return carriers.loc[idx].reset_index(drop=True), is_out


def _true_congestion_at_pickup(pickups: pd.Series, origin: pd.Series) -> np.ndarray:
    """As-of join against GROUND TRUTH by event_timestamp (world state, not
    system knowledge) - see module docstring for why."""
    truth = pd.read_parquet(DATA_DIR / "streaming" / "_traffic_ground_truth.parquet")
    # parquet stores datetime64[us]; align with pandas-native ns for merge_asof
    truth["event_timestamp"] = truth["event_timestamp"].astype("datetime64[ns]")
    truth = truth.sort_values("event_timestamp")

    left = pd.DataFrame({"pickup_ts": pickups, "region": origin, "order": np.arange(len(pickups))})
    left["pickup_ts"] = left["pickup_ts"].astype("datetime64[ns]")
    left = left.sort_values("pickup_ts")

    merged = pd.merge_asof(
        left, truth[["event_timestamp", "region", "congestion_level"]],
        left_on="pickup_ts", right_on="event_timestamp",
        by="region", direction="backward",
    )
    merged = merged.sort_values("order")
    return merged["congestion_level"].fillna(0.2).to_numpy()


def _weather_severity(pickups: pd.Series, origin: pd.Series, dest: pd.Series) -> np.ndarray:
    """Max active weather severity at origin or dest on the pickup date."""
    weather = pd.read_parquet(DATA_DIR / "offline" / "weather_events.parquet")
    rows = []
    for _, ev in weather.iterrows():
        for d in pd.date_range(ev["start_date"], ev["end_date"], freq="D"):
            rows.append((ev["region"], d.date(), ev["severity"]))
    lookup = (pd.DataFrame(rows, columns=["region", "date", "severity"])
              .groupby(["region", "date"])["severity"].max())

    dates = pickups.dt.date
    sev_o = np.array([lookup.get((r, d), 0) for r, d in zip(origin, dates)])
    sev_d = np.array([lookup.get((r, d), 0) for r, d in zip(dest, dates)])
    return np.maximum(sev_o, sev_d)


def _calibrate_intercept(partial_logodds: np.ndarray, target: float) -> float:
    """Bisection: find intercept so that mean(sigmoid(intercept + x)) = target."""
    lo, hi = -12.0, 4.0
    for _ in range(60):
        mid = (lo + hi) / 2
        rate = (1 / (1 + np.exp(-(mid + partial_logodds)))).mean()
        if rate < target:
            lo = mid
        else:
            hi = mid
    return (lo + hi) / 2


def generate_shipments(config: dict) -> pd.DataFrame:
    rng = get_rng(config)
    n = config["n_shipments"]

    carriers = pd.read_parquet(DATA_DIR / "offline" / "carriers.parquet")
    routes = pd.read_parquet(DATA_DIR / "offline" / "routes.parquet")

    pickups = _sample_pickups(config, rng)
    route = _assign_routes(routes, config, rng)

    tier_shares = config["tier_shares"]
    tiers = rng.choice(list(tier_shares), size=n, p=list(tier_shares.values()))
    carrier, is_out_of_coverage = _assign_carriers(tiers, carriers, config, rng)

    # physical attributes: right-skewed weight, volume via a bulkiness ratio
    weight = np.round(rng.lognormal(mean=np.log(3.45), sigma=0.8, size=n), 2)
    bulk_ratio = rng.lognormal(mean=np.log(1500), sigma=0.5, size=n)  # cm3 per kg
    volume = np.round(weight * bulk_ratio, 0)
    declared_value = np.round(rng.lognormal(mean=np.log(30), sigma=1.0, size=n), 2)
    is_business = rng.random(n) < config["business_share"]

    # --- label signals ---
    sev = _weather_severity(pickups, route["origin_region"], route["dest_region"])
    congestion = _true_congestion_at_pickup(pickups, route["origin_region"])
    dist_norm = (route["distance_km"] / route["distance_km"].max()).to_numpy()
    is_winter = pickups.dt.month.isin(list(WINTER_MONTHS)).to_numpy()

    weather_mult = np.array(config["delay_weather_odds_multiplier"])
    tier_mult = {"express": config["delay_express_multiplier"],
                 "standard": 1.0,
                 "economy": config["delay_economy_multiplier"]}

    partial = (
        config["delay_reliability_coefficient"] * (1 - carrier["reliability_score"].to_numpy())
        + np.where(sev > 0, np.log(weather_mult[np.clip(sev, 1, 3) - 1]), 0.0)
        + np.where(is_winter, np.log(config["delay_winter_multiplier"]), 0.0)
        + config["delay_congestion_coefficient"] * congestion
        + config["delay_distance_coefficient"] * dist_norm
        + np.log([tier_mult[t] for t in tiers])
        + np.where(is_out_of_coverage,
                   np.log(config["delay_out_of_coverage_multiplier"]), 0.0)
    )
    intercept = _calibrate_intercept(partial, config["target_delay_rate"])
    p_delay = 1 / (1 + np.exp(-(intercept + partial)))
    is_delayed = rng.random(n) < p_delay

    # Bayes ceiling: AUC of the TRUE probabilities vs the sampled labels.
    # No model can beat this - it bounds what Section 04 can achieve.
    from sklearn.metrics import roc_auc_score
    print(f"[diagnostic] theoretical max AUC (Bayes ceiling): "
          f"{roc_auc_score(is_delayed, p_delay):.4f}")

    df = pd.DataFrame({
        "shipment_id": [f"S{i+1:06d}" for i in range(n)],
        "pickup_ts": pickups,
        "origin_region": route["origin_region"],
        "dest_region": route["dest_region"],
        "service_tier": tiers,
        "carrier_id": carrier["carrier_id"],
        "route_id": route["route_id"],
        "weight_kg": weight,
        "volume_cm3": volume,
        "declared_value": declared_value,
        "is_business": pd.array(is_business, dtype="boolean"),
        "is_delayed": is_delayed.astype(int),
        "created_ts": pickups + pd.to_timedelta(rng.uniform(60, 3600, n), unit="s"),
    })

    # --- data problems ---
    # 1) MAR missing: weight AND volume together, worse for express
    miss_rate = np.where(tiers == "express",
                         config["missing_weight_volume_rate_express"],
                         config["missing_weight_volume_rate_baseline"])
    miss = rng.random(n) < miss_rate
    df.loc[miss, ["weight_kg", "volume_cm3"]] = np.nan

    # 2) schema evolution: columns did not exist before the cutover
    cutover = pd.Timestamp(config["schema_evolution_cutover"])
    old = df["pickup_ts"] < cutover
    df.loc[old, "declared_value"] = np.nan
    df.loc[old, "is_business"] = pd.NA

    # 3) duplicates: re-ingested rows with later created_ts
    dup = df[rng.random(len(df)) < config["duplicate_rate_offline"]].copy()
    dup["created_ts"] = dup["created_ts"] + pd.to_timedelta(rng.uniform(600, 7200, len(dup)), unit="s")
    df = pd.concat([df, dup], ignore_index=True).sort_values("pickup_ts").reset_index(drop=True)

    return df


def main() -> None:
    config = load_config()
    df = generate_shipments(config)
    out = DATA_DIR / "offline" / "shipments.parquet"
    df.to_parquet(out, index=False)
    print(f"Wrote {len(df):,} shipments -> {out}\n")

    base = df.drop_duplicates("shipment_id")
    carriers = pd.read_parquet(DATA_DIR / "offline" / "carriers.parquet")
    routes = pd.read_parquet(DATA_DIR / "offline" / "routes.parquet")
    # routes also carries origin/dest columns; drop them to avoid _x/_y suffixes
    m = (base.merge(carriers, on="carrier_id")
             .merge(routes.drop(columns=["origin_region", "dest_region"]), on="route_id"))

    print(f"overall delay rate: {base['is_delayed'].mean():.1%} (target {config['target_delay_rate']:.0%})")
    by_carrier = m.groupby("carrier_name")["is_delayed"].mean().sort_values()
    print(f"best carrier:  {by_carrier.index[0]} {by_carrier.iloc[0]:.1%}")
    print(f"worst carrier: {by_carrier.index[-1]} {by_carrier.iloc[-1]:.1%}")
    print(f"reliability vs carrier delay rate corr: "
          f"{m.groupby('carrier_id')[['reliability_score','is_delayed']].mean().corr().iloc[0,1]:.3f}")
    print(f"by tier: {m.groupby('service_tier')['is_delayed'].mean().round(3).to_dict()}")
    out_cov = ~m.apply(lambda r: r["service_tier"] in r["tier_coverage"], axis=1)
    print(f"out-of-coverage: share {out_cov.mean():.1%}, "
          f"delay {m[out_cov]['is_delayed'].mean():.1%} vs in-coverage {m[~out_cov]['is_delayed'].mean():.1%}")
    dist_band = pd.cut(m["distance_km"], [0, 200, 400, 600, 900])
    print(f"by distance: {m.groupby(dist_band, observed=True)['is_delayed'].mean().round(3).to_dict()}")
    winter = m["pickup_ts"].dt.month.isin([11, 12, 1, 2])
    print(f"winter {m[winter]['is_delayed'].mean():.1%} vs rest {m[~winter]['is_delayed'].mean():.1%}")
    print(f"hub corridor share: {(m['origin_region'].isin(HUB_REGIONS) | m['dest_region'].isin(HUB_REGIONS)).mean():.1%}")
    print(f"missing weight+volume: express {base.loc[base['service_tier']=='express','weight_kg'].isna().mean():.1%}, "
          f"other {base.loc[base['service_tier']!='express','weight_kg'].isna().mean():.1%}")
    print(f"duplicate rate: {df['shipment_id'].duplicated().mean():.1%}")


if __name__ == "__main__":
    main()
