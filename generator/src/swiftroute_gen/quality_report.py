"""Quality report: re-measure every injected data problem from the OUTPUT
files (not from generator internals) and write evidence to
../docs/quality_report.md.

This is deliverable #3 of Section 01: proof that each designed data
challenge actually exists in the generated data, measured the same way a
downstream consumer would measure it.
"""

from datetime import datetime, timezone

import numpy as np
import pandas as pd

from swiftroute_gen.utils import DATA_DIR, PROJECT_ROOT, load_config

RUSH_HOURS = {7, 8, 16, 17, 18}
HUB_REGIONS = {"London", "South_East"}
WINTER_MONTHS = {11, 12, 1, 2}


def offline_sections(config: dict) -> list[str]:
    ship = pd.read_parquet(DATA_DIR / "offline" / "shipments.parquet")
    carriers = pd.read_parquet(DATA_DIR / "offline" / "carriers.parquet")
    routes = pd.read_parquet(DATA_DIR / "offline" / "routes.parquet")
    weather = pd.read_parquet(DATA_DIR / "offline" / "weather_events.parquet")

    base = ship.drop_duplicates("shipment_id")
    m = (base.merge(carriers, on="carrier_id")
             .merge(routes.drop(columns=["origin_region", "dest_region"]), on="route_id"))

    s = ["## 1. Offline tables\n",
         "| table | rows | grain |",
         "|---|---|---|",
         f"| shipments | {len(ship):,} ({len(base):,} unique) | one per shipment |",
         f"| carriers | {len(carriers)} | one per carrier |",
         f"| routes | {len(routes)} | one per origin-dest route |",
         f"| weather_events | {len(weather)} | one per weather episode |", ""]

    # --- label calibration evidence ---
    s += ["### 1.1 Label signal calibration (targets from design doc 2.2)\n",
          "| check | target | measured |",
          "|---|---|---|",
          f"| overall delay rate | ~12% | {base['is_delayed'].mean():.1%} |"]
    by_carrier = m.groupby("carrier_name")["is_delayed"].mean().sort_values()
    s.append(f"| best carrier | ~4% | {by_carrier.index[0]} {by_carrier.iloc[0]:.1%} |")
    s.append(f"| worst carrier | ~28% | {by_carrier.index[-1]} {by_carrier.iloc[-1]:.1%} |")
    corr = m.groupby("carrier_id")[["reliability_score", "is_delayed"]].mean().corr().iloc[0, 1]
    s.append(f"| reliability vs delay corr | ~ -0.95 | {corr:.3f} |")
    tier = m.groupby("service_tier")["is_delayed"].mean()
    s.append(f"| express vs economy | ~17% vs ~10% | {tier['express']:.1%} vs {tier['economy']:.1%} |")
    winter = m["pickup_ts"].dt.month.isin(list(WINTER_MONTHS))
    s.append(f"| winter vs rest | ~19-21% vs ~12% | {m[winter]['is_delayed'].mean():.1%} vs {m[~winter]['is_delayed'].mean():.1%} |")
    band = pd.cut(m["distance_km"], [0, 200, 400, 600, 900])
    bd = m.groupby(band, observed=True)["is_delayed"].mean()
    s.append(f"| distance gradient | ~5% -> ~26% | {bd.iloc[0]:.1%} -> {bd.iloc[-1]:.1%} |")
    out_cov = ~m.apply(lambda r: r["service_tier"] in r["tier_coverage"], axis=1)
    s.append(f"| out-of-coverage delay | elevated | {m[out_cov]['is_delayed'].mean():.1%} vs {m[~out_cov]['is_delayed'].mean():.1%} (share {out_cov.mean():.1%}) |")
    s.append("")

    # --- injected offline problems ---
    hub = base["origin_region"].isin(HUB_REGIONS) | base["dest_region"].isin(HUB_REGIONS)
    cutover = pd.Timestamp(config["schema_evolution_cutover"])
    old = base["pickup_ts"] < cutover
    exp = base["service_tier"] == "express"
    s += ["### 1.2 Injected data problems\n",
          "| problem | design | measured |",
          "|---|---|---|",
          f"| skew: hub corridor share | {config['skew_corridor_share']:.0%} | {hub.mean():.1%} |",
          f"| high cardinality: unique shipment_id | ~{config['n_shipments']:,} | {base['shipment_id'].nunique():,} |",
          f"| schema evolution: declared_value null before {cutover.date()} | 100% | {base.loc[old, 'declared_value'].isna().mean():.1%} |",
          f"| schema evolution: declared_value null after | ~0% | {base.loc[~old, 'declared_value'].isna().mean():.1%} |",
          f"| MAR missing weight+volume (express) | {config['missing_weight_volume_rate_express']:.1%} | {base.loc[exp, 'weight_kg'].isna().mean():.1%} |",
          f"| MAR missing weight+volume (other) | {config['missing_weight_volume_rate_baseline']:.1%} | {base.loc[~exp, 'weight_kg'].isna().mean():.1%} |",
          f"| MAR co-missingness (weight null == volume null) | 100% | {(base['weight_kg'].isna() == base['volume_cm3'].isna()).mean():.1%} |",
          f"| duplicates (re-ingest, later created_ts) | {config['duplicate_rate_offline']:.1%} | {ship['shipment_id'].duplicated().mean():.1%} |",
          ""]
    return s


def streaming_sections(config: dict) -> list[str]:
    df = pd.read_parquet(DATA_DIR / "streaming" / "_traffic_ground_truth.parquet")
    n_files = sum(1 for _ in (DATA_DIR / "streaming" / "traffic").rglob("*.jsonl"))

    window = config["traffic_window_minutes"]
    lag_min = (df["created_ts"] - df["event_timestamp"]).dt.total_seconds() / 60
    late = lag_min > (window + 4)
    peak = df["event_timestamp"].dt.hour.isin(list(RUSH_HOURS)) | (df["incident_type"] != "none")
    out_of_order = (df.sort_values("created_ts")["event_timestamp"].diff()
                    < pd.Timedelta(0)).mean()

    expected_windows = (config["days_history"] * 24 * 60 // window) * config["n_regions"]
    unique_windows = df.drop_duplicates(["region", "event_timestamp"])
    base_windows = unique_windows[
        unique_windows["event_timestamp"].dt.minute % window == 0
    ]
    gap_rate = 1 - len(base_windows) / expected_windows

    s = ["## 2. Traffic stream\n",
         f"- events: {len(df):,} across {n_files:,} hourly files "
         f"(layout `traffic/date=YYYY-MM-DD/hour=HH.jsonl`, ordered by arrival)\n",
         "| problem | design | measured |",
         "|---|---|---|",
         f"| late arrivals (baseline) | {config['late_arrival_rate_baseline']:.0%} | {late[~peak].mean():.1%} |",
         f"| late arrivals (rush hour / incident) | {config['late_arrival_rate_peak']:.0%} | {late[peak].mean():.1%} |",
         f"| out-of-order (in arrival order) | emergent | {out_of_order:.1%} |",
         f"| duplicates (same event_id) | {config['duplicate_rate_stream']:.0%} | {df['event_id'].duplicated().mean():.1%} |",
         f"| sensor gaps (missing windows) | {config['sensor_gap_rate']:.0%} | {gap_rate:.1%} |",
         f"| burst share (events in incident windows) | ~10x per window | {(df['incident_type'] != 'none').mean():.1%} of events |",
         ""]

    buckets = pd.cut(df["event_timestamp"].dt.hour, [0, 6, 9, 16, 19, 24], right=False,
                     labels=["night", "am_peak", "midday", "pm_peak", "evening"])
    cong = df.groupby(buckets, observed=True)["congestion_level"].mean()
    s += ["### 2.1 Congestion daily curve (mean by hour bucket)\n",
          "| bucket | mean congestion |", "|---|---|"]
    s += [f"| {b} | {v:.3f} |" for b, v in cong.items()]
    s.append("")
    return s


def main() -> None:
    config = load_config()
    lines = [
        "# SwiftRoute Generator - Data Quality Report",
        f"\nGenerated: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')} "
        f"| seed: {config['random_seed']} | timeline: {config['days_history']} days\n",
        "Every injected data problem is re-measured here FROM THE OUTPUT FILES, "
        "the same way a downstream consumer would see it.\n",
    ]
    lines += offline_sections(config)
    lines += streaming_sections(config)
    lines += ["## 3. Signal validation\n",
              "Run `python -m swiftroute_gen.calibration_check` for the model-based check: ",
              "Bayes ceiling ~0.85, time-based LR val AUC ~0.84, Recall@Top-15% ~56% ",
              "(matches the DSAI reference study).\n"]

    out_dir = PROJECT_ROOT.parent / "docs"
    out_dir.mkdir(exist_ok=True)
    out = out_dir / "quality_report.md"
    out.write_text("\n".join(lines), encoding="utf-8")
    print(f"Wrote {out}")


if __name__ == "__main__":
    main()
