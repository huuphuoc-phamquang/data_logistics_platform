"""Generate the weather_events fact table (grain: one row per weather episode).

Design decision (B): event types are CONDITIONED on season and region rather
than uniform - snow concentrates in winter and in northern regions, flood in
the wetter west/south-west, fog and storm favour autumn/winter, high_wind is
year-round. This plants a realistic region x season interaction in the data
for the downstream model to learn.

Assumption (documented in docs/02_data_generator_offline.md): each row is a FINALIZED
episode with a known end_date - a retrospective/backfilled view. A live
system would keep an open record (end_date null) until the episode closes;
that is out of scope here.
"""

import numpy as np
import pandas as pd

from swiftroute_gen.utils import DATA_DIR, get_rng, load_config

WINTER_MONTHS = {11, 12, 1, 2}
AUTUMN_MONTHS = {9, 10}

# relative month weights per event type (index 0 = January)
#   snow: winter only; flood/fog/storm: autumn+winter heavy; high_wind: flat
TYPE_MONTH_WEIGHTS = {
    "snow":      [1.0, 1.0, 0.1, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.6, 1.0],
    "flood":     [0.8, 0.7, 0.5, 0.4, 0.3, 0.2, 0.3, 0.4, 0.6, 0.9, 1.0, 0.9],
    "fog":       [0.9, 0.8, 0.6, 0.4, 0.2, 0.1, 0.1, 0.2, 0.6, 1.0, 1.0, 0.9],
    "storm":     [1.0, 0.9, 0.6, 0.4, 0.3, 0.2, 0.3, 0.4, 0.7, 1.0, 1.0, 1.0],
    "high_wind": [0.8, 0.8, 0.9, 0.7, 0.6, 0.5, 0.5, 0.6, 0.8, 0.9, 0.9, 0.8],
}

# relative region weights per event type
TYPE_REGION_WEIGHTS = {
    "snow":      {"Scotland": 1.0, "North_East": 0.8, "North_West": 0.7,
                  "Midlands": 0.4, "Wales": 0.4, "London": 0.15,
                  "South_East": 0.15, "South_West": 0.1},
    "flood":     {"Wales": 1.0, "South_West": 0.9, "North_West": 0.6,
                  "Scotland": 0.5, "Midlands": 0.4, "North_East": 0.4,
                  "South_East": 0.3, "London": 0.2},
    "fog":       {r: 1.0 for r in
                  ["London", "South_East", "South_West", "Wales", "Midlands",
                   "North_West", "North_East", "Scotland"]},
    "storm":     {"Scotland": 1.0, "Wales": 0.9, "South_West": 0.9,
                  "North_West": 0.8, "North_East": 0.8, "South_East": 0.6,
                  "London": 0.5, "Midlands": 0.5},
    "high_wind": {"Scotland": 1.0, "North_East": 0.9, "Wales": 0.8,
                  "South_West": 0.8, "North_West": 0.7, "Midlands": 0.5,
                  "South_East": 0.5, "London": 0.4},
}

SEVERITY_PROBS = [0.50, 0.35, 0.15]  # severity 1 / 2 / 3


def _sample_event_dates(config: dict, rng: np.random.Generator) -> pd.DatetimeIndex:
    """Sample event start dates over the timeline, denser in winter."""
    start = pd.Timestamp(config["start_date"])
    days = pd.date_range(start, periods=config["days_history"], freq="D")

    n_events = int(config["weather_events_per_year"] * config["days_history"] / 365)

    day_weights = np.array([
        config["weather_winter_multiplier"] if d.month in WINTER_MONTHS else 1.0
        for d in days
    ], dtype=float)
    day_weights /= day_weights.sum()

    chosen = rng.choice(len(days), size=n_events, replace=True, p=day_weights)
    return days[np.sort(chosen)]


def _sample_type(month: int, region: str, rng: np.random.Generator) -> str:
    types = list(TYPE_MONTH_WEIGHTS)
    weights = np.array([
        TYPE_MONTH_WEIGHTS[t][month - 1] * TYPE_REGION_WEIGHTS[t][region]
        for t in types
    ])
    weights /= weights.sum()
    return str(rng.choice(types, p=weights))


def generate_weather_events(config: dict) -> pd.DataFrame:
    rng = get_rng(config)
    regions = config["regions"]
    dur_lo, dur_hi = config["weather_duration_days_range"]

    start_dates = _sample_event_dates(config, rng)
    rows = []
    for i, start in enumerate(start_dates):
        region = str(rng.choice(regions))
        event_type = _sample_type(start.month, region, rng)
        severity = int(rng.choice([1, 2, 3], p=SEVERITY_PROBS))
        # heavier events tend to last longer
        duration = int(np.clip(rng.integers(dur_lo, dur_hi + 1) + (severity - 1),
                               dur_lo, dur_hi + 2))
        rows.append({
            "weather_event_id": f"W{i+1:04d}",
            "region": region,
            "event_type": event_type,
            "severity": severity,
            "start_date": start.date(),
            "end_date": (start + pd.Timedelta(days=duration - 1)).date(),
        })
    return pd.DataFrame(rows)


def main() -> None:
    config = load_config()
    df = generate_weather_events(config)
    out = DATA_DIR / "offline" / "weather_events.parquet"
    df.to_parquet(out, index=False)
    print(f"Wrote {len(df)} weather events -> {out}\n")

    months = pd.to_datetime(df["start_date"]).dt.month
    season = np.where(months.isin(list(WINTER_MONTHS)), "winter",
             np.where(months.isin(list(AUTUMN_MONTHS)), "autumn", "other"))
    print("Sanity: event_type x season")
    print(pd.crosstab(df["event_type"], season).to_string())
    print("\nSanity: snow + flood by region")
    sub = df[df["event_type"].isin(["snow", "flood"])]
    print(pd.crosstab(sub["region"], sub["event_type"]).to_string())


if __name__ == "__main__":
    main()
