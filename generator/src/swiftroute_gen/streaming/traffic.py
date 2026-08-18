"""Generate the traffic_conditions stream (grain: one event per region per
15-minute window), written as JSON lines ORDERED BY ARRIVAL TIME (created_ts).

Key semantics
-------------
- event_timestamp = window START (event time).
- A window aggregate can only be emitted AFTER the window closes, so
  created_ts = window END + ingest delay. Late arrivals stretch that delay.
- The output file is sorted by created_ts (arrival order), NOT event time:
  reading it top-to-bottom reproduces exactly what a consumer would see,
  including out-of-order event_timestamps.

Injected data problems (Section 3.3 of the design doc)
------------------------------------------------------
- late arrivals:  6% baseline, 18% during rush hour or active incidents
  (same root cause as bursts: the ingest path is overloaded).
- bursts:         during an active incident the affected region emits ~10x
  update events for the same window (rapid re-measurements).
- duplicates:     2% of events re-emitted with the same event_id (retry).
- sensor gaps:    1% of region-windows are silently missing.

congestion_level = baseline(hour) + winter offset + noise, boosted by active
weather events (coupling: bad weather -> worse traffic) and active incidents.
"""

import json

import numpy as np
import pandas as pd

from swiftroute_gen.utils import DATA_DIR, get_rng, load_config

RUSH_HOURS = {7, 8, 16, 17, 18}
WINTER_MONTHS = {11, 12, 1, 2}

# incident persistence in windows (15 min each): accident clears fast,
# roadwork lasts hours-days, closure sits in between
INCIDENT_DURATION_WINDOWS = {"accident": (1, 6), "roadwork": (16, 96), "closure": (8, 48)}


def _hour_baseline(hours: np.ndarray, cfg: dict) -> np.ndarray:
    b = cfg["congestion_baseline_by_hour"]
    return np.select(
        [hours < 6, hours < 9, hours < 16, hours < 19],
        [b["night"], b["morning_peak"], b["midday"], b["evening_peak"]],
        default=b["evening"],
    )


def _weather_severity_lookup(config: dict) -> pd.DataFrame:
    """Max active weather severity per (region, date), from the offline table."""
    weather = pd.read_parquet(DATA_DIR / "offline" / "weather_events.parquet")
    rows = []
    for _, ev in weather.iterrows():
        for d in pd.date_range(ev["start_date"], ev["end_date"], freq="D"):
            rows.append({"region": ev["region"], "date": d.date(), "severity": ev["severity"]})
    return (pd.DataFrame(rows)
            .groupby(["region", "date"], as_index=False)["severity"].max()
            .rename(columns={"severity": "weather_severity"}))


def _build_window_grid(config: dict) -> pd.DataFrame:
    start = pd.Timestamp(config["start_date"])
    minutes = config["traffic_window_minutes"]
    windows = pd.date_range(
        start, start + pd.Timedelta(days=config["days_history"]),
        freq=f"{minutes}min", inclusive="left",
    )
    grid = pd.MultiIndex.from_product(
        [windows, config["regions"]], names=["event_timestamp", "region"]
    ).to_frame(index=False)
    return grid


def _assign_incidents(grid: pd.DataFrame, config: dict, rng: np.random.Generator) -> pd.DataFrame:
    """Sample incident STARTS, then propagate each over its duration windows."""
    grid = grid.sort_values(["region", "event_timestamp"]).reset_index(drop=True)
    n = len(grid)
    types = config["incident_types"]
    avg_dur = np.mean([np.mean(v) for v in INCIDENT_DURATION_WINDOWS.values()])
    start_prob = config["incident_rate_per_window"] / avg_dur

    grid["incident_type"] = "none"
    grid["incident_severity"] = np.nan

    start_idx = np.flatnonzero(rng.random(n) < start_prob)
    windows_per_region = grid.groupby("region").size().iloc[0]

    for i in start_idx:
        itype = str(rng.choice(types))
        dur_lo, dur_hi = INCIDENT_DURATION_WINDOWS[itype]
        dur = int(rng.integers(dur_lo, dur_hi + 1))
        sev = int(rng.choice([1, 2, 3], p=[0.5, 0.35, 0.15]))
        # stay inside the same region's block of rows
        region_block_end = (i // windows_per_region + 1) * windows_per_region
        end = min(i + dur, region_block_end)
        grid.loc[i:end - 1, "incident_type"] = itype
        grid.loc[i:end - 1, "incident_severity"] = sev
    return grid


def generate_traffic(config: dict) -> pd.DataFrame:
    rng = get_rng(config)
    grid = _build_window_grid(config)
    grid = _assign_incidents(grid, config, rng)

    ts = grid["event_timestamp"]
    hours = ts.dt.hour.to_numpy()
    months = ts.dt.month.to_numpy()

    # --- congestion level ---
    congestion = _hour_baseline(hours, config)
    congestion = congestion + np.where(np.isin(months, list(WINTER_MONTHS)),
                                       config["winter_congestion_offset"], 0.0)
    congestion = congestion + rng.normal(0, config["congestion_noise_std"], len(grid))

    # weather coupling: boost scaled by active severity in that region-day
    grid["date"] = ts.dt.date
    wlookup = _weather_severity_lookup(config)
    grid = grid.merge(wlookup, on=["region", "date"], how="left")
    sev = grid["weather_severity"].fillna(0).to_numpy()
    boost = 1.0 + (config["weather_congestion_boost"] - 1.0) * sev / 3.0
    congestion = congestion * boost

    # incident push
    inc_sev = grid["incident_severity"].fillna(0).to_numpy()
    congestion = congestion + 0.12 * inc_sev

    grid["congestion_level"] = np.clip(congestion, 0.0, 1.0).round(3)

    # --- sensor gaps: whole region-windows silently vanish ---
    keep = rng.random(len(grid)) >= config["sensor_gap_rate"]
    grid = grid[keep].reset_index(drop=True)

    # --- bursts: incident windows emit extra rapid update events ---
    incident_mask = grid["incident_type"] != "none"
    extra_per_window = config["traffic_burst_multiplier"] - 1
    bursts = grid[incident_mask].loc[
        grid[incident_mask].index.repeat(extra_per_window)
    ].copy()
    offset_min = rng.uniform(1, config["traffic_window_minutes"] - 1, len(bursts))
    bursts["event_timestamp"] = bursts["event_timestamp"] + pd.to_timedelta(offset_min, unit="m")
    bursts["congestion_level"] = np.clip(
        bursts["congestion_level"] + rng.normal(0, 0.03, len(bursts)), 0, 1
    ).round(3)
    grid = pd.concat([grid, bursts], ignore_index=True)

    # --- created_ts: window END + ingest delay; late arrivals stretch it ---
    window_end = grid["event_timestamp"] + pd.Timedelta(minutes=config["traffic_window_minutes"])
    base_delay_s = rng.uniform(10, 120, len(grid))

    is_peak = np.isin(grid["event_timestamp"].dt.hour.to_numpy(), list(RUSH_HOURS))
    has_incident = (grid["incident_type"] != "none").to_numpy()
    late_rate = np.where(is_peak | has_incident,
                         config["late_arrival_rate_peak"],
                         config["late_arrival_rate_baseline"])
    lo, hi = config["late_delay_min_max_minutes"]
    is_late = rng.random(len(grid)) < late_rate
    late_delay_s = np.where(is_late, rng.uniform(lo * 60, hi * 60, len(grid)), 0.0)

    grid["created_ts"] = window_end + pd.to_timedelta(base_delay_s + late_delay_s, unit="s")

    # --- ids, then duplicates (same event_id, provider retry 1-3 min later) ---
    grid = grid.sort_values("event_timestamp").reset_index(drop=True)
    grid["event_id"] = [f"T{i:07d}" for i in range(len(grid))]

    dup_mask = rng.random(len(grid)) < config["duplicate_rate_stream"]
    dups = grid[dup_mask].copy()
    dups["created_ts"] = dups["created_ts"] + pd.to_timedelta(
        rng.uniform(60, 180, len(dups)), unit="s")
    grid = pd.concat([grid, dups], ignore_index=True)

    # arrival order: exactly what a consumer would see
    grid = grid.sort_values("created_ts").reset_index(drop=True)

    cols = ["event_id", "event_timestamp", "created_ts", "region",
            "congestion_level", "incident_type", "incident_severity"]
    return grid[cols]


def write_hourly_files(df: pd.DataFrame, out_root) -> int:
    """One file per simulated hour of ARRIVAL time (created_ts).

    Layout: traffic/date=YYYY-MM-DD/hour=HH.jsonl
    Each file contains exactly what a consumer would have received during
    that hour, in arrival order - so replaying files in name order (and
    lines in file order) reproduces the stream, including late/out-of-order
    events landing in a LATER file than their event_timestamp suggests.
    """
    df = df.copy()
    df["event_timestamp"] = df["event_timestamp"].map(lambda t: t.isoformat())
    df["incident_severity"] = df["incident_severity"].map(
        lambda v: None if pd.isna(v) else int(v))
    arrival_hour = df["created_ts"].dt.floor("h")
    df["created_ts"] = df["created_ts"].map(lambda t: t.isoformat())

    cols = ["event_id", "event_timestamp", "created_ts", "region",
            "congestion_level", "incident_type", "incident_severity"]
    n_files = 0
    for hour, chunk in df.groupby(arrival_hour):
        day_dir = out_root / f"date={hour.date()}"
        day_dir.mkdir(parents=True, exist_ok=True)
        path = day_dir / f"hour={hour.hour:02d}.jsonl"
        with open(path, "w", encoding="utf-8") as f:
            for rec in chunk[cols].to_dict(orient="records"):
                f.write(json.dumps(rec) + "\n")
        n_files += 1
    return n_files


def main() -> None:
    config = load_config()
    df = generate_traffic(config)

    # generator-internal GROUND TRUTH (the "real world" at event time).
    # Used ONLY by shipments.py to generate labels: real congestion delays
    # real trucks regardless of whether the report reached our system yet.
    # Consumers/features must use the hourly jsonl files (what the system saw).
    df.to_parquet(DATA_DIR / "streaming" / "_traffic_ground_truth.parquet", index=False)

    out_root = DATA_DIR / "streaming" / "traffic"
    n_files = write_hourly_files(df, out_root)
    print(f"Wrote {len(df):,} traffic events -> {n_files:,} hourly files under {out_root}\n")

    # --- sanity report ---
    lag_min = (df["created_ts"] - df["event_timestamp"]).dt.total_seconds() / 60
    window = config["traffic_window_minutes"]
    late = lag_min > (window + 4)  # beyond window close + normal ingest delay
    hours = df["event_timestamp"].dt.hour
    peak = hours.isin(list(RUSH_HOURS)) | (df["incident_type"] != "none")
    print(f"late arrival rate: baseline={late[~peak].mean():.1%}  peak/incident={late[peak].mean():.1%}")
    print(f"duplicate event_ids: {df['event_id'].duplicated().mean():.1%}")
    print(f"incident window share: {(df['incident_type'] != 'none').mean():.1%}")
    print(f"out-of-order (event_time decreases vs prev arrival): "
          f"{(df['event_timestamp'].diff() < pd.Timedelta(0)).mean():.1%}")
    print("\ncongestion by hour bucket (mean):")
    buckets = pd.cut(hours, [0, 6, 9, 16, 19, 24], right=False,
                     labels=["night", "am_peak", "midday", "pm_peak", "evening"])
    print(df.groupby(buckets, observed=True)["congestion_level"].mean().round(3).to_string())


if __name__ == "__main__":
    main()
