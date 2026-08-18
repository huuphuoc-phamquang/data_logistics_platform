"""Generate the routes dimension table (grain: one route per origin-dest pair).

Design decision (B): historical_delay_rate is STRUCTURAL, not random.
It is derived from the route's physical properties (distance, depot hops,
major cities crossed) plus small noise. This guarantees that a clustering
analysis on route attributes (like DSAI extension E1) rediscovers the
long-haul-risky / short-haul-safe structure instead of finding pure noise.

Dependency chain inside this table:
    distance_km -> n_depot_hops -> historical_delay_rate
                -> avg_transit_days
"""

import numpy as np
import pandas as pd

from swiftroute_gen.utils import DATA_DIR, get_rng, load_config

# corridors involving these regions get extra route density (skew, Section 2.3)
HUB_REGIONS = ["London", "South_East"]

# approximate region centroids on a km grid (x=east, y=north) - coarse UK
# geography so route distances are consistent with the real map (e.g. London
# to South_East is short, London to Scotland is long)
REGION_COORDS = {
    "London": (530, 180),
    "South_East": (500, 150),
    "South_West": (300, 120),
    "Wales": (280, 280),
    "Midlands": (430, 300),
    "North_West": (360, 420),
    "North_East": (430, 500),
    "Scotland": (300, 680),
}


def _sample_route_pairs(config: dict, rng: np.random.Generator) -> list[tuple[str, str]]:
    """Sample origin-dest pairs, oversampling hub corridors, incl. a few intra-region."""
    regions = config["regions"]
    n_routes = config["n_routes"]

    pairs: set[tuple[str, str]] = set()

    # guarantee every region appears at least once as origin
    for r in regions:
        dest = rng.choice([x for x in regions if x != r])
        pairs.add((r, str(dest)))

    # a few intra-region (short-haul) routes
    for r in rng.choice(regions, size=3, replace=False):
        pairs.add((str(r), str(r)))

    # fill the rest, biased toward hub corridors
    while len(pairs) < n_routes:
        if rng.random() < 0.5:
            a = str(rng.choice(HUB_REGIONS))
            b = str(rng.choice([x for x in regions if x != a]))
        else:
            a, b = (str(x) for x in rng.choice(regions, size=2, replace=False))
        pairs.add((a, b))

    return sorted(pairs)[:n_routes]


def generate_routes(config: dict) -> pd.DataFrame:
    rng = get_rng(config)
    pairs = _sample_route_pairs(config, rng)
    n = len(pairs)

    hops_lo, hops_hi = config["n_depot_hops_range"]
    cities_lo, cities_hi = config["n_major_cities_on_route_range"]

    origins = [p[0] for p in pairs]
    dests = [p[1] for p in pairs]
    intra = np.array([o == d for o, d in pairs])

    # distance follows coarse UK geography: euclidean centroid distance
    # * road winding factor (real roads are not straight lines) + noise.
    # Intra-region routes are short local hauls.
    euclid = np.array([
        np.hypot(
            REGION_COORDS[o][0] - REGION_COORDS[d][0],
            REGION_COORDS[o][1] - REGION_COORDS[d][1],
        )
        for o, d in pairs
    ])
    winding = rng.uniform(1.2, 1.4, size=n)
    distance = np.where(
        intra,
        rng.uniform(30, 120, size=n),
        euclid * winding + rng.normal(0, 15, n),
    ).clip(30).round(0)

    dist_norm = (distance - distance.min()) / (distance.max() - distance.min())

    # hops grow with distance (long-haul needs more transfer depots) + noise
    hops = np.clip(
        np.round(hops_lo + dist_norm * (hops_hi - hops_lo) + rng.normal(0, 0.5, n)),
        hops_lo, hops_hi,
    ).astype(int)

    # major cities: loosely tied to distance, +1 bump if a hub is an endpoint
    hub_endpoint = np.array([(o in HUB_REGIONS) or (d in HUB_REGIONS) for o, d in pairs])
    cities = np.clip(
        np.round(dist_norm * cities_hi + hub_endpoint + rng.normal(0, 0.6, n)),
        cities_lo, cities_hi,
    ).astype(int)

    # STRUCTURAL delay rate: distance + hops + cities each contribute, small noise
    delay_rate = (
        0.04
        + 0.14 * dist_norm
        + 0.020 * (hops - hops_lo)
        + 0.010 * cities
        + rng.normal(0, 0.03, n)
    ).clip(0.03, 0.32).round(3)

    # transit days: distance-driven, each hop adds handling time
    transit_days = (0.5 + distance / 300 + 0.4 * hops + rng.normal(0, 0.2, n)).clip(0.5).round(1)

    return pd.DataFrame({
        "route_id": [f"R{i+1:03d}" for i in range(n)],
        "origin_region": origins,
        "dest_region": dests,
        "distance_km": distance,
        "n_depot_hops": hops,
        "n_major_cities_on_route": cities,
        "historical_delay_rate": delay_rate,
        "avg_transit_days": transit_days,
    })


def main() -> None:
    config = load_config()
    df = generate_routes(config)
    out = DATA_DIR / "offline" / "routes.parquet"
    df.to_parquet(out, index=False)
    print(f"Wrote {len(df)} routes -> {out}")
    print(df.head(10).to_string(index=False))
    print("...")
    corr = df[["distance_km", "n_depot_hops", "historical_delay_rate"]].corr().round(2)
    print("\nStructural sanity check (correlations):")
    print(corr.to_string())


if __name__ == "__main__":
    main()
