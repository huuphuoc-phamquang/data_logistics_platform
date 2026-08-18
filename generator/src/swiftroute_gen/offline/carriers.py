"""Generate the carriers dimension table (grain: one row per carrier).

reliability_score is drawn from fixed quantiles of a right-skewed Beta
distribution: most carriers are reliable, with a small tail of poor ones.
Using quantiles (not random draws) guarantees the 8 values stay spread out
regardless of seed, so the downstream model always has carrier signal to learn.

The skew also means no carrier falls near the bottom of the configured range:
truly bad carriers get dropped by the business long before they appear in
current data (survivorship), so the floor observed here (~0.73) is intentional.
Calibration of "how much delay a 0.73 carrier causes" belongs to the label
formula in shipments.py, not to this distribution.
"""

import numpy as np
import pandas as pd

from swiftroute_gen.utils import DATA_DIR, get_rng, load_config

CARRIER_NAMES = [
    "FastTrack", "RoyalParcel", "SwiftGo", "NorthLine",
    "CityLink", "ParcelHub", "EconoPost", "BudgetShip",
]

TIER_COVERAGE_OPTIONS = [
    "express|standard|economy",
    "express|standard",
    "standard|economy",
    "economy",
]

PAYMENT_TERMS_OPTIONS = ["net_15", "net_30", "net_60"]


def beta_quantiles_right_skewed(n: int, low: float, high: float) -> np.ndarray:
    """Fixed quantiles of Beta(5, 2) mapped onto [low, high].

    Beta(5, 2) concentrates mass near 1 -> most carriers score high,
    a thin left tail produces the few unreliable ones.
    """
    from scipy.stats import beta

    probs = (np.arange(n) + 0.5) / n            # evenly spaced probabilities
    q = beta.ppf(probs, a=5, b=2)               # skewed quantile values in (0, 1)
    return low + q * (high - low)


def generate_carriers(config: dict) -> pd.DataFrame:
    rng = get_rng(config)
    n = config["n_carriers"]
    lo, hi = config["carrier_reliability_range"]

    reliability = np.sort(beta_quantiles_right_skewed(n, lo, hi))[::-1]

    cap_lo, cap_hi = config["carrier_max_daily_capacity_range"]
    cost_lo, cost_hi = config["carrier_base_cost_range"]

    df = pd.DataFrame({
        "carrier_id": [f"C{i+1:02d}" for i in range(n)],
        "carrier_name": CARRIER_NAMES[:n],
        "reliability_score": reliability.round(3),
        "max_daily_capacity": rng.integers(cap_lo, cap_hi + 1, size=n),
        # better carriers tend to cover more tiers and charge more
        "tier_coverage": [
            TIER_COVERAGE_OPTIONS[min(i * len(TIER_COVERAGE_OPTIONS) // n, 3)]
            for i in range(n)
        ],
        "n_active_routes": rng.integers(5, config["n_routes"] + 1, size=n),
        "base_cost": np.round(
            cost_lo + (reliability - lo) / (hi - lo) * (cost_hi - cost_lo)
            + rng.normal(0, 0.5, size=n),
            2,
        ),
        "surcharge_rate": np.round(rng.uniform(0.0, 0.15, size=n), 3),
        "payment_terms": rng.choice(PAYMENT_TERMS_OPTIONS, size=n),
    })
    return df


def main() -> None:
    config = load_config()
    df = generate_carriers(config)
    out = DATA_DIR / "offline" / "carriers.parquet"
    df.to_parquet(out, index=False)
    print(f"Wrote {len(df)} carriers -> {out}")
    print(df.to_string(index=False))


if __name__ == "__main__":
    main()
