"""Calibration check: can a simple model recover the planted signal?

Trains a quick Logistic Regression on the generated data using the same
methodology as the DSAI study (time-based 80/20 split - no random split,
the model must forward-forecast). Target: validation ROC-AUC in ~0.80-0.85.

- Too low  (<0.75): signal got lost in generation noise -> revisit coefficients.
- Too high (>0.90): the task is too easy / something leaks -> add noise.

Features here are deliberately SIMPLE (raw joins, no as-of stream features):
this is a smoke test of the generator, not the Section 04 model.
Congestion uses ground truth at event time, so this check is an upper bound
on what stream-based features can achieve.
"""

import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from swiftroute_gen.offline.shipments import (
    _true_congestion_at_pickup,
    _weather_severity,
)
from swiftroute_gen.utils import DATA_DIR

WINTER_MONTHS = {11, 12, 1, 2}


def build_dataset() -> pd.DataFrame:
    ship = pd.read_parquet(DATA_DIR / "offline" / "shipments.parquet")
    ship = ship.drop_duplicates("shipment_id")            # dedup re-ingested rows
    carriers = pd.read_parquet(DATA_DIR / "offline" / "carriers.parquet")
    routes = pd.read_parquet(DATA_DIR / "offline" / "routes.parquet")

    df = (ship.merge(carriers, on="carrier_id")
              .merge(routes.drop(columns=["origin_region", "dest_region"]), on="route_id"))

    df["weather_severity"] = _weather_severity(
        df["pickup_ts"], df["origin_region"], df["dest_region"])
    df["congestion_at_pickup"] = _true_congestion_at_pickup(
        df["pickup_ts"], df["origin_region"])
    df["is_winter"] = df["pickup_ts"].dt.month.isin(list(WINTER_MONTHS)).astype(int)
    df["is_out_of_coverage"] = [
        int(t not in cov) for t, cov in zip(df["service_tier"], df["tier_coverage"])
    ]
    df["is_express"] = (df["service_tier"] == "express").astype(int)
    df["is_economy"] = (df["service_tier"] == "economy").astype(int)
    df["weight_kg"] = df["weight_kg"].fillna(df["weight_kg"].median())
    return df


FEATURES = [
    "reliability_score", "historical_delay_rate", "distance_km", "n_depot_hops",
    "n_major_cities_on_route", "weather_severity", "congestion_at_pickup",
    "is_winter", "is_out_of_coverage", "is_express", "is_economy", "weight_kg",
]


def main() -> None:
    df = build_dataset().sort_values("pickup_ts")
    split = int(len(df) * 0.8)
    train, val = df.iloc[:split], df.iloc[split:]

    model = make_pipeline(
        StandardScaler(),
        LogisticRegression(class_weight="balanced", max_iter=1000),
    )
    model.fit(train[FEATURES], train["is_delayed"])

    auc_train = roc_auc_score(train["is_delayed"], model.predict_proba(train[FEATURES])[:, 1])
    auc_val = roc_auc_score(val["is_delayed"], model.predict_proba(val[FEATURES])[:, 1])

    print(f"train AUC: {auc_train:.4f}")
    print(f"val   AUC: {auc_val:.4f}   (target band: 0.80 - 0.85)")

    lr = model.named_steps["logisticregression"]
    coefs = pd.Series(lr.coef_[0], index=FEATURES).sort_values(key=np.abs, ascending=False)
    print("\ntop coefficients (standardized):")
    print(coefs.round(3).to_string())

    # top-15% capture rate, mirroring the DSAI operating constraint
    val_scores = model.predict_proba(val[FEATURES])[:, 1]
    k = int(len(val) * 0.15)
    top_idx = np.argsort(val_scores)[::-1][:k]
    captured = val["is_delayed"].to_numpy()[top_idx].sum()
    total = val["is_delayed"].sum()
    print(f"\nRecall@Top-15%: {captured}/{total} = {captured/total:.1%}")


if __name__ == "__main__":
    main()
