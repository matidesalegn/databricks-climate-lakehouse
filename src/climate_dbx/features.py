"""Features, splits and metrics for the one-month-ahead rainfall forecast (pandas only).

Target: rainfall total (mm) of month t at a station. Features use only months before t,
plus the station's normal for the calendar month computed from TRAINING years only, so no
information from validation or test years leaks into training.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

MIN_COMPLETENESS = 0.8
FEATURES = [
    "lag_1", "lag_2", "lag_3", "lag_12", "mean_3", "anom_1",
    "normal_month", "month_sin", "month_cos",
    "latitude", "longitude", "elevation_m",
]


def build_frame(station_months: pd.DataFrame, train_end_year: int) -> pd.DataFrame:
    """station_months -> one row per (station, month) with lag features and the target.

    Months below MIN_COMPLETENESS become NaN (unknown), so a lag over a gap is missing rather
    than wrong; rows whose target is unknown are dropped.
    """
    df = station_months.copy()
    df["prcp"] = np.where(df["prcp_completeness"] >= MIN_COMPLETENESS, df["prcp_mm"], np.nan)
    df["t"] = df["year"] * 12 + (df["month"] - 1)

    # Reindex every station to a gap-free monthly calendar so shift(k) means k months back.
    parts = []
    for sid, g in df.groupby("station_id", sort=True):
        full = pd.DataFrame({"t": np.arange(g["t"].min(), g["t"].max() + 1)})
        g = full.merge(g, on="t", how="left")
        g["station_id"] = sid
        for col in ("latitude", "longitude", "elevation_m"):
            g[col] = g[col].ffill().bfill()
        parts.append(g)
    df = pd.concat(parts, ignore_index=True)
    df["year"] = df["t"] // 12
    df["month"] = df["t"] % 12 + 1

    train = df[df["year"] <= train_end_year]
    normals = train.groupby(["station_id", "month"])["prcp"].mean().rename("normal_month").reset_index()
    df = df.merge(normals, on=["station_id", "month"], how="left")

    df = df.sort_values(["station_id", "t"]).reset_index(drop=True)
    g = df.groupby("station_id")["prcp"]
    for k in (1, 2, 3, 12):
        df[f"lag_{k}"] = g.shift(k)
    df["mean_3"] = df[["lag_1", "lag_2", "lag_3"]].mean(axis=1, skipna=False)
    prev_normal = df.groupby("station_id")["normal_month"].shift(1)
    df["anom_1"] = df["lag_1"] - prev_normal
    df["month_sin"] = np.sin(2 * np.pi * df["month"] / 12)
    df["month_cos"] = np.cos(2 * np.pi * df["month"] / 12)
    df["target"] = df["prcp"]
    return df[df["target"].notna() & df["normal_month"].notna()].reset_index(drop=True)


def split(df: pd.DataFrame, train_end: int, valid_end: int) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Time-ordered split: train <= train_end < valid <= valid_end < test."""
    return (
        df[df["year"] <= train_end],
        df[(df["year"] > train_end) & (df["year"] <= valid_end)],
        df[df["year"] > valid_end],
    )


def metrics(y_true: np.ndarray, y_pred: np.ndarray) -> dict[str, float]:
    y_true = np.asarray(y_true, dtype=float)
    y_pred = np.clip(np.asarray(y_pred, dtype=float), 0.0, None)
    err = y_pred - y_true
    return {
        "mae": float(np.mean(np.abs(err))),
        "rmse": float(np.sqrt(np.mean(err**2))),
        "bias": float(np.mean(err)),
        "n": float(len(y_true)),
    }


def skill(model_mae: float, reference_mae: float) -> float:
    """Mean absolute error skill score: 1 = perfect, 0 = no better than the reference."""
    return 1.0 - model_mae / reference_mae if reference_mae > 0 else float("nan")
