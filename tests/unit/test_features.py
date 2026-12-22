"""Forecast features: lags count calendar months, gaps stay unknown, no leakage."""

import numpy as np
import pandas as pd

from climate_dbx.features import FEATURES, build_frame, metrics, skill, split


def history(station="A", years=range(2010, 2024), gap=None):
    rows = []
    for y in years:
        for m in range(1, 13):
            if gap and (y, m) == gap:
                continue
            rows.append({"station_id": station, "year": y, "month": m, "prcp_mm": float(m * 10 + (y - 2000)),
                         "prcp_completeness": 1.0, "latitude": 9.0, "longitude": 38.7, "elevation_m": 2354.0})
    return pd.DataFrame(rows)


def test_lags_are_calendar_months_even_across_gaps():
    df = build_frame(history(gap=(2015, 3)), train_end_year=2016)
    april = df[(df.year == 2015) & (df.month == 4)].iloc[0]
    assert np.isnan(april["lag_1"])  # March 2015 missing -> unknown, not February
    assert april["lag_2"] == 2 * 10 + 15  # February 2015
    assert april["lag_12"] == 4 * 10 + 14  # April 2014


def test_incomplete_months_become_missing():
    h = history()
    h.loc[(h.year == 2012) & (h.month == 5), "prcp_completeness"] = 0.5
    df = build_frame(h, train_end_year=2016)
    assert df[(df.year == 2012) & (df.month == 5)].empty  # target unknown -> row dropped
    assert np.isnan(df[(df.year == 2012) & (df.month == 6)].iloc[0]["lag_1"])


def test_normals_use_training_years_only():
    h = history()
    h.loc[h.year > 2016, "prcp_mm"] = 10_000.0  # huge values after training must not move normals
    df = build_frame(h, train_end_year=2016)
    assert df["normal_month"].max() < 200


def test_split_and_features_present():
    df = build_frame(history(), train_end_year=2016)
    tr, va, te = split(df, 2016, 2020)
    assert tr.year.max() <= 2016 < va.year.min() and va.year.max() <= 2020 < te.year.min()
    assert set(FEATURES) <= set(df.columns)


def test_metrics_and_skill():
    m = metrics(np.array([10.0, 20.0]), np.array([12.0, -5.0]))  # negative forecast clipped to 0
    assert m["mae"] == 11.0 and m["bias"] == (2 - 20) / 2
    assert skill(5.0, 10.0) == 0.5 and np.isnan(skill(1.0, 0.0))
