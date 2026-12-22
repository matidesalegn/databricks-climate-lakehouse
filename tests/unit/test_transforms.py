"""Typing, scaling, metadata parsing and station-month aggregation."""

import datetime as dt

from pyspark.sql import functions as F

from climate_dbx.transforms import (
    RAW_SCHEMA,
    batch_ts,
    monthly_normals,
    parse_countries,
    parse_stations,
    station_month,
    typed_observations,
)


def bronze(spark, rows):
    df = spark.createDataFrame(rows, RAW_SCHEMA)
    return (
        df.withColumn("_rescued_data", F.lit(None).cast("string"))
        .withColumn("source_file", F.lit("/Volumes/c/s/landing/ghcn/by_station/20261221T184500Z/ET000063450.csv.gz"))
        .withColumn("landed_at", batch_ts(F.col("source_file")))
    )


def test_batch_ts_parses_the_landing_folder(spark):
    got = bronze(spark, [("ET000063450", "20200101", "PRCP", 5, None, None, "S", None)]).first()["landed_at"]
    assert got == dt.datetime(2026, 12, 21, 18, 45, 0)


def test_typed_scales_filters_scope_and_blanks_flags(spark):
    rows = [
        ("ET000063450", "20200701", "PRCP", 125, "", "", "S", None),  # 12.5 mm
        ("ET000063450", "20200701", "TMAX", 243, None, None, "S", None),  # 24.3 C
        ("ET000063450", "20200701", "SNWD", 0, None, None, "S", None),  # element out of scope
        ("ET000063450", "19800101", "PRCP", 10, None, None, "S", None),  # before min_date
        ("ET000063450", "notadate", "PRCP", 10, None, None, "S", None),  # kept: quarantined later
    ]
    out = {(r["element"], str(r["obs_date"])): r for r in typed_observations(bronze(spark, rows)).collect()}
    assert set(out) == {("PRCP", "2020-07-01"), ("TMAX", "2020-07-01"), ("PRCP", "None")}
    assert out[("PRCP", "2020-07-01")]["value"] == 12.5
    assert out[("TMAX", "2020-07-01")]["value"] == 24.3
    assert out[("PRCP", "2020-07-01")]["q_flag"] is None


def test_parse_stations_and_countries(spark):
    line = "ET000063450   9.0330   38.7500 2354.0    ADDIS ABABA-BOLE               GSN     63450"
    st = parse_stations(spark.createDataFrame([(line,)], "value STRING")).first()
    got = (st["station_id"], st["country_code"], st["latitude"], st["longitude"])
    assert got == ("ET000063450", "ET", 9.033, 38.75)
    assert st["elevation_m"] == 2354.0 and st["station_name"] == "ADDIS ABABA-BOLE" and st["wmo_id"] == "63450"
    c = parse_countries(spark.createDataFrame([("ET Ethiopia",)], "value STRING")).first()
    assert (c["country_code"], c["country_name"]) == ("ET", "Ethiopia")


def test_station_month_totals_rain_days_and_completeness(spark):
    days = [(f"2020-02-{d:02d}", "PRCP", 2.0 if d % 2 else 0.5) for d in range(1, 26)]  # 25 of 29 days
    days += [("2020-02-01", "TMAX", 30.0), ("2020-02-02", "TMAX", 32.0)]
    silver = spark.createDataFrame(
        [("ET000063450", d, e, v) for d, e, v in days], "station_id STRING, d STRING, element STRING, value DOUBLE"
    ).selectExpr("station_id", "to_date(d) AS obs_date", "element", "value")
    r = station_month(silver).first()
    assert (r["year"], r["month"], r["days_in_month"]) == (2020, 2, 29)
    assert r["prcp_days"] == 25 and r["rain_days"] == 13
    assert r["prcp_mm"] == 13 * 2.0 + 12 * 0.5
    assert r["prcp_completeness"] == round(25 / 29, 4)
    assert r["tmax_mean_c"] == 31.0 and r["tmin_days"] == 0


def test_normals_need_enough_complete_years(spark):
    rows = [("A", y, 7, 100.0 + y - 2000, 1.0) for y in range(2001, 2011)]  # 10 complete Julys
    rows += [("B", y, 7, 50.0, 1.0) for y in range(2001, 2006)]  # only 5
    rows += [("A", 2015, 7, 9999.0, 0.5)]  # incomplete: ignored
    sm = spark.createDataFrame(rows, "station_id STRING, year INT, month INT, prcp_mm DOUBLE, prcp_completeness DOUBLE")
    out = monthly_normals(sm).collect()
    assert len(out) == 1 and out[0]["station_id"] == "A"
    assert out[0]["normal_prcp_mm"] == 105.5 and out[0]["normal_years"] == 10


def test_station_month_is_exact_and_order_independent(spark):
    # 0.1 + 0.2 style sums and a mean ending in 5 at the rounding digit: decimal maths gives the
    # textbook answer whatever the row order, so a recompute never changes the serving row hash.
    vals = [("PRCP", 0.1), ("PRCP", 0.2), ("PRCP", 0.7), ("TMAX", 10.0), ("TMAX", 10.0), ("TMAX", 10.0),
            ("TMAX", 10.1)]
    rows = [("ET000063450", f"2021-03-{i + 1:02d}", e, v) for i, (e, v) in enumerate(vals)]
    schema = "station_id STRING, d STRING, element STRING, value DOUBLE"
    fwd = spark.createDataFrame(rows, schema).selectExpr("station_id", "to_date(d) AS obs_date", "element", "value")
    rev = spark.createDataFrame(rows[::-1], schema).selectExpr(
        "station_id", "to_date(d) AS obs_date", "element", "value").repartition(3)
    a, b = station_month(fwd).first(), station_month(rev).first()
    assert a["prcp_mm"] == 1.0 and a["tmax_mean_c"] == 10.03
    assert a.asDict() == b.asDict()
