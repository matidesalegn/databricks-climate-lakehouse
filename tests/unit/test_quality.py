"""Silver rules and quarantine are exact complements, and each rule catches what it names."""

from climate_dbx.quality import GOLD_CHECKS, RULES, all_rules_expr, reject_reasons_expr

ROWS = [
    # station_id,    date,          element, value, q_flag, rescued, expected reasons
    ("ET000063450", "2020-07-01", "PRCP", 12.5, None, None, []),
    ("ET000063450", "2020-07-02", "TMAX", 24.0, "", None, []),
    ("ET000063450", "2020-07-03", "PRCP", -1.0, None, None, ["physically_plausible"]),
    ("ET000063450", "2020-07-04", "PRCP", 3.0, "D", None, ["passed_noaa_qc"]),
    ("bad", "2020-07-05", "PRCP", 3.0, None, None, ["valid_station_id"]),
    ("ET000063450", None, "PRCP", 3.0, None, None, ["valid_date"]),
    ("ET000063450", "2020-07-06", "TMIN", None, None, None, ["value_present", "physically_plausible"]),
    ("ET000063450", "2020-07-07", "PRCP", 3.0, None, '{"x":1}', ["schema_conforms"]),
    ("ET000063450", "2999-01-01", "PRCP", 3.0, None, None, ["valid_date"]),
    ("KE000063612", "2021-04-30", "PRCP", 1825.0, None, None, []),
]


def frame(spark):
    return spark.createDataFrame(
        [r[:6] for r in ROWS],
        "station_id STRING, d STRING, element STRING, value DOUBLE, q_flag STRING, _rescued_data STRING",
    ).selectExpr("*", "to_date(d) AS obs_date")


def test_rules_never_return_null(spark):
    df = frame(spark)
    for name, rule in RULES.items():
        assert df.where(f"({rule}) IS NULL").count() == 0, name


def test_silver_and_quarantine_partition_the_input(spark):
    df = frame(spark)
    good = df.where(all_rules_expr()).count()
    bad = df.where(f"NOT ({all_rules_expr()})").count()
    assert good + bad == len(ROWS)
    assert good == sum(1 for r in ROWS if not r[6])


def test_reject_reasons_name_every_broken_rule(spark):
    got = {
        (r["station_id"], r["d"]): sorted(r["reasons"])
        for r in frame(spark).selectExpr("station_id", "d", f"{reject_reasons_expr()} AS reasons").collect()
    }
    for row in ROWS:
        assert got[(row[0], row[1])] == sorted(row[6]), row


def test_gold_checks_are_valid_sql(spark):
    df = spark.createDataFrame(
        [(0.9, 3, 20, 120.0, 9.0, 38.0)],
        "prcp_completeness DOUBLE, rain_days LONG, prcp_days LONG, prcp_mm DOUBLE, latitude DOUBLE, longitude DOUBLE",
    )
    for name, check in GOLD_CHECKS.items():
        assert df.where(check).count() == 1, name
