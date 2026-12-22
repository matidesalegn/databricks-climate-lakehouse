"""Silver: typed, validated, latest value per (station, day, element); failures quarantined.

NOAA republishes a station's whole history when any of its values change, so the same
observation arrives once per landed file version. Auto CDC (SCD type 1) keeps the newest
version per key, ordered by the landing batch time.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from climate_dbx.quality import RULES, all_rules_expr, reject_reasons_expr
from climate_dbx.transforms import typed_observations

MIN_DATE = spark.conf.get("ghcn.min_date", "1991-01-01")  # noqa: F821


@dp.temporary_view(name="observations_validated")
@dp.expect_all_or_drop(RULES)
def observations_validated():
    return typed_observations(spark.readStream.table("bronze_ghcn_daily"), MIN_DATE)  # noqa: F821


dp.create_streaming_table(
    name="silver_daily_observations",
    comment="Valid daily observations since 1991 in mm / deg C; latest NOAA version per key.",
    table_properties={"quality": "silver", "delta.enableChangeDataFeed": "true"},
    cluster_by=["station_id", "obs_date"],
)

dp.create_auto_cdc_flow(
    target="silver_daily_observations",
    source="observations_validated",
    keys=["station_id", "obs_date", "element"],
    sequence_by=F.col("landed_at"),
    except_column_list=["_rescued_data"],
    stored_as_scd_type=1,
)


@dp.table(
    name="quarantine_daily_observations",
    comment="Rows in scope that failed at least one rule, with the names of the rules they broke.",
    table_properties={"quality": "quarantine"},
)
def quarantine_daily_observations():
    typed = typed_observations(spark.readStream.table("bronze_ghcn_daily"), MIN_DATE)  # noqa: F821
    return typed.where(f"NOT ({all_rules_expr()})").withColumn("reject_reasons", F.expr(reject_reasons_expr()))
