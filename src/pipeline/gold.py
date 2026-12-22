"""Gold: station-month climate, 1991-2020 normals and country-month summaries."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from climate_dbx.quality import GOLD_CHECKS
from climate_dbx.transforms import monthly_normals, station_month


@dp.materialized_view(
    name="gold_station_month",
    comment="One row per station and month: rainfall total, rain days, completeness, mean "
    "max/min temperature, station location and country.",
    table_properties={"quality": "gold"},
    cluster_by=["country_code", "year"],
)
@dp.expect_all(GOLD_CHECKS)
def gold_station_month():
    months = station_month(spark.read.table("silver_daily_observations"))  # noqa: F821
    stations = spark.read.table("dim_stations").select(  # noqa: F821
        "station_id", "station_name", "country_code", "country_name", "latitude", "longitude", "elevation_m"
    )
    return months.join(stations, "station_id", "left")


@dp.materialized_view(
    name="gold_station_month_normals",
    comment="Per station and calendar month: mean rainfall over complete months 1991-2020 "
    "(WMO standard normal period), kept where at least 10 years are complete.",
    table_properties={"quality": "gold"},
)
def gold_station_month_normals():
    return monthly_normals(spark.read.table("gold_station_month"))  # noqa: F821


@dp.materialized_view(
    name="gold_country_month",
    comment="Per country and month: mean rainfall across stations with a complete month.",
    table_properties={"quality": "gold"},
)
def gold_country_month():
    sm = spark.read.table("gold_station_month").where("prcp_completeness >= 0.8")  # noqa: F821
    return sm.groupBy("country_code", "country_name", "year", "month", "month_start").agg(
        F.round(F.avg("prcp_mm"), 1).alias("mean_station_prcp_mm"),
        F.countDistinct("station_id").alias("complete_stations"),
        F.round(F.avg("tmax_mean_c"), 2).alias("mean_tmax_c"),
    )
