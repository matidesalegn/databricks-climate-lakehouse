"""DataFrame transforms shared by the pipeline and the tests (pure functions, no I/O)."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from climate_dbx.quality import ELEMENTS

# by_station/<batch>/<STATION>.csv.gz, batch = UTC time the landing job ran, e.g. 20261221T184500Z
BATCH_PATTERN = r"by_station/(\d{8}T\d{6}Z)/"

RAW_SCHEMA = (
    "station_id STRING, obs_date_raw STRING, element STRING, data_value INT, "
    "m_flag STRING, q_flag STRING, s_flag STRING, obs_time STRING"
)


def batch_ts(path: Column) -> Column:
    """Landing batch time parsed from a file path; orders file versions for Auto CDC."""
    return F.try_to_timestamp(F.regexp_extract(path, BATCH_PATTERN, 1), F.lit("yyyyMMdd'T'HHmmss'Z'"))


def typed_observations(bronze: DataFrame, min_date: str = "1991-01-01") -> DataFrame:
    """Bronze rows -> typed rows in scope (kept elements, on or after min_date).

    Scaling: GHCN stores tenths of mm (PRCP) and tenths of deg C (temperatures).
    Rows out of scope are filtered, not quarantined: they are valid data we do not use.
    """
    obs_date = F.expr("try_to_date(obs_date_raw, 'yyyyMMdd')")  # NULL on bad input (ANSI-safe)
    return (
        bronze.where(F.col("element").isin(*ELEMENTS))
        .withColumn("obs_date", obs_date)
        .where(F.col("obs_date").isNull() | (F.col("obs_date") >= F.lit(min_date).cast("date")))
        .select(
            F.trim("station_id").alias("station_id"),
            "obs_date",
            "element",
            (F.col("data_value") / F.lit(10.0)).try_cast("double").alias("value"),
            F.nullif(F.trim("m_flag"), F.lit("")).alias("m_flag"),
            F.nullif(F.trim("q_flag"), F.lit("")).alias("q_flag"),
            F.nullif(F.trim("s_flag"), F.lit("")).alias("s_flag"),
            "_rescued_data",
            "source_file",
            "landed_at",
        )
    )


def parse_stations(lines: DataFrame) -> DataFrame:
    """ghcnd-stations.txt (fixed width, one `value` column) -> station dimension."""
    v = F.col("value")
    return lines.select(
        F.trim(F.substring(v, 1, 11)).alias("station_id"),
        F.substring(v, 1, 2).alias("country_code"),
        F.trim(F.substring(v, 13, 8)).try_cast("double").alias("latitude"),
        F.trim(F.substring(v, 22, 9)).try_cast("double").alias("longitude"),
        F.nullif(F.trim(F.substring(v, 32, 6)).try_cast("double"), F.lit(-999.9)).alias("elevation_m"),
        F.trim(F.substring(v, 42, 30)).alias("station_name"),
        F.nullif(F.trim(F.substring(v, 81, 5)), F.lit("")).alias("wmo_id"),
    ).where(F.length("station_id") == 11)


def parse_countries(lines: DataFrame) -> DataFrame:
    """ghcnd-countries.txt -> (country_code, country_name)."""
    v = F.col("value")
    return lines.select(
        F.substring(v, 1, 2).alias("country_code"),
        F.trim(F.substring(v, 4, 64)).alias("country_name"),
    ).where(F.length("country_code") == 2)


def station_month(silver: DataFrame, rain_day_mm: float = 1.0) -> DataFrame:
    """Daily observations -> one row per station and calendar month.

    prcp_completeness = days with a PRCP value / days in month, so consumers can keep only
    months complete enough to trust a monthly total (we use 0.8 downstream).
    """
    is_p = F.col("element") == "PRCP"
    # Sum and average as DECIMAL: GHCN values are exact tenths, and decimal arithmetic does not
    # depend on row order, so a recompute over the same input gives the same bits and the
    # serving MERGE sees no false updates. (Double sums can differ in the last place.)
    d = (silver.withColumn("year", F.year("obs_date")).withColumn("month", F.month("obs_date"))
         .withColumn("value", F.col("value").cast("decimal(7,1)")))
    agg = d.groupBy("station_id", "year", "month").agg(
        F.sum(F.when(is_p, F.col("value"))).alias("prcp_mm"),
        F.count(F.when(is_p, F.col("value"))).alias("prcp_days"),
        F.count(F.when(is_p & (F.col("value") >= rain_day_mm), True)).alias("rain_days"),
        F.max(F.when(is_p, F.col("value"))).alias("prcp_max_day_mm"),
        F.avg(F.when(F.col("element") == "TMAX", F.col("value"))).alias("tmax_mean_c"),
        F.count(F.when(F.col("element") == "TMAX", F.col("value"))).alias("tmax_days"),
        F.avg(F.when(F.col("element") == "TMIN", F.col("value"))).alias("tmin_mean_c"),
        F.count(F.when(F.col("element") == "TMIN", F.col("value"))).alias("tmin_days"),
    )
    days_in_month = F.dayofmonth(F.last_day(F.make_date("year", "month", F.lit(1))))
    return (
        agg.withColumn("days_in_month", days_in_month)
        .withColumn("prcp_completeness", F.round(F.col("prcp_days") / F.col("days_in_month"), 4))
        .withColumn("prcp_mm", F.round("prcp_mm", 1).cast("double"))
        .withColumn("prcp_max_day_mm", F.col("prcp_max_day_mm").cast("double"))
        .withColumn("tmax_mean_c", F.round("tmax_mean_c", 2).cast("double"))
        .withColumn("tmin_mean_c", F.round("tmin_mean_c", 2).cast("double"))
        .withColumn("month_start", F.make_date("year", "month", F.lit(1)))
    )


def monthly_normals(
    station_months: DataFrame, start_year: int = 1991, end_year: int = 2020, min_years: int = 10,
    min_completeness: float = 0.8,
) -> DataFrame:
    """Per station and calendar month: mean rainfall over complete months in the base period."""
    base = station_months.where(
        F.col("year").between(start_year, end_year) & (F.col("prcp_completeness") >= min_completeness)
    )
    return (
        base.groupBy("station_id", "month")
        .agg(
            F.round(F.avg("prcp_mm"), 1).alias("normal_prcp_mm"),
            F.round(F.expr("percentile_approx(prcp_mm, 0.5)"), 1).alias("median_prcp_mm"),
            F.countDistinct("year").alias("normal_years"),
        )
        .where(F.col("normal_years") >= min_years)
        .withColumn("normal_period", F.lit(f"{start_year}-{end_year}"))
    )
