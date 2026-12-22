"""Bronze: NOAA files as published, ingested incrementally with Auto Loader."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from climate_dbx.transforms import RAW_SCHEMA, batch_ts, parse_countries, parse_stations

LANDING = spark.conf.get("ghcn.landing_path")  # noqa: F821 (spark is injected by the pipeline)


@dp.table(
    name="bronze_ghcn_daily",
    comment="GHCN-Daily rows exactly as published, one row per station, day and element. "
    "Every landed file version is kept (append only); source_file and landed_at give lineage.",
    table_properties={"quality": "bronze", "delta.enableRowTracking": "true"},
    cluster_by=["station_id"],
)
def bronze_ghcn_daily():
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "csv")
        .option("header", "false")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(RAW_SCHEMA)
        .load(f"{LANDING}/by_station/")
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("landed_at", batch_ts(F.col("_metadata.file_path")))
        .withColumn("ingested_at", F.current_timestamp())
    )


@dp.materialized_view(
    name="dim_stations",
    comment="GHCN station list joined to country names; refreshed from the landed metadata file.",
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_fail({"station_id_present": "station_id IS NOT NULL AND length(station_id) = 11"})
def dim_stations():
    stations = parse_stations(spark.read.text(f"{LANDING}/metadata/ghcnd-stations.txt"))  # noqa: F821
    countries = parse_countries(spark.read.text(f"{LANDING}/metadata/ghcnd-countries.txt"))  # noqa: F821
    return stations.join(countries, "country_code", "left")
