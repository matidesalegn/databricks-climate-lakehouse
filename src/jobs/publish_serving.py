"""Publish gold station-months to the serving schema with a Delta MERGE, then consume the
table's change data feed into a change log.

* MERGE updates a row only when its content hash changed, so a re-run on unchanged gold
  rewrites nothing and commits no new version.
* The change log consumer stores the last version it read. The log rows and that offset are two
  separate commits, so a run that dies between them reads the same versions again; the write
  replaces those versions instead of appending, and each change still appears once.
"""

from __future__ import annotations

import argparse
import json
import time

COLUMNS = [
    "station_id", "year", "month", "month_start", "station_name", "country_code", "country_name",
    "latitude", "longitude", "elevation_m", "prcp_mm", "prcp_days", "rain_days", "prcp_max_day_mm",
    "days_in_month", "prcp_completeness", "tmax_mean_c", "tmax_days", "tmin_mean_c", "tmin_days",
]
KEY = ["station_id", "year", "month"]


def parse_args(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--code-root", required=False)
    p.add_argument("--catalog", required=True)
    p.add_argument("--schema", required=True)
    p.add_argument("--serving-schema", required=True)
    return p.parse_args(argv)


def merge_sql(target: str, source: str) -> str:
    on = " AND ".join(f"t.{k} = s.{k}" for k in KEY)
    sets = ", ".join(f"t.{c} = s.{c}" for c in COLUMNS + ["row_hash"]) + ", t.updated_at = current_timestamp()"
    cols = ", ".join(COLUMNS + ["row_hash", "updated_at"])
    vals = ", ".join(f"s.{c}" for c in COLUMNS + ["row_hash"]) + ", current_timestamp()"
    return f"""
        MERGE INTO {target} t
        USING {source} s
        ON {on}
        WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET {sets}
        WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})
        WHEN NOT MATCHED BY SOURCE THEN DELETE"""


def write_changes(cdf, table: str, start: int) -> None:
    """Put the changes from version `start` on into the log, replacing any from an interrupted run."""
    cdf.write.mode("overwrite").option("replaceWhere", f"commit_version >= {start}").saveAsTable(table)


def main(argv=None) -> None:
    args = parse_args(argv)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    t0 = time.time()
    eng = f"`{args.catalog}`.`{args.schema}`"
    srv = f"`{args.catalog}`.`{args.serving_schema}`"
    target = f"{srv}.station_month_climate"

    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {target} (
              station_id STRING NOT NULL, year INT NOT NULL, month INT NOT NULL, month_start DATE,
              station_name STRING, country_code STRING, country_name STRING,
              latitude DOUBLE, longitude DOUBLE, elevation_m DOUBLE,
              prcp_mm DOUBLE COMMENT 'Monthly rainfall total, mm (sum of reported days)',
              prcp_days BIGINT, rain_days BIGINT COMMENT 'Days with at least 1 mm',
              prcp_max_day_mm DOUBLE, days_in_month INT,
              prcp_completeness DOUBLE COMMENT 'Share of days with a rainfall value; trust totals at 0.8 or more',
              tmax_mean_c DOUBLE, tmax_days BIGINT, tmin_mean_c DOUBLE, tmin_days BIGINT,
              row_hash STRING, updated_at TIMESTAMP,
              CONSTRAINT station_month_pk PRIMARY KEY (station_id, year, month) RELY)
            CLUSTER BY (country_code, year)
            COMMENT 'Curated GHCN-Daily station-month climate for Africa (serving contract). Change data feed on.'
            TBLPROPERTIES (delta.enableChangeDataFeed = true)"""
    )
    hash_expr = "sha2(to_json(struct(" + ", ".join(COLUMNS) + ")), 256)"
    spark.table(f"{eng}.gold_station_month").selectExpr(*COLUMNS, f"{hash_expr} AS row_hash").createOrReplaceTempView(
        "gold_source"
    )

    before = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").first()["version"]
    spark.sql(merge_sql(target, "gold_source"))
    last = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").first()
    if last["version"] == before or last["operation"] != "MERGE":
        merge_metrics = {"numTargetRowsInserted": "0", "numTargetRowsUpdated": "0", "numTargetRowsDeleted": "0"}
    else:
        merge_metrics = last["operationMetrics"]
    inserted = int(merge_metrics.get("numTargetRowsInserted", 0))
    updated = int(merge_metrics.get("numTargetRowsUpdated", 0))
    deleted = int(merge_metrics.get("numTargetRowsDeleted", 0))
    print(f"MERGE v{last['version']}: {inserted} inserted, {updated} updated, {deleted} deleted")

    # ---- change data feed consumer ------------------------------------------------------
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {eng}.ops_cdf_offsets (
              consumer STRING NOT NULL, source_table STRING, last_version BIGINT, updated_at TIMESTAMP)"""
    )
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {srv}.station_month_change_log (
              station_id STRING, year INT, month INT, country_code STRING, change_type STRING,
              prcp_mm DOUBLE, prcp_completeness DOUBLE, commit_version BIGINT, commit_timestamp TIMESTAMP)
            COMMENT 'Every insert, update and delete on station_month_climate, read from its change data feed'"""
    )
    row = spark.sql(
        f"SELECT last_version FROM {eng}.ops_cdf_offsets WHERE consumer = 'change_log'"
    ).first()
    start = (row["last_version"] + 1) if row else 0
    latest = last["version"]
    changes = 0
    if start <= latest:
        cdf = spark.sql(
            f"""SELECT station_id, year, month, country_code, _change_type AS change_type, prcp_mm,
                       prcp_completeness, _commit_version AS commit_version, _commit_timestamp AS commit_timestamp
                FROM table_changes('{args.catalog}.{args.serving_schema}.station_month_climate', {start}, {latest})
                WHERE _change_type IN ('insert', 'update_postimage', 'delete')"""
        )
        changes = cdf.count()
        write_changes(cdf, f"{srv}.station_month_change_log", start)
        spark.sql(
            f"""MERGE INTO {eng}.ops_cdf_offsets t
                USING (SELECT 'change_log' AS consumer, '{target}' AS source_table, {latest} AS last_version) s
                ON t.consumer = s.consumer
                WHEN MATCHED THEN UPDATE SET last_version = s.last_version, updated_at = current_timestamp()
                WHEN NOT MATCHED THEN INSERT (consumer, source_table, last_version, updated_at)
                  VALUES (s.consumer, s.source_table, s.last_version, current_timestamp())"""
        )
    print(f"change data feed: versions {start}..{latest}, {changes} change rows appended")

    # Analyst-facing views (live in the serving schema, so the schema grant covers them).
    spark.sql(
        f"""CREATE OR REPLACE VIEW {srv}.v_country_month
            COMMENT 'Country-month rainfall from complete station-months (completeness >= 0.8)'
            AS SELECT country_code, country_name, year, month, month_start,
                      round(avg(prcp_mm), 1) AS mean_station_prcp_mm,
                      count(DISTINCT station_id) AS complete_stations
               FROM {target} WHERE prcp_completeness >= 0.8
               GROUP BY ALL"""
    )
    spark.sql(
        f"""CREATE OR REPLACE VIEW {srv}.v_station_coverage
            COMMENT 'Per station: years with data and share of complete months since 1991'
            AS SELECT station_id, station_name, country_name, latitude, longitude,
                      min(year) AS first_year, max(year) AS last_year, count(*) AS months_reported,
                      round(avg(CASE WHEN prcp_completeness >= 0.8 THEN 1.0 ELSE 0.0 END), 3) AS share_complete
               FROM {target} GROUP BY ALL"""
    )

    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {eng}.ops_publish_runs (
              table_version BIGINT, rows_inserted BIGINT, rows_updated BIGINT, rows_deleted BIGINT,
              cdf_rows BIGINT, seconds DOUBLE, finished_at TIMESTAMP)"""
    )
    seconds = round(time.time() - t0, 1)
    spark.createDataFrame(
        [(latest, inserted, updated, deleted, changes, seconds)],
        "table_version BIGINT, rows_inserted BIGINT, rows_updated BIGINT, rows_deleted BIGINT, cdf_rows BIGINT, "
        "seconds DOUBLE",
    ).selectExpr("*", "current_timestamp() AS finished_at").write.mode("append").saveAsTable(f"{eng}.ops_publish_runs")
    print(json.dumps({"version": latest, "inserted": inserted, "updated": updated, "deleted": deleted,
                      "cdf_rows": changes, "seconds": seconds}))


if __name__ == "__main__":
    main()
