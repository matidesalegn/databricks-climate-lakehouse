# Same data, two lakehouses: Databricks versus an open-source Iceberg build

I turned NOAA GHCN-Daily into tested monthly rainfall and temperature tables for Africa twice:
first from open-source parts (Spark, Iceberg, Polaris, SeaweedFS, Trino, dbt, Airflow) on one
machine, then here on Databricks Free Edition. The open-source code is not part of this
repository, so read its column below as my notes from that build. The goal of doing it
twice was to see which problems the platform solves for you and which ones stay yours.

| Concern | Open-source Iceberg build | Databricks build |
|---|---|---|
| Source files | One file per year, every station in the world (38M rows a year) | One file per African station, landed only when its ETag changes |
| Ingestion | Spark batch job, dynamic partition overwrite per year | Auto Loader streaming table over a Unity Catalog volume, each file read once |
| Deduplication and late corrections | Rebuild the year that changed | Auto CDC (SCD type 1) keyed on station, day and element, sequenced by landing batch |
| Data quality | Python checks plus a quality gate that fails the job; quarantine table | Lakeflow expectations (drop, warn, fail) recorded in the event log; quarantine table with the broken rule names |
| Gold | Spark job, `MERGE` on a row hash, merge-on-read | Materialized views recomputed by the pipeline; a job `MERGE`s them into a serving table on a row hash |
| Change propagation | Iceberg snapshots, read by diffing | Delta change data feed with a stored consumer offset |
| Exact re-runs | Decimal sums (double sums changed 12 of 16,002 rows on a re-run) | Same mistake, then the same fix: decimal sums and means after the first run moved 2,733 station-months once, and re-runs changed nothing |
| Catalogue and access | Polaris REST catalog, Trino roles | Unity Catalog: two schemas, grants declared in the bundle, automatic lineage |
| Serving | Trino SQL, dbt marts and tests | Databricks SQL views, AI/BI dashboard |
| ML | Not in scope | MLflow tracking, model registered in Unity Catalog with a `champion` alias |
| Orchestration | Airflow DAG running one container image | Lakeflow Job: land, pipeline, publish, train |
| Deployment | `docker compose`, `make` | Databricks Asset Bundle (`databricks bundle deploy`) |
| Table maintenance | Explicit compaction, snapshot expiry, orphan cleanup jobs | Liquid clustering keys on every table; compaction left to the platform |
| Cost to run | Free, needs about 8 GB of RAM | Free Edition: serverless only, daily quotas, one small SQL warehouse |

## What the platform took off my hands

- **Table upkeep.** The Iceberg build needs its own maintenance job. Here each table declares
  liquid clustering keys and the pipeline handles file sizes; there is no maintenance code.
- **Data quality bookkeeping.** Expectations record pass and fail counts per rule in the event
  log for every update, so the counts in the README come from the platform, not from my own
  logging.
- **Lineage.** Unity Catalog records table and column lineage from bronze to the serving
  views without any instrumentation.
- **Incremental processing.** Auto Loader and Auto CDC replace the "which year changed"
  bookkeeping, and a second run reads nothing it has already read.

## What stayed my problem

- **Deciding what "changed" means.** NOAA republishes a station's whole history when one day
  changes. The ETag manifest, the per-batch folders and the Auto CDC sequence column are still
  design work.
- **Exactness.** Floating-point sums still depend on order on Databricks; the row-hash
  `MERGE` only stays quiet because gold uses decimals.
- **Honest evaluation.** MLflow tracks whatever you log. Choosing a time split, baselines and
  the rule for promoting a model is the same work on any platform.
- **Lock-in.** Lakeflow pipeline code, Auto CDC and the bundle format are Databricks-specific.
  The transforms and quality rules live in a plain Python package (`climate_dbx`) with local
  Spark tests, so they would move to another engine; the orchestration would not.

## When I would pick which

- Pick the Databricks build when a team wants governance, lineage and ML in one place and
  would rather pay for a platform than run Polaris, Trino and Airflow themselves.
- Pick the open-source build when data must stay on infrastructure you control, when cost
  has to be near zero at rest, or when several engines must read the same tables (Iceberg's
  REST catalog is the common ground).
