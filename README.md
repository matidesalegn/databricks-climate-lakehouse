# Databricks climate lakehouse

NOAA GHCN-Daily weather records for African stations, as a lakehouse on Databricks: Auto Loader
ingestion, a Lakeflow declarative pipeline with expectations and a
quarantine table, a Delta `MERGE` into a serving table with change data feed, Unity Catalog
schemas, grants and lineage, an MLflow-tracked rainfall forecast registered in Unity Catalog,
and an AI/BI dashboard. Everything is one Databricks Asset Bundle and runs on the free tier
(Databricks Free Edition, serverless only).

![Walkthrough](docs/images/walkthrough.gif)

[Watch the 1080p walkthrough (MP4)](docs/video/walkthrough.mp4) or [on YouTube](https://youtu.be/r8QMdDRs1jg). It is a captioned slideshow made
from screenshots of the Databricks workspace and figures from this README, not a screen recording.

```
databricks bundle deploy -t dev     # schemas, volume, pipeline, job, model, dashboard
databricks bundle run ghcn_refresh  # land -> pipeline -> MERGE -> train
```

No local CLI? Import this folder into the workspace and run
[`scripts/deploy_from_workspace`](scripts/deploy_from_workspace.py) on serverless compute; that is
how every number below was produced.

## Architecture

```mermaid
flowchart LR
  N[NOAA GHCN-Daily<br/>by_station files on AWS<br/>public bucket]
  subgraph job[Lakeflow job ghcn-africa-refresh, serverless]
    L[land_ghcn<br/>ETag manifest,<br/>changed files only]
    subgraph p[Lakeflow declarative pipeline]
      B[bronze_ghcn_daily<br/>Auto Loader, streaming table]
      V{{observations_validated<br/>6 expectations, drop}}
      Q[quarantine_daily_observations<br/>with reject_reasons]
      S[silver_daily_observations<br/>Auto CDC, SCD type 1]
      D[dim_stations]
      G[gold_station_month<br/>4 expectations]
      GN[gold_station_month_normals]
      GC[gold_country_month]
    end
    P[publish_serving<br/>MERGE on row hash<br/>+ change data feed consumer]
    T[train_forecast<br/>MLflow + UC registry]
  end
  VOL[(UC volume<br/>landing)]
  SRV[(ghcn_africa_serving<br/>station_month_climate<br/>change_log, views, model)]
  DB[AI/BI dashboard]
  N --> L --> VOL --> B
  B --> V --> S --> G
  B --> Q
  D --> G --> GN
  G --> GC
  G --> P --> SRV
  SRV --> T --> SRV
  SRV --> DB
```

| Layer | Object | Kind | Written by |
|---|---|---|---|
| landing | `/Volumes/workspace/ghcn_africa/landing/by_station/<batch>/` | UC volume | `land_ghcn` job task, one folder per batch |
| bronze | `bronze_ghcn_daily` | streaming table | Auto Loader (`cloudFiles`, CSV, rescued data column) |
| silver | `silver_daily_observations` | streaming table | Auto CDC keyed on station, day, element; sequenced by batch time |
| quarantine | `quarantine_daily_observations` | streaming table | rows failing any rule, with the list of broken rules |
| gold | `gold_station_month`, `_normals`, `gold_country_month`, `dim_stations` | materialized views | pipeline |
| serving | `station_month_climate` | Delta table, change data feed on | `MERGE` in `publish_serving` |
| serving | `station_month_change_log`, `v_country_month`, `v_station_coverage` | table, views | `publish_serving` |
| serving | `rainfall_forecast` | UC registered model, alias `champion` | `train_forecast` |
| ops | `ops_landing_runs`, `ops_publish_runs`, `ops_cdf_offsets` | Delta tables | job tasks |

Bronze to gold live in the `ghcn_africa` schema, which is granted to nobody. Analysts get the
`ghcn_africa_serving` schema only (see [Unity Catalog](#unity-catalog-grants-and-lineage)).

## Results on real data

Three runs of the same job on Databricks Free Edition on 21 December 2026, all serverless.
Stations: every African GHCN-Daily station whose last report is 1991 or later (1,384 stations
in 48 countries, data from 1991-01-01 to 2026-12-09).

| | Run 1 (first load) | Run 2 (after a code fix) | Run 3 (nothing changed) |
|---|---:|---:|---:|
| Whole job | 9 min 8 s | 4 min 49 s | 3 min 47 s |
| Station files landed | 1,384 (170.2 MB) | 0 | 0 |
| Bronze rows added | 46,301,755 | 0 | 0 |
| Pipeline task | 3 min 23 s | 1 min 31 s | 1 min 31 s |
| `MERGE` into serving: inserted / updated / deleted | 223,978 / 0 / 0 | 0 / 2,733 / 0 | **0 / 0 / 0** |
| Change data feed rows passed downstream | 223,978 | 2,733 | **0** |
| Forecast | trained, v1 registered | retrained, v2 registered | **skipped, nothing new** |

Run 2 is the honest middle step. Between runs 1 and 2 I changed the monthly aggregation from
`DOUBLE` sums to `DECIMAL` sums (see [decision 5](docs/decisions.md)); that rounding change moved
2,733 station-months by a tenth of a millimetre or less, and the `MERGE` updated exactly those
rows. Run 3, on the same upstream files, changed nothing anywhere: the re-run is idempotent end
to end.

### Pipeline and quality

| Table | Rows (run 1) |
|---|---:|
| `bronze_ghcn_daily` | 46,301,755 (all elements, all years in the station files) |
| `silver_daily_observations` | 13,299,972 (PRCP 3,529,001; TAVG 3,930,953; TMIN 2,943,542; TMAX 2,896,476) |
| `quarantine_daily_observations` | 6,416 |
| `gold_station_month` | 223,978 (4 expectations met) |
| `gold_station_month_normals` | 1,327 rows for 144 stations with enough complete years |
| `gold_country_month` | 4,974 |

- Six silver rules run as `expect_all_or_drop`; the quarantine table selects the complement of
  the same rules, so every in-scope row lands in exactly one of the two (a unit test proves it).
- All 6,416 quarantined rows carry a NOAA quality flag (`passed_noaa_qc` failed); 15 of them are
  also physically impossible. By element: TMAX 2,242, TMIN 2,075, PRCP 1,953, TAVG 146.
- Only 40.7% of station-months (91,180) have at least 80% of their days reported, so every
  rainfall average on the dashboard uses complete station-months only.
- The station list is dominated by South Africa (892 of 1,384 stations). That is the shape of
  GHCN-Daily, not a sampling choice, and the dashboard's country filter exists because of it.

![Pipeline graph and table counts for run 1](docs/images/pipeline-run1.png)

![The three-run job graph, run 3](docs/images/job-run3.png)

### Rainfall forecast

A one-month-ahead forecast of monthly station rainfall from lagged totals, the station's
climatology for the target month and its location. Split by time: train to 2016, validation
2017 to 2020, test 2021 onward. Normals come from training years only.

| | Validation (2017-2020) | Test (2021 onward) |
|---|---:|---:|
| Rows | 2,321 | 3,392 |
| Model MAE (HistGradientBoosting) | 39.6 mm | 33.6 mm |
| Climatology MAE | 40.3 mm | 35.2 mm |
| Persistence MAE (last month) | 44.1 mm | 38.8 mm |
| Skill vs climatology (1 - model / climatology) | 0.016 | 0.046 |

Training rows: 84,913 from 1,207 stations. The model beats both baselines but only by a few
percent; monthly rainfall one month ahead is mostly climatology, and I report it that way rather
than as an accuracy figure. The `champion` alias is only set when the model beats climatology
on validation. Metrics, parameters and the model are in the MLflow experiment, and every
registered version from v2 on carries the serving-table version it was trained on.

![Unity Catalog model registry](docs/images/model-registry.png)

### Dashboard

An AI/BI dashboard deployed by the bundle from
[`src/dashboards/ghcn_africa_climate.lvdash.json`](src/dashboards/ghcn_africa_climate.lvdash.json)
(generated by [`scripts/build_dashboard.py`](scripts/build_dashboard.py)). It reads only the
serving schema. Page one: coverage counters, the rainy seasons per country, stations reporting a
full month, a monthly trend, a station map and a coverage table. Page two: the forecast against
observed rainfall and climatology on the held-out months.

![Dashboard, coverage page, Kenya selected](docs/images/dashboard-coverage.png)

![Dashboard, forecast page](docs/images/dashboard-forecast.png)

## Unity Catalog grants and lineage

Grants are part of the bundle ([`resources/unity_catalog.yml`](resources/unity_catalog.yml)):
`account users` get `USE SCHEMA`, `SELECT` and `EXECUTE` on `ghcn_africa_serving` and `EXECUTE`
on the registered model. The engineering schema has no grants.

![Grants on the serving schema](docs/images/grants-serving-schema.png)

Lineage is captured by Unity Catalog without any extra code: from the gold materialized view
through the `MERGE` job into the serving table, and on to the views, the change log and the
dashboard.

![Lineage of the serving table](docs/images/lineage-serving-table.png)

## Free Edition limits and how the project fits them

- **Serverless only.** The pipeline is `serverless: true`; job tasks use serverless environments
  (version 4) with `scikit-learn` and `mlflow` pinned for the training task. No cluster config.
- **Daily compute quota.** The full load costs about nine minutes; a no-change run about four.
  The job schedule (06:30 Addis Ababa time) is deployed **paused**, and `max_stations` gives a
  small sample run (`make sample` lands 50 stations).
- **One small SQL warehouse.** The dashboard uses the Serverless Starter Warehouse, looked up by
  name in `databricks.yml`; its datasets are small aggregates over the serving schema.
- **No outbound credentials needed.** NOAA's bucket is public, read over HTTPS from the job.
- **Model serving** is not part of the build; the model is registered and its test predictions
  are a table.

## Run it

```bash
# laptop
databricks auth login --host https://<your-workspace>
make deploy            # validate + deploy
make run               # deploy, then the full refresh job
make sample            # 50-station run for a quick look
make destroy           # remove everything the bundle created, tables included

# tests (local Spark 4.2, Java 17; on a new Ubuntu: sudo apt install make python3-venv openjdk-17-jre-headless)
make install && make test && make lint
```

24 unit tests cover the quality rules (silver and quarantine are exact complements), the
transforms (exact, order-independent monthly sums), the landing manifest logic, cut-off downloads, the `MERGE` statement, the change log and the
forecast features and splits. They pass locally, and ruff is clean. The CI workflow
([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) is set up to run both; it has not run on
GitHub yet.

[`scripts/run_report.sql`](scripts/run_report.sql) prints row counts per layer, quarantine reasons
and the landing and publish run logs.

## Design decisions and comparison

- [docs/decisions.md](docs/decisions.md): why per-station files with ETags, Auto CDC instead of
  append, null-safe rules, two schemas, a job-owned `MERGE` with change data feed, and how the
  forecast is evaluated.
- [docs/iceberg-comparison.md](docs/iceberg-comparison.md): this build next to one I
  made on open-source parts (Iceberg, Polaris, Spark, Trino and dbt), with what the platform took
  off my hands and what stayed my problem. The open-source code is not part of this repository.

## Data and licence

NOAA GHCN-Daily (Menne et al., NOAA National Centers for Environmental Information) is read from
NOAA's open data bucket on AWS at run time; this repository contains no NOAA data. Some
non-U.S. station data carry WMO sharing conditions, which is why the data stays out of the
repository.

Code: MIT licence, see [LICENSE](LICENSE).
