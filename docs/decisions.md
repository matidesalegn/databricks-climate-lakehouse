# Design decisions

Short records of the choices that shape this project, with the alternative considered.

## 1. Land one file per station, only when NOAA changed it

GHCN-Daily is published three ways: one file per year (every station worldwide), one file per
station (its whole history), and a superset archive. Africa is under 2% of the world's
stations, so the per-year files would download and parse about 50 times more data than needed.
The landing job selects African stations from NOAA's inventory, asks the bucket for each file's
ETag and size, and downloads only files that differ from the manifest table. The manifest holds
the bytes that arrived, so a file that was cut off is fetched again. Each run writes to a
new batch folder, so Auto Loader sees each file version exactly once and never needs
`allowOverwrites`. A run with nothing new upstream lands zero files.

## 2. Auto CDC (SCD type 1) instead of a plain append in silver

A changed station file repeats that station's whole history. Appending would duplicate every
observation per version. Auto CDC keyed on (station, day, element) and sequenced by the landing
batch time keeps exactly the latest value per key, handles out-of-order batches, and does it
incrementally. Known gap: if NOAA later flags a value that we already accepted, the new version
is quarantined and the earlier silver value stays. A production version would add an
`apply_as_deletes` rule for newly flagged keys.

## 3. Null-safe rules so silver and quarantine are exact complements

Every rule is wrapped in `COALESCE(..., false)`. Silver uses `expect_all_or_drop(RULES)` and the
quarantine table selects `NOT (all rules)` with an array of the broken rule names. A unit test
proves every in-scope row lands in exactly one of the two. Rows outside scope (other elements,
pre-1991) are filtered, not quarantined: they are valid data this project does not use.

## 4. Two schemas, grants as code

`ghcn_africa` (engineering) holds bronze, silver, gold and ops tables and is not granted to
anyone. `ghcn_africa_serving` holds the curated table, its change log, views, test predictions
and the registered model, and the bundle grants `USE SCHEMA`, `SELECT` and `EXECUTE` on it to
`account users`. Analysts therefore see a stable contract, not pipeline internals, and the grant
lives in `resources/unity_catalog.yml` where it is reviewed like code.

## 5. MERGE into a job-owned serving table, with change data feed

Pipeline materialized views are owned and rewritten by the pipeline. The serving table is
owned by the publish job and updated with `MERGE ... WHEN MATCHED AND hash differs`, so
unchanged rows are never rewritten and a re-run commits nothing. Change data feed on that table
lets downstream consumers process only what changed; the job's own consumer stores the last
version it read in `ops_cdf_offsets` and writes inserts, updates and deletes to
`station_month_change_log`. The log and the offset are two commits, so the write replaces the
versions it is about to add: a run that stops between the two does not log a change twice.

The hash only stays stable if gold is computed exactly. Monthly sums and means are taken as
`DECIMAL` over GHCN's tenths and rounded before they are cast back to `DOUBLE`; double sums
depend on row order, and in the Iceberg version of this project they caused false updates on
a re-run over unchanged input.

## 6. Honest forecast evaluation

The forecast is one month ahead, per station, from lagged monthly totals, the station's
climatology for the target month and location. The split is by time (train to 2016, validation
2017 to 2020, test 2021 onward), normals are computed from training years only, and gaps stay
unknown instead of being filled. The model is compared with two baselines that a hydrologist
would use first (climatology and persistence) and only gets the `champion` alias in Unity
Catalog when it beats climatology on validation. Training is skipped when the serving table
has not changed since the data the latest registered version was trained on, so a re-run of the
job over unchanged data registers nothing.

## 7. Free Edition constraints

Free Edition is serverless only, with one small SQL warehouse and daily compute quotas. The
bundle therefore uses serverless pipelines and job environments, keeps the job schedule paused,
and exposes `max_stations` for a quick sample run. The repository also ships a notebook that
deploys the bundle from inside the workspace for people without a local CLI.
