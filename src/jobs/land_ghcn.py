"""Land NOAA GHCN-Daily files for African stations into a Unity Catalog volume.

Only station files whose ETag changed since the last run are downloaded, into a new batch
folder (by_station/<UTC batch time>/<station>.csv.gz). A run with nothing new upstream lands
nothing, so Auto Loader and everything downstream see no change.
"""

from __future__ import annotations

import argparse
import concurrent.futures as cf
import datetime as dt
import os
import shutil
import sys
import tempfile
import time
import urllib.error
import urllib.request


def parse_args(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--code-root", required=True)
    p.add_argument("--catalog", required=True)
    p.add_argument("--schema", required=True)
    p.add_argument("--min-last-year", type=int, default=1991)
    p.add_argument("--max-stations", type=int, default=0)
    p.add_argument("--workers", type=int, default=16)
    return p.parse_args(argv)


def fetch(url: str, target: str, retries: int = 4) -> int:
    """Download url to target via a local temp file (no partial files in the volume).

    `copyfileobj` does not notice a connection that closes early, so the byte count is compared with
    the length the server announced. Without that, a cut-off file would land and its ETag would go in
    the manifest, and the station would never be downloaded again until NOAA changed it.
    """
    os.makedirs(os.path.dirname(target), exist_ok=True)
    for attempt in range(1, retries + 1):
        with tempfile.TemporaryDirectory() as tmp_dir:
            part = os.path.join(tmp_dir, "part")
            try:
                with urllib.request.urlopen(url, timeout=120) as resp, open(part, "wb") as out:  # noqa: S310 (fixed https host)
                    expected = resp.headers.get("Content-Length")
                    shutil.copyfileobj(resp, out, length=1 << 20)
                size = os.path.getsize(part)
                if expected is not None and size != int(expected):
                    raise OSError(f"{url}: got {size} of {expected} bytes")
                shutil.copyfile(part, target)
                return size
            except OSError:  # URLError is an OSError too
                if attempt == retries:
                    raise
        time.sleep(2**attempt)
    return 0


def head(url: str) -> tuple[str, int] | None:
    req = urllib.request.Request(url, method="HEAD")  # noqa: S310
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:  # noqa: S310
            return resp.headers["ETag"].strip('"'), int(resp.headers["Content-Length"])
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None
        raise


def main(argv=None) -> None:
    args = parse_args(argv)
    sys.path.insert(0, args.code_root)
    from pyspark.sql import SparkSession

    from climate_dbx.landing import (
        BUCKET_URL,
        METADATA_FILES,
        RemoteFile,
        parse_inventory,
        plan_downloads,
        select_stations,
        station_url,
    )

    spark = SparkSession.builder.getOrCreate()
    t0 = time.time()
    root = f"/Volumes/{args.catalog}/{args.schema}/landing/ghcn"
    fq = f"`{args.catalog}`.`{args.schema}`"
    batch = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")

    for name in METADATA_FILES:
        fetch(f"{BUCKET_URL}/{name}", f"{root}/metadata/{name}")
    with open(f"{root}/metadata/ghcnd-inventory.txt") as fh:
        stations = select_stations(parse_inventory(fh), args.min_last_year, max_stations=args.max_stations)
    print(f"selected {len(stations)} stations (last report >= {args.min_last_year})")

    with cf.ThreadPoolExecutor(args.workers) as pool:
        heads = dict(zip(stations, pool.map(lambda s: head(station_url(s)), stations), strict=True))
    remote = [RemoteFile(s, h[0], h[1]) for s, h in heads.items() if h is not None]

    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {fq}.ops_landing_manifest (
              station_id STRING NOT NULL, etag STRING, size_bytes BIGINT, landed_path STRING, landed_at TIMESTAMP)
            COMMENT 'Last landed NOAA file version per station (drives incremental landing)'"""
    )
    manifest = {r.station_id: (r.etag, r.size_bytes) for r in spark.table(f"{fq}.ops_landing_manifest").collect()}
    todo = plan_downloads(remote, manifest)
    print(f"{len(remote)} files upstream, {len(todo)} new or changed since the last run")

    def land(f: RemoteFile):
        path = f"{root}/by_station/{batch}/{f.station_id}.csv.gz"
        return f.station_id, f.etag, fetch(station_url(f.station_id), path), path

    with cf.ThreadPoolExecutor(args.workers) as pool:
        landed = list(pool.map(land, todo))
    landed_bytes = sum(r[2] for r in landed)

    if landed:
        now = dt.datetime.now(dt.UTC).replace(tzinfo=None)
        spark.createDataFrame(
            [(s, e, b, p, now) for s, e, b, p in landed],
            "station_id STRING, etag STRING, size_bytes BIGINT, landed_path STRING, landed_at TIMESTAMP",
        ).createOrReplaceTempView("landed_now")
        spark.sql(
            f"""MERGE INTO {fq}.ops_landing_manifest t USING landed_now s ON t.station_id = s.station_id
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *"""
        )

    seconds = round(time.time() - t0, 1)
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {fq}.ops_landing_runs (
              batch STRING, stations_selected INT, files_upstream INT, files_landed INT,
              bytes_landed BIGINT, seconds DOUBLE, finished_at TIMESTAMP)"""
    )
    spark.createDataFrame(
        [(batch, len(stations), len(remote), len(landed), landed_bytes, seconds)],
        "batch STRING, stations_selected INT, files_upstream INT, files_landed INT, bytes_landed BIGINT, "
        "seconds DOUBLE",
    ).selectExpr("*", "current_timestamp() AS finished_at").write.mode("append").saveAsTable(f"{fq}.ops_landing_runs")
    print(f"landed {len(landed)} files, {landed_bytes / 1e6:.1f} MB, batch {batch}, {seconds}s")


if __name__ == "__main__":
    main()
