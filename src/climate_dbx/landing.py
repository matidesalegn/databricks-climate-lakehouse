"""Which NOAA files to land, and which of them changed since the last run (pure logic)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass

BUCKET_URL = "https://noaa-ghcn-pds.s3.amazonaws.com"
METADATA_FILES = ("ghcnd-stations.txt", "ghcnd-countries.txt", "ghcnd-inventory.txt", "ghcnd-version.txt")

# Mainland Africa and island states, as FIPS 10-4 codes (the first two characters of a GHCN id).
AFRICA_FIPS: frozenset[str] = frozenset(
    "AG AO BC BN BY CD CF CG CM CN CT CV DJ EG EK ER ET GA GB GH GV IV KE LI LT LY MA MI ML MO MP "
    "MR MZ NG NI OD PU RE RW SE SF SG SL SO SU TO TP TS TZ UG UV WA WZ ZA ZI".split()
)
ELEMENTS_OF_INTEREST = frozenset({"PRCP", "TMAX", "TMIN"})


def station_url(station_id: str) -> str:
    return f"{BUCKET_URL}/csv.gz/by_station/{station_id}.csv.gz"


@dataclass(frozen=True)
class InventoryRow:
    station_id: str
    element: str
    first_year: int
    last_year: int


def parse_inventory(lines: Iterable[str]) -> list[InventoryRow]:
    """ghcnd-inventory.txt: ID(1-11) LAT LON ELEMENT(32-35) FIRSTYEAR(37-40) LASTYEAR(42-45)."""
    rows = []
    for line in lines:
        if len(line) < 45:
            continue
        rows.append(InventoryRow(line[0:11], line[31:35], int(line[36:40]), int(line[41:45])))
    return rows


def select_stations(
    inventory: Iterable[InventoryRow], min_last_year: int, countries: frozenset[str] = AFRICA_FIPS,
    max_stations: int = 0,
) -> list[str]:
    """African stations that reported rain or temperature in or after `min_last_year`.

    Sorted, so a `max_stations` sample is the same on every run.
    """
    last: dict[str, int] = {}
    for r in inventory:
        if r.station_id[:2] in countries and r.element in ELEMENTS_OF_INTEREST:
            last[r.station_id] = max(last.get(r.station_id, 0), r.last_year)
    chosen = sorted(s for s, y in last.items() if y >= min_last_year)
    return chosen[:max_stations] if max_stations > 0 else chosen


@dataclass(frozen=True)
class RemoteFile:
    station_id: str
    etag: str
    size: int


def plan_downloads(remote: Iterable[RemoteFile], manifest: Mapping[str, tuple[str, int]]) -> list[RemoteFile]:
    """Files whose (ETag, size) differs from the one recorded at the last landing (or never landed).

    The size counts because the manifest holds the bytes that arrived: a file cut off by an earlier
    version of the job has the right ETag and too few bytes, and is fetched again.

    Re-running with nothing new upstream returns an empty list, so the job is idempotent and
    Auto Loader only ever sees new file versions.
    """
    return [f for f in remote if manifest.get(f.station_id) != (f.etag, f.size)]
