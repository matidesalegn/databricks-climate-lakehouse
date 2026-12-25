from climate_dbx.landing import RemoteFile, parse_inventory, plan_downloads, select_stations, station_url

INVENTORY = [
    "ET000063450   9.0330   38.7500 PRCP 1957 2025",
    "ET000063450   9.0330   38.7500 SNWD 1957 2025",
    "ET000063333   9.0000   38.0000 PRCP 1960 1985",
    "KE000063612   3.1170   35.6170 TMAX 1970 1995",
    "USW00094728  40.7789  -73.9692 PRCP 1869 2025",
    "short line",
]


def test_select_african_recent_stations_sorted_and_capped():
    inv = parse_inventory(INVENTORY)
    assert select_stations(inv, 1991) == ["ET000063450", "KE000063612"]
    assert select_stations(inv, 1991, max_stations=1) == ["ET000063450"]
    assert select_stations(inv, 2000) == ["ET000063450"]


def test_plan_downloads_only_new_or_changed():
    remote = [RemoteFile("A", "e1", 10), RemoteFile("B", "e2", 20), RemoteFile("C", "e3", 30)]
    assert plan_downloads(remote, {"A": ("e1", 10), "B": ("old", 20)}) == remote[1:]
    assert plan_downloads(remote, {"A": ("e1", 10), "B": ("e2", 20), "C": ("e3", 30)}) == []


def test_a_file_that_landed_short_is_fetched_again():
    remote = [RemoteFile("A", "e1", 10), RemoteFile("B", "e2", 20)]
    assert plan_downloads(remote, {"A": ("e1", 10), "B": ("e2", 7)}) == remote[1:]


def test_station_url():
    assert station_url("ET000063450").endswith("/csv.gz/by_station/ET000063450.csv.gz")
