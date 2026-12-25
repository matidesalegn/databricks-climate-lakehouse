"""The MERGE statement only rewrites rows whose content changed, and is idempotent."""

import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src" / "jobs"))

from publish_serving import COLUMNS, KEY, merge_sql, write_changes  # noqa: E402


def test_merge_updates_only_changed_rows_and_deletes_missing():
    sql = merge_sql("t_tbl", "s_view")
    assert "WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE" in sql
    assert "WHEN NOT MATCHED BY SOURCE THEN DELETE" in sql
    for k in KEY:
        assert f"t.{k} = s.{k}" in sql
    assert set(KEY) <= set(COLUMNS)


class FakeLog:
    """Just enough of a DataFrame writer to show what reaches the change log table."""

    def __init__(self):
        self.rows = []

    def frame(self, versions):
        log = self

        class Writer:
            def mode(self, mode):
                self.how = mode
                return self

            def option(self, key, value):
                assert key == "replaceWhere"
                self.start = int(value.removeprefix("commit_version >= "))
                return self

            def saveAsTable(self, table):  # noqa: N802 (Spark's name)
                if self.how == "overwrite":
                    log.rows = [v for v in log.rows if v < self.start]
                log.rows += versions

        return type("Frame", (), {"write": Writer()})()


def test_change_log_has_each_change_once_after_an_interrupted_run():
    log = FakeLog()
    write_changes(log.frame([1, 1, 2]), "log", start=0)
    # The run stopped before it stored its offset, so the next one starts from 0 again.
    write_changes(log.frame([1, 1, 2, 3]), "log", start=0)
    assert log.rows == [1, 1, 2, 3]
    write_changes(log.frame([4]), "log", start=4)
    assert log.rows == [1, 1, 2, 3, 4]


def test_make_run_deploys_first_so_a_sample_cap_does_not_stick():
    make = shutil.which("make")
    if not make:
        pytest.skip("make is not installed")
    plan = subprocess.run([make, "-n", "run"], cwd=ROOT, capture_output=True, text=True, check=True).stdout  # noqa: S603
    assert "max_stations" not in plan
    assert plan.index("bundle deploy") < plan.index("bundle run")
