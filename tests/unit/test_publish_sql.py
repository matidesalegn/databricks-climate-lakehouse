"""The MERGE statement only rewrites rows whose content changed, and is idempotent."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src" / "jobs"))

from publish_serving import COLUMNS, KEY, merge_sql  # noqa: E402


def test_merge_updates_only_changed_rows_and_deletes_missing():
    sql = merge_sql("t_tbl", "s_view")
    assert "WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE" in sql
    assert "WHEN NOT MATCHED BY SOURCE THEN DELETE" in sql
    for k in KEY:
        assert f"t.{k} = s.{k}" in sql
    assert set(KEY) <= set(COLUMNS)
