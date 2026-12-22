"""Data quality rules for daily observations.

Each rule is a SQL boolean that never returns NULL (wrapped in COALESCE ... false), so the
pipeline's `expect_all_or_drop` and the quarantine table's `NOT (all rules)` are exact
complements: every bronze row in scope lands in exactly one of silver or quarantine.
"""

from __future__ import annotations

# Elements kept in silver. GHCN stores tenths of mm and tenths of deg C.
ELEMENTS: tuple[str, ...] = ("PRCP", "TMAX", "TMIN", "TAVG")

# Physically plausible bounds after scaling (mm for PRCP, deg C otherwise).
BOUNDS: dict[str, tuple[float, float]] = {
    "PRCP": (0.0, 2000.0),  # world 24-hour record is 1825 mm (Foc-Foc, Reunion, 1966)
    "TMAX": (-30.0, 60.0),
    "TMIN": (-40.0, 45.0),
    "TAVG": (-35.0, 50.0),
}


def _safe(expr: str) -> str:
    return f"COALESCE(({expr}), false)"


def _bounds_expr() -> str:
    cases = " ".join(f"WHEN '{el}' THEN value BETWEEN {lo} AND {hi}" for el, (lo, hi) in BOUNDS.items())
    return f"CASE element {cases} ELSE false END"


RULES: dict[str, str] = {
    "valid_station_id": _safe("station_id RLIKE '^[A-Z]{2}[A-Z0-9]{9}$'"),
    "valid_date": _safe("obs_date IS NOT NULL AND obs_date <= current_date()"),
    "value_present": _safe("value IS NOT NULL"),
    "passed_noaa_qc": _safe("q_flag IS NULL OR trim(q_flag) = ''"),
    "physically_plausible": _safe(_bounds_expr()),
    "schema_conforms": _safe("_rescued_data IS NULL"),
}


def all_rules_expr(rules: dict[str, str] = RULES) -> str:
    """One SQL boolean that is true only when every rule passes."""
    return " AND ".join(f"({r})" for r in rules.values())


def reject_reasons_expr(rules: dict[str, str] = RULES) -> str:
    """SQL expression giving an array of the names of the rules a row breaks."""
    parts = ", ".join(f"IF({r}, NULL, '{name}')" for name, r in rules.items())
    return f"filter(array({parts}), x -> x IS NOT NULL)"


# Warn-level checks on the gold station-month table (tracked, never drop rows).
GOLD_CHECKS: dict[str, str] = {
    "completeness_in_range": _safe("prcp_completeness BETWEEN 0 AND 1"),
    "rain_days_not_above_reported_days": _safe("rain_days <= prcp_days"),
    "monthly_total_plausible": _safe("prcp_mm IS NULL OR prcp_mm BETWEEN 0 AND 5000"),
    "station_has_location": _safe("latitude IS NOT NULL AND longitude IS NOT NULL"),
}
