"""Writes src/dashboards/ghcn_africa_climate.lvdash.json (AI/BI dashboard).

Kept as code so the layout is reviewable; run `python scripts/build_dashboard.py` after editing.
All queries use bare table names: the bundle sets the catalog and the serving schema.
"""

import json
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "src" / "dashboards" / "ghcn_africa_climate.lvdash.json"
DEFAULT_COUNTRY = "Kenya"


def q(lines: str) -> list[str]:
    return [line + "\n" for line in lines.strip().splitlines()]


def field(name, expr=None):
    return {"name": name, "expression": expr or f"`{name}`"}


def query(ds, fields, disaggregated, name="main_query", orders=None):
    body = {"datasetName": ds, "fields": fields, "disaggregated": disaggregated}
    if orders:
        body["orders"] = orders
    return {"name": name, "query": body}


def pos(x, y, w, h):
    return {"x": x, "y": y, "width": w, "height": h}


def text(name, lines, p):
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": lines}}, "position": p}


def counter(name, ds, fname, title, fmt, p, template=None):
    value = {"fieldName": fname, "displayName": title, "format": fmt}
    if template:
        value["formatTemplate"] = template
    return {
        "widget": {
            "name": name,
            "queries": [query(ds, [field(fname)], True)],
            "spec": {"version": 2, "widgetType": "counter", "encodings": {"value": value},
                     "frame": {"title": title, "showTitle": True}},
        },
        "position": p,
    }


NUM0 = {"type": "number-plain", "decimalPlaces": {"type": "max", "places": 0}}
NUM1 = {"type": "number-plain", "decimalPlaces": {"type": "max", "places": 1}}
PCT1 = {"type": "number-percent", "decimalPlaces": {"type": "max", "places": 1}}

datasets = [
    {"name": "ds_kpi", "displayName": "Serving table summary", "queryLines": q("""
SELECT count(DISTINCT station_id) AS stations,
       count(DISTINCT country_code) AS countries,
       count(*) AS station_months,
       avg(CASE WHEN prcp_completeness >= 0.8 THEN 1.0 ELSE 0.0 END) AS share_complete
FROM station_month_climate""")},
    {"name": "ds_country_month", "displayName": "Country-month rainfall", "queryLines": q("""
SELECT country_name, month_start, year, month, mean_station_prcp_mm, complete_stations
FROM v_country_month
ORDER BY month_start""")},
    {"name": "ds_coverage", "displayName": "Station coverage", "queryLines": q("""
SELECT station_id, station_name, country_name, latitude, longitude,
       first_year, last_year, months_reported, share_complete
FROM v_station_coverage
ORDER BY months_reported DESC""")},
    {"name": "ds_forecast", "displayName": "Forecast test months", "queryLines": q("""
SELECT p.station_id, c.station_name, c.country_name, make_date(p.year, p.month, 1) AS month_start,
       p.month, p.observed_mm, p.forecast_mm, p.climatology_mm, p.persistence_mm,
       abs(p.forecast_mm - p.observed_mm) AS model_abs_error_mm,
       abs(p.climatology_mm - p.observed_mm) AS climatology_abs_error_mm,
       p.model_version
FROM rainfall_forecast_test_predictions p
JOIN v_station_coverage c USING (station_id)
ORDER BY month_start""")},
    {"name": "ds_forecast_kpi", "displayName": "Forecast skill", "queryLines": q("""
SELECT avg(abs(forecast_mm - observed_mm)) AS model_mae_mm,
       avg(abs(climatology_mm - observed_mm)) AS climatology_mae_mm,
       1 - avg(abs(forecast_mm - observed_mm)) / avg(abs(climatology_mm - observed_mm)) AS skill_vs_climatology,
       count(*) AS test_rows,
       max(model_version) AS model_version
FROM rainfall_forecast_test_predictions""")},
]

country_filter = {
    "widget": {
        "name": "filter_country",
        "queries": [
            query("ds_country_month", [field("country_name")], False, name="q_country_trend"),
            query("ds_coverage", [field("country_name")], False, name="q_country_coverage"),
        ],
        "spec": {
            "version": 2, "widgetType": "filter-single-select",
            "encodings": {"fields": [
                {"fieldName": "country_name", "displayName": "Country", "queryName": "q_country_trend"},
                {"fieldName": "country_name", "displayName": "Country", "queryName": "q_country_coverage"},
            ]},
            "selection": {"defaultSelection": {"values": {"dataType": "STRING",
                                                          "values": [{"value": DEFAULT_COUNTRY}]}}},
            "frame": {"showTitle": True, "title": "Country"},
        },
    },
    "position": pos(0, 5, 3, 2),
}

trend = {
    "widget": {
        "name": "country-trend",
        "queries": [query("ds_country_month", [
            field("month_start"), field("avg(mean_station_prcp_mm)", "AVG(`mean_station_prcp_mm`)")], False)],
        "spec": {
            "version": 3, "widgetType": "line",
            "encodings": {
                "x": {"fieldName": "month_start", "scale": {"type": "temporal"}, "displayName": "Month"},
                "y": {"fieldName": "avg(mean_station_prcp_mm)", "scale": {"type": "quantitative"},
                      "displayName": "Mean station rainfall (mm)"},
            },
            "frame": {"showTitle": True, "title": "Monthly rainfall, mean of complete stations",
                      "showDescription": True,
                      "description": "Station-months with at least 80% of days reported"},
        },
    },
    "position": pos(0, 13, 12, 5),
}

seasonal = {
    "widget": {
        "name": "seasonal-cycle",
        "queries": [query("ds_country_month", [
            field("month"), field("avg(mean_station_prcp_mm)", "AVG(`mean_station_prcp_mm`)")], False)],
        "spec": {
            "version": 3, "widgetType": "bar",
            "encodings": {
                "x": {"fieldName": "month", "scale": {"type": "categorical"}, "displayName": "Calendar month"},
                "y": {"fieldName": "avg(mean_station_prcp_mm)", "scale": {"type": "quantitative"},
                      "displayName": "Mean rainfall (mm)"},
            },
            "frame": {"showTitle": True, "title": "Rainy seasons: mean rainfall by calendar month",
                      "showDescription": True, "description": "All years, complete station-months only"},
        },
    },
    "position": pos(0, 7, 6, 6),
}

stations_per_year = {
    "widget": {
        "name": "stations-per-month",
        "queries": [query("ds_country_month", [
            field("year"), field("max(complete_stations)", "MAX(`complete_stations`)")], False)],
        "spec": {
            "version": 3, "widgetType": "bar",
            "encodings": {
                "x": {"fieldName": "year", "scale": {"type": "categorical"}, "displayName": "Year"},
                "y": {"fieldName": "max(complete_stations)", "scale": {"type": "quantitative"},
                      "displayName": "Complete stations (best month)"},
            },
            "frame": {"showTitle": True, "title": "How many stations report a full month"},
        },
    },
    "position": pos(6, 7, 6, 6),
}

station_map = {
    "widget": {
        "name": "station-map",
        "queries": [query("ds_coverage", [
            field("latitude"), field("longitude"), field("station_name"),
            field("share_complete"), field("months_reported")], True)],
        "spec": {
            "version": 2, "widgetType": "symbol-map",
            "mark": {"opacity": 0.75},
            "encodings": {
                "coordinates": {"latitude": {"fieldName": "latitude"}, "longitude": {"fieldName": "longitude"}},
                "color": {"fieldName": "share_complete", "displayName": "Share of complete months",
                          "scale": {"type": "quantitative", "colorRamp": {
                              "mode": "custom-sequential", "colors": {"start": "#F2C14E", "end": "#1B6E8C"}}}},
                "size": {"fieldName": "months_reported", "displayName": "Months reported",
                         "scale": {"type": "quantitative"}},
            },
            "frame": {"showTitle": True, "title": "Stations: colour is share of complete months since 1991"},
        },
    },
    "position": pos(0, 18, 7, 7),
}

coverage_table = {
    "widget": {
        "name": "coverage-table",
        "queries": [query("ds_coverage", [field(c) for c in (
            "station_name", "station_id", "first_year", "last_year", "months_reported", "share_complete")], True)],
        "spec": {
            "version": 2, "widgetType": "table",
            "encodings": {"columns": [
                {"fieldName": "station_name", "displayName": "Station"},
                {"fieldName": "station_id", "displayName": "GHCN ID"},
                {"fieldName": "first_year", "displayName": "From"},
                {"fieldName": "last_year", "displayName": "To"},
                {"fieldName": "months_reported", "displayName": "Months"},
                {"fieldName": "share_complete", "displayName": "Complete", "format": PCT1},
            ]},
            "frame": {"showTitle": True, "title": "Station coverage"},
        },
    },
    "position": pos(7, 18, 5, 7),
}

overview = {
    "name": "overview", "displayName": "Rainfall and coverage",
    "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": "GRID_V1",
    "layout": [
        text("header", [
            "# GHCN-Daily Africa: monthly rainfall from the lakehouse\n",
            "Served from `station_month_climate`, which a Delta MERGE keeps in step with the Lakeflow gold "
            "layer. Rainfall averages use only station-months with at least 80% of days reported. "
            "Source: NOAA GHCN-Daily (public domain).",
        ], pos(0, 0, 12, 2)),
        counter("kpi-stations", "ds_kpi", "stations", "Stations", NUM0, pos(0, 2, 3, 3)),
        counter("kpi-countries", "ds_kpi", "countries", "Countries", NUM0, pos(3, 2, 3, 3)),
        counter("kpi-station-months", "ds_kpi", "station_months", "Station-months", NUM0, pos(6, 2, 3, 3)),
        counter("kpi-complete", "ds_kpi", "share_complete", "Complete station-months", PCT1, pos(9, 2, 3, 3)),
        country_filter,
        text("filter-note", ["Pick a country to filter every chart, the map and the table below."], pos(3, 5, 9, 2)),
        seasonal, stations_per_year, trend, station_map, coverage_table,
    ],
}

forecast_line = {
    "widget": {
        "name": "forecast-vs-observed",
        "queries": [query("ds_forecast", [
            field("month_start"),
            field("avg(observed_mm)", "AVG(`observed_mm`)"),
            field("avg(forecast_mm)", "AVG(`forecast_mm`)"),
            field("avg(climatology_mm)", "AVG(`climatology_mm`)"),
        ], False)],
        "spec": {
            "version": 3, "widgetType": "line",
            "encodings": {
                "x": {"fieldName": "month_start", "scale": {"type": "temporal"}, "displayName": "Month"},
                "y": {"scale": {"type": "quantitative"}, "fields": [
                    {"fieldName": "avg(observed_mm)", "displayName": "Observed"},
                    {"fieldName": "avg(forecast_mm)", "displayName": "Model forecast"},
                    {"fieldName": "avg(climatology_mm)", "displayName": "Climatology (training-years mean)"},
                ]},
            },
            "frame": {"showTitle": True, "title": "Held-out months: observed vs one-month-ahead forecast (mm)",
                      "showDescription": True, "description": "Mean over the stations selected by the filter"},
        },
    },
    "position": pos(0, 7, 8, 6),
}

error_by_month = {
    "widget": {
        "name": "error-by-calendar-month",
        "queries": [query("ds_forecast", [
            field("month"),
            field("avg(model_abs_error_mm)", "AVG(`model_abs_error_mm`)"),
            field("avg(climatology_abs_error_mm)", "AVG(`climatology_abs_error_mm`)"),
        ], False)],
        "spec": {
            "version": 3, "widgetType": "bar",
            "mark": {"layout": "group"},
            "encodings": {
                "x": {"fieldName": "month", "scale": {"type": "categorical"}, "displayName": "Calendar month"},
                "y": {"scale": {"type": "quantitative"}, "fields": [
                    {"fieldName": "avg(model_abs_error_mm)", "displayName": "Model MAE"},
                    {"fieldName": "avg(climatology_abs_error_mm)", "displayName": "Climatology MAE"},
                ]},
            },
            "frame": {"showTitle": True, "title": "Mean absolute error by calendar month (mm)"},
        },
    },
    "position": pos(8, 7, 4, 6),
}

forecast_filter = {
    "widget": {
        "name": "filter_forecast_country",
        "queries": [query("ds_forecast", [field("country_name")], False, name="q_fc_country")],
        "spec": {
            "version": 2, "widgetType": "filter-multi-select",
            "encodings": {"fields": [
                {"fieldName": "country_name", "displayName": "Country", "queryName": "q_fc_country"}]},
            "frame": {"showTitle": True, "title": "Country"},
        },
    },
    "position": pos(0, 5, 3, 2),
}

forecast_page = {
    "name": "forecast", "displayName": "Rainfall forecast",
    "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": "GRID_V1",
    "layout": [
        text("fc-header", [
            "# One-month-ahead rainfall forecast\n",
            "Gradient-boosted model tracked in MLflow and registered in Unity Catalog. Trained on months up "
            "to 2016, tuned on 2017-2020, scored here on 2021 onward. Skill = 1 - model MAE / climatology MAE.",
        ], pos(0, 0, 12, 2)),
        counter("kpi-model-mae", "ds_forecast_kpi", "model_mae_mm", "Model MAE", NUM1, pos(0, 2, 3, 3),
                "{{ @formatted }} mm"),
        counter("kpi-clim-mae", "ds_forecast_kpi", "climatology_mae_mm", "Climatology MAE", NUM1, pos(3, 2, 3, 3),
                "{{ @formatted }} mm"),
        counter("kpi-skill", "ds_forecast_kpi", "skill_vs_climatology", "Skill vs climatology", PCT1,
                pos(6, 2, 3, 3)),
        counter("kpi-model-version", "ds_forecast_kpi", "model_version", "Registered model version", NUM0,
                pos(9, 2, 3, 3)),
        forecast_filter,
        text("fc-note", ["The counters cover every test month; the filter narrows the charts."], pos(3, 5, 9, 2)),
        forecast_line, error_by_month,
    ],
}

dashboard = {
    "datasets": datasets,
    "pages": [overview, forecast_page],
    "uiSettings": {"theme": {"widgetHeaderAlignment": "LEFT"}},
}

if __name__ == "__main__":
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(dashboard, indent=2) + "\n")
    print(f"wrote {OUT}")
