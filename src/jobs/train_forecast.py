"""Train, track and register a one-month-ahead station rainfall model with MLflow.

* Data: complete station-months (completeness >= 0.8) from the serving table.
* Split by time: train <= 2016, validation 2017-2020, test 2021 onward (never used to choose).
* Baselines: climatology (the station's training-period mean for that calendar month) and
  persistence (last month's total). The model must beat climatology to earn `champion`.
* Registered in Unity Catalog; test-set predictions land in the serving schema.
"""

from __future__ import annotations

import argparse
import sys
import time

TRAIN_END, VALID_END = 2016, 2020


def parse_args(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--code-root", required=True)
    p.add_argument("--catalog", required=True)
    p.add_argument("--serving-schema", required=True)
    p.add_argument("--experiment", required=True)
    return p.parse_args(argv)


CHANGE_METRICS = ("numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsDeleted", "numOutputRows")


def last_data_change(spark, table: str) -> int:
    """Latest table version that changed rows (a no-op MERGE still commits a version)."""
    changed = [int(r["version"]) for r in spark.sql(f"DESCRIBE HISTORY {table}").collect()
               if sum(int((r["operationMetrics"] or {}).get(k, 0)) for k in CHANGE_METRICS) > 0]
    return max(changed, default=-1)


def main(argv=None) -> None:
    args = parse_args(argv)
    sys.path.insert(0, args.code_root)
    import mlflow
    import mlflow.sklearn
    import numpy as np
    import pandas as pd
    from mlflow.models import infer_signature
    from mlflow.tracking import MlflowClient
    from pyspark.sql import SparkSession
    from sklearn.ensemble import HistGradientBoostingRegressor
    from sklearn.inspection import permutation_importance

    from climate_dbx.features import FEATURES, build_frame, metrics, skill, split

    spark = SparkSession.builder.getOrCreate()
    srv = f"`{args.catalog}`.`{args.serving_schema}`"
    model_name = f"{args.catalog}.{args.serving_schema}.rainfall_forecast"
    t0 = time.time()

    # Retrain only when the serving table changed since the model we registered last, so a
    # re-run over unchanged data registers nothing (the job stays idempotent end to end).
    data_version = last_data_change(spark, f"{srv}.station_month_climate")
    client = MlflowClient(registry_uri="databricks-uc")
    versions = client.search_model_versions(f"name='{model_name}'")
    if versions:
        latest = client.get_model_version(model_name, str(max(int(v.version) for v in versions)))
        if (latest.tags or {}).get("serving_table_version") == str(data_version):
            print(f"serving table still at v{data_version}, the data model v{latest.version} was trained on: skip")
            return

    sm = spark.table(f"{srv}.station_month_climate").select(
        "station_id", "year", "month", "prcp_mm", "prcp_completeness", "latitude", "longitude", "elevation_m"
    ).toPandas()
    df = build_frame(sm, train_end_year=TRAIN_END)
    train, valid, test = split(df, TRAIN_END, VALID_END)
    print(f"rows: train {len(train)}, valid {len(valid)}, test {len(test)}; stations {df.station_id.nunique()}")

    mlflow.set_registry_uri("databricks-uc")
    mlflow.set_experiment(args.experiment)
    params = {"loss": "absolute_error", "max_iter": 400, "learning_rate": 0.05, "max_leaf_nodes": 31,
              "min_samples_leaf": 50, "l2_regularization": 1.0, "random_state": 7}

    with mlflow.start_run(run_name="hgb-one-month-ahead") as run:
        mlflow.log_params({**params, "train_end": TRAIN_END, "valid_end": VALID_END, "features": ",".join(FEATURES)})
        mlflow.log_metrics({"rows_train": len(train), "rows_valid": len(valid), "rows_test": len(test),
                            "stations": df.station_id.nunique()})
        model = HistGradientBoostingRegressor(early_stopping=False, **params)
        model.fit(train[FEATURES], train["target"])

        results = {}
        for name, part in (("valid", valid), ("test", test)):
            m = metrics(part["target"], model.predict(part[FEATURES]))
            clim = metrics(part["target"], part["normal_month"])
            pers_part = part[part["lag_1"].notna()]
            pers = metrics(pers_part["target"], pers_part["lag_1"])
            results[name] = (m, clim)
            mlflow.log_metrics({f"{name}_{k}": v for k, v in m.items() if k != "n"})
            mlflow.log_metrics({f"{name}_climatology_mae": clim["mae"], f"{name}_persistence_mae": pers["mae"],
                                f"{name}_skill_vs_climatology": skill(m["mae"], clim["mae"]),
                                f"{name}_skill_vs_persistence": skill(m["mae"], pers["mae"])})
            print(f"{name}: model MAE {m['mae']:.1f} mm, climatology {clim['mae']:.1f}, persistence "
                  f"{pers['mae']:.1f}, skill vs climatology {skill(m['mae'], clim['mae']):.3f}")

        imp = permutation_importance(model, valid[FEATURES], valid["target"], n_repeats=3, random_state=7,
                                     scoring="neg_mean_absolute_error")
        importance = pd.DataFrame({"feature": FEATURES, "mae_increase_mm": imp.importances_mean}).sort_values(
            "mae_increase_mm", ascending=False)
        mlflow.log_table(importance, "permutation_importance.json")

        example = train[FEATURES].head(5)
        mlflow.sklearn.log_model(
            model, name="model", input_example=example,
            signature=infer_signature(example, model.predict(example)),
            registered_model_name=model_name,
        )

    version = max(int(v.version) for v in client.search_model_versions(f"name='{model_name}'"))
    valid_skill = skill(results["valid"][0]["mae"], results["valid"][1]["mae"])
    client.set_model_version_tag(model_name, str(version), "valid_skill_vs_climatology", f"{valid_skill:.4f}")
    client.set_model_version_tag(model_name, str(version), "serving_table_version", str(data_version))
    if valid_skill > 0:
        client.set_registered_model_alias(model_name, "champion", str(version))
        print(f"{model_name} v{version} -> champion (validation skill {valid_skill:.3f})")
    else:
        print(f"{model_name} v{version} registered but NOT champion (validation skill {valid_skill:.3f})")

    out = test[["station_id", "year", "month", "target", "normal_month", "lag_1"]].copy()
    out["forecast_mm"] = np.clip(model.predict(test[FEATURES]), 0, None).round(1)
    out = out.rename(columns={"target": "observed_mm", "normal_month": "climatology_mm", "lag_1": "persistence_mm"})
    out["model_version"] = int(version)
    out["run_id"] = run.info.run_id
    (spark.createDataFrame(out)
     .write.mode("overwrite").option("overwriteSchema", "true")
     .saveAsTable(f"{srv}.rainfall_forecast_test_predictions"))
    spark.sql(f"COMMENT ON TABLE {srv}.rainfall_forecast_test_predictions IS "
              f"'Held-out test months (2021 onward): observed vs model, climatology and persistence. "
              f"Model version {version}.'")
    print(f"done in {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
