-- Numbers quoted in the README. Run in the SQL editor (catalog `workspace`).
-- 1. Row counts per layer
SELECT 'bronze_ghcn_daily' AS table_name, count(*) AS rows FROM workspace.ghcn_africa.bronze_ghcn_daily
UNION ALL SELECT 'silver_daily_observations', count(*) FROM workspace.ghcn_africa.silver_daily_observations
UNION ALL SELECT 'quarantine_daily_observations', count(*) FROM workspace.ghcn_africa.quarantine_daily_observations
UNION ALL SELECT 'gold_station_month', count(*) FROM workspace.ghcn_africa.gold_station_month
UNION ALL SELECT 'gold_station_month_normals', count(*) FROM workspace.ghcn_africa.gold_station_month_normals
UNION ALL SELECT 'gold_country_month', count(*) FROM workspace.ghcn_africa.gold_country_month
UNION ALL SELECT 'station_month_climate', count(*) FROM workspace.ghcn_africa_serving.station_month_climate
UNION ALL SELECT 'station_month_change_log', count(*) FROM workspace.ghcn_africa_serving.station_month_change_log
UNION ALL SELECT 'rainfall_forecast_test_predictions', count(*) FROM workspace.ghcn_africa_serving.rainfall_forecast_test_predictions;

-- 2. Why rows were quarantined (a row can break several rules)
SELECT reason, count(*) AS rows
FROM workspace.ghcn_africa.quarantine_daily_observations LATERAL VIEW explode(reject_reasons) r AS reason
GROUP BY reason ORDER BY rows DESC;

-- 3. Run logs
SELECT * FROM workspace.ghcn_africa.ops_landing_runs ORDER BY finished_at;
SELECT * FROM workspace.ghcn_africa.ops_publish_runs ORDER BY finished_at;
