#!/usr/bin/env bash
# Wipe Phase-3 EET pipeline state cleanly so initial load + 2x refresh demo can run from scratch.
source "$(dirname "$0")/airflow_env.sh"
cd "$PROJECT_DIR"
T="'stg_eet_master_data','stg_eet_delivery','stg_eet_warehouse','stg_iot_telemetry'"
psql -q "$SDI_STAGING_DSN" -c "
  DROP TABLE IF EXISTS stg_eet_master_data, stg_eet_delivery, stg_eet_warehouse, stg_iot_telemetry;
  DELETE FROM ops_batch_load_log WHERE source_table IN ($T);
  DELETE FROM stg_rejects WHERE source_table IN ($T);
  DELETE FROM ops_query_log WHERE run_id LIKE 'eet_%';
  DELETE FROM ops_pipeline_runs WHERE stage LIKE 'eet:%';
  DELETE FROM ops_storage_metrics WHERE measured_at IN (SELECT measured_at FROM ops_storage_metrics WHERE object_name IN ('FactLotTraceability','eet_duckdb_file'));
" 2>/dev/null || true
psql -q "$SDI_STAGING_DSN" -c "DELETE FROM ops_stream_load_log WHERE stream_name = 'mqtt/pharma/iot_telemetry';" 2>/dev/null || true
rm -f data/warehouse/eet_mart.duckdb data/warehouse/eet_mart.duckdb.wal data/eet_archive/*.csv data/eet_incoming/*.csv
rm -rf data/eet_parquet/Fact*
psql -q "postgresql://airflow:airflow@localhost:5432/airflow" -c "UPDATE task_instance SET state='failed' WHERE dag_id='eet_phase3_pipeline' AND state NOT IN ('success','failed','skipped','upstream_failed'); UPDATE dag_run SET state='failed' WHERE dag_id='eet_phase3_pipeline' AND state IN ('running','queued');"
airflow dags delete eet_phase3_pipeline -y > /dev/null 2>&1 || true
airflow dags reserialize > /dev/null 2>&1 || true
echo "EET Pipeline reset. Next: bash scripts/run_eet_refresh.sh 0"
