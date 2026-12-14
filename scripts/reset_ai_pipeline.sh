#!/usr/bin/env bash
# Reset Phase 4 Bonus (AI) Enterprise pipeline cleanly while preserving upstream SDI/IER/EET data marts.
source "$(dirname "$0")/airflow_env.sh"
cd "$PROJECT_DIR"
T="'stg_ai_master_data','stg_ai_manufacturing','stg_ai_delivery','stg_ai_warehouse','stg_ai_pharmacy_sales','stg_ai_hospital_demand','stg_ai_iot_telemetry'"
psql -q "$SDI_STAGING_DSN" -c "
  DROP TABLE IF EXISTS stg_ai_master_data, stg_ai_manufacturing, stg_ai_delivery, stg_ai_warehouse, stg_ai_pharmacy_sales, stg_ai_hospital_demand, stg_ai_iot_telemetry;
  DELETE FROM ops_batch_load_log WHERE source_table IN ($T);
  DELETE FROM stg_rejects WHERE source_table IN ($T);
  DELETE FROM ops_stream_load_log WHERE stream_name = 'ai_iot_telemetry_stream';
  DELETE FROM ops_query_log WHERE run_id LIKE 'ai_%';
  DELETE FROM ops_pipeline_runs WHERE stage LIKE 'ai:%';
  DELETE FROM ops_sla_events WHERE pipeline_name = 'ai_phase4_pipeline';
  DELETE FROM ops_storage_metrics WHERE measured_at IN (SELECT measured_at FROM ops_storage_metrics WHERE object_name = 'ai_mart.duckdb');
" 2>/dev/null || true
rm -f data/warehouse/ai_mart.duckdb data/warehouse/ai_mart.duckdb.wal data/ai_archive/*.csv data/ai_incoming/*.csv
rm -rf data/ai_parquet/Fact* data/ai_bi/history
psql -q "postgresql://airflow:airflow@localhost:5432/airflow" -c "UPDATE task_instance SET state='failed' WHERE dag_id='ai_phase4_pipeline' AND state NOT IN ('success','failed','skipped','upstream_failed'); UPDATE dag_run SET state='failed' WHERE dag_id='ai_phase4_pipeline' AND state IN ('running','queued');"
airflow dags delete ai_phase4_pipeline -y > /dev/null 2>&1 || true
airflow dags reserialize > /dev/null 2>&1 || true
echo "AI Enterprise Pipeline reset. Next: bash scripts/run_ai_refresh.sh 0"
