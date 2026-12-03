#!/usr/bin/env bash
# Wipe Phase-2 IER pipeline state cleanly so initial load + 2x refresh demo can run from scratch.
source "$(dirname "$0")/airflow_env.sh"
cd "$PROJECT_DIR"
psql -q "$SDI_STAGING_DSN" -c "
  DROP TABLE IF EXISTS stg_ier_master_data, stg_manufacturing, stg_manufacturer_delivery, stg_warehouse_inventory;
  DELETE FROM ops_batch_load_log WHERE source_table IN ('stg_ier_master_data','stg_manufacturing','stg_manufacturer_delivery','stg_warehouse_inventory');
  DELETE FROM stg_rejects WHERE source_table IN ('stg_ier_master_data','stg_manufacturing','stg_manufacturer_delivery','stg_warehouse_inventory');
  DELETE FROM ops_query_log WHERE run_id LIKE 'ier_%';
  DELETE FROM ops_pipeline_runs WHERE stage LIKE 'ier:%';
  DELETE FROM ops_storage_metrics WHERE object_name LIKE 'ier_%' OR object_name IN ('stg_ier_master_data','stg_manufacturing','stg_manufacturer_delivery','stg_warehouse_inventory') OR object_name LIKE 'FactManufactur%' OR object_name LIKE 'FactWarehouse%';
" 2>/dev/null || true
rm -f data/warehouse/ier_mart.duckdb data/warehouse/ier_mart.duckdb.wal data/ier_archive/*.csv data/ier_incoming/*.csv
rm -rf data/ier_parquet/Fact*
psql -q "postgresql://airflow:airflow@localhost:5432/airflow" -c "UPDATE task_instance SET state='failed' WHERE dag_id='ier_phase2_pipeline' AND state NOT IN ('success','failed','skipped','upstream_failed'); UPDATE dag_run SET state='failed' WHERE dag_id='ier_phase2_pipeline' AND state IN ('running','queued');"
airflow dags delete ier_phase2_pipeline -y > /dev/null 2>&1 || true
airflow dags reserialize > /dev/null 2>&1 || true
echo "IER Pipeline reset. Next: bash scripts/run_ier_refresh.sh 0"
