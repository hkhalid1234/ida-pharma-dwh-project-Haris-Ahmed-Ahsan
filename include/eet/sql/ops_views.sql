-- Portable observability views (PostgreSQL and SQLite).
DROP VIEW IF EXISTS v_batch_success_rate;
CREATE VIEW v_batch_success_rate AS
SELECT source_table, COUNT(*) AS attempts, SUM(CASE WHEN status='success' THEN 1 ELSE 0 END) AS ok,
       100.0 * SUM(CASE WHEN status='success' THEN 1 ELSE 0 END) / COUNT(*) AS success_rate_pct
FROM ops_batch_load_log GROUP BY source_table;

DROP VIEW IF EXISTS v_stream_throughput;
CREATE VIEW v_stream_throughput AS
SELECT batch_id, COUNT(*) AS micro_batches, SUM(events_received) AS total_received,
       SUM(events_ingested) AS total_ingested, SUM(events_dropped) AS total_dropped,
       AVG(throughput_eps) AS avg_throughput_eps, AVG(avg_e2e_latency_sec) AS avg_latency_sec
FROM ops_stream_load_log GROUP BY batch_id;

DROP VIEW IF EXISTS v_query_stats;
CREATE VIEW v_query_stats AS
SELECT query_id, variant, COUNT(*) AS executions, AVG(duration_ms) AS avg_ms, MAX(duration_ms) AS max_ms,
       100.0 * SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) / COUNT(*) AS error_rate_pct
FROM ops_query_log GROUP BY query_id, variant;

DROP VIEW IF EXISTS v_daily_query_count;
CREATE VIEW v_daily_query_count AS
SELECT CAST(executed_at AS DATE) AS day, COUNT(*) AS queries FROM ops_query_log GROUP BY 1;
