-- System-table queries for platform observability
-- 1. DBU cost by job (last 30 days)
SELECT usage_metadata.job_id, sku_name, sum(usage_quantity) AS dbus
FROM system.billing.usage WHERE usage_date >= current_date() - 30 AND usage_metadata.job_id IS NOT NULL
GROUP BY ALL ORDER BY dbus DESC LIMIT 20;
-- 2. Lineage for the CRR submission
SELECT source_table_full_name, target_table_full_name, entity_type, max(event_time) AS last_seen
FROM system.access.table_lineage WHERE target_table_full_name LIKE '%.gold.crr_submission' GROUP BY ALL;
-- 3. Slowest queries on Gold
SELECT statement_text, total_duration_ms, read_bytes, pruned_files FROM system.query.history
WHERE statement_text ILIKE '%gold.fact_engagement%' ORDER BY total_duration_ms DESC LIMIT 20;
