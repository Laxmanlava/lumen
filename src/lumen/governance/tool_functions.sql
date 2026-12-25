-- Unity Catalog functions used as governed agent tools (also exposed via Databricks managed MCP)
CREATE OR REPLACE FUNCTION ${catalog}.ai.get_cv_failures(p_cv_id STRING)
RETURNS TABLE (run_id STRING, cv_id STRING, failed BIGINT, evaluated_at TIMESTAMP)
COMMENT 'Latest CRR critical validation results for a CV id'
RETURN SELECT run_id, cv_id, failed, evaluated_at FROM ${catalog}.gold.crr_validation_results
       WHERE cv_id = p_cv_id ORDER BY evaluated_at DESC LIMIT 10;

CREATE OR REPLACE FUNCTION ${catalog}.ai.engagement_status(p_engagement_id STRING)
RETURNS TABLE (engagement_id STRING, status STRING, in_crr BOOLEAN, reporting_tier STRING, match_confidence DOUBLE)
COMMENT 'Business-user status lookup: is this engagement in the CRR and with which attributes'
RETURN SELECT e.engagement_id, e.status, c.engagement_id IS NOT NULL, c.reporting_tier, c.match_confidence
       FROM ${catalog}.silver.engagement e LEFT JOIN ${catalog}.gold.crr_submission c USING (engagement_id)
       WHERE e.engagement_id = p_engagement_id;
