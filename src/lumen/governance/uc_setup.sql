-- Unity Catalog setup (synthetic). Run with :catalog substituted.
CREATE CATALOG IF NOT EXISTS ${catalog} COMMENT 'Lumen Audit Intelligence Platform (synthetic)';
ALTER CATALOG ${catalog} ENABLE PREDICTIVE OPTIMIZATION;
CREATE SCHEMA IF NOT EXISTS ${catalog}.landing COMMENT 'Immutable raw files';
CREATE VOLUME IF NOT EXISTS ${catalog}.landing.raw;
CREATE SCHEMA IF NOT EXISTS ${catalog}.bronze  COMMENT 'Raw as received + audit columns, append-only';
CREATE SCHEMA IF NOT EXISTS ${catalog}.silver  COMMENT 'Conformed, CDC applied, SCD history';
CREATE SCHEMA IF NOT EXISTS ${catalog}.gold    COMMENT 'Star schema, CRR, KPIs';
CREATE SCHEMA IF NOT EXISTS ${catalog}.quality COMMENT 'DQ results and quarantine';
CREATE SCHEMA IF NOT EXISTS ${catalog}.ai      COMMENT 'Embeddings, agent memory, eval sets, fix proposals';
CREATE SCHEMA IF NOT EXISTS ${catalog}.ops     COMMENT 'Batch control, run logs, watermarks';

CREATE TABLE IF NOT EXISTS ${catalog}.ops.ctl_batch_state (
  table_name STRING, batch_id STRING, status STRING, owner STRING, fencing_token BIGINT,
  lease_until TIMESTAMP, loaded_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS ${catalog}.ai.fix_proposals (
  proposal_id STRING, incident_id STRING, root_cause_id STRING, summary STRING, sql_patch STRING, code_patch STRING,
  confidence DOUBLE, evidence_json STRING, status STRING, proposed_by STRING, proposed_at TIMESTAMP,
  reviewed_by STRING, reviewed_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS ${catalog}.ai.rca_run_checkpoints (
  incident_id STRING, state_json STRING, status STRING, decision STRING, reviewer STRING,
  comment STRING, created_at TIMESTAMP, reviewed_at TIMESTAMP);
