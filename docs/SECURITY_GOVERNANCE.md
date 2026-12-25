# Security and Governance

* **Unity Catalog hierarchy**: `lumen_<env>` catalog; schemas `landing`, `bronze`, `silver`, `gold`,
  `quality`, `ai`, `ops`. Separate catalogs per environment, bound to workspaces.
* **Groups** (synthetic): `lumen-data-engineers`, `lumen-stewards`, `lumen-analysts`,
  `lumen-ai-agents` (service principal), `lumen-business-users`.
* **Least privilege**: agents' service principal has `SELECT` on Gold/Quality, `EXECUTE` on tool
  functions, and `MODIFY` only on `ai.fix_proposals` and `ai.agent_memory`.
* **ABAC**: governed tags `sensitivity=pii|confidential|public`, `region=amer|emea|apac`.
  Policies apply column masks (`mask_email`, `mask_name`) and row filters (`region_filter`).
* **PII in AI**: the input/output guardrail masks emails, phone numbers and national IDs. Embeddings are built
  only from non-PII documents. Agent traces redact tool outputs tagged `pii`.
* **Secrets**: Kafka SASL credentials in secret scope `lumen-kafka`. No tokens in code or config.
* **Audit**: `system.access.audit`, `system.access.table_lineage`, MLflow traces, inference tables.
* **Model governance**: models and agents are registered in UC with aliases `champion`/`challenger`,
  model cards in `docs/model_cards/`.
