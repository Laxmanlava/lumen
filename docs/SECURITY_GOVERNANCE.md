# Security and Governance

* **Unity Catalog hierarchy**: `lumen_<env>` catalog; schemas `landing`, `bronze`, `silver`, `gold`,
  `quality`, `ai`, `ops`. Separate catalogs per environment, bound to workspaces.
* **Groups** (synthetic): `lumen-data-engineers`, `lumen-stewards`, `lumen-analysts`,
  `lumen-ai-agents` (service principal), `lumen-business-users`.
* **Least privilege (declared configuration)**: `resources/apps.yml` grants the business app warehouse
  use, model query access, and table `SELECT` for its knowledge chunks and diagnostic inputs. The SQL
  policy grants `lumen-ai-agents` read access to Gold/Quality and `MODIFY` on `ai.fix_proposals` and
  `ai.rca_run_checkpoints`. Stewards can read and update approval checkpoints and can write approved
  fix proposals. These are repository declarations; the effective workspace grants have not been
  verified against a running Databricks Free Edition workspace.
* **SQL read-only enforcement**: `validate_readonly` accepts a single statement beginning with
  `SELECT`, `WITH`, `DESCRIBE`, or `SHOW` and rejects common mutation keywords and embedded
  semicolons. It is a lightweight pattern check, not a SQL parser or a security boundary. Unity
  Catalog privileges on the identity used by the SQL warehouse must enforce read-only access.
  The current declarations attach `SELECT` resources to the app's diagnostic tables; the broader
  SQL access of the actual app and job identities must be checked in the workspace.
* **RCA approval**: notebook 12 stores the paused RCA state in `ai.rca_run_checkpoints` and exits
  without writing to `ai.fix_proposals`. A later invocation must provide `approve` or `reject`; the
  notebook records `current_user()` and checks `lumen-stewards` membership. Proposal writes require
  an explicit approval and reviewer in the tool API. Stable proposal IDs and a Delta merge make an
  approval retry idempotent. The table is an approval-state store, not an automatic approval source.
* **ABAC**: governed tags `sensitivity=pii|confidential|public`, `region=amer|emea|apac`.
  Policies apply column masks (`mask_email`, `mask_name`) and row filters (`region_filter`).
* **PII in AI**: the input/output guardrail masks emails, phone numbers and national IDs. Embeddings are built
  only from non-PII documents. Agent traces redact tool outputs tagged `pii`.
* **Guardrail limits**: input pattern matching helps detect write requests and prompt-injection
  phrases. It is not a security boundary. It can miss new phrasing or flag benign wording. Authorization
  and data isolation must come from Unity Catalog permissions and explicit application policy.
* **Document-level access control gap**: the app loads chunks from `ai.ka_chunks` with no per-user
  document ACL. The `app` and `doc_type` metadata are descriptive filters, not authorization rules,
  and the app resource grants table-level `SELECT`. Proposed design: add an access label or allowed
  groups to each source document/chunk; obtain the authenticated user's groups from a trusted identity
  source; filter chunks before retrieval/ranking and citation construction; and fail closed if identity
  or group lookup is unavailable. Add tests proving a user cannot retrieve or cite a restricted chunk.
* **Secrets**: Kafka SASL credentials in secret scope `lumen-kafka`. No tokens in code or config.
* **Audit**: `system.access.audit`, `system.access.table_lineage`, MLflow traces, inference tables.
* **Model governance**: models and agents are registered in UC with aliases `champion`/`challenger`,
  model cards in `docs/model_cards/`.
