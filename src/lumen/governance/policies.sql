-- Column masks, row filters and grants (synthetic groups)
CREATE OR REPLACE FUNCTION ${catalog}.gold.mask_email(email STRING) RETURNS STRING
  RETURN CASE WHEN is_account_group_member('lumen-stewards') THEN email
              ELSE concat(substr(email, 1, 2), '***@', split(email, '@')[1]) END;

CREATE OR REPLACE FUNCTION ${catalog}.gold.mask_name(n STRING) RETURNS STRING
  RETURN CASE WHEN is_account_group_member('lumen-stewards') THEN n ELSE concat(left(n, 1), '****') END;

CREATE OR REPLACE FUNCTION ${catalog}.gold.region_filter(jurisdiction STRING) RETURNS BOOLEAN
  RETURN is_account_group_member('lumen-global-readers')
      OR (is_account_group_member('lumen-amer-readers') AND jurisdiction IN ('US','CA','MX','BR','AR','CL','CO','PE'));

ALTER TABLE ${catalog}.silver.dim_employee ALTER COLUMN email SET MASK ${catalog}.gold.mask_email;
ALTER TABLE ${catalog}.silver.dim_employee ALTER COLUMN full_name SET MASK ${catalog}.gold.mask_name;
ALTER TABLE ${catalog}.silver.dim_audited_entity SET ROW FILTER ${catalog}.gold.region_filter ON (jurisdiction);

ALTER TABLE ${catalog}.silver.dim_employee ALTER COLUMN email SET TAGS ('sensitivity' = 'pii');
ALTER TABLE ${catalog}.gold.fact_engagement_snapshot SET TAGS ('certified' = 'true', 'domain' = 'engagement');

GRANT USE CATALOG ON CATALOG ${catalog} TO `lumen-analysts`;
GRANT USE CATALOG ON CATALOG ${catalog} TO `lumen-ai-agents`;
GRANT USE CATALOG ON CATALOG ${catalog} TO `lumen-stewards`;
GRANT USE SCHEMA, SELECT ON SCHEMA ${catalog}.gold TO `lumen-analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA ${catalog}.gold TO `lumen-ai-agents`;
GRANT USE SCHEMA, SELECT ON SCHEMA ${catalog}.quality TO `lumen-ai-agents`;
GRANT USE SCHEMA ON SCHEMA ${catalog}.ai TO `lumen-ai-agents`;
GRANT USE SCHEMA ON SCHEMA ${catalog}.ai TO `lumen-stewards`;
GRANT SELECT ON TABLE ${catalog}.silver.stewardship_change_log TO `lumen-ai-agents`;
GRANT MODIFY, SELECT ON TABLE ${catalog}.ai.fix_proposals TO `lumen-ai-agents`;
GRANT SELECT, MODIFY ON TABLE ${catalog}.ai.rca_run_checkpoints TO `lumen-ai-agents`;
GRANT SELECT, MODIFY ON TABLE ${catalog}.ai.rca_run_checkpoints TO `lumen-stewards`;
GRANT MODIFY, SELECT ON TABLE ${catalog}.ai.fix_proposals TO `lumen-stewards`;
