# Data Model (synthetic)

## Source entities
| Source | Entity | Key | Notes |
| --- | --- | --- | --- |
| ERA | client | client_id | segment, industry, regulated_issuer_flag (Y/N) |
| ERA | audited_entity | entity_id | belongs to client. Jurisdiction, listing_status |
| ERA | engagement | engagement_id | entity, partner, fiscal_year_end, status, service_line |
| ERA | employee | employee_id | rank, office, service_line |
| ERA | time_entry | time_entry_id | engagement, employee, hours, work_date (Kafka stream) |
| ERA | scope_period_selection | (engagement_id, dataset_year) | which period is in scope for CRR |
| ORBIT | opportunity | opportunity_id | client, stage, est_fee |
| ORBIT | billing_attribute | engagement_id | billing_category, fallback_reporting_tier |
| KAR | key_attribute | (entity_id, load_date) | reporting_tier, regulated_issuer_flag, append-only loads |
| LINKS | entity_linkage | (entity_id, client_id) | match_confidence, partner_id |
| Stewardship | change_log | change_id | app, table, column, old, new, steward, process_type |

## Domain values
* `reporting_tier`: `TIER_A` (large regulated), `TIER_B`, `TIER_C`, `EXEMPT`, NULL (defect)
* `regulated_issuer_flag`: `Y`, `N`
* Engagement `status`: `PROPOSED`, `PLANNING`, `FIELDWORK`, `REVIEW`, `ISSUED`, `ARCHIVED`

## CRR critical validations
| ID | Rule |
| --- | --- |
| CV-01 | Engagement has exactly one in-scope period per dataset year |
| CV-02 | Every engagement links to a client with confidence ≥ 0.80 |
| CV-03 | Partner is active on the report date |
| CV-04 | No duplicate (entity, dataset_year) |
| CV-05 | Fiscal year end within the dataset year |
| CV-06 | Hours > 0 for ISSUED engagements |
| CV-07 | `regulated_issuer_flag = 'Y'` ⇒ `reporting_tier IS NOT NULL` |
| CV-08 | `reporting_tier = 'EXEMPT'` ⇒ `regulated_issuer_flag = 'N'` |
| CV-09 | Billing category present |
| CV-10 | Report date ≤ submission date |

## Injected root causes (ground truth for RCA evaluation)
| ID | Root cause | Layer | Signature |
| --- | --- | --- | --- |
| RC-1 | Stewardship `ManualOverride` converts `EXEMPT` to NULL | Stewardship → KAR silver | change_log rows with new_value NULL, process_type = ManualOverride |
| RC-2 | CRR combine uses ORBIT fallback only when the KAR row is missing, not when it is NULL | Gold combine code | KAR row exists with NULL tier, ORBIT has a value |
| RC-3 | KAR round validator records only one failure category per run | Quality code | tier failures hidden when duplicate failures exist |
| RC-4 (noise) | Late CDC events for 0.5% of engagements | CDC | lsn older than current |
