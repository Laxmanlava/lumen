# Architecture

## System flow

```mermaid
flowchart LR
  ERA[ERA batch and CDC] --> B[Bronze]
  KAR[KAR batch] --> B
  ORBIT[ORBIT billing] --> B
  LINKS[LINKS linkage] --> B
  B --> S[Silver: conformed records and history]
  S --> G[Gold: star model and CRR]
  G --> Q[Quality results and diagnostics]
  U[Business user] --> P[Shared intent and safety policy]
  P --> R[Retrieval and answer services]
  P --> D[Read-only CRR diagnostics]
  R --> A[Knowledge Assistant]
  D --> A
  A --> U
  G --> RCA[LangGraph RCA]
  RCA --> C[Persisted pending decision]
  C -->|steward approves| F[Approved proposal table]
  C -->|reject| X[Rejected]
  S --> AI[AI chunks and evaluation]
  AI --> R
```

## Data layers

| Layer | Code and contract |
| --- | --- |
| Landing and Bronze | Batch and stream ingestion in `src/lumen/bronze/` and `src/lumen/streaming/`; raw inputs are synthetic. |
| Silver | Conformance, CDC and SCD code in `src/lumen/silver/`; see tests under `tests/`. |
| Gold | Star and CRR code in `src/lumen/gold/`; CRR filters soft-deleted engagements and joins in-scope periods. |
| Quality | Rule evaluation and quarantine in `src/lumen/quality/`. Quarantine is separate from the CRR membership join. |
| AI | Chunk indexing, application services, RCA state and evaluation in `src/lumen/application/`, `src/lumen/agents/`, and `src/lumen/llmops/`. |

## Data dictionary

| Table | Key | Relevant attributes | Producer |
| --- | --- | --- | --- |
| `silver.engagement` | `engagement_id` | `entity_id`, `client_id`, `fiscal_year`, `status`, `_is_deleted` | ERA conformance and CDC |
| `silver.scope_period_selection` | `engagement_id`, `dataset_year` | `in_scope` | ERA conformance |
| `silver.key_attribute_current` | `entity_id` | `reporting_tier`, `regulated_issuer_flag` | KAR latest load plus stewardship changes |
| `silver.key_attribute_history` | `entity_id`, `load_date` | `reporting_tier`, `regulated_issuer_flag` | KAR append-only history |
| `silver.billing_attribute` | `engagement_id` | `billing_category`, `fallback_reporting_tier` | ORBIT conformance |
| `silver.entity_linkage` | `entity_id`, `client_id` | `match_confidence` | LINKS conformance |
| `gold.crr_submission` | `engagement_id`, `dataset_year` | scope, linkage, tier and billing fields used by validations | `src/lumen/gold/crr.py` |

The CRR validation IDs currently declared in `src/lumen/gold/crr.py` are CV-01, CV-02, CV-04,
CV-05, CV-07, CV-08 and CV-09. No additional CV IDs are claimed as implemented here.

## Assistant services

Streamlit calls `BusinessAssistant`; the LangGraph knowledge assistant uses the same
`IntentSafetyPolicy`, `SafetyService`, `RetrievalService`, `DiagnosticsService`, and `AnswerService`.
The policy routes supported Lumen topics to documentation or live diagnostics and refuses blocked or
out-of-scope inputs. The input pattern checks are defense in depth and are not a security boundary.

`DatabricksChunkStore` reads `ai.ka_chunks`. The current app has no document-level authorization filter;
the table-level app grant does not enforce per-document access. The access-control design and limits
are in [KNOWN_LIMITATIONS](KNOWN_LIMITATIONS.md).

## RCA approvals

RCA investigations stop at the approval interrupt. Notebook 12 persists the paused payload in
`ai.rca_run_checkpoints`, then exits. A later invocation records an explicit decision and executing
identity. The proposal writer requires approval and reviewer values; approved rows use stable IDs and
Delta merge for idempotent retries. The notebook checks `lumen-stewards` membership before recording a
decision. Unity Catalog behavior still requires workspace validation.

## Read-only SQL and permissions

`validate_readonly` checks for a single statement beginning with `SELECT`, `WITH`, `DESCRIBE`, or
`SHOW`, rejects known mutation terms, and allows at most one trailing semicolon. It is not a SQL parser
or security boundary. Unity Catalog privileges on the SQL warehouse identity must prevent writes.
Declared app and group grants are in `resources/apps.yml` and `src/lumen/governance/policies.sql`.
The effective grants in Databricks have not been verified.

## Evaluation and operations

Notebook 13 runs deterministic case checks before MLflow LLM judges. Any deterministic case failure
raises and fails that notebook task. Broad diagnostics aggregate total and root-cause counts in SQL;
detail rows are requested by page. Application logs include correlation IDs, latency and available
token counts, and do not include question or prompt text.

Implementation references: `src/lumen/application/`, `src/lumen/llmops/evaluation.py`,
`src/lumen/agents/tools.py`, `notebooks/12_rca_multi_agent.py`, and
`notebooks/13_llmops_evaluate_register.py`.
