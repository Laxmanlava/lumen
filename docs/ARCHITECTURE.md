# Solution Architecture

## 1. Context (C4 level 1)

```mermaid
flowchart LR
  subgraph Sources[Synthetic Source Systems]
    ERA_DB[(ERA OLTP - CDC)]
    ORBIT_API[ORBIT events - Kafka]
    KAR_FILES[KAR files - batch]
    LINKS_ML[LINKS matcher output]
    STEW[Stewardship Console changes]
  end
  subgraph Lakehouse[Databricks Lakehouse - Unity Catalog]
    L[Landing Volume]
    B[Bronze]
    S[Silver]
    G[Gold]
    AI[AI layer: vectors, features, agent memory]
  end
  subgraph Consumers
    BI[AI/BI Dashboards & Genie]
    CRR[CRR Regulatory Refresh]
    KA[Knowledge Assistant App]
    RCA[Multi-agent RCA]
  end
  ERA_DB -- Debezium JSON --> Kafka{{Kafka / Event Hubs}}
  ORBIT_API --> Kafka
  Kafka --> B
  KAR_FILES --> L --> B
  LINKS_ML --> L
  STEW --> Kafka
  B --> S --> G --> CRR
  G --> BI
  S --> AI
  G --> AI
  AI --> KA
  AI --> RCA
  RCA -. MCP tools .-> G
```

## 2. Medallion layers

| Layer | Purpose | Contract | Storage pattern |
| --- | --- | --- | --- |
| Landing | Immutable raw files (JSON/CSV/Parquet) in a UC Volume | Never modified | `/Volumes/<cat>/lumen_landing/raw/<source>/<yyyy>/<mm>/<dd>/` |
| Bronze | Raw-as-received records + 6 audit columns | Append-only, schema-on-read (`_rescued_data`), replayable | Delta, `delta.appendOnly=true`, CDF on |
| Silver | Cleansed, conformed, de-duplicated, CDC applied, SCD history | Typed, keyed, DQ-gated, quarantine for failures | Delta, liquid clustering on business keys |
| Gold | Business-ready star schema, CRR consolidation, KPIs | Stable semantic contract, documented, certified | Delta + metric views, materialised aggregates |
| AI | Chunks, embeddings, features, agent memory, eval sets | Versioned, lineage to Silver/Gold | Delta + Vector Search index (optional) |

### Audit columns (every Bronze table)

`_ingest_ts`, `_source_system`, `_batch_id`, `_record_hash` (SHA-256 of canonical payload),
`_source_file` (or `kafka:<topic>/<partition>/<offset>`), `_loaded_at`.

### Idempotency

* Batch: insert-only `MERGE` keyed on `(_batch_id, _source_file, _source_row_num)` plus a
  source-uniqueness guard (insert-only MERGE does **not** deduplicate its own source).
* Batch control: `ctl_batch_registry` (expected batches) and `ctl_batch_state` (lease-based claim
  with fencing token) give exactly-once loading under concurrent runners.
* Streaming: checkpointed Structured Streaming. Kafka `(topic, partition, offset)` is the natural key.

## 3. Change Data Capture

ERA is modelled as an OLTP database whose changes are captured by Debezium into Kafka.

```json
{"op":"u","ts_ms":1735000000000,"lsn":88123,
 "before":{"engagement_id":"E-000123","status":"PLANNING"},
 "after":{"engagement_id":"E-000123","status":"FIELDWORK"},
 "source":{"db":"era","table":"engagement"}}
```

Silver applies CDC with these rules:

1. Deduplicate on `(pk, lsn)`; keep the **latest LSN per key per micro-batch** (window function).
2. `MERGE` with `WHEN MATCHED AND src.lsn > tgt._lsn` (guards against out-of-order replays).
3. `op = 'd'` → soft delete (`_is_deleted = true`) for Type 1, closes the version for Type 2.
4. Late-arriving events older than the current version are written to `cdc_late_events` for audit.

## 4. Slowly Changing Dimensions

| Dimension | Type | Tracked columns | Why |
| --- | --- | --- | --- |
| `dim_client` | SCD2 | segment, industry, risk_rating, regulated_issuer_flag | Regulatory history must be point-in-time |
| `dim_audited_entity` | SCD2 | reporting_tier, jurisdiction, listing_status | CRR needs "as-at" attribute values |
| `dim_employee` | SCD2 | rank, office, service_line | Hours attribution by rank at the time |
| `dim_office` | SCD1 | name, region | Corrections only |
| `ref_*` | SCD1 | lookup values | Overwrite |

SCD2 is implemented with the **hash-diff + staged-union MERGE** pattern
(`src/lumen/silver/scd.py`): one atomic MERGE closes the current row and inserts the new version.
Columns: `sk` (identity), `valid_from`, `valid_to` (`9999-12-31`), `is_current`, `_hash_diff`,
`_version`.

## 5. Gold model

Star schema: `fact_engagement_hours`, `fact_engagement_snapshot`, `fact_billing`,
`fact_crr_submission`; conformed dimensions above plus `dim_date`.
CRR consolidation (`gold/crr.py`) combines ERA, ORBIT, KAR and LINKS and runs **critical
validations** (CV-01 … CV-10) whose results feed `gold.crr_validation_results`. This is the
trigger for the RCA agents.

## 6. AI architecture (summary - see AI_ARCHITECTURE.md)

* **Knowledge Assistant**: retrieval over runbooks, rule catalogue, data dictionary, release notes,
  and incident post-mortems (all synthetic), plus **live tools** for record status. Haiku rewrites and
  classifies the query. Sonnet answers with citations. Guardrails mask PII and refuse write intents.
* **Multi-agent RCA**: LangGraph `StateGraph` with Supervisor (Sonnet), Triage (Haiku),
  Data Profiler, Lineage Analyst, Rules Analyst, Code Analyst, Change-History Analyst, Critic (Sonnet),
  Fix Proposer (Sonnet) and a human-approval interrupt. Tools come from an **MCP server** backed by
  UC functions and read-only SQL.
* **LLMOps**: MLflow 3 tracing on every node, `mlflow.genai.evaluate` with custom scorers,
  UC-registered agent (models-from-code), Model Serving + AI Gateway (rate limits, usage tracking,
  inference tables).

## 7. Non-functional design

| Concern | Design decision |
| --- | --- |
| Scale | Generators sized by `scale` (1 = 10^5 engagements, 10 = 10^6). Liquid clustering, Photon. |
| Cost | Serverless jobs, predictive optimisation, Haiku-first routing, token budgets per agent |
| Reliability | Idempotent loads, checkpoints, retries with backoff, lease/fencing for concurrency |
| Security | UC ABAC tags (`pii`, `confidential`), column masks, row filters by region, secret scopes, no PATs in code |
| Observability | System tables (billing, lineage, query history), DQ scorecards, MLflow traces, alerts |
| DR | Deep clone to secondary region, bundle-based redeploy, checkpoint backups |
