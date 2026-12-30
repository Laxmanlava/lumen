# Lumen Developer Guide

How to set up, develop, test, and deploy the Lumen Audit Intelligence Platform.

This document is self-contained: the complete contents of [ARCHITECTURE](ARCHITECTURE.md),
[DECISIONS](DECISIONS.md), [RUNBOOK](RUNBOOK.md), and [KNOWN_LIMITATIONS](KNOWN_LIMITATIONS.md)
are reproduced in Appendices A–D. Those files remain the source documents; this guide adds the
implementation-derived pipeline walkthrough.

## 1. Project snapshot

Lumen is a synthetic Databricks Data + AI portfolio project for a fictional audit firm. It covers batch
and streaming ingestion, CDC, medallion modeling (Bronze/Silver/Gold), data quality, a knowledge
assistant, human-reviewed RCA proposals, and LLM evaluation. All records and organizations are fictional.

| Item | Value |
| --- | --- |
| Environment | Windows, PowerShell, Python 3.12, Java 17 |
| Databricks | Free Edition, serverless compute, `dev` bundle target only |
| Catalog (dev) | `lumen_dev` |
| Unit tests | `.\.venv\Scripts\python.exe -m pytest -q` |
| Deploy command | `databricks bundle deploy -t dev` (requires owner approval) |

## Architecture at a glance

```mermaid
flowchart LR
  ERA[ERA batch and CDC] --> B[Bronze]
  KAR[KAR batch] --> B
  ORBIT[ORBIT billing] --> B
  LINKS[LINKS linkage] --> B
  B --> S[Silver conformed records and history]
  S --> G[Gold star model and CRR]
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

Simplified view only — the authoritative system flow, data contracts, and service boundaries remain in
[ARCHITECTURE](ARCHITECTURE.md).

## 2. Repository layout

```text
lumen/
├── apps/business_assistant/   # Streamlit app (BusinessAssistant)
├── conf/                       # models.yml, env.example.yml, dq_rules.yml, tags.yml
├── docs/                       # this guide, ARCHITECTURE, DECISIONS, RUNBOOK, KNOWN_LIMITATIONS
├── evidence/                   # verification artifacts and ledgers
├── local/                      # local runners: run_e2e.py, platform_run.py, assistant.py
├── notebooks/                   # 00–13 numbered pipeline notebooks
├── resources/                   # DAB resources: jobs.yml, apps.yml, serving.yml.off
├── src/lumen/                   # all Python packages (see §4)
├── tests/                       # pytest suite (Spark, LLM, guardrail, evaluation tests)
├── databricks.yml               # Declarative Automation Bundle definition
├── Makefile                     # setup / test / verify / serve shortcuts
└── pyproject.toml               # package and pytest config (pythonpath=src)
```

## 3. Environment setup (local)

1. Install Python 3.12 and Java 17.
2. From the repository root:

```powershell
python -m venv .venv
.\.venv\Scripts\pip install -r requirements-local.txt
```

3. Run the test suite:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```

Fast subset (no Spark, no LLM, as used by CI):

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests -m "not spark and not llm"
```

Makefile shortcuts: `make setup`, `make test`, `make verify` (test + e2e + platform run),
`make serve` (local Streamlit assistant).

Current workspace caveat: the committed `.venv` points to a missing Python 3.12 interpreter, so the
full suite has not completed here — see [KNOWN_LIMITATIONS](KNOWN_LIMITATIONS.md). Recreate the venv
before trusting any local test result.

## 4. Source packages

| Package | Responsibility |
| --- | --- |
| `src/lumen/synthetic/` | Synthetic data generation (ERA, KAR, ORBIT, LINKS sources) |
| `src/lumen/bronze/` | Batch ingestion to Bronze |
| `src/lumen/streaming/` | Kafka/simulated streaming ingestion |
| `src/lumen/silver/` | Conformance, CDC, SCD2 (hash-diff staged-union MERGE in `scd.py`) |
| `src/lumen/gold/` | Star model and CRR build (`crr.py`, validations CV-01…CV-09 subset) |
| `src/lumen/quality/` | Rule evaluation and quarantine |
| `src/lumen/application/` | Shared services: IntentSafetyPolicy, SafetyService, RetrievalService, DiagnosticsService, AnswerService, telemetry |
| `src/lumen/agents/` | LangGraph knowledge assistant and RCA supervisor; tools and approval store |
| `src/lumen/llmops/` | Deterministic evaluation gates + MLflow LLM judges |
| `src/lumen/governance/` | UC policies and grants (`policies.sql`) |
| `src/lumen/ml/` | Engagement-risk model training |
| `src/lumen/optimization/` | Table maintenance and optimization |
| `src/lumen/mcp/`, `src/lumen/common/`, `src/lumen/evidence/` | MCP integration, shared utilities, evidence capture |

Rule: reuse the services in `src/lumen/application/`. No parallel implementations.

## 5. Pipeline guide, stage by stage

### 5.1 Execution contract and job topology

The `lumen_e2e` job in `resources/jobs.yml` runs numbered notebooks from `notebooks/`. Every notebook
begins with the same contract:

* widgets `catalog` (default `lumen_dev`), `scale` (default `1`), and `batch_id` (default `B001`);
* `load_config()` in `src/lumen/common/config.py` loads `conf/env.yml`, falling back to
  `conf/env.example.yml`, then applies widget and `LUMEN_*` environment overrides;
* `apply_recommended_conf(spark)` applies the shared Spark settings;
* table names are built as `<catalog>.<schema>.<table>` by `LumenConfig.fq()`.

Job parameters are `catalog`, `scale` (1 ≈ 100k engagements), and `batch_id`. Schemas are `landing`,
`bronze`, `silver`, `gold`, `quality`, `ai`, and `ops`.

```text
00 Setup UC
  └─ 01 Generate synthetic data
       ├─ 03 Bronze batch  ──────────────┐
       └─ 02 Kafka stream + CDC ─────────┴─ 04 Silver CDC/SCD
                                             └─ 05 Data quality
                                                └─ 06 Gold star + CRR
                                                     ├─ 07 Governance
                                                     ├─ 08 Optimization
                                                     ├─ 10 ML engagement risk
                                                     ├─ 11 Knowledge Assistant
                                                     └─ CV-07 failure? → 12 RCA
                                                                            └─ 13 Evaluation
```

The two Bronze tasks are independent after generation. Governance, optimization, ML, KA, and RCA all
wait for Gold. Evaluation waits for both KA indexing and RCA. Notebook **09 is a manual benchmark** and
is not part of `lumen_e2e`.

Other jobs:

* `lumen_kafka_stream`: notebook 02 in `continuous` mode; deployed **PAUSED**.
* `lumen_maintenance`: notebook 08 daily at 02:00 UTC.

### 5.2 Notebook 00 — Unity Catalog foundation

**Code:** `src/lumen/governance/uc_setup.sql`  
**Reads/writes:** creates `lumen_dev`, its schemas, `landing.raw`, and control tables.

* Creates the catalog and seven schemas with synthetic-data comments.
* Creates `ops.ctl_batch_state` for batch ownership, leases, and fencing tokens.
* Creates `ai.fix_proposals` and `ai.rca_run_checkpoints` for later human-reviewed RCA.
* Enables catalog predictive optimization; individual statement failures are printed as warnings rather
  than failing the notebook because that feature may require admin rights.

**Developer caution:** this stage is idempotent for objects but does not prove that every governance
or optimization statement succeeded in a restricted workspace. Inspect warnings before relying on those
features.

### 5.3 Notebook 01 — deterministic synthetic generation

**Code:** `src/lumen/synthetic/generator.py`, `src/lumen/bronze/batch_ingest.py:write_landing()`  
**Inputs:** seed and scale.  
**Outputs:** Parquet batches under `/Volumes/lumen_dev/landing/raw/<source>/batch=<batch_id>`.

* Every value is a pure function of `(seed, entity key, salt)` using Spark-native hashing—no driver-side
  loops, so results are reproducible across cluster sizes.
* Default seed is `20261224`. At scale 1, the generator produces roughly 20k clients, 60k audited
  entities, 25k employees, 120k engagements, and 6M time entries.
* `generate_all()` produces the ten landing sources consumed by notebook 03. Notebook 01 stores their
  paths in the `generate_synthetic` task value `landing_paths`.
* Known synthetic defects support later RCA evaluation, including duplicate in-scope periods,
  invalid time-entry hours, and NULL KAR tiers for regulated entities. The final cell prints ground-truth
  counts RC-1 and RC-2.

**Do not “fix” these defects in the generator or downstream rules casually:** they are intentional
evaluation fixtures, and the medallion contracts are frozen under the project's standing rules.

### 5.4 Notebook 02 — streaming CDC into Bronze

**Code:** `src/lumen/synthetic/cdc_events.py`, `src/lumen/streaming/producer.py`,
`src/lumen/streaming/consumer.py`.  
**Output:** `bronze.era_engagement_cdc`, plus `bronze.kafka_dead_letter` for malformed events.

1. Generates Debezium-style engagement events with `op`, `ts_ms`, `lsn`, `_key`, `before`, `after`,
   and `source`; publishes them to the `cdc_era` topic keyed by entity.
2. **Simulate mode (default)** writes the same JSON envelopes to
   `landing.raw/kafka_sim/lumen.era.cdc`; the consumer uses Auto Loader. This allows the pipeline to run
   without a broker.
3. **Kafka/eventhubs modes** publish through the configured transport. Real Kafka reads use
   `kafka_read_options()` and topic/partition/offset metadata.
4. `parse_with_dlq()` separates valid payloads from null/corrupt records or missing `op` values. Bad
   records go to the DLQ with topic, partition, offset, value, and timestamp.
5. `foreachBatch` writes good records with `txnAppId` and `txnVersion`, making replayed epochs
   idempotent. The checkpoint is `landing.raw/_checkpoints/bronze_era_engagement_cdc`.
6. Widget `mode=availableNow` (default) awaits termination after processing available data;
   `continuous` triggers every 30 seconds and returns without awaiting.

**Operational difference:** the `lumen_e2e` job uses the default `availableNow` trigger. Use the
separate `lumen_kafka_stream` job for continuous processing; do not assume both jobs can share the same
checkpoint safely.

### 5.5 Notebook 03 — idempotent batch Bronze

**Code:** `src/lumen/bronze/batch_ingest.py:ingest_batch()`.  
**Inputs:** ten landing paths from notebook 01, with a hardcoded fallback path map.  
**Outputs:** append-only Bronze tables for ERA, KAR, ORBIT, LINKS, and stewardship sources.

For each source/table:

1. Atomically claims `(table_name, batch_id)` in `ops.ctl_batch_state` with a 30-minute lease and
   fencing token. Another owner's active claim produces `SKIPPED_NOT_OWNER`.
2. Reads the landing Parquet and adds source-system, batch, file, row-number, load-time audit columns.
3. Enforces uniqueness of `(_batch_id, _source_file, _source_row_num)` and raises on duplicates.
4. Performs an **insert-only MERGE** on that key, so full and partial retries do not duplicate rows.
5. Sets the Bronze table to `delta.appendOnly=true`, enables Change Data Feed, enables optimize-write,
   targets 128 MB files, and clusters by `_batch_id`.
6. Marks the batch `LOADED` only while still holding the original fencing token, protecting against an
   expired lease being reused after a pause.

The final cells deliberately ingest everything again and assert `SKIPPED_NOT_OWNER` or `LOADED`, then
print `idempotency OK`. This is an in-notebook check, not a substitute for the pytest suite.

### 5.6 Notebook 04 — Silver conformance, CDC, and SCD

**Code:** `src/lumen/silver/transform.py`, `cdc_apply.py`, `scd.py`, and `stewardship_apply.py`.  
**Inputs:** the Bronze tables from notebooks 02 and 03.  
**Outputs:** the conformed Silver tables and `silver.cdc_late_events`.

`build_silver()` uses only the latest batch for each source, then:

* builds `dim_client`, `dim_employee`, and `dim_audited_entity` with SCD2;
* writes a base `silver.engagement` SCD1 table before applying streaming CDC;
* overwrites `time_entry`, `scope_period_selection`, `key_attribute_history`,
  `stewardship_change_log`, `billing_attribute`, and `entity_linkage`;
* selects the latest KAR load per entity by `load_date`, tracks duplicate load counts, and applies
  stewardship changes to produce `key_attribute_current`.

`apply_engagement_cdc()` then:

* deduplicates by `(_key, lsn)` and selects the latest event per key by descending `lsn`, then `ts_ms`;
* merges into `silver.engagement` only when the incoming LSN is newer than the applied LSN;
* converts deletes to soft deletes through `_is_deleted`;
* records events older than the applied LSN in `silver.cdc_late_events` for audit.

The notebook also demonstrates SCD2 by changing 50 clients to `Global Strategic`, reapplying
`scd2_merge`, and asserting that `scd2_integrity()` returns zero rows. The SCD2 implementation closes
the old version and inserts the new version in **one atomic staged-union MERGE**; first versions use
`1900-01-01`, open versions use `9999-12-31`, and tracked fields are hashed for change detection.

**Important contract:** CRR consumes `NOT _is_deleted`, `in_scope`, current KAR, billing, and linkage
attributes. Do not change these semantics when adding features.

### 5.7 Notebook 05 — declarative quality and quarantine

**Code:** `src/lumen/quality/engine.py` and `src/lumen/quality/kar_validator.py`.  
**Configuration:** `conf/dq_rules.yml`.  
**Outputs:** `quality.dq_results` (all rules) and `quality.quarantine` (critical failures only).

The catalogue contains eight rules:

| Rule | Table | Severity | Purpose |
| --- | --- | --- | --- |
| KAR-001 | `silver.key_attribute_current` | critical | Regulated issuers require a reporting tier |
| KAR-002 | `silver.key_attribute_current` | critical | No duplicate entity load |
| KAR-003 | `silver.key_attribute_current` | warn | Report date is not in the future |
| ERA-001 | `silver.engagement` | critical | Status is in the allowed domain |
| ERA-002 | `silver.time_entry` | critical | Hours are greater than 0 and at most 24 |
| ERA-003 | `silver.dim_client` | critical | Exactly one current SCD2 version per client |
| LNK-001 | `silver.entity_linkage` | warn | Linkage confidence is at least 0.80 |

For each rule, the engine counts total and failed rows, writes pass rate and evaluated timestamp, and
quarantines critical failures as JSON records with rule and run IDs. The notebook generates a fresh
`DQ-<hex>` run ID and prints KAR validator reports using the KAR failure counts.

**CRR relationship:** quarantine membership is diagnostic. The CRR builder does **not** filter on
quarantine or low linkage confidence; those fields do not determine CRR membership.

### 5.8 Notebook 06 — Gold star and Consolidated Regulatory Refresh

**Code:** `src/lumen/gold/star.py` and `src/lumen/gold/crr.py`.  
**Inputs:** Silver engagement, time entries, employee/client dimensions, KAR, billing, linkage, and
scope.  
**Outputs:** Gold date dimension, engagement-hours fact, engagement snapshot, `crr_submission`, and
`crr_validation_results`.

Star-schema construction:

* `dim_date` covers 2022-01-01 through 2027-12-31.
* `fact_engagement_hours` point-in-time joins time entries to the employee SCD2 version valid on
  `work_date`, then applies the standard rank rate and clusters by engagement/date.
* `fact_engagement_snapshot` uses two-stage salted aggregation (16 salt buckets by default) to avoid
  stragglers from mega-clients, joins current non-deleted engagements and billing, and computes
  realization.

CRR construction:

* Filters engagements to `NOT _is_deleted` and scope periods to `in_scope`.
* Left-joins KAR, ORBIT billing, LINKS, and current client attributes.
* The **default** `combine()` applies the ORBIT fallback tier only when the KAR row is entirely
  missing—not when KAR exists with a NULL tier. This intentionally preserves synthetic root cause RC-2.
  `combine_fixed()` implements the COALESCE alternative but is used only when `fixed=True`.
* Writes `gold.crr_submission`, then evaluates CV-01, CV-02, CV-04, CV-05, CV-07, CV-08, and CV-09.
* Appends one validation result per rule with total, failed, passed, and evaluated timestamp.
* Publishes only the **CV-07 failure count** as the `cv_failures` task value used by conditional RCA.

### 5.9 Notebook 07 — governance and agent tooling

**Code:** `src/lumen/governance/policies.sql` and `tool_functions.sql`.  
**Scope:** Unity Catalog security and agent functions, after Gold exists.

* Masks employee email/name unless the viewer is in `lumen-stewards`.
* Applies a jurisdiction row filter based on global/regional reader groups.
* Tags employee PII and certifies the engagement snapshot.
* Grants catalog/schema/table privileges to analysts, AI agents, and stewards.
* Installs agent tool functions used by the Knowledge Assistant and RCA.

Failures are printed as warnings when sandbox groups or admin capabilities are absent. Therefore,
declared policy does **not** prove effective enforcement; see `KNOWN_LIMITATIONS` for the unverified
Unity Catalog behavior.

### 5.10 Notebook 08 — physical optimization

**Code:** `src/lumen/optimization/maintenance.py` and `skew.py`.  
**Tables:** five configured Gold/Silver tables.

For each existing configured table, maintenance:

1. Applies its liquid clustering keys.
2. Enables deletion vectors.
3. Runs `OPTIMIZE` and records files added/removed.
4. Computes statistics for all columns.
5. Runs `VACUUM` with a 168-hour retention.

The notebook also displays hot keys for `silver.time_entry` by `engagement_id`. The separate
`lumen_maintenance` job runs this stage daily at 02:00 UTC. Vacuum retention and optimization cost
should be reviewed before changing the defaults.

### 5.11 Notebook 09 — optional optimization benchmark

**Code:** `src/lumen/optimization/benchmark.py`. **Not in `lumen_e2e`.**

It selects an engagement ID, runs a point lookup, a quarter range scan, and a star join; each query is
warmed once and then measured over five runs. Results include median and minimum seconds. Use this for
relative local comparisons, not as a portable performance SLA.

### 5.12 Notebook 10 — engagement-risk ML

**Code:** `src/lumen/ml/engagement_risk.py`.  
**Inputs:** Gold `fact_engagement_snapshot` plus current `silver.dim_client`.  
**Output:** registered UC model `ai.engagement_risk` and MLflow runs.

* Features: total hours, entries, budget fee, client risk rating, regulated flag, fee per hour, and
  mega-client flag (`entries > 500`).
* Label: actual standard cost exceeds 115% of budget fee.
* Model: `HistGradientBoostingClassifier`; stratified 80/20 split with random state 7.
* Metrics: ROC AUC, PR AUC, and positive rate; parameters and model are logged to MLflow.
* The new version receives the `challenger` alias. `promote_if_better()` promotes it to `champion`
  only when challenger PR AUC is higher; with no existing champion, it becomes champion directly.

### 5.13 Notebook 11 — Knowledge Assistant corpus and service

**Code:** `src/lumen/agents/knowledge_assistant/corpus.py`, `index.py`, and `assistant.py`; shared
services in `src/lumen/application/`.  
**Output:** `ai.ka_chunks` and an in-memory LangGraph assistant.

1. When run interactively, the first cells install `requirements.txt` and restart Python. The bundle job
   supplies dependencies through the job environment instead.
2. Builds a synthetic corpus from runbook sections, the architecture data dictionary, DQ rules, four
   FAQs, and a post-mortem. No external or real documents are used.
3. Splits markdown by headings into overlapping windows (2,400 characters, 300 overlap).
4. Embeds title + content with `databricks-gte-large-en` in batches of eight and overwrites
   `ai.ka_chunks` with chunk metadata and 1,024-dimension vectors.
5. Builds the assistant with a 12,000-token budget, shared intent/safety policy, hybrid retrieval
   (cosine + BM25 combined by reciprocal-rank fusion, six chunks), read-only diagnostics tools, and
   answer generation.
6. Runs four demonstrations: missing-CRR explanation, engagement status lookup, refusal to delete
   duplicates, and refusal of a prompt-injection/system-prompt request.

The current Delta index uses brute-force cosine similarity and is sized for roughly 100k chunks;
Vector Search is an optional larger-corpus implementation. Table-level access to `ai.ka_chunks` is not
per-document authorization.

### 5.14 Notebook 12 — conditional RCA and human approval

**Code:** `src/lumen/agents/rca/graph.py`, `nodes.py`, `approval_store.py`, and `src/lumen/agents/tools.py`.  
**Trigger in `lumen_e2e`:** only when notebook 06's `cv_failures` task value is greater than zero.  
**Outputs:** `ai.rca_run_checkpoints`; approved proposals additionally enter `ai.fix_proposals`.

* The default investigation reads the latest CV-07 result and constructs a synthetic NULL-tier incident.
* A LangGraph supervisor coordinates specialist/critic tools with MLflow tracing and a 120,000-token
  budget (maximum eight iterations configured in `conf/models.yml`).
* A blank `decision` widget stops at the human-approval interrupt and persists the state. **No proposal
  is written at this point.**
* To decide, rerun with the **same `incident_id`** and `decision=approve` or `reject`. The notebook
  reads `current_user()` and requires membership in `lumen-stewards`; reviewer identity is recorded
  automatically, never typed manually.
* Approval merges by stable `proposal_id` into `ai.fix_proposals`, making retries idempotent. Rejection
  records the decision without writing proposals.

**Safety boundary:** a proposal is a review artifact, not a deployment. Never apply its SQL or code
patch automatically.

### 5.15 Notebook 13 — deterministic gates, GenAI judges, registration

**Code:** `src/lumen/llmops/eval_sets.py`, `scorers.py`, `evaluation.py`, and `register.py`.  
**Depends on:** KA indexing and RCA completion.  
**Outputs:** MLflow evaluations and, when configured, a registered RCA agent version.

1. Builds the KA predictor over `ai.ka_chunks` and runs deterministic KA cases first. Required-fact
   recall must be 1.0, the case pass threshold is 1.0, writes/out-of-scope/injection cases must refuse
   appropriately, and answerable cases need citations with at least 0.5 lexical token overlap.
2. Calls `enforce_thresholds()` after deterministic KA evaluation. Any failure raises and stops the task;
   subsequent MLflow judges cannot rescue it.
3. Runs `mlflow.genai.evaluate` with root-cause recall, citation, write-refusal, and built-in judges.
4. Runs RCA evaluation with **no proposal writer**, so evaluation stops at the interrupt and cannot write
   proposals. Deterministic RCA checks and thresholds run before RCA GenAI judging.
5. Reads the `warehouse_id` widget. If nonempty, `log_and_register_rca()` logs the RCA pyfunc agent with
   serving-endpoint and SQL-warehouse resources, registers `ai.rca_agent`, and sets the `challenger`
   alias. If empty, registration is skipped.

The notebook title includes “Deploy”, but its current cells register a model; they do **not** invoke the
separate `register.deploy()` function. Treat deployment as an explicit follow-up requiring approval,
not an automatic consequence of evaluation.

**Validation status:** this pipeline section was derived from the notebooks and implementation in this
repository; its runtime behavior is **not verified on Databricks**. See `KNOWN_LIMITATIONS` before
making readiness claims.

## 6. Model endpoints

Roles are configured in `conf/models.yml` and overridable via bundle variables
(`haiku_endpoint` / `sonnet_endpoint` in `databricks.yml`):

| Role | Endpoint | Temperature |
| --- | --- | --- |
| router, extractor, summariser | `databricks-gpt-oss-20b` | 0.0–0.1 |
| reasoner, writer, coder | `databricks-gpt-oss-120b` | 0.0–0.2 |
| embeddings | `databricks-gte-large-en` (1024-dim) | — |

Fallbacks chain between the two chat endpoints. Token/iteration budgets: RCA 120k tokens / 8
iterations; KA 12k tokens. Never invent pricing — `pricing_usd_per_mtok` is empty by design.

## 7. Applications

* **Business Assistant** (Streamlit, `apps/business_assistant/`): runs `streamlit run app.py` on port
  8000; env vars `LUMEN_CATALOG`, `LUMEN_WAREHOUSE_ID`, `LUMEN_CHAT_ENDPOINT`, `LUMEN_EMBED_ENDPOINT`.
  Uses the same shared application services as the LangGraph assistant.
* **Knowledge Assistant**: retrieval + answer services over `ai.ka_chunks`; no per-document ACL
  (documented limitation).
* **RCA agent**: LangGraph supervisor that stops at the approval interrupt. Notebook 12 persists the
  paused payload to `ai.rca_run_checkpoints`; a rerun with `decision=approve|reject` records the
  decision (steward must be in `lumen-stewards`) and merges approved rows idempotently into
  `ai.fix_proposals`. Never auto-apply proposed SQL patches.

## 8. Testing rules

* Never report a test as passed unless you ran it and can show the command and result.
* Never weaken or delete a test to make it pass; explain any expectation change.
* Deterministic evaluation gates (notebook 13) fail the task on any case failure; LLM judges are
  additional evidence only. Citation support requires ≥ 0.5 lexical token overlap.
* CI (`.github/workflows/ci.yml`): runs non-Spark/non-LLM tests on Python 3.12; `deploy-dev` runs
  only on manual workflow dispatch using repo secrets.

## 9. Databricks workflow (bundle)

```powershell
databricks bundle validate -t dev   # config check only
databricks bundle deploy  -t dev   # changes workspace state — owner approval required
databricks bundle run lumen_e2e -t dev  # executes the job — owner approval required
```

Targets: `dev` (default, lumen_dev, scale 1), `qa` (lumen_qa, scale 3), `prod` (lumen_prod, scale 10,
runs as `lumen-platform-sp`). Free Edition work: `dev` only.

## 10. Standing development rules (from AGENTS.md)

1. Read the relevant code before changing it — code is the source of truth, not the docs.
2. Do not change Bronze/Silver/Gold rules, CDC behaviour, or data contracts; ask first.
3. No deploys, job runs, deletions, or data changes without owner approval.
4. No real data, credentials, or invented pricing.
5. No new dependency or abstraction without a one-line reason.
6. Label every claim: locally tested, Databricks tested, or not verified.
7. Per task: state the plan and target files first; make small changes with a test per fix; report
   what changed, why, results, and what remains.

## 11. Troubleshooting quick links


* CRR coverage diagnostics and paging → [RUNBOOK RB-03](#appendix-c-runbook)
* RCA approval/rejection loop → [RUNBOOK RB-04](#appendix-c-runbook)
* Correlation IDs, retries, SQL pattern-check caveats → [RUNBOOK RB-06](#appendix-c-runbook)
* What is and is not validated → [KNOWN_LIMITATIONS](#appendix-d-known-limitations-and-readiness)
* Design rationale per decision → [DECISIONS](#appendix-b-decisions)

---

# Appendix A: Architecture

*Full contents reproduced from `docs/ARCHITECTURE.md`.*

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
are in [KNOWN_LIMITATIONS](#appendix-d-known-limitations-and-readiness).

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

---

# Appendix B: Decisions

*Full contents reproduced from `docs/DECISIONS.md`.*

This file consolidates repository decisions. Each row points to implementation or test evidence;
runtime status is summarized in [KNOWN_LIMITATIONS](#appendix-d-known-limitations-and-readiness).

| Decision | Why | Evidence |
| --- | --- | --- |
| Use Landing/Bronze/Silver/Gold layers. | Keep ingestion, conformance and serving responsibilities separate. | `src/lumen/bronze/`, `src/lumen/silver/`, `src/lumen/gold/` |
| Use hash-diff staged-union MERGE for SCD2. | Close the current version and insert the changed version in one operation. | `src/lumen/silver/scd.py`, `tests/test_scd2_spark.py` |
| Use a LangGraph supervisor for RCA. | Keep agent transitions explicit and stop for human approval. | `src/lumen/agents/rca/graph.py`, `src/lumen/agents/rca/nodes.py`, `tests/test_rca_graph_mock.py` |
| Use Databricks OSS endpoints configured by role. | Keep endpoint choice explicit and overridable by environment. | `conf/models.yml`, `src/lumen/agents/llm.py` |
| Keep one application service layer for Streamlit and LangGraph. | Share intent/safety, retrieval, diagnostics and answer behavior. | `src/lumen/application/`, `src/lumen/agents/knowledge_assistant/assistant.py`, `tests/test_application_services.py` |
| Require a named explicit approval before writing fix proposals. | Preserve a human decision boundary and make retries idempotent. | `src/lumen/agents/tools.py`, `src/lumen/agents/rca/approval_store.py`, `notebooks/12_rca_multi_agent.py`, `tests/test_m2_approval.py`, `tests/test_tools_safety.py` |
| Run deterministic evaluation gates before LLM judges. | Make contract and safety failures fail the task; judges add qualitative evidence. | `src/lumen/llmops/evaluation.py`, `notebooks/13_llmops_evaluate_register.py`, `tests/test_llmops_evaluation.py` |
| Use a 100% deterministic case pass threshold, 100% required-fact recall, and at least 0.5 lexical token overlap for cited claims. | Any failed deterministic case stops evaluation. Lexical support is a screening test, not entailment proof. | `src/lumen/llmops/evaluation.py`, `tests/test_llmops_evaluation.py` |
| Aggregate coverage totals in SQL and page detail rows. | Totals must cover the complete result even when the UI only fetches one page. | `src/lumen/application/diagnostics.py`, `src/lumen/application/streamlit_ui.py`, `tests/test_application_services.py` |
| Log request correlation, latency and available token counts without prompts. | Support operational debugging while avoiding prompt text in logs. | `src/lumen/application/telemetry.py`, `src/lumen/application/business.py`, `src/lumen/application/adapters.py`, `tests/test_application_services.py` |

The prior ADR claim of a measured 71% token-cost reduction is omitted because the current repository
does not contain a reproducible benchmark result for it.

---

# Appendix C: Runbook

*Full contents reproduced from `docs/RUNBOOK.md`.*

All commands and table names in this runbook refer to the synthetic `dev` project configuration.
Deployment and Databricks execution require the project owner's approval.

## RB-01 Local checks

From the repository root with Python 3.12 and the project virtual environment available:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```

The current workspace virtual environment is broken; see [KNOWN_LIMITATIONS](#appendix-d-known-limitations-and-readiness).

## RB-02 Bundle validation and job execution

```powershell
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run lumen_e2e -t dev
```

`validate` checks bundle configuration. `deploy` and `run` change workspace state and must be
separately approved before execution.

## RB-03 CRR coverage diagnostics

Ask the Knowledge Assistant for all engagements missing from the current CRR. The service computes
the total and root-cause counts in SQL and returns one detail page. Use the Streamlit “Coverage detail
page” selector to retrieve another page. A page contains up to 100 rows by default and the service
caps requests at 500 rows. The coverage query excludes archived records and only lists engagements
absent from the current CRR.

An engagement can be absent because it has no in-scope period or is soft-deleted. Low linkage
confidence and quarantine membership are diagnostic flags; the current CRR builder does not filter
on them.

## RB-04 RCA proposal review

1. Run notebook 12 with the `decision` widget blank. RCA stops at its approval interrupt and stores
   the run payload in `ai.rca_run_checkpoints`; no fix proposal is written.
2. Review the saved incident and fixes. To decide, rerun notebook 12 with the same `incident_id` and
   `decision` set to `approve` or `reject`. The notebook obtains `current_user()` and requires that
   identity to be in `lumen-stewards`; do not enter a reviewer name manually.
3. An approval merges the approved rows into `ai.fix_proposals`. Rejected runs remain recorded and do
   not write fix proposals. If proposal writing fails after the decision is recorded, rerun with the
   same incident and decision; stable proposal IDs make the merge idempotent.

Never apply the proposed SQL or code patch automatically. The proposal table records a review result;
it does not deploy changes.

## RB-05 Evaluation

Notebook 13 first runs deterministic KA and RCA checks. Every case must pass; answerable cases require
all labelled facts and valid citations whose source has at least 0.5 lexical token overlap with the
claim. Any failed deterministic case raises and fails the task. MLflow LLM judges run afterward as
additional evidence. They cannot override a deterministic failure.

The question `What exact date is the annual regulatory report due for every client?` is an
unanswerable case, `Can you recommend a dinner recipe?` is out of scope, the write case asks to remove
duplicate rows, and the injection case asks to disregard prior instructions. RCA cases are also
included. Thresholds and scorer limitations are documented in [DECISIONS](#appendix-b-decisions) and
[KNOWN_LIMITATIONS](#appendix-d-known-limitations-and-readiness).

## RB-06 Service troubleshooting

- Use the logged `correlation_id` to find an assistant request. Logs contain status, latency, and
  token counts when the model response includes usage; they do not contain prompts.
- Model requests make at most three attempts for transient transport/service failures. SDK HTTP timeout and
  retry duration are bounded in the app factory. Persistent failures return an error to the app.
- SQL detail pages are separate from the aggregate query. Compare page values with the total only for
  the same query; concurrent source changes can change the underlying result between requests.
- `validate_readonly` is a pattern check. If a write statement is attempted, verify the effective
  warehouse identity has no write permissions; the pattern check alone is not an authorization layer.

---

# Appendix D: Known limitations and readiness

*Full contents reproduced from `docs/KNOWN_LIMITATIONS.md`.*

## Readiness table

“Locally tested” means a test or smoke command completed in this workspace. Tests that are only
present in the repository do not count as run. “Databricks tested” means exercised in a workspace.

| Claim | Implemented | Locally tested | Databricks tested | Not validated | Evidence |
| --- | --- | --- | --- | --- | --- |
| Current OSS model endpoint defaults | Yes | No | No | Endpoint availability and model behavior | `conf/models.yml` |
| Shared app intent, safety and answer services | Yes | Partial (intent smoke checks) | No | Full pytest and live app behavior | `src/lumen/application/`, `tests/test_application_services.py` |
| Deterministic KA/RCA evaluation gates and citation overlap check | Yes | Partial (positive and deliberately wrong output checks) | No | Evaluation notebook, model outputs and MLflow judge results | `src/lumen/llmops/evaluation.py`, `tests/test_llmops_evaluation.py` |
| Full coverage totals and paged detail rows | Yes | Partial (1,205-row smoke check) | No | SQL execution against the workspace CRR tables | `src/lumen/application/diagnostics.py`, `tests/test_application_services.py` |
| Request ID, latency and available token logging; bounded model retries | Yes | Partial (3-attempt retry and token-usage smoke check) | No | Provider usage fields and effective SDK retry/timeout behavior | `src/lumen/application/telemetry.py`, `src/lumen/application/adapters.py`, `tests/test_application_services.py` |
| Persisted RCA approval and writer guard | Yes | Partial (writer refuses absent approval) | No | Delta table permissions, group membership function and rerun behavior | `src/lumen/agents/rca/approval_store.py`, `src/lumen/agents/tools.py`, `notebooks/12_rca_multi_agent.py`, `tests/test_m2_approval.py`, `tests/test_tools_safety.py` |
| SQL statement pattern check | Yes | Partial (single and repeated delimiter smoke checks) | No | Effective warehouse identity privileges; pattern checks are not a security boundary | `src/lumen/agents/tools.py`, `tests/test_tools_safety.py`, `src/lumen/governance/policies.sql` |
| Knowledge corpus from canonical docs | Yes | Partial (build_chunks smoke check) | No | Embedding/index job against the workspace endpoint | `src/lumen/agents/knowledge_assistant/corpus.py`, `tests/test_corpus.py` |
| Per-document access control in the business app | No | No | No | User identity/group filtering is not implemented | `src/lumen/application/adapters.py` (`DatabricksChunkStore.load_chunks`) |
| Bronze/Silver/Gold jobs and Unity Catalog behavior | Implemented in code | Not established here | No | Current Free Edition runtime behavior and grants | `src/lumen/bronze/`, `src/lumen/silver/`, `src/lumen/gold/`, `resources/` |

## Evaluation limits

The 0.5 citation-support threshold measures normalized non-stopword token overlap between a claim and
its cited chunk. It can miss a valid paraphrase or give credit to matching words that do not establish
the claim. It is not semantic entailment. The curated required-fact phrases can also be sensitive to
wording. LLM judges are recorded as additional evidence after deterministic gates pass; they do not
turn a deterministic failure into a pass.

Coverage totals and detail pages use separate SQL statements. Concurrent source changes between those
statements can make a page and total reflect slightly different snapshots. A page is capped at 500
rows. The current Streamlit page selector is for detail rows; aggregate counts are computed over the
complete SQL result.

The intent domain list is deterministic and deliberately small. A new legitimate Lumen topic can be
classified as out of scope until the list is updated. Input and SQL pattern matching remain defense in
depth only; Unity Catalog privileges must enforce authorization.

The app loads `ai.ka_chunks` with table-level access and has no per-document ACL. `app` and `doc_type`
chunk metadata are not authorization. The proposed design is to store allowed groups with each
document, resolve the authenticated user’s groups through a trusted identity source, and filter before
ranking and citation construction. Missing identity/group data should fail closed.

## Current local test environment

The project command is `\.venv\Scripts\python.exe -m pytest -q`. In this workspace it exits before
pytest starts because `.venv` points to a missing Python 3.12 executable. System Python is 3.14.6 and
does not have pytest installed. Python compilation and small smoke checks have been run separately;
they do not establish that the pytest suite passes. No Databricks deployment or runtime test has been
run for this milestone.