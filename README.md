# Lumen Audit Intelligence Platform (LAIP)

A flagship, end-to-end **Data + AI reference implementation on Databricks** for a fictional,
large-scale audit and assurance firm, **Halcyon Assurance Partners (HAP)**.

> All names, entities, applications, business rules, and data in this repository are **synthetic
> and pseudonymised**. Nothing is derived from any real client, firm, environment, table, or dataset.
> The data is produced by deterministic generators in `src/lumen/synthetic/`.

## What this project demonstrates

| Area | Capability | Where |
| --- | --- | --- |
| Data architecture | Medallion (Landing → Bronze → Silver → Gold → Serving) | `docs/ARCHITECTURE.md`, `src/lumen/{bronze,silver,gold}` |
| Synthetic data | Deterministic, seed-driven, defect-injected audit-firm data at scale | `src/lumen/synthetic/` |
| Streaming | Kafka (Confluent / Azure Event Hubs Kafka endpoint) → Structured Streaming → Bronze | `src/lumen/streaming/` |
| CDC | Debezium-style change envelopes, ordered apply by LSN, deletes, late/out-of-order events | `src/lumen/silver/cdc_apply.py` |
| SCD | Type 1, Type 2 (hash-diff, effective dating, current flag), Type 2 via Delta CDF | `src/lumen/silver/scd.py` |
| Data quality | Declarative rule catalogue, quarantine, DQ scorecards, rule-parity checks | `src/lumen/quality/` |
| Optimisation | Liquid clustering, Photon, AQE, broadcast/skew handling, file sizing, predictive optimisation, deletion vectors, caching | `src/lumen/optimization/`, `docs/OPTIMIZATION.md` |
| Governance | Unity Catalog, ABAC tags, row filters, column masks, lineage, system tables, audit | `src/lumen/governance/` |
| ML | Engagement-risk model, feature engineering, MLflow tracking, UC model registry, champion/challenger | `src/lumen/ml/` |
| GenAI - RCA | **Multi-agent Root Cause Analysis** (LangGraph supervisor + specialists, human-in-the-loop) | `src/lumen/agents/rca/` |
| GenAI - KA | **Knowledge Assistant** for production business users (RAG, citations, guardrails) | `src/lumen/agents/knowledge_assistant/` |
| Tooling | **MCP server** exposing governed tools (SQL, lineage, DQ, runbooks) | `src/lumen/mcp/` |
| LLMOps | MLflow 3 tracing, GenAI evaluation, prompt registry, model-as-code, Agent deployment | `src/lumen/llmops/` |
| Models | **Claude Sonnet** (reasoning, synthesis) and **Claude Haiku** (routing, classification, extraction) via Databricks Foundation Model APIs | `conf/models.yml` |
| Delivery | Declarative Automation Bundles, Lakeflow Jobs, CI/CD, unit tests | `databricks.yml`, `resources/`, `.github/`, `tests/` |

## Fictional business context

Halcyon Assurance Partners is a global audit firm (≈ 300k staff, 150 countries, 400k engagements/yr).
Its Americas Data Office runs five core applications (pseudonymised):

| App | Name | Purpose (synthetic) |
| --- | --- | --- |
| **ERA** | Engagement Repository & Analytics | Enterprise warehouse of engagements, staff, hours, scope periods |
| **ORBIT** | Opportunity & Relationship Billing Intake Tracker | Pipeline, client intake, billing attributes |
| **KAR** | Key Attribute Registry | Regulatory attributes per audited entity (e.g. `reporting_tier`, `regulated_issuer_flag`) |
| **LINKS** | Linkage & Identity Network for Key Stakeholders | Entity resolution: client ↔ entity ↔ partner linkages (ML matching) |
| **CRR** | Consolidated Regulatory Refresh | Periodic consolidated regulatory submission that combines ERA, ORBIT, KAR and LINKS |

Each upstream app has a **Stewardship Console** where data stewards review, correct and release records.
CRR "critical validations" fail most often due to **upstream** data issues. That is the problem the
multi-agent RCA system addresses.

## Flagship demo scenario

> *"CRR critical validation CV-07 failed: N regulated issuers have a NULL `reporting_tier`."*

1. Synthetic generators inject three **independent root causes** (stewardship override bug,
   combine-precedence bug, validator single-category bug) plus noise.
2. The **RCA supervisor** (Sonnet) plans the investigation. **Specialists** (Haiku for cheap
   triage, Sonnet for reasoning) profile data, walk lineage, read code and rules, and correlate
   change history, using MCP tools only.
3. A **critic** agent checks evidence. A **fix proposer** drafts SQL and a code patch.
   A **human approval gate** (LangGraph interrupt) is required before any write.
4. Everything is **MLflow-traced** and evaluated against a labelled ground-truth set.
5. Business users ask the **Knowledge Assistant**: *"Why is my engagement missing from the
   regulatory refresh?"* and get a cited answer plus a live status lookup.

## Quick start

```bash
# 1. Configure
cp conf/env.example.yml conf/env.yml       # set catalog, schemas, endpoints
databricks bundle validate -t dev
# 2. Deploy jobs (data + AI)
databricks bundle deploy -t dev
# 3. Run end to end
databricks bundle run lumen_e2e -t dev
```

Or run the notebooks in `notebooks/` in numeric order on serverless compute.

## Repository layout

```text
.
├── databricks.yml                 # Declarative Automation Bundle
├── resources/                     # Jobs, model serving, app definitions
├── conf/                          # env, models, DQ rules, tags
├── docs/                          # Architecture, ADRs, runbooks, demo script
├── notebooks/                     # Orchestrated entry points (Databricks source format)
├── src/lumen/
│   ├── common/                    # config, spark session, audit columns, hashing, logging
│   ├── synthetic/                 # deterministic data generators + defect injection
│   ├── streaming/                 # Kafka producer/consumer, Event Hubs, simulation mode
│   ├── bronze/                    # idempotent batch + stream ingestion
│   ├── silver/                    # CDC apply, SCD1/SCD2, conformance
│   ├── gold/                      # star schema, CRR consolidation, critical validations
│   ├── quality/                   # DQ rule engine, quarantine, scorecards
│   ├── optimization/              # table maintenance + benchmarks
│   ├── governance/                # UC grants, tags, masks, row filters, audit
│   ├── ml/                        # features, training, registry
│   ├── agents/
│   │   ├── llm.py                 # Sonnet/Haiku client with routing + fallbacks
│   │   ├── rca/                   # LangGraph multi-agent RCA
│   │   └── knowledge_assistant/   # RAG assistant
│   ├── mcp/                       # MCP server + client
│   └── llmops/                    # tracing, evaluation, registration, deployment
├── apps/business_assistant/       # Databricks App (business-user UI)
└── tests/                         # pytest unit tests (no cluster needed for most)
```

## Design principles

* **Synthetic-first, reproducible**: every dataset is a pure function of `(seed, scale, batch_id)`.
* **Idempotent and replayable**: every load is keyed by batch and source position. Re-runs are no-ops.
* **Governed by default**: Unity Catalog for data, models, functions, and agent tools.
* **Agents read, humans approve writes**: least-privilege tools, HITL for remediation.
* **Measure AI like software**: offline evaluation, online tracing, cost and latency budgets.

See `docs/ARCHITECTURE.md` for the full design.

## Run locally (no Databricks needed)

Needs Python 3.11+ and Java 17+. `make setup && make verify` runs the tests, then `local/run_e2e.py`, and writes
`evidence/` (hash-chained ledger, check table, mock RCA report).

Added on top of Lumen: a local runner for the CRR, stewardship, validator and RCA code; a counterfactual fix matrix;
an evidence ledger (from LedgerLens, now hash-chained); quarantine/reconciliation checks (idea from FinCore360,
standalone demo, not yet wired into the Spark pipeline). Read the scope note in `evidence/VERIFICATION.md` before quoting results.
The hash chain shows accidental or partial edits; it is not a signature, so keep the chain head somewhere separate.

## Data + AI flow
`make verify` also runs `local/platform_run.py`: raw CSV, bronze, silver (DQ rules, quarantine, CDC), gold, risk model, retrieval eval.
`make serve`, then `curl -d '{"q":"who can correct a reporting tier?"}' localhost:8000`.
Set `ANTHROPIC_API_KEY` for generated answers (that path is not covered by verification).
Limits: parquet not Delta; synthetic labels, so AUC shows the pipeline works, not real predictive value; small hand-written golden set; demo ACL with no authentication.
