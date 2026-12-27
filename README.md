# Lumen Audit Intelligence Platform

Lumen is a synthetic Databricks Data + AI portfolio project for a fictional audit firm. It demonstrates
batch and streaming ingestion, CDC, medallion data modeling, quality controls, a knowledge assistant,
and human-reviewed RCA proposals. All generated records and organizations are fictional.

## Current model endpoints

| Role | Configured endpoint |
| --- | --- |
| Router, extraction, summarisation | `databricks-gpt-oss-20b` |
| Reasoning, answer writing, code proposals | `databricks-gpt-oss-120b` |
| Embeddings | `databricks-gte-large-en` |

These defaults are in [conf/models.yml](conf/models.yml) and can be overridden by bundle variables or
environment settings.

## Project areas

| Area | Implementation |
| --- | --- |
| Synthetic sources and data generation | `src/lumen/synthetic/` |
| Bronze ingestion and streaming | `src/lumen/bronze/`, `src/lumen/streaming/` |
| Silver conformance, SCD and CDC | `src/lumen/silver/` |
| Gold and CRR | `src/lumen/gold/` |
| Quality and quarantine | `src/lumen/quality/` |
| Knowledge Assistant and shared app services | `src/lumen/agents/knowledge_assistant/`, `src/lumen/application/` |
| RCA and proposal approval | `src/lumen/agents/rca/`, `notebooks/12_rca_multi_agent.py` |
| Evaluation | `src/lumen/llmops/`, `notebooks/13_llmops_evaluate_register.py` |

## Local verification

Use Python 3.12 and Java 17. Run:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```

The local test command has not completed in the current workspace because the configured Python 3.12
interpreter is missing. See [KNOWN_LIMITATIONS](docs/KNOWN_LIMITATIONS.md) for the validation state.

## Databricks workflow

Use the `dev` bundle target. Bundle validation, deployment, job execution, and evaluation are separate
actions; the runbook lists the commands and the approval boundary. No deployment or Databricks run is
claimed by this README.

See [ARCHITECTURE](docs/ARCHITECTURE.md), [DECISIONS](docs/DECISIONS.md),
[KNOWN_LIMITATIONS](docs/KNOWN_LIMITATIONS.md), and [RUNBOOK](docs/RUNBOOK.md).
