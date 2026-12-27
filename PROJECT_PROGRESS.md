# Project Progress

Updated: 2026-12-27

## M1 — Hybrid modular assistant architecture

**Implementation state:** Local refactor complete; not deployed to Databricks.

### Architecture delivered

- `lumen.application.retrieval.RetrievalService` shares query embedding, existing dense/BM25 reciprocal-rank fusion (`hybrid_rank`), top-k selection, and context construction.
- `lumen.application.diagnostics.DiagnosticsService` shares specific engagement and broad current-CRR investigations. It reports known causes separately from linkage/quarantine diagnostic flags.
- `lumen.application.safety.SafetyService` wraps the existing input and output guardrails.
- `lumen.application.answer.AnswerService` creates a grounded prompt, invokes a model port, and validates citations against retrieved/live evidence.
- `lumen.application.adapters` contains injected Databricks embedding, chat, SQL Warehouse, and chunk-store adapters. The runtime factory shares one WorkspaceClient; the chunk store caches for 300 seconds.
- Streamlit calls `BusinessAssistant.ask()` and only renders the result. LangGraph retains classification/routing and MLflow node tracing and delegates service behavior to the shared implementations.

### Packaging and configuration

- The app bundle source path is `../src`; `src/app.py`, `src/app.yaml`, and `src/requirements.txt` package the Streamlit entry point together with the shared `lumen` package.
- App endpoint defaults remain `databricks-gpt-oss-120b` and `databricks-gte-large-en`. Role endpoints can be set with `LUMEN_<ROLE>_ENDPOINT`; legacy `LUMEN_HAIKU_ENDPOINT` and `LUMEN_SONNET_ENDPOINT` overrides remain supported. Embeddings use `LUMEN_EMBED_ENDPOINT`.
- SQL remains read-only through `validate_readonly`; Statement Execution now polls pending/running statements to a terminal result and surfaces failed states.

### Business-rule boundary

No Bronze, Silver, or Gold business logic, CDC behavior, data contract, or CRR rule was changed. Soft-delete and missing in-scope-period evidence may explain exclusion. Low linkage confidence and quarantine are surfaced as diagnostics only because the existing CRR builder does not filter on them.

### Verification

The requested 13 service/consumer cases are in `tests/test_application_services.py`. `compileall` passed for `src`, `apps`, and `tests`; imports for `lumen.application` and the Streamlit presentation module passed; the app and bundle YAML parsed; `databricks bundle validate -t dev` returned `Validation OK`; and a dependency-free smoke check passed for embedding, hybrid retrieval, diagnostics, and answer handling. The full pytest suite could not run: the active interpreter is Python 3.14.6 with no pytest, and `.venv` points to a removed Python 3.12 executable. MLflow is also absent, so the LangGraph tests would be skipped in this environment. Run the commands below in the project's Python 3.12 environment.

```powershell
python -m pytest -q
python -m compileall -q src apps tests
python -c "import lumen.application; from lumen.application.adapters import build_databricks_services; from lumen.agents.knowledge_assistant.assistant import build_assistant; print('imports ok')"
```

### Architecture decision

See [ADR-006](docs/adr/ADR-006-hybrid-modular-assistant.md). The architecture diagram and project structure are in [AI Architecture](docs/AI_ARCHITECTURE.md).

### Remaining technical debt

- No workspace integration test or app deployment has been run for this refactor.
- Coverage output is capped at 1,000 rows and the Streamlit table has no paging.
- Diagnostic table names/columns are fixed to the current synthetic schema and should be reviewed when the live data contract evolves.
- LangGraph retains model-based intent classification; deterministic diagnostics routing is a backstop for recognizable engagement IDs and CRR coverage questions.
