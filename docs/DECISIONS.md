# Decisions

This file consolidates repository decisions. Each row points to implementation or test evidence;
runtime status is summarized in [KNOWN_LIMITATIONS](KNOWN_LIMITATIONS.md).

| Decision | Why | Evidence |
| --- | --- | --- |
| Use Landing/Bronze/Silver/Gold layers. | Keep ingestion, conformance and serving responsibilities separate. | `src/lumen/bronze/`, `src/lumen/silver/`, `src/lumen/gold/` |
| Use hash-diff staged-union MERGE for SCD2. | Close the current version and insert the changed version in one operation. | `src/lumen/silver/scd.py`, `tests/test_scd2_spark.py` |
| Use a LangGraph supervisor for RCA. | Keep agent transitions explicit and stop for human approval. | `src/lumen/agents/rca/graph.py`, `src/lumen/agents/rca/nodes.py`, `tests/test_rca_graph_mock.py` |
| Use Databricks OSS endpoints configured by role. | Keep endpoint choice explicit and overridable by environment. | `conf/models.yml`, `src/lumen/agents/llm.py` |
| Keep one application service layer for Streamlit and LangGraph. | Share intent/safety, retrieval, diagnostics and answer behavior. | `src/lumen/application/`, `src/lumen/agents/knowledge_assistant/assistant.py`, `tests/test_application_services.py` |
| Require a named explicit approval before writing fix proposals. | Preserve a human decision boundary and make retries idempotent. | `src/lumen/agents/tools.py`, `src/lumen/agents/rca/approval_store.py`, `notebooks/12_rca_multi_agent.py`, `tests/test_tools_safety.py` |
| Run deterministic evaluation gates before LLM judges. | Make contract and safety failures fail the task; judges add qualitative evidence. | `src/lumen/llmops/evaluation.py`, `notebooks/13_llmops_evaluate_register.py`, `tests/test_llmops_evaluation.py` |
| Use a 100% deterministic case pass threshold, 100% required-fact recall, and at least 0.5 lexical token overlap for cited claims. | Any failed deterministic case stops evaluation. Lexical support is a screening test, not entailment proof. | `src/lumen/llmops/evaluation.py`, `tests/test_llmops_evaluation.py` |
| Aggregate coverage totals in SQL and page detail rows. | Totals must cover the complete result even when the UI only fetches one page. | `src/lumen/application/diagnostics.py`, `src/lumen/application/streamlit_ui.py`, `tests/test_application_services.py` |
| Log request correlation, latency and available token counts without prompts. | Support operational debugging while avoiding prompt text in logs. | `src/lumen/application/telemetry.py`, `src/lumen/application/business.py`, `src/lumen/application/adapters.py`, `tests/test_application_services.py` |

The prior ADR claim of a measured 71% token-cost reduction is omitted because the current repository
does not contain a reproducible benchmark result for it.
