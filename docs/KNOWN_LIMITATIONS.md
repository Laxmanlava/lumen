# Known limitations and readiness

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
