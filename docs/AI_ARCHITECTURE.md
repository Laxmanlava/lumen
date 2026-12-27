# AI Architecture

## 1. Databricks model endpoint strategy

| Task | Configured endpoint | Reason |
| --- | --- | --- |
| Intent classification, routing, query rewrite | `databricks-gpt-oss-20b` | Fast structured routing |
| SQL result summarisation, log triage | `databricks-gpt-oss-20b` | Fast model calls |
| RCA planning, hypothesis ranking, critique | `databricks-gpt-oss-120b` | Multi-step reasoning |
| Business answer synthesis with citations | `databricks-gpt-oss-120b` | Grounded answer generation |
| Fix proposal (SQL + code patch) | `databricks-gpt-oss-120b` | Code quality |
| Embeddings | `databricks-gte-large-en` | Managed, in-region |

Endpoints are configured in `conf/models.yml`. `src/lumen/agents/llm.py` provides:
* `get_llm(role)`: role-based model selection (`router`, `reasoner`, `writer`)
* automatic fallback to the configured alternate Databricks endpoint
* per-run **token budget** enforcement and MLflow cost attribution

## 2. Multi-agent RCA (LangGraph)

```mermaid
stateDiagram-v2
  [*] --> triage
  triage --> supervisor
  supervisor --> data_profiler
  supervisor --> lineage_analyst
  supervisor --> rules_analyst
  supervisor --> code_analyst
  supervisor --> change_history_analyst
  data_profiler --> supervisor
  lineage_analyst --> supervisor
  rules_analyst --> supervisor
  code_analyst --> supervisor
  change_history_analyst --> supervisor
  supervisor --> critic: enough evidence
  critic --> supervisor: gaps found
  critic --> fix_proposer: evidence accepted
  fix_proposer --> human_approval
  human_approval --> report: approved / rejected
  report --> [*]
```

* **State**: `RCAState` (TypedDict) with incident, plan, evidence list (append reducer),
  hypotheses with confidence, iteration count, token spend, approval decision.
* **Supervisor pattern**: the configured reasoning endpoint returns a structured `RoutingDecision` (next agent + reason).
  Hard caps: max 8 iterations, max 120k tokens.
* **Parallel fan-out**: profiler, lineage and rules run in parallel via LangGraph `Send`.
* **Evidence contract**: every claim carries `{source, query_or_path, observation, row_count}`.
  The critic rejects claims without reproducible evidence.
* **Human-in-the-loop**: `interrupt()` before `apply_fix`. Checkpointer persists state
  (Delta-backed or Lakebase Postgres). The steward resumes with `Command(resume=...)`.
* **Safety**: tools are read-only except `propose_fix`, which writes to a *proposals* table and never
  to production tables.

## 3. Hybrid modular assistant architecture

Streamlit and LangGraph use the same application services. Framework code owns presentation/orchestration; Databricks SDK access is injected through adapters.

```mermaid
flowchart LR
  U[User] --> UI[Streamlit UI]
  U --> LG[LangGraph orchestration]
  UI --> BA[BusinessAssistant use case]
  LG --> S[Shared application services]
  BA --> S
  subgraph Shared application services
    SAFE[SafetyService]
    RET[RetrievalService]
    DIAG[DiagnosticsService]
    ANS[AnswerService]
  end
  S --> AD[Injected Databricks adapters]
  AD --> EMB[Model Serving: gte-large-en]
  AD --> CHAT[Model Serving: gpt-oss]
  AD --> SQL[SQL Warehouse: read-only]
  AD --> CHUNKS[ai.ka_chunks, cached 5 min]
```

### Service responsibilities

| Service | Responsibility |
| --- | --- |
| `RetrievalService` | Embed query, reuse `hybrid_rank` for dense + BM25 ranking, select top-k, build context |
| `DiagnosticsService` | Query a specific engagement or broad CRR coverage and classify evidence-backed causes |
| `SafetyService` | Reuse input guardrails and validate output citations/PII |
| `AnswerService` | Build grounded prompts and validate the model response against retrieved/live evidence |
| Databricks adapters | Inject a shared WorkspaceClient into embedding, chat, SQL Warehouse, and chunk-store access |

Known exclusions are soft deletion and lack of an in-scope period. Linkage confidence and quarantine are diagnostic signals unless the current CRR rule implementation explicitly makes them exclusions.

### Consumer flow

- Streamlit calls `BusinessAssistant.ask()` and renders the answer and any diagnostic rows.
- LangGraph keeps router decisions, conditional edges, and MLflow spans. Its nodes call the same retrieval, diagnostics, answer, and safety services.
- Tests inject fake chunk stores, embedding models, SQL executors, and chat models; no live workspace is required.

### Project structure

```text
src/
  app.py                         # Databricks Streamlit entry point
  app.yaml                      # App resource bindings and endpoint settings
  requirements.txt              # App runtime dependencies
  lumen/application/            # Shared contracts, services, ports, adapters, UI
  lumen/agents/knowledge_assistant/ # LangGraph orchestration and index algorithm
apps/business_assistant/         # Original local entry point and app metadata
tests/test_application_services.py
docs/adr/ADR-006-hybrid-modular-assistant.md
PROJECT_PROGRESS.md
```

## 4. Knowledge Assistant

```mermaid
flowchart LR
  Q[User question] --> G1[Shared deterministic intent and safety policy]
  G1 --> R[Route: docs, status, both, or blocked]
  R -->|docs| RET[Hybrid retrieval: vector + BM25 + metadata filter]
  R -->|status| T[DiagnosticsService: read-only CRR query]
  RET --> RR[Rerank top-k]
  RR --> A[gpt-oss-120b: grounded answer + citations]
  T --> A
  A --> G2[Shared SafetyService: citation check, PII mask]
  G2 --> U[Answer]
```

* Corpus: synthetic runbooks, rule catalogue, data dictionary, FAQs, incident post-mortems.
* Chunking: heading-aware, 600 tokens, 80 overlap, with metadata (`doc_type`, `app`, `version`).
* Index: Delta table of embeddings (default) or Databricks Vector Search (Delta Sync, optional).
* Groundedness: the answer must cite chunk IDs. Uncited sentences are flagged by the output check.
* Streamlit and the LangGraph assistant call the same `IntentSafetyPolicy` and `SafetyService`.
  Intent routing is deterministic; model output cannot override blocked input or the live-data route.
* Input matching is defense in depth, not a security boundary. Unity Catalog permissions must enforce
  access even when a pattern is missed.

## 4.1 RCA approval state

Notebook 12 writes the paused run payload to `ai.rca_run_checkpoints` and stops. It writes no fix
proposal at that point. A later invocation records an explicit `approve` or `reject` decision against
the executing Databricks identity, requires membership in `lumen-stewards`, and only then proceeds.
The proposal writer also requires both the approval decision and reviewer, so callers cannot bypass
the check by invoking the writer without approval data. Stable IDs and Delta merge make retries safe.

## 4.2 Document access gap

The current app loads all rows from `ai.ka_chunks`; it has no document-level authorization filter.
Chunk metadata does not provide access control. A future implementation should attach access groups
to documents, resolve groups from authenticated user identity, and filter chunks before ranking and
citation allow-list creation. It should deny access when identity or group resolution fails.

## 5. MCP

`src/lumen/mcp/server.py` is a FastMCP server exposing governed tools:

| Tool | Backing | Permission |
| --- | --- | --- |
| `run_readonly_sql` | SQL Warehouse, statement pattern check (SELECT/WITH/DESCRIBE/SHOW), row cap | read |
| `get_table_lineage` | `system.access.table_lineage` | read |
| `get_dq_results` | `gold.crr_validation_results`, `quality.dq_results` | read |
| `get_change_history` | `silver.stewardship_change_log` | read |
| `search_knowledge` | KA retriever | read |
| `read_code_artifact` | repo snapshot in UC Volume | read |
| `propose_fix` | inserts into `ai.fix_proposals` after explicit approval | approved proposal write |

Agents consume MCP through `langchain-mcp-adapters`. The same tools can be served through
Databricks **managed MCP** (UC functions, Vector Search, Genie) for clients such as Claude Desktop
or other IDEs.

## 6. LLMOps lifecycle

1. **Develop**: notebooks + `mlflow.langchain.autolog()` tracing.
2. **Evaluate**: `mlflow.genai.evaluate()` on `ai.eval_rca_cases` and `ai.eval_ka_questions`
   with scorers: `Correctness`, `RelevanceToQuery`, `Safety`, custom `root_cause_recall`,
   `evidence_grounded`, `cost_under_budget`.
3. **Register**: models-from-code (`agent.py`) → UC model `lumen_ai.rca_agent`, alias `champion`.
4. **Deploy**: `databricks.agents.deploy()` → Model Serving with AI Gateway (rate limits,
   usage tracking, inference tables, guardrails).
5. **Monitor**: production traces → scheduled scorers. Regressions open an incident.
