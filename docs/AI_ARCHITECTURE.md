# AI Architecture

## 1. Model strategy - Sonnet and Haiku

| Task | Model | Reason |
| --- | --- | --- |
| Intent classification, routing, query rewrite | **Claude Haiku** | Low latency, low cost, structured output |
| SQL result summarisation, log triage | **Claude Haiku** | High volume, simple reasoning |
| RCA planning, hypothesis ranking, critique | **Claude Sonnet** | Multi-step reasoning over evidence |
| Business answer synthesis with citations | **Claude Sonnet** | Faithfulness, tone, long context |
| Fix proposal (SQL + code patch) | **Claude Sonnet** | Code quality |
| Embeddings | `databricks-gte-large-en` | Managed, in-region |

Endpoints are configured in `conf/models.yml`. `src/lumen/agents/llm.py` provides:
* `get_llm(role)`: role-based model selection (`router`, `reasoner`, `writer`)
* automatic **fallback** (Sonnet → Haiku on timeout, Haiku → Sonnet on schema-validation failure)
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
* **Supervisor pattern**: Sonnet returns a structured `RoutingDecision` (next agent + reason).
  Hard caps: max 8 iterations, max 120k tokens.
* **Parallel fan-out**: profiler, lineage and rules run in parallel via LangGraph `Send`.
* **Evidence contract**: every claim carries `{source, query_or_path, observation, row_count}`.
  The critic rejects claims without reproducible evidence.
* **Human-in-the-loop**: `interrupt()` before `apply_fix`. Checkpointer persists state
  (Delta-backed or Lakebase Postgres). The steward resumes with `Command(resume=...)`.
* **Safety**: tools are read-only except `propose_fix`, which writes to a *proposals* table and never
  to production tables.

## 3. Knowledge Assistant

```mermaid
flowchart LR
  Q[User question] --> G1[Input guardrail: PII, jailbreak, write intent]
  G1 --> R[Haiku: classify + rewrite]
  R -->|docs| RET[Hybrid retrieval: vector + BM25 + metadata filter]
  R -->|status| T[Live tools via MCP: record status, CRR result]
  RET --> RR[Rerank top-k]
  RR --> A[Sonnet: grounded answer + citations]
  T --> A
  A --> G2[Output guardrail: citation check, PII mask]
  G2 --> U[Answer]
```

* Corpus: synthetic runbooks, rule catalogue, data dictionary, FAQs, incident post-mortems.
* Chunking: heading-aware, 600 tokens, 80 overlap, with metadata (`doc_type`, `app`, `version`).
* Index: Delta table of embeddings (default) or Databricks Vector Search (Delta Sync, optional).
* Groundedness: the answer must cite chunk IDs. Uncited sentences are flagged by the output check.

## 4. MCP

`src/lumen/mcp/server.py` is a FastMCP server exposing governed tools:

| Tool | Backing | Permission |
| --- | --- | --- |
| `run_readonly_sql` | SQL Warehouse, statement allow-list (SELECT/DESCRIBE only), row cap | read |
| `get_table_lineage` | `system.access.table_lineage` | read |
| `get_dq_results` | `gold.crr_validation_results`, `quality.dq_results` | read |
| `get_change_history` | `silver.stewardship_change_log` | read |
| `search_knowledge` | KA retriever | read |
| `read_code_artifact` | repo snapshot in UC Volume | read |
| `propose_fix` | inserts into `ai.fix_proposals` | write (proposal only) |

Agents consume MCP through `langchain-mcp-adapters`. The same tools can be served through
Databricks **managed MCP** (UC functions, Vector Search, Genie) for clients such as Claude Desktop
or other IDEs.

## 5. LLMOps lifecycle

1. **Develop**: notebooks + `mlflow.langchain.autolog()` tracing.
2. **Evaluate**: `mlflow.genai.evaluate()` on `ai.eval_rca_cases` and `ai.eval_ka_questions`
   with scorers: `Correctness`, `RelevanceToQuery`, `Safety`, custom `root_cause_recall`,
   `evidence_grounded`, `cost_under_budget`.
3. **Register**: models-from-code (`agent.py`) → UC model `lumen_ai.rca_agent`, alias `champion`.
4. **Deploy**: `databricks.agents.deploy()` → Model Serving with AI Gateway (rate limits,
   usage tracking, inference tables, guardrails).
5. **Monitor**: production traces → scheduled scorers. Regressions open an incident.
