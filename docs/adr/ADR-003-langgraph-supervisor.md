# ADR-003: LangGraph supervisor for multi-agent RCA
* **Status**: Accepted
* **Decision**: Explicit `StateGraph` with a supervisor, specialist nodes, a critic, and an interrupt.
* **Why**: Deterministic control flow, checkpointing, HITL, parallel fan-out, and easy MLflow tracing.
  Fully autonomous swarms were rejected for audit reasons (non-reproducible).
