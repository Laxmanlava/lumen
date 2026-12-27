"""Models-from-code entry point. Wraps the RCA graph as an MLflow ResponsesAgent for UC registration and
Model Serving. Logged with mlflow.pyfunc.log_model(python_model="agent.py")."""
from __future__ import annotations

import os
import uuid

import mlflow
from mlflow.pyfunc import ResponsesAgent
from mlflow.types.responses import ResponsesAgentRequest, ResponsesAgentResponse

from lumen.agents.llm import TokenBudget
from lumen.agents.rca.graph import build_graph, run_investigation
from lumen.agents.rca.nodes import RCANodes
from lumen.agents.tools import LumenTools, WarehouseBackend
from lumen.common.config import load_models_config

mlflow.langchain.autolog()


class RCAResponsesAgent(ResponsesAgent):
    def predict(self, request: ResponsesAgentRequest) -> ResponsesAgentResponse:
        incident = request.input[-1].content if isinstance(request.input[-1].content, str) else str(request.input[-1].content)
        budget = TokenBudget(load_models_config()["budgets"]["rca_max_tokens"])
        tools = LumenTools(WarehouseBackend(os.environ["LUMEN_WAREHOUSE_ID"]), os.environ.get("LUMEN_CATALOG", "lumen_dev"))
        from langgraph.checkpoint.memory import MemorySaver
        graph = build_graph(RCANodes(tools, budget), checkpointer=MemorySaver())
        state, _ = run_investigation(graph, f"INC-{uuid.uuid4().hex[:8]}", incident)
        hyps = state.get("hypotheses", [])
        text = "Investigation paused for human approval.\n\nHypotheses:\n" + "\n".join(
            f"* {h['root_cause_id']} ({h['confidence']:.2f}): {h['statement']}" for h in hyps)
        cost = budget.cost_usd()
        return ResponsesAgentResponse(output=[self.create_text_output_item(text=text, id=str(uuid.uuid4()))],
                                      custom_outputs={"tokens": budget.used, "cost_usd": cost if cost is not None else "unknown"})


mlflow.models.set_model(RCAResponsesAgent())
