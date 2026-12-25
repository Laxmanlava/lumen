"""Evaluate → register in UC → deploy (agent framework), with champion/challenger aliases."""
from __future__ import annotations

from pathlib import Path

import mlflow


def evaluate(predict_fn, data, scorers, run_name: str):
    with mlflow.start_run(run_name=run_name):
        return mlflow.genai.evaluate(data=data, predict_fn=predict_fn, scorers=scorers)


def log_and_register_rca(uc_model: str, resources_endpoints: list[str], warehouse_id: str):
    from mlflow.models.resources import DatabricksServingEndpoint, DatabricksSQLWarehouse
    mlflow.set_registry_uri("databricks-uc")
    agent_file = str(Path(__file__).resolve().parents[1] / "agents/rca/agent.py")
    with mlflow.start_run(run_name="register_rca_agent"):
        info = mlflow.pyfunc.log_model(
            name="rca_agent", python_model=agent_file,
            code_paths=[str(Path(__file__).resolve().parents[1])],
            resources=[*(DatabricksServingEndpoint(endpoint_name=e) for e in resources_endpoints), DatabricksSQLWarehouse(warehouse_id=warehouse_id)],
            pip_requirements=["mlflow>=3.1", "langgraph>=0.4", "databricks-langchain", "databricks-sdk", "pydantic>=2", "pyyaml"],
            registered_model_name=uc_model)
    mlflow.MlflowClient().set_registered_model_alias(uc_model, "challenger", info.registered_model_version)
    return info


def deploy(uc_model: str, version: int):
    from databricks import agents
    return agents.deploy(uc_model, version, scale_to_zero=True, tags={"app": "lumen", "data": "synthetic"})
