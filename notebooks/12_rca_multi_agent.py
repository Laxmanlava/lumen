# Databricks notebook source
# MAGIC %md
# MAGIC # 12 Multi-agent RCA
# MAGIC LangGraph supervisor + specialists over MCP-equivalent tools, a critic, fix proposals and a human-approval interrupt. Fully MLflow-traced.
# MAGIC
# MAGIC _Synthetic data only (Halcyon Assurance Partners is fictional)._

# COMMAND ----------

import os, sys
sys.path.insert(0, os.path.abspath("../src"))
dbutils.widgets.text("catalog", "lumen_dev")
dbutils.widgets.text("scale", "1")
dbutils.widgets.text("batch_id", "B001")
from lumen.common.config import load_config
from lumen.common.spark import apply_recommended_conf
cfg = load_config({"catalog": dbutils.widgets.get("catalog"), "scale": dbutils.widgets.get("scale")})
BATCH = dbutils.widgets.get("batch_id")
apply_recommended_conf(spark)

# COMMAND ----------

import mlflow
from langgraph.checkpoint.memory import MemorySaver
from lumen.agents.tools import LumenTools, SparkBackend
from lumen.agents.llm import TokenBudget
from lumen.agents.rca.nodes import RCANodes
from lumen.agents.rca.graph import build_graph, run_investigation, resume_investigation
mlflow.langchain.autolog()
mlflow.set_experiment(f"/Users/{spark.sql('select current_user()').first()[0]}/lumen_rca")

def write_proposal(row):
    from pyspark.sql import functions as F
    spark.createDataFrame([row]).withColumn("proposed_at", F.current_timestamp()) \
         .write.mode("append").option("mergeSchema", "true").saveAsTable(cfg.fq("ai", "fix_proposals"))

budget = TokenBudget(120_000)
graph = build_graph(RCANodes(LumenTools(SparkBackend(spark), cfg.catalog), budget, write_proposal), checkpointer=MemorySaver())
cv = spark.sql(f"SELECT failed FROM {cfg.fq('gold','crr_validation_results')} WHERE cv_id='CV-07' ORDER BY evaluated_at DESC LIMIT 1").first()[0]
incident = f"CRR critical validation CV-07 failed: {cv} regulated issuers have a NULL reporting_tier in the latest refresh."
with mlflow.start_run(run_name="rca_cv07"):
    state, run_cfg = run_investigation(graph, "INC-CV07-DEMO", incident)
print("Paused for approval:", state.get("__interrupt__"))
for h in state.get("hypotheses", []):
    print(f"{h['root_cause_id']} [{h['layer']}] {h['confidence']:.2f} {h['statement']}")

# COMMAND ----------

# MAGIC %md Human-in-the-loop: the steward approves (or rejects) the proposals. Only ai.fix_proposals is written.

# COMMAND ----------

final = resume_investigation(graph, run_cfg, {"decision": "approve", "reviewer": "STEWARD-007"})
print(final["report"])
