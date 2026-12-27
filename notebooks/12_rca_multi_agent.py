# Databricks notebook source

# MAGIC %pip install -r ../requirements.txt

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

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
dbutils.widgets.text("haiku_endpoint", "databricks-gpt-oss-20b")
dbutils.widgets.text("sonnet_endpoint", "databricks-gpt-oss-120b")
os.environ["LUMEN_HAIKU_ENDPOINT"] = dbutils.widgets.get("haiku_endpoint")
os.environ["LUMEN_SONNET_ENDPOINT"] = dbutils.widgets.get("sonnet_endpoint")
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
from lumen.agents.rca.graph import build_graph, run_investigation
from lumen.agents.rca import approval_store
mlflow.langchain.autolog()
mlflow.set_experiment(f"/Users/{spark.sql('select current_user()').first()[0]}/lumen_rca")

def write_proposal(row):
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F
    table = cfg.fq("ai", "fix_proposals")
    source = spark.createDataFrame([row]).withColumn("proposed_at", F.current_timestamp()) \
        .withColumn("reviewed_at", F.current_timestamp())
    DeltaTable.forName(spark, table).alias("target").merge(source.alias("source"), "target.proposal_id = source.proposal_id") \
        .whenNotMatchedInsertAll().execute()

budget = TokenBudget(120_000)
dbutils.widgets.text("incident_id", "INC-CV07-DEMO")
dbutils.widgets.text("decision", "")
dbutils.widgets.text("decision_comment", "")
incident_id = dbutils.widgets.get("incident_id").strip()
decision_text = dbutils.widgets.get("decision").strip().lower()
comment = dbutils.widgets.get("decision_comment").strip()
approval_store.ensure_table(spark, cfg)
nodes = RCANodes(LumenTools(SparkBackend(spark), cfg.catalog), budget, write_proposal)
pending = approval_store.load_run(spark, cfg, incident_id)

if decision_text:
    if pending is None:
        raise ValueError(f"No persisted RCA run is waiting for a decision: {incident_id}")
    if decision_text not in {"approve", "reject"}:
        raise ValueError("decision must be approve or reject; blank keeps the RCA run paused")
    identity = spark.sql("SELECT current_user() AS reviewer, is_account_group_member('lumen-stewards') AS is_steward").first()
    if not identity["is_steward"]:
        raise PermissionError("Only a member of lumen-stewards can decide this RCA run")
    reviewer = identity["reviewer"]
    status = approval_store.record_decision(spark, cfg, incident_id, decision_text, reviewer, comment)
    if status == "DECIDED_APPROVE":
        nodes.apply_approval(pending["state"], {"decision": "approve", "reviewer": reviewer, "comment": comment})
        approval_store.mark_complete(spark, cfg, incident_id, "APPROVED")
    elif status == "DECIDED_REJECT":
        nodes.apply_approval(pending["state"], {"decision": "reject", "reviewer": reviewer, "comment": comment})
        approval_store.mark_complete(spark, cfg, incident_id, "REJECTED")
    print(f"RCA run {incident_id}: {decision_text} recorded by {reviewer}.")
elif pending is not None:
    print(f"RCA run {incident_id} remains paused with status {pending['status']}; supply an explicit decision to continue.")
else:
    cv = spark.sql(f"SELECT failed FROM {cfg.fq('gold','crr_validation_results')} WHERE cv_id='CV-07' ORDER BY evaluated_at DESC LIMIT 1").first()[0]
    incident = f"CRR critical validation CV-07 failed: {cv} regulated issuers have a NULL reporting_tier in the latest refresh."
    graph = build_graph(nodes, checkpointer=MemorySaver())
    with mlflow.start_run(run_name="rca_cv07"):
        state, _ = run_investigation(graph, incident_id, incident)
    approval_store.save_pending(spark, cfg, incident_id, state)
    print(f"RCA run {incident_id} is paused. Its approval state is persisted; no proposals were written.")
    for h in state.get("hypotheses", []):
        print(f"{h['root_cause_id']} [{h['layer']}] {h['confidence']:.2f} {h['statement']}")

# COMMAND ----------

# MAGIC %md Human-in-the-loop: rerun with `decision` set to `approve` or `reject`. The executing Databricks identity is recorded. `ai.fix_proposals` is written only after approval.

# COMMAND ----------
