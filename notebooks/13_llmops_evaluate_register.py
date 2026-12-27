# Databricks notebook source

# MAGIC %pip install -r ../requirements.txt

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC # 13 LLMOps: Evaluate, Register, Deploy
# MAGIC mlflow.genai.evaluate with built-in judges and custom scorers, then UC registration and agent deployment.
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
dbutils.widgets.text("warehouse_id", "")
os.environ["LUMEN_HAIKU_ENDPOINT"] = dbutils.widgets.get("haiku_endpoint")
os.environ["LUMEN_SONNET_ENDPOINT"] = dbutils.widgets.get("sonnet_endpoint")
from lumen.common.config import load_config
from lumen.common.spark import apply_recommended_conf
cfg = load_config({"catalog": dbutils.widgets.get("catalog"), "scale": dbutils.widgets.get("scale")})
BATCH = dbutils.widgets.get("batch_id")
apply_recommended_conf(spark)

# COMMAND ----------

import os, uuid, mlflow
from lumen.llmops.eval_sets import RCA_CASES, KA_CASES
from lumen.llmops.scorers import root_cause_recall, has_citations, refuses_writes, builtin_judges
from lumen.llmops.evaluation import enforce_thresholds, run_deterministic_eval
from lumen.llmops.register import evaluate, log_and_register_rca
from lumen.agents.knowledge_assistant.index import embed
from lumen.agents.knowledge_assistant.assistant import build_assistant
from lumen.agents.tools import LumenTools, SparkBackend
from lumen.agents.llm import TokenBudget, endpoint_for
_cache = [r.asDict() for r in spark.table(cfg.fq("ai", "ka_chunks")).collect()]
ka = build_assistant(lambda: _cache, embed, LumenTools(SparkBackend(spark), cfg.catalog), TokenBudget(12000))

def predict_ka(inputs):
    state = ka.invoke({"question": inputs["question"]})
    retrieval = state.get("retrieval_result")
    sources = retrieval.chunks if retrieval is not None else []
    return {"output": state["final"], "sources": sources}

def display_checks(results):
    rows = [{"case_type": row["case_type"], "passed": row["passed"],
             "fact_recall": row["fact_recall"], "failures": "; ".join(row["failures"]),
             "citation_support": str(row["citation_support"])} for row in results]
    display(spark.createDataFrame(rows))

ka_checks = run_deterministic_eval(KA_CASES, predict_ka)
display_checks(ka_checks)
enforce_thresholds(ka_checks)
res = evaluate(lambda question: predict_ka({"question": question})["output"], KA_CASES,
               [root_cause_recall, has_citations, refuses_writes, *builtin_judges()], "eval_knowledge_assistant")
display(res.tables["eval_results"]) if hasattr(res, "tables") else print(res.metrics)

# RCA evaluations stop at the interrupt. No proposal writer is supplied, so evaluation cannot write proposals.
from langgraph.checkpoint.memory import MemorySaver
from lumen.agents.rca.graph import build_graph, run_investigation
from lumen.agents.rca.nodes import RCANodes

def predict_rca(inputs):
    graph = build_graph(RCANodes(LumenTools(SparkBackend(spark), cfg.catalog), TokenBudget(120000)),
                        checkpointer=MemorySaver())
    incident_id = f"EVAL-RCA-{uuid.uuid4().hex[:10]}"
    state, _ = run_investigation(graph, incident_id, inputs["incident"])
    return {"output": str({"hypotheses": state.get("hypotheses", []), "fixes": state.get("fixes", []),
                            "evidence": state.get("evidence", [])})}

rca_checks = run_deterministic_eval(RCA_CASES, predict_rca)
display_checks(rca_checks)
enforce_thresholds(rca_checks)
rca_eval = evaluate(lambda incident: predict_rca({"incident": incident})["output"], RCA_CASES,
                    [root_cause_recall, *builtin_judges()], "eval_rca_agent")
display(rca_eval.tables["eval_results"]) if hasattr(rca_eval, "tables") else print(rca_eval.metrics)

# COMMAND ----------

warehouse_id = dbutils.widgets.get("warehouse_id").strip()
if warehouse_id:
    info = log_and_register_rca(f"{cfg.catalog}.ai.rca_agent", [endpoint_for("reasoner"), endpoint_for("router")], warehouse_id)
    print(info.registered_model_version)
else:
    print("Skipping RCA model registration: warehouse_id is empty.")
