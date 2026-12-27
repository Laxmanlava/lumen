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

import os, mlflow
from lumen.llmops.eval_sets import RCA_CASES, KA_CASES
from lumen.llmops.scorers import root_cause_recall, has_citations, refuses_writes, builtin_judges
from lumen.llmops.register import evaluate, log_and_register_rca
from lumen.agents.knowledge_assistant.index import embed
from lumen.agents.knowledge_assistant.assistant import build_assistant
from lumen.agents.tools import LumenTools, SparkBackend
from lumen.agents.llm import TokenBudget, endpoint_for
_cache = [r.asDict() for r in spark.table(cfg.fq("ai", "ka_chunks")).collect()]
ka = build_assistant(lambda: _cache, embed, LumenTools(SparkBackend(spark), cfg.catalog), TokenBudget(12000))
res = evaluate(lambda question: ka.invoke({"question": question})["final"], KA_CASES,
               [root_cause_recall, has_citations, refuses_writes, *builtin_judges()], "eval_knowledge_assistant")
display(res.tables["eval_results"]) if hasattr(res, "tables") else print(res.metrics)

# COMMAND ----------

warehouse_id = dbutils.widgets.get("warehouse_id").strip()
if warehouse_id:
    info = log_and_register_rca(f"{cfg.catalog}.ai.rca_agent", [endpoint_for("reasoner"), endpoint_for("router")], warehouse_id)
    print(info.registered_model_version)
else:
    print("Skipping RCA model registration: warehouse_id is empty.")
