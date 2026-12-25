# Databricks notebook source
# MAGIC %md
# MAGIC # 07 Governance
# MAGIC Applies masks, row filters, tags, grants and agent tool functions. Shows lineage and audit.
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

from pathlib import Path
for f in ["policies.sql", "tool_functions.sql"]:
    for stmt in [s.strip() for s in Path(f"../src/lumen/governance/{f}").read_text().replace("${catalog}", cfg.catalog).split(";") if s.strip()]:
        if stmt.startswith("--") and "\n" not in stmt:
            continue
        try:
            spark.sql(stmt)
        except Exception as e:  # groups may not exist in a sandbox
            print("WARN", stmt.splitlines()[-1][:90], "->", str(e)[:100])
