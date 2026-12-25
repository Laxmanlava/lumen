# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup Unity Catalog
# MAGIC Creates the catalog, schemas, landing volume and control tables.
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
sql = Path("../src/lumen/governance/uc_setup.sql").read_text().replace("${catalog}", cfg.catalog)
for stmt in [s.strip() for s in sql.split(";") if s.strip() and not s.strip().startswith("--")]:
    try:
        spark.sql(stmt)
    except Exception as e:  # predictive optimisation may need admin rights
        print("WARN", stmt[:80], "->", str(e)[:120])
display(spark.sql(f"SHOW SCHEMAS IN {cfg.catalog}"))
