# Databricks notebook source
# MAGIC %md
# MAGIC # 08 Optimisation
# MAGIC Liquid clustering, OPTIMIZE, ANALYZE, VACUUM and skew diagnostics.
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

from lumen.optimization.maintenance import run_maintenance
from lumen.optimization.skew import hot_keys
display(spark.createDataFrame(run_maintenance(spark, cfg)))
display(hot_keys(spark.table(cfg.fq("silver", "time_entry")), "engagement_id"))
