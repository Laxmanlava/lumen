# Databricks notebook source
# MAGIC %md
# MAGIC # 09 Optimisation Benchmarks
# MAGIC Median-of-5 before/after timings for representative queries.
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

from lumen.optimization.benchmark import bench, QUERIES
eid = spark.table(cfg.fq("gold", "fact_engagement_hours")).select("engagement_id").first()[0]
rows = [{"query": k, **bench(spark, q.format(cat=cfg.catalog, eid=eid))} for k, q in QUERIES.items()]
display(spark.createDataFrame(rows))
