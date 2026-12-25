# Databricks notebook source
# MAGIC %md
# MAGIC # 06 Gold: Star Schema + CRR
# MAGIC Builds the star schema, runs the CRR consolidation and critical validations, and publishes cv_failures for conditional RCA.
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

import uuid
from lumen.gold.star import build_dim_date, build_fact_engagement_hours, build_engagement_summary
from lumen.gold.crr import run_crr
build_dim_date(spark, cfg); build_fact_engagement_hours(spark, cfg); build_engagement_summary(spark, cfg)
failures = run_crr(spark, cfg, f"CRR-{uuid.uuid4().hex[:8]}")
print(failures)
dbutils.jobs.taskValues.set("cv_failures", failures.get("CV-07", 0))
display(spark.sql(f"SELECT * FROM {cfg.fq('gold','crr_validation_results')} ORDER BY evaluated_at DESC, cv_id LIMIT 10"))
