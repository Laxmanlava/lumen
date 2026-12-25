# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Data Quality
# MAGIC Runs the declarative rule catalogue, quarantines critical failures and runs the KAR validator.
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
from lumen.common.config import load_dq_rules
from lumen.quality.engine import run_rules
from lumen.quality.kar_validator import validate, validate_fixed
run_id = f"DQ-{uuid.uuid4().hex[:8]}"
res = run_rules(spark, cfg, load_dq_rules(), run_id)
display(spark.createDataFrame(res))
counts = {r["category"]: r["failed"] for r in res if r["table_name"] == "silver.key_attribute_current"}
print("Validator reports  :", validate(counts))
print("Fixed validator    :", validate_fixed(counts))
