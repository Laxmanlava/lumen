# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Generate Synthetic Data
# MAGIC Deterministic generation at the requested scale, written to the landing volume.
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

from lumen.synthetic.generator import SyntheticAuditFirm
from lumen.bronze.batch_ingest import write_landing
gen = SyntheticAuditFirm(spark, cfg.seed, cfg.scale)
paths = {}
for name, df in gen.generate_all().items():
    paths[name] = write_landing(df, cfg, name, BATCH)
    print(f"{name:32s} -> {paths[name]}")
dbutils.jobs.taskValues.set("landing_paths", paths)

# COMMAND ----------

# MAGIC %md Ground-truth defect counts (used later to score the RCA agent)

# COMMAND ----------

from pyspark.sql import functions as F
kar = spark.read.parquet(paths["kar_key_attribute"])
chg = spark.read.parquet(paths["stewardship_change_log"])
print("RC-2 KAR NULL tier in latest load:", kar.where("regulated_issuer_flag='Y' AND reporting_tier IS NULL").count())
print("RC-1 ManualOverride NULL changes  :", chg.where("process_type='ManualOverride' AND new_value IS NULL").count())
