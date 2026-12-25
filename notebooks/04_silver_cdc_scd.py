# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Silver: CDC apply + SCD1/SCD2
# MAGIC Conforms all sources, applies CDC with LSN ordering, maintains SCD2 dimensions.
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

from lumen.silver.transform import build_silver
from lumen.silver.cdc_apply import apply_engagement_cdc
from lumen.silver.scd import scd2_integrity
display(spark.createDataFrame([{"table": k, **v} for k, v in build_silver(spark, cfg).items()]))
print(apply_engagement_cdc(spark, cfg))

# COMMAND ----------

# MAGIC %md SCD2 demo: change the segment for 50 clients and re-apply. Expect 50 closed and 50 new versions.

# COMMAND ----------

from pyspark.sql import functions as F
from lumen.silver.scd import scd2_merge
cur = spark.table(cfg.fq("silver", "dim_client")).where("is_current").drop("sk", "_hash_diff", "valid_from", "valid_to", "is_current", "_version")
changed = cur.orderBy("client_id").limit(50).withColumn("segment", F.lit("Global Strategic"))
print(scd2_merge(spark, changed, cfg.fq("silver", "dim_client"), ["client_id"], ["segment", "industry", "risk_rating", "regulated_issuer_flag"]))
assert scd2_integrity(spark, cfg.fq("silver", "dim_client"), ["client_id"]).count() == 0
display(spark.sql(f"SELECT client_id, segment, valid_from, valid_to, is_current, _version FROM {cfg.fq('silver','dim_client')} WHERE _version > 1 ORDER BY client_id, _version LIMIT 20"))
