# Databricks notebook source
# MAGIC %md
# MAGIC # 10 ML: Engagement Risk
# MAGIC Feature build, MLflow tracking, UC registration and champion/challenger promotion.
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

from lumen.ml.engagement_risk import build_features, train, promote_if_better
pdf = build_features(spark, cfg)
res = train(pdf, f"{cfg.catalog}.ai.engagement_risk", f"/Users/{spark.sql('select current_user()').first()[0]}/lumen_engagement_risk")
print(res, promote_if_better(f"{cfg.catalog}.ai.engagement_risk"))
