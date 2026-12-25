# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Kafka Streaming + CDC Ingestion
# MAGIC Publishes Debezium-style CDC to Kafka (or simulation), then streams it into Bronze with a DLQ and idempotent foreachBatch.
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

dbutils.widgets.dropdown("mode", "availableNow", ["availableNow", "continuous"])
from lumen.synthetic.generator import SyntheticAuditFirm
from lumen.synthetic.cdc_events import engagement_cdc_events
from lumen.streaming.producer import publish
from lumen.streaming.consumer import start_cdc_to_bronze

gen = SyntheticAuditFirm(spark, cfg.seed, cfg.scale)
events = engagement_cdc_events(gen.engagements(), cfg.seed)
n = publish(events, cfg, cfg.kafka["topics"]["cdc_era"], "_key", dbutils)
print("published", n, "CDC events in mode", cfg.kafka["mode"])

# COMMAND ----------

q = start_cdc_to_bronze(spark, cfg, BATCH, trigger="availableNow" if dbutils.widgets.get("mode") == "availableNow" else "30 seconds", dbutils=dbutils)
q.awaitTermination() if dbutils.widgets.get("mode") == "availableNow" else None
display(spark.sql(f"SELECT op, count(*) FROM {cfg.fq('bronze','era_engagement_cdc')} GROUP BY op"))
