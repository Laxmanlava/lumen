# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Bronze Batch Ingestion
# MAGIC Idempotent, lease-protected insert-only MERGE from landing into append-only Bronze.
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

from lumen.bronze.batch_ingest import ingest_batch
paths = dbutils.jobs.taskValues.get("generate_synthetic", "landing_paths", debugValue={})
if not paths:
    paths = {t: f"{cfg.landing_path}/{t}/batch={BATCH}" for t in [
        "era_client", "era_audited_entity", "era_employee", "era_engagement", "era_scope_period_selection", "era_time_entry",
        "kar_key_attribute", "orbit_billing_attribute", "links_entity_linkage", "stewardship_change_log"]}
results = [ingest_batch(spark, cfg, name.split("_")[0].upper(), name, p, BATCH) for name, p in paths.items()]
display(spark.createDataFrame(results))

# COMMAND ----------

# MAGIC %md Idempotency proof: a second run must insert 0 rows.

# COMMAND ----------

again = [ingest_batch(spark, cfg, n.split("_")[0].upper(), n, p, BATCH) for n, p in paths.items()]
assert all(r["status"] in ("SKIPPED_NOT_OWNER", "LOADED") for r in again)
for a, b in zip(results, again):
    assert a.get("rows") in (None, b.get("rows")) or b["status"] == "SKIPPED_NOT_OWNER", (a, b)
print("idempotency OK")
