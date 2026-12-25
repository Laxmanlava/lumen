"""Bronze → Silver conformance for all synthetic sources."""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from lumen.silver.scd import scd1_merge, scd2_merge
from lumen.silver.stewardship_apply import apply_changes


def latest_batch(df):
    return df.where(F.col("_batch_id") == df.agg(F.max("_batch_id")).first()[0])


def build_silver(spark: SparkSession, cfg) -> dict:
    b = lambda t: spark.table(cfg.fq("bronze", t))  # noqa: E731
    s = lambda t: cfg.fq("silver", t)              # noqa: E731
    out = {}

    clients = latest_batch(b("era_client")).dropDuplicates(["client_id"]).select(
        "client_id", F.trim("client_name").alias("client_name"), "segment", "industry",
        F.upper("regulated_issuer_flag").alias("regulated_issuer_flag"), "risk_rating", "client_since")
    out["dim_client"] = scd2_merge(spark, clients, s("dim_client"), ["client_id"],
                                   ["segment", "industry", "risk_rating", "regulated_issuer_flag"])

    emps = latest_batch(b("era_employee")).dropDuplicates(["employee_id"]).drop(*[c for c in b("era_employee").columns if c.startswith("_")])
    out["dim_employee"] = scd2_merge(spark, emps, s("dim_employee"), ["employee_id"], ["rank", "office_id", "service_line", "is_active"])

    ents = latest_batch(b("era_audited_entity")).dropDuplicates(["entity_id"]).drop(*[c for c in b("era_audited_entity").columns if c.startswith("_")])
    out["dim_audited_entity"] = scd2_merge(spark, ents, s("dim_audited_entity"), ["entity_id"], ["jurisdiction", "listing_status"])

    eng = latest_batch(b("era_engagement")).drop(*[c for c in b("era_engagement").columns if c.startswith("_")])
    scd1_merge(spark, eng.withColumn("_is_deleted", F.lit(False)).withColumn("_lsn", F.lit(0).cast("long"))
                        .withColumn("_cdc_ts", F.current_timestamp()), s("engagement"), ["engagement_id"])

    te = latest_batch(b("era_time_entry")).dropDuplicates(["time_entry_id"]).drop(*[c for c in b("era_time_entry").columns if c.startswith("_")])
    te.write.mode("overwrite").option("overwriteSchema", "true").clusterBy("engagement_id", "work_date").saveAsTable(s("time_entry"))

    sps = latest_batch(b("era_scope_period_selection")).drop(*[c for c in b("era_scope_period_selection").columns if c.startswith("_")])
    sps.write.mode("overwrite").saveAsTable(s("scope_period_selection"))

    # KAR: keep the full append-only history, plus a "current" view = latest load per entity, with stewardship applied
    kar = b("kar_key_attribute").drop(*[c for c in b("kar_key_attribute").columns if c.startswith("_")])
    kar.write.mode("overwrite").saveAsTable(s("key_attribute_history"))
    w = Window.partitionBy("entity_id").orderBy(F.col("load_date").desc())
    kar_cur = kar.withColumn("_rn", F.row_number().over(w)).withColumn("dup_count", F.count("*").over(Window.partitionBy("entity_id", "load_date"))) \
                 .where("_rn = 1").drop("_rn")
    chg = latest_batch(b("stewardship_change_log"))
    chg.drop(*[c for c in chg.columns if c.startswith("_")]).write.mode("overwrite").saveAsTable(s("stewardship_change_log"))
    apply_changes(kar_cur, chg).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(s("key_attribute_current"))

    for t in ["orbit_billing_attribute", "links_entity_linkage"]:
        df = latest_batch(b(t))
        df.drop(*[c for c in df.columns if c.startswith("_")]).write.mode("overwrite").saveAsTable(s(t.split("_", 1)[1]))
    return out
