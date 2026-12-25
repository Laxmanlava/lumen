"""Consolidated Regulatory Refresh (CRR): combine ERA + ORBIT + KAR + LINKS, then run critical validations.

NOTE (synthetic ground truth RC-2): `combine` uses the ORBIT fallback tier only when the KAR row is
MISSING (left-join miss), not when KAR exists with a NULL tier. `combine_fixed` uses coalesce.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CRITICAL_VALIDATIONS = {
    "CV-01": ("one in-scope period per dataset year", "in_scope_rows = 1"),
    "CV-02": ("client linkage confidence >= 0.80", "match_confidence >= 0.80"),
    "CV-04": ("no duplicate entity per dataset year", "entity_year_rows = 1"),
    "CV-05": ("fiscal year end within dataset year", "year(fiscal_year_end) = dataset_year"),
    "CV-07": ("regulated issuer requires reporting tier", "NOT (regulated_issuer_flag = 'Y' AND reporting_tier IS NULL)"),
    "CV-08": ("EXEMPT tier only for non-regulated", "NOT (reporting_tier = 'EXEMPT' AND regulated_issuer_flag = 'Y')"),
    "CV-09": ("billing category present", "billing_category IS NOT NULL"),
}


def _inputs(spark, cfg):
    s = lambda t: spark.table(cfg.fq("silver", t))  # noqa: E731
    eng = s("engagement").where("NOT _is_deleted")
    sps = s("scope_period_selection").where("in_scope")
    kar = s("key_attribute_current").select("entity_id", F.col("reporting_tier").alias("kar_tier"),
                                           F.col("regulated_issuer_flag").alias("kar_reg"), F.lit(True).alias("_kar_row"))
    bill = s("billing_attribute")
    link = s("entity_linkage").select("entity_id", "match_confidence")
    client = s("dim_client").where("is_current").select("client_id", "regulated_issuer_flag")
    return eng, sps, kar, bill, link, client


def combine(spark: SparkSession, cfg) -> DataFrame:
    eng, sps, kar, bill, link, client = _inputs(spark, cfg)
    base = sps.join(eng, "engagement_id").join(kar, "entity_id", "left").join(bill, "engagement_id", "left") \
              .join(link, "entity_id", "left").join(client, "client_id", "left")
    return base.withColumn(
        "reporting_tier",
        # BUG RC-2: only falls back when the KAR row is missing entirely
        F.when(F.col("_kar_row").isNull(), F.col("fallback_reporting_tier")).otherwise(F.col("kar_tier")))


def combine_fixed(spark: SparkSession, cfg) -> DataFrame:
    eng, sps, kar, bill, link, client = _inputs(spark, cfg)
    base = sps.join(eng, "engagement_id").join(kar, "entity_id", "left").join(bill, "engagement_id", "left") \
              .join(link, "entity_id", "left").join(client, "client_id", "left")
    return base.withColumn("reporting_tier", F.coalesce("kar_tier", "fallback_reporting_tier"))


def run_crr(spark: SparkSession, cfg, run_id: str, fixed: bool = False) -> dict:
    df = (combine_fixed if fixed else combine)(spark, cfg)
    df = df.withColumn("in_scope_rows", F.count("*").over(Window.partitionBy("engagement_id", "dataset_year"))) \
           .withColumn("entity_year_rows", F.size(F.collect_set("engagement_id").over(Window.partitionBy("entity_id", "dataset_year", "service_line"))))
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(cfg.fq("gold", "crr_submission"))
    df = spark.table(cfg.fq("gold", "crr_submission"))
    rows, failures = [], {}
    total = df.count()
    for cv, (desc, expr) in CRITICAL_VALIDATIONS.items():
        n = df.where(f"NOT ({expr})").count()
        failures[cv] = n
        rows.append((run_id, cv, desc, expr, total, n, n == 0))
    spark.createDataFrame(rows, "run_id string, cv_id string, description string, rule_expr string, total long, failed long, passed boolean") \
         .withColumn("evaluated_at", F.current_timestamp()) \
         .write.mode("append").saveAsTable(cfg.fq("gold", "crr_validation_results"))
    return failures
