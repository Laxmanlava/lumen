"""Apply Debezium-style CDC from Bronze into a Silver SCD1 table with LSN ordering.

Guarantees: duplicate redeliveries are ignored, out-of-order (late) events never overwrite newer state,
deletes become soft deletes, and late events are recorded for audit.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def latest_per_key(cdc: DataFrame, key: str = "_key") -> DataFrame:
    w = Window.partitionBy(key).orderBy(F.col("lsn").desc(), F.col("ts_ms").desc())
    return cdc.dropDuplicates([key, "lsn"]).withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def apply_engagement_cdc(spark: SparkSession, cfg, since_version: int | None = None) -> dict:
    bronze = cfg.fq("bronze", "era_engagement_cdc")
    target = cfg.fq("silver", "engagement")
    late_tbl = cfg.fq("silver", "cdc_late_events")

    src = spark.read.option("readChangeFeed", "true").option("startingVersion", since_version).table(bronze) \
        if since_version is not None else spark.table(bronze)
    src = src.where("op IS NOT NULL")
    latest = latest_per_key(src)
    upd = latest.select(
        F.col("_key").alias("engagement_id"),
        F.coalesce("after.status", "before.status").alias("status"),
        F.coalesce("after.partner_id", "before.partner_id").alias("partner_id"),
        F.coalesce("after.budget_fee", "before.budget_fee").alias("budget_fee"),
        (F.col("op") == "d").alias("_is_deleted"), F.col("lsn").alias("_lsn"),
        F.timestamp_millis("ts_ms").alias("_cdc_ts"))
    upd.createOrReplaceTempView("_cdc_upd")

    # late events = arrived but older than what is already applied
    if spark.catalog.tableExists(target):
        late = src.alias("s").join(spark.table(target).alias("t"), F.col("s._key") == F.col("t.engagement_id")) \
                  .where(F.col("s.lsn") < F.col("t._lsn")).select("s._key", "s.lsn", "s.op", F.col("t._lsn").alias("applied_lsn"))
        late.write.mode("append").saveAsTable(late_tbl)

    spark.sql(f"""
      MERGE INTO {target} t USING _cdc_upd s ON t.engagement_id = s.engagement_id
      WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET
        t.status = s.status, t.partner_id = s.partner_id, t.budget_fee = s.budget_fee,
        t._is_deleted = s._is_deleted, t._lsn = s._lsn, t._cdc_ts = s._cdc_ts
      WHEN NOT MATCHED THEN INSERT (engagement_id, status, partner_id, budget_fee, _is_deleted, _lsn, _cdc_ts)
        VALUES (s.engagement_id, s.status, s.partner_id, s.budget_fee, s._is_deleted, s._lsn, s._cdc_ts)
    """)
    return {"applied_keys": upd.count()}
