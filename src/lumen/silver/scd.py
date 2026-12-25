"""Slowly Changing Dimension utilities (Type 1 and Type 2) built on Delta MERGE.

The SCD2 implementation uses the staged-union pattern, so close-and-insert is ONE atomic MERGE:
  staged = changed_rows (merge_key = NULL → always INSERT the new version)
           UNION ALL incoming_rows (merge_key = business key → UPDATE/close the current version)
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lumen.common.hashing import spark_hash_cols

HIGH_DATE = "9999-12-31 00:00:00"
LOW_DATE = "1900-01-01 00:00:00"


def ensure_scd2_table(spark: SparkSession, target: str, sample: DataFrame, keys: list[str]) -> None:
    if spark.catalog.tableExists(target):
        return
    cols = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in sample.schema.fields)
    spark.sql(f"""
      CREATE TABLE {target} (
        sk BIGINT GENERATED ALWAYS AS IDENTITY,
        {cols},
        _hash_diff STRING, valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN, _version INT)
      CLUSTER BY ({", ".join(keys)}, is_current)
      TBLPROPERTIES ('delta.enableChangeDataFeed'='true', 'delta.enableDeletionVectors'='true')""")


def scd2_merge(spark: SparkSession, incoming: DataFrame, target: str, keys: list[str],
               tracked: list[str], effective_col: str | None = None) -> dict:
    """Apply SCD2. `incoming` must hold at most one row per key (deduplicate upstream)."""
    eff = F.col(effective_col) if effective_col else F.current_timestamp()
    inc = incoming.withColumn("_hash_diff", spark_hash_cols(tracked)).withColumn("_eff", eff.cast("timestamp"))
    ensure_scd2_table(spark, target, incoming, keys)

    cur = spark.table(target).where("is_current").select(*keys, F.col("_hash_diff").alias("_cur_hash"), F.col("_version").alias("_cur_ver"))
    joined = inc.join(cur, keys, "left")
    changed = joined.where(F.col("_cur_hash").isNull() | (F.col("_cur_hash") != F.col("_hash_diff")))

    payload = [c for c in incoming.columns]
    insert_rows = changed.select(*[F.lit(None).cast("string").alias(f"_mk_{k}") for k in keys], *payload,
                                 "_hash_diff", "_eff", F.coalesce(F.col("_cur_ver") + 1, F.lit(1)).alias("_new_ver"))
    close_rows = changed.where(F.col("_cur_hash").isNotNull()).select(
        *[F.col(k).cast("string").alias(f"_mk_{k}") for k in keys], *payload, "_hash_diff", "_eff", F.lit(None).cast("int").alias("_new_ver"))
    staged = insert_rows.unionByName(close_rows)
    staged.createOrReplaceTempView("_scd2_staged")

    on = " AND ".join(f"t.`{k}` = s.`_mk_{k}`" for k in keys)
    cols = ", ".join(f"`{c}`" for c in payload)
    vals = ", ".join(f"s.`{c}`" for c in payload)
    # cluster-key predicate (is_current) keeps the MERGE scan small (merge pruning)
    spark.sql(f"""
      MERGE INTO {target} t USING _scd2_staged s
      ON {on} AND t.is_current = true
      WHEN MATCHED AND t._hash_diff <> s._hash_diff THEN
        UPDATE SET t.is_current = false, t.valid_to = s._eff
      WHEN NOT MATCHED AND s._new_ver IS NOT NULL THEN
        INSERT ({cols}, _hash_diff, valid_from, valid_to, is_current, _version)
        VALUES ({vals}, s._hash_diff,
                CASE WHEN s._new_ver = 1 THEN timestamp'{LOW_DATE}' ELSE s._eff END,  -- first version covers all history
                timestamp'{HIGH_DATE}', true, s._new_ver)
    """)
    m = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").select("operationMetrics").first()[0]
    return {"target": target, "inserted": int(m.get("numTargetRowsInserted", 0)), "closed": int(m.get("numTargetRowsUpdated", 0))}


def scd1_merge(spark: SparkSession, incoming: DataFrame, target: str, keys: list[str]) -> None:
    if not spark.catalog.tableExists(target):
        incoming.limit(0).write.saveAsTable(target)
        spark.sql(f"ALTER TABLE {target} CLUSTER BY ({', '.join(keys)})")
    incoming.createOrReplaceTempView("_scd1_src")
    on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
    spark.sql(f"MERGE INTO {target} t USING _scd1_src s ON {on} WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")


def scd2_integrity(spark: SparkSession, target: str, keys: list[str]) -> DataFrame:
    """Keys with != 1 current version, or overlapping validity windows. Should return 0 rows."""
    k = ", ".join(keys)
    return spark.sql(f"""
      WITH cur AS (SELECT {k}, count_if(is_current) AS current_versions FROM {target} GROUP BY {k}),
      ov AS (SELECT {k}, valid_from, valid_to,
                    lead(valid_from) OVER (PARTITION BY {k} ORDER BY valid_from) AS next_from FROM {target})
      SELECT {k}, 'current_versions' AS issue FROM cur WHERE current_versions <> 1
      UNION ALL
      SELECT {k}, 'overlap' FROM ov WHERE next_from IS NOT NULL AND next_from < valid_to""")
