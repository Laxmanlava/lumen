"""Incremental Gold refresh from Silver Change Data Feed (process only changed engagements)."""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def changed_keys_since(spark: SparkSession, table: str, key: str, last_version: int):
    return (spark.read.option("readChangeFeed", "true").option("startingVersion", last_version + 1).table(table)
            .where(F.col("_change_type").isin("insert", "update_postimage", "delete")).select(key).distinct())


def get_watermark(spark, cfg, consumer: str, source: str) -> int:
    t = cfg.fq("ops", "cdf_watermarks")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {t} (consumer STRING, source STRING, version BIGINT, updated_at TIMESTAMP)")
    r = spark.sql(f"SELECT max(version) v FROM {t} WHERE consumer='{consumer}' AND source='{source}'").first().v
    return -1 if r is None else int(r)


def set_watermark(spark, cfg, consumer: str, source: str, version: int) -> None:
    spark.sql(f"INSERT INTO {cfg.fq('ops', 'cdf_watermarks')} VALUES ('{consumer}', '{source}', {version}, current_timestamp())")
