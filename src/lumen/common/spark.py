"""Spark session helpers and recommended runtime settings."""
from __future__ import annotations


def get_spark():
    try:
        from databricks.connect import DatabricksSession  # local IDE / CI
        return DatabricksSession.builder.serverless(True).getOrCreate()
    except Exception:  # noqa: BLE001 - inside Databricks runtime
        from pyspark.sql import SparkSession
        return SparkSession.builder.getOrCreate()


RECOMMENDED_CONF = {
    # Adaptive Query Execution (default on in DBR, kept explicit for documentation)
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    # Broadcast small dimensions
    "spark.sql.autoBroadcastJoinThreshold": str(200 * 1024 * 1024),
    # Delta write optimisation
    "spark.databricks.delta.optimizeWrite.enabled": "true",
    "spark.databricks.delta.autoCompact.enabled": "auto",
}


def apply_recommended_conf(spark) -> None:
    """Apply settings. On serverless most are managed, so failures are ignored."""
    for k, v in RECOMMENDED_CONF.items():
        try:
            spark.conf.set(k, v)
        except Exception:  # noqa: BLE001
            pass
