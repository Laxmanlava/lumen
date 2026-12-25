"""Declarative DQ engine: evaluates conf/dq_rules.yml, writes results, and quarantines critical failures."""
from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def run_rules(spark: SparkSession, cfg, rules: list[dict], run_id: str) -> list[dict]:
    results = []
    for r in rules:
        layer, table = r["table"].split(".")
        df = spark.table(cfg.fq(layer, table))
        if "current_versions" in r["expr"]:
            df = df.groupBy("client_id").agg(F.count_if("is_current").alias("current_versions"))
        total = df.count()
        failed_df = df.where(f"NOT ({r['expr']})")
        failed = failed_df.count()
        if failed and r["severity"] == "critical":
            (failed_df.select(F.to_json(F.struct("*")).alias("record_json"))
                      .withColumn("rule_id", F.lit(r["id"])).withColumn("run_id", F.lit(run_id))
                      .withColumn("quarantined_at", F.current_timestamp())
                      .write.mode("append").saveAsTable(cfg.fq("quality", "quarantine")))
        results.append({"run_id": run_id, "rule_id": r["id"], "table_name": r["table"], "category": r["category"],
                        "severity": r["severity"], "total": total, "failed": failed,
                        "pass_rate": 1.0 if total == 0 else round(1 - failed / total, 6),
                        "evaluated_at": datetime.now(timezone.utc)})
    spark.createDataFrame(results).write.mode("append").saveAsTable(cfg.fq("quality", "dq_results"))
    return results
