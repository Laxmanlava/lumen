"""Durable pending RCA decisions stored in Unity Catalog Delta."""
from __future__ import annotations

import json

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType


def _table(cfg) -> str:
    return cfg.fq("ai", "rca_run_checkpoints")


def ensure_table(spark, cfg) -> str:
    table = _table(cfg)
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {table} (
        incident_id STRING, state_json STRING, status STRING, decision STRING,
        reviewer STRING, comment STRING, created_at TIMESTAMP, reviewed_at TIMESTAMP)""")
    return table


def load_run(spark, cfg, incident_id: str) -> dict | None:
    rows = (spark.table(_table(cfg)).where(F.col("incident_id") == incident_id)
            .orderBy(F.col("created_at").desc()).limit(1).collect())
    if not rows:
        return None
    row = rows[0].asDict()
    row["state"] = json.loads(row["state_json"])
    return row


def save_pending(spark, cfg, incident_id: str, state: dict) -> None:
    table = _table(cfg)
    existing = load_run(spark, cfg, incident_id)
    if existing is not None:
        raise ValueError(f"RCA run {incident_id} already has persisted status {existing['status']}")
    schema = StructType([StructField("incident_id", StringType(), False),
                         StructField("state_json", StringType(), False)])
    row = {key: value for key, value in state.items() if key != "__interrupt__"}
    (spark.createDataFrame([(incident_id, json.dumps(row, default=str))], schema)
     .withColumn("status", F.lit("PENDING"))
     .withColumn("decision", F.lit(None).cast("string"))
     .withColumn("reviewer", F.lit(None).cast("string"))
     .withColumn("comment", F.lit(None).cast("string"))
     .withColumn("created_at", F.current_timestamp())
     .withColumn("reviewed_at", F.lit(None).cast("timestamp"))
     .write.mode("append").saveAsTable(table))


def record_decision(spark, cfg, incident_id: str, decision: str, reviewer: str, comment: str = "") -> str:
    from delta.tables import DeltaTable

    decision = decision.strip().lower()
    reviewer = reviewer.strip()
    if decision not in {"approve", "reject"} or not reviewer:
        raise ValueError("A reviewer identity and explicit approve/reject decision are required")
    table = _table(cfg)
    target_status = "DECIDED_APPROVE" if decision == "approve" else "DECIDED_REJECT"
    (DeltaTable.forName(spark, table).update(
        condition=(F.col("incident_id") == incident_id) & (F.col("status") == "PENDING"),
        set={"status": F.lit(target_status), "decision": F.lit(decision), "reviewer": F.lit(reviewer),
             "comment": F.lit(comment), "reviewed_at": F.current_timestamp()},
    ))
    run = load_run(spark, cfg, incident_id)
    if run is None or run["status"] not in {target_status, "APPROVED", "REJECTED"}:
        raise ValueError(f"No pending approval is available for {incident_id}")
    if run.get("decision") != decision or run.get("reviewer") != reviewer:
        raise ValueError(f"RCA run {incident_id} already has a different recorded decision")
    return run["status"]


def mark_complete(spark, cfg, incident_id: str, status: str) -> None:
    from delta.tables import DeltaTable

    if status not in {"APPROVED", "REJECTED"}:
        raise ValueError("Final approval status must be APPROVED or REJECTED")
    DeltaTable.forName(spark, _table(cfg)).update(
        condition=(F.col("incident_id") == incident_id) & (F.col("status") == f"DECIDED_{status}"),
        set={"status": F.lit(status)},
    )
