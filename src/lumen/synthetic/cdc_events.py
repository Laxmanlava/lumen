"""Debezium-style CDC event simulator for ERA engagement + client tables.

Produces create/update/delete envelopes with monotonically increasing LSNs, plus about 0.5% late,
out-of-order replays (noise RC-4) and exact duplicates (at-least-once delivery).
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lumen.common.hashing import spark_unit_float as U

STATUS_FLOW = ["PROPOSED", "PLANNING", "FIELDWORK", "REVIEW", "ISSUED"]


def engagement_cdc_events(engagements: DataFrame, seed: int, start_lsn: int = 1_000_000) -> DataFrame:
    cur = engagements.where("fiscal_year = 2026").select("engagement_id", "status", "partner_id", "budget_fee")
    # each engagement gets 0-3 status transitions
    n = (U(seed, F.col("engagement_id"), F.lit("ncdc")) * 4).cast("int")
    ev = cur.withColumn("step", F.explode(F.sequence(F.lit(0), n)))
    flow = F.array(*[F.lit(s) for s in STATUS_FLOW])
    after = F.struct(
        F.col("engagement_id"),
        flow[F.least(F.col("step") + 1, F.lit(len(STATUS_FLOW) - 1))].alias("status"),
        F.col("partner_id"),
        F.round(F.col("budget_fee") * (1 + F.col("step") * 0.03), 2).alias("budget_fee"),
    )
    before = F.struct(F.col("engagement_id"), flow[F.col("step")].alias("status"), F.col("partner_id"), F.col("budget_fee"))
    is_delete = (U(seed, F.col("engagement_id"), F.lit("del")) < 0.002) & (F.col("step") == n)
    ev = ev.select(
        F.when(F.col("step") == 0, "c").when(is_delete, "d").otherwise("u").alias("op"),
        F.when(F.col("step") == 0, F.lit(None)).otherwise(before).alias("before"),
        F.when(is_delete, F.lit(None)).otherwise(after).alias("after"),
        F.struct(F.lit("era").alias("db"), F.lit("engagement").alias("table")).alias("source"),
        (F.lit(start_lsn) + F.abs(F.xxhash64("engagement_id")) % 10_000_000 * 10 + F.col("step")).alias("lsn"),
        (F.lit(1765000000000) + F.col("step") * 86_400_000).alias("ts_ms"),
        F.col("engagement_id").alias("_key"),
    )
    late = ev.where((U(seed, F.col("_key"), F.lit("late")) < 0.005) & (F.col("op") == "u"))
    dupes = ev.where(U(seed, F.col("_key"), F.col("lsn"), F.lit("dup")) < 0.01)
    # late events are re-emitted at the end of the stream (out of order). Duplicates simulate redelivery.
    return ev.unionByName(late.withColumn("ts_ms", F.col("ts_ms") + 999_000_000)).unionByName(dupes)
