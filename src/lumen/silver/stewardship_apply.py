"""Apply Stewardship Console changes to KAR silver.

NOTE (synthetic ground truth RC-1): this module intentionally contains the defect that the RCA agents
should find. A ManualOverride with new_value NULL means "clear for re-review", and the correct
behaviour is to KEEP the existing value and flag the record. The buggy code below applies NULL.
The fixed version is `apply_changes_fixed`.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def apply_changes(current: DataFrame, changes: DataFrame) -> DataFrame:
    chg = changes.where("column_name = 'reporting_tier'").select("entity_id", "new_value", "process_type")
    j = current.join(chg, "entity_id", "left")
    return j.withColumn(
        "reporting_tier",
        # BUG RC-1: ManualOverride with NULL new_value overwrites the tier with NULL
        F.when(F.col("process_type").isin("ManualOverride", "Correction"), F.col("new_value"))
         .otherwise(F.col("reporting_tier")),
    ).withColumn("steward_touched", F.col("process_type").isNotNull()).drop("new_value", "process_type")


def apply_changes_fixed(current: DataFrame, changes: DataFrame) -> DataFrame:
    chg = changes.where("column_name = 'reporting_tier'").select("entity_id", "new_value", "process_type")
    j = current.join(chg, "entity_id", "left")
    return j.withColumn(
        "reporting_tier",
        F.when(F.col("process_type").isin("ManualOverride", "Correction") & F.col("new_value").isNotNull(), F.col("new_value"))
         .otherwise(F.col("reporting_tier")),
    ).withColumn("pending_review", (F.col("process_type") == "ManualOverride") & F.col("new_value").isNull()) \
     .withColumn("steward_touched", F.col("process_type").isNotNull()).drop("new_value", "process_type")
