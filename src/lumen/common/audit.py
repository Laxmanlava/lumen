"""Standard Bronze audit columns."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lumen.common.hashing import spark_hash_cols

AUDIT_COLUMNS = ["_ingest_ts", "_source_system", "_batch_id", "_record_hash", "_source_file", "_loaded_at"]


def add_audit_columns(df: DataFrame, source_system: str, batch_id: str, source_file_col=None) -> DataFrame:
    payload_cols = [c for c in df.columns if not c.startswith("_")]
    src_file = source_file_col if source_file_col is not None else F.col("_metadata.file_path")
    return (
        df.withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_system", F.lit(source_system))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_record_hash", spark_hash_cols(payload_cols))
        .withColumn("_source_file", src_file)
        .withColumn("_loaded_at", F.current_timestamp())
    )
