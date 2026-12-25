"""Idempotent batch ingestion from landing (files) into append-only Bronze tables.

Pattern:
 1. Source-uniqueness guard: (_batch_id, _source_file, _source_row_num) must be unique in the source.
 2. Insert-only MERGE on that key. Re-runs and partial retries become no-ops.
 3. Batch state recorded in ops.ctl_batch_state with a lease + fencing token for concurrent runners.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from lumen.common.audit import add_audit_columns

BRONZE_PROPS = ("TBLPROPERTIES ('delta.appendOnly'='true', 'delta.enableChangeDataFeed'='true', "
                "'delta.autoOptimize.optimizeWrite'='true', 'delta.targetFileSize'='128mb')")


def write_landing(df: DataFrame, cfg, source: str, batch_id: str) -> str:
    path = f"{cfg.landing_path}/{source}/batch={batch_id}"
    df.write.mode("overwrite").parquet(path)  # landing for this batch is immutable once claimed
    return path


def claim_batch(spark, cfg, table: str, batch_id: str, owner: str, lease_minutes: int = 30) -> int | None:
    """Atomic claim through a conditional MERGE. Returns a fencing token, or None if another runner holds the lease."""
    st = cfg.fq("ops", "ctl_batch_state")
    token = int(datetime.now(timezone.utc).timestamp() * 1000)
    until = datetime.now(timezone.utc) + timedelta(minutes=lease_minutes)
    spark.sql(f"""
      MERGE INTO {st} t
      USING (SELECT '{table}' AS table_name, '{batch_id}' AS batch_id) s
      ON t.table_name = s.table_name AND t.batch_id = s.batch_id
      WHEN MATCHED AND t.status <> 'LOADED' AND (t.lease_until IS NULL OR t.lease_until < current_timestamp())
        THEN UPDATE SET status='CLAIMED', owner='{owner}', fencing_token={token}, lease_until=timestamp'{until:%Y-%m-%d %H:%M:%S}'
      WHEN NOT MATCHED THEN INSERT (table_name, batch_id, status, owner, fencing_token, lease_until)
        VALUES (s.table_name, s.batch_id, 'CLAIMED', '{owner}', {token}, timestamp'{until:%Y-%m-%d %H:%M:%S}')
    """)
    row = spark.sql(f"SELECT owner, fencing_token FROM {st} WHERE table_name='{table}' AND batch_id='{batch_id}'").first()
    return token if row and row.owner == owner and row.fencing_token == token else None


def ingest_batch(spark, cfg, source_system: str, entity: str, path: str, batch_id: str) -> dict:
    target = cfg.fq("bronze", entity)
    owner = f"runner-{uuid.uuid4().hex[:8]}"
    token = claim_batch(spark, cfg, entity, batch_id, owner)
    if token is None:
        return {"entity": entity, "batch_id": batch_id, "status": "SKIPPED_NOT_OWNER"}

    src = spark.read.parquet(path).withColumn("_src_file", F.col("_metadata.file_path"))
    src = src.withColumn("_source_row_num", F.row_number().over(Window.partitionBy("_src_file").orderBy(*[c for c in src.columns if not c.startswith("_")])))
    src = add_audit_columns(src.drop("_src_file").withColumn("_tmp_file", F.lit(path)), source_system, batch_id, F.col("_tmp_file")).drop("_tmp_file")

    dup = src.groupBy("_batch_id", "_source_file", "_source_row_num").count().where("count > 1").limit(1).count()
    if dup:
        raise ValueError(f"Source uniqueness guard failed for {entity}/{batch_id}")

    if not spark.catalog.tableExists(target):
        src.limit(0).write.saveAsTable(target)
        spark.sql(f"ALTER TABLE {target} SET {BRONZE_PROPS.replace('TBLPROPERTIES', '')}")
        spark.sql(f"ALTER TABLE {target} CLUSTER BY (_batch_id)")

    src.createOrReplaceTempView("_src_batch")
    cols = ", ".join(f"`{c}`" for c in src.columns)
    vals = ", ".join(f"s.`{c}`" for c in src.columns)
    spark.sql(f"""
      MERGE INTO {target} t USING _src_batch s
      ON t._batch_id = s._batch_id AND t._source_file = s._source_file AND t._source_row_num = s._source_row_num
      WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})
    """)
    # mark loaded only if we still hold the fencing token (protects against a lease that expired mid-load)
    st = cfg.fq("ops", "ctl_batch_state")
    spark.sql(f"""UPDATE {st} SET status='LOADED', loaded_at=current_timestamp()
                  WHERE table_name='{entity}' AND batch_id='{batch_id}' AND fencing_token={token}""")
    n = spark.table(target).where(F.col("_batch_id") == batch_id).count()
    return {"entity": entity, "batch_id": batch_id, "status": "LOADED", "rows": n}
