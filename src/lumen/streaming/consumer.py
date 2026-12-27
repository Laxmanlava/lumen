"""Kafka → Bronze Structured Streaming with dead-letter handling and exactly-once sink semantics."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lumen.streaming.kafka_options import kafka_read_options

CDC_SCHEMA = """op string, ts_ms long, lsn long, _key string,
  before struct<engagement_id:string,status:string,partner_id:string,budget_fee:double>,
  after  struct<engagement_id:string,status:string,partner_id:string,budget_fee:double>,
  source struct<db:string,table:string>"""


def read_stream(spark: SparkSession, cfg, topic: str, dbutils=None) -> DataFrame:
    if cfg.kafka.get("mode", "simulate") == "simulate":
        path = f"{cfg.landing_path}/kafka_sim/{topic}"
        return (spark.readStream.format("cloudFiles")
                .option("cloudFiles.format", "json")
                .option("cloudFiles.schemaLocation", f"{cfg.landing_path}/_schemas/{topic}")
                .option("cloudFiles.maxFilesPerTrigger", 100)
                .schema("key string, value string")
                .load(path)
                .select("key", "value",
                        F.lit(topic).alias("topic"), F.lit(0).alias("partition"),
                        F.xxhash64("_metadata.file_path", "value").alias("offset"),
                        F.current_timestamp().alias("timestamp"),
                        F.col("_metadata.file_path").alias("_src")))
    return (spark.readStream.format("kafka").options(**kafka_read_options(cfg, topic, dbutils)).load()
            .select(F.col("key").cast("string"), F.col("value").cast("string"), "topic", "partition", "offset",
                    "timestamp", F.format_string("kafka:%s/%d/%d", "topic", "partition", "offset").alias("_src")))


def parse_with_dlq(raw: DataFrame, schema: str) -> tuple[DataFrame, DataFrame]:
    parsed = raw.withColumn("payload", F.from_json("value", schema, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt"}))
    good = parsed.where(F.col("payload").isNotNull() & F.col("payload.op").isNotNull())
    bad = parsed.where(F.col("payload").isNull() | F.col("payload.op").isNull())
    return good, bad


def start_cdc_to_bronze(spark, cfg, batch_id: str, trigger: str = "availableNow", dbutils=None):
    topic = cfg.kafka["topics"]["cdc_era"]
    target = cfg.fq("bronze", "era_engagement_cdc")
    dlq = cfg.fq("bronze", "kafka_dead_letter")
    ckpt = f"{cfg.landing_path}/_checkpoints/bronze_era_engagement_cdc"

    def write_batch(batch_df: DataFrame, epoch_id: int):
        good, bad = parse_with_dlq(batch_df, CDC_SCHEMA)
        (good.select("payload.*", "topic", "partition", "offset", F.col("timestamp").alias("_kafka_ts"),
                     F.current_timestamp().alias("_ingest_ts"), F.lit("ERA_CDC").alias("_source_system"),
                     F.lit(batch_id).alias("_batch_id"), F.sha2("value", 256).alias("_record_hash"),
                     F.col("_src").alias("_source_file"), F.current_timestamp().alias("_loaded_at"))
             # txnAppId/txnVersion make the foreachBatch write idempotent when an epoch is replayed
             .write.format("delta").mode("append")
             .option("txnAppId", "bronze_era_engagement_cdc").option("txnVersion", epoch_id)
             .saveAsTable(target))
        if not bad.isEmpty():
            (bad.select("topic", "partition", "offset", "value", F.current_timestamp().alias("_dlq_ts"))
                .write.mode("append").option("txnAppId", "dlq_era_cdc").option("txnVersion", epoch_id).saveAsTable(dlq))

    w = read_stream(spark, cfg, topic, dbutils).writeStream.foreachBatch(write_batch).option("checkpointLocation", ckpt)
    w = w.trigger(availableNow=True) if trigger == "availableNow" else w.trigger(processingTime=trigger)
    return w.queryName("bronze_era_engagement_cdc").start()
