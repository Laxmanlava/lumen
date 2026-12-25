"""Synthetic event producer.

* mode=kafka|eventhubs : publishes JSON to Kafka with confluent-kafka (idempotent producer, keyed by entity)
* mode=simulate        : writes the same JSON envelopes as files to the landing volume. The consumer then
                         reads them with Auto Loader, so the whole pipeline runs without a broker.
"""
from __future__ import annotations

import json

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def to_kafka_records(df: DataFrame, key_col: str) -> DataFrame:
    return df.select(F.col(key_col).cast("string").alias("key"),
                     F.to_json(F.struct(*[c for c in df.columns])).alias("value"))


def publish(df: DataFrame, cfg, topic: str, key_col: str, dbutils=None) -> int:
    mode = cfg.kafka.get("mode", "simulate")
    records = to_kafka_records(df, key_col)
    if mode == "simulate":
        path = f"{cfg.landing_path}/kafka_sim/{topic}"
        records.select("key", "value").write.mode("append").json(path)
        return records.count()
    # Spark batch write to Kafka (no Python loop, scales with the cluster)
    from lumen.streaming.kafka_options import kafka_read_options
    opts = {k: v for k, v in kafka_read_options(cfg, topic, dbutils).items() if k.startswith("kafka.")}
    opts.update({"topic": topic, "kafka.enable.idempotence": "true", "kafka.acks": "all"})
    records.write.format("kafka").options(**opts).save()
    return records.count()


def publish_small_python(rows: list[dict], cfg, topic: str, key: str, secrets: dict) -> None:
    """Driver-side producer for demos (for example, emit one CDC update live during a presentation)."""
    from confluent_kafka import Producer  # optional dependency
    p = Producer({
        "bootstrap.servers": cfg.kafka["bootstrap_servers"],
        "security.protocol": cfg.kafka.get("security_protocol", "SASL_SSL"),
        "sasl.mechanisms": cfg.kafka.get("sasl_mechanism", "PLAIN"),
        "sasl.username": secrets["username"], "sasl.password": secrets["password"],
        "enable.idempotence": True, "acks": "all", "linger.ms": 20, "compression.type": "zstd",
    })
    for r in rows:
        p.produce(topic, key=str(r[key]), value=json.dumps(r, default=str))
    p.flush(30)
