"""Kafka / Azure Event Hubs (Kafka endpoint) connection options. Credentials come only from secret scopes."""
from __future__ import annotations


def kafka_read_options(cfg, topic: str, dbutils=None) -> dict:
    k = cfg.kafka
    opts = {
        "kafka.bootstrap.servers": k["bootstrap_servers"],
        "subscribe": topic,
        "startingOffsets": "earliest",
        "failOnDataLoss": "false",
        "maxOffsetsPerTrigger": "200000",      # back-pressure: bound each micro-batch
        "minPartitions": "16",                   # parallelism above the topic partition count
        "includeHeaders": "true",
    }
    if k.get("mode") in ("kafka", "eventhubs") and dbutils is not None:
        scope = k["secret_scope"]
        if k["mode"] == "eventhubs":
            conn = dbutils.secrets.get(scope, "eventhubs-connection-string")
            jaas = ('kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
                    f'username="$ConnectionString" password="{conn}";')
        else:
            user = dbutils.secrets.get(scope, "sasl-username")
            pwd = dbutils.secrets.get(scope, "sasl-password")
            jaas = ('kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
                    f'username="{user}" password="{pwd}";')
        opts.update({
            "kafka.security.protocol": k.get("security_protocol", "SASL_SSL"),
            "kafka.sasl.mechanism": k.get("sasl_mechanism", "PLAIN"),
            "kafka.sasl.jaas.config": jaas,
        })
    return opts
