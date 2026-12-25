"""Structured run logging to ops.run_log (append-only)."""
from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime, timezone

log = logging.getLogger("lumen")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


def log_event(spark, cfg, step: str, status: str, **metrics) -> None:
    row = {
        "run_id": str(uuid.uuid4()),
        "step": step,
        "status": status,
        "metrics_json": json.dumps(metrics, default=str),
        "logged_at": datetime.now(timezone.utc),
    }
    log.info("%s %s %s", step, status, metrics)
    spark.createDataFrame([row]).write.mode("append").saveAsTable(cfg.fq("ops", "run_log"))
