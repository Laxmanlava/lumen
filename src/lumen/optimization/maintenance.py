"""Table maintenance: liquid clustering, OPTIMIZE, ANALYZE, VACUUM, and property hardening."""
from __future__ import annotations

CLUSTERING = {
    "silver.time_entry": ["engagement_id", "work_date"],
    "silver.dim_client": ["client_id", "is_current"],
    "silver.key_attribute_current": ["entity_id"],
    "gold.fact_engagement_hours": ["engagement_id", "date_key"],
    "gold.crr_submission": ["dataset_year", "entity_id"],
}


def run_maintenance(spark, cfg, vacuum_hours: int = 168) -> list[dict]:
    out = []
    for name, keys in CLUSTERING.items():
        layer, t = name.split(".")
        fq = cfg.fq(layer, t)
        if not spark.catalog.tableExists(fq):
            continue
        spark.sql(f"ALTER TABLE {fq} CLUSTER BY ({', '.join(keys)})")
        spark.sql(f"ALTER TABLE {fq} SET TBLPROPERTIES ('delta.enableDeletionVectors'='true')")
        m = spark.sql(f"OPTIMIZE {fq}").select("metrics.numFilesAdded", "metrics.numFilesRemoved").first()
        spark.sql(f"ANALYZE TABLE {fq} COMPUTE STATISTICS FOR ALL COLUMNS")
        spark.sql(f"VACUUM {fq} RETAIN {vacuum_hours} HOURS")
        out.append({"table": fq, "files_added": m[0], "files_removed": m[1]})
    return out


def enable_predictive_optimization_sql(catalog: str) -> str:
    return f"ALTER CATALOG {catalog} ENABLE PREDICTIVE OPTIMIZATION"
