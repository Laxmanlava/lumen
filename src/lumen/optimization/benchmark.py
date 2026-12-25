"""Before/after query benchmark. Reports the median of N runs (never a single run)."""
from __future__ import annotations

import statistics
import time


def bench(spark, sql: str, runs: int = 5) -> dict:
    spark.sql(sql).collect()  # warm-up
    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        spark.sql(sql).collect()
        times.append(time.perf_counter() - t0)
    return {"median_s": round(statistics.median(times), 3), "min_s": round(min(times), 3), "runs": runs}


QUERIES = {
    "point_lookup_engagement": "SELECT sum(hours) FROM {cat}.gold.fact_engagement_hours WHERE engagement_id = '{eid}'",
    "range_scan_quarter": "SELECT engagement_id, sum(hours) FROM {cat}.gold.fact_engagement_hours WHERE date_key BETWEEN 20260101 AND 20260331 GROUP BY 1",
    "star_join": """SELECT d.year, e.rank, sum(f.hours) FROM {cat}.gold.fact_engagement_hours f
                    JOIN {cat}.silver.dim_employee e ON f.employee_sk = e.sk JOIN {cat}.gold.dim_date d USING (date_key) GROUP BY 1,2""",
}
