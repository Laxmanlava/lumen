# Optimisation Playbook

| # | Technique | Applied to | Expected effect | Code |
| --- | --- | --- | --- | --- |
| 1 | **Liquid clustering** (`CLUSTER BY`) instead of partitioning + Z-order | Silver/Gold facts on `(engagement_id, period_key)` | Data skipping without small-file problems. Keys can change later | `optimization/maintenance.py` |
| 2 | **Predictive optimisation** | Catalog level | Automatic OPTIMIZE/VACUUM/ANALYZE | `governance/uc_setup.sql` |
| 3 | **Photon** + serverless | All jobs | Vectorised execution | `resources/jobs.yml` |
| 4 | **AQE**: coalesce partitions, skew join | Large joins | Fewer tasks, skew split | `common/spark.py` |
| 5 | **Broadcast hints** for dims < 200 MB | Fact ↔ dim joins | Avoid shuffle | `gold/star.py` |
| 6 | **Salting** for hot keys | Hours by mega-client | Removes stragglers | `optimization/skew.py` |
| 7 | **Deletion vectors** | Silver SCD tables | Faster MERGE/UPDATE | table properties |
| 8 | **Change Data Feed** | Silver → Gold incremental | Process only changed rows | `gold/incremental.py` |
| 9 | **Column statistics / ANALYZE** | Gold | Better join planning | `maintenance.py` |
| 10 | **File sizing** (`delta.targetFileSize`, auto-compaction, optimised writes) | Streaming Bronze | Avoids small files | `bronze/` |
| 11 | **Streaming triggers** (`availableNow` for batch-like, `processingTime` for SLA) | Kafka ingest | Cost vs latency | `streaming/consumer.py` |
| 12 | **Merge pruning**: add partition/cluster predicates to the MERGE condition | SCD2 | Smaller scan | `silver/scd.py` |
| 13 | **Avoid UDFs**: native functions (`sha2`, `xxhash64`) | Hashing | JVM-native speed | `common/hashing.py` |
| 14 | **Disk cache** / result cache | Dashboards | Interactive latency | warehouse config |
| 15 | **Materialised aggregates / metric views** | KPIs | Consistent, fast BI | `gold/metric_views.yml` |
| 16 | **AI cost**: Haiku-first routing, prompt caching, top-k tuning, token budgets | Agents | 60-80% token cost reduction | `agents/llm.py` |

## Benchmark method

`notebooks/09_optimization_benchmarks.py` runs each query 5 times before and after a technique,
records `system.query.history` metrics (duration, bytes read, files pruned) to
`lumen_ops.benchmark_results`, and reports the median improvement. Never trust a single run.
