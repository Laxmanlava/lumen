# ADR-001: Medallion architecture with liquid clustering
* **Status**: Accepted
* **Context**: Mixed batch, streaming and CDC sources. Query patterns differ by layer.
* **Decision**: Use Landing/Bronze/Silver/Gold. Use liquid clustering in place of Hive-style
  partitioning for all tables > 1 GB.
* **Consequences**: No partition-evolution migrations. Clustering keys can be changed with
  `ALTER TABLE ... CLUSTER BY`. Predictive optimisation keeps tables compacted.
