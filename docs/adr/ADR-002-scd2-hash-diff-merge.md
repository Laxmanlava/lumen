# ADR-002: SCD Type 2 via hash-diff staged-union MERGE
* **Status**: Accepted
* **Decision**: Single atomic MERGE. Staged source = changed rows (with NULL merge key, so they insert) UNION
  all incoming rows (to close the current row). Hash-diff over tracked columns with `sha2(concat_ws)`
  and explicit NULL tokens.
* **Alternatives**: Two-step UPDATE + INSERT (not atomic). Declarative AUTO CDC in Lakeflow
  Spark Declarative Pipelines (preferred for new pipelines, authored in the pipeline editor).
