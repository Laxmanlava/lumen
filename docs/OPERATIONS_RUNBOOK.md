# Operations Runbook (synthetic)

## RB-01 Kafka consumer lag above SLA
1. Check `ops.stream_progress` for `inputRowsPerSecond` vs `processedRowsPerSecond`.
2. If processing < input for 3 consecutive batches, raise `maxOffsetsPerTrigger` or scale compute.
3. For a poison message, look in `bronze.kafka_dead_letter` and replay after the fix.

## RB-02 CRR critical validation CV-07 (NULL reporting_tier for regulated issuer)
1. Open `gold.crr_validation_results` for the failing run.
2. Trigger the RCA agent: `notebooks/12_rca_agent_demo.py` or the business assistant.
3. Typical root causes: stewardship override, combine precedence, validator category masking.
4. Approve or reject the fix proposal in `ai.fix_proposals`. Never update Gold directly.

## RB-03 Engagement missing from CRR
1. Check `silver.scope_period_selection` for the engagement and the dataset year.
2. Check the LINKS linkage confidence (< 0.80 is excluded).
3. Check `quality.quarantine` for the engagement's records.

## RB-04 SCD2 duplicate current rows
1. Run `quality.check_scd2_integrity('<table>')`.
2. Root cause is usually a concurrent MERGE without a fencing token. Re-run with the batch lease.

## RB-05 Agent cost spike
1. Query `ai.agent_runs` for token spend by node.
2. Check routing: Sonnet calls for triage indicate a router fallback loop.
