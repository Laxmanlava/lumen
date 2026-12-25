# Verification: 16/16 checks passed

Chain head: `f0c5397da40a3f34edf6a12ef6096ed2b5892b30c687e8947d1b79d49275afa1`

| ID | Claim | Expected | Actual | Result |
|---|---|---|---|---|
| EV-001 | CV-07 failures: baseline | 80 | 80 | PASS |
| EV-002 | CV-07 failures: fix_rc1 | 50 | 50 | PASS |
| EV-003 | CV-07 failures: fix_rc2 | 20 | 20 | PASS |
| EV-004 | CV-07 failures: fix_both | 10 | 10 | PASS |
| EV-005 | RC-3 buggy validator hides tier failures | ['duplicate'] | ['duplicate'] | PASS |
| EV-006 | RC-3 fixed validator reports all | ['duplicate', 'tier_attribute'] | ['duplicate', 'tier_attribute'] | PASS |
| EV-007 | row reconciliation: input = accepted + quarantined | 5 | 5 | PASS |
| EV-008 | quarantine reasons | ['duplicate', 'negative_hours', 'orphan_engagement'] | ['duplicate', 'negative_hours', 'orphan_engagement'] | PASS |
| EV-009 | accepted hours total | 14 | 14 | PASS |
| EV-010 | reject: graph pauses for human | True | True | PASS |
| EV-011 | reject: nothing written before decision | 0 | 0 | PASS |
| EV-012 | reject: proposals written | False | False | PASS |
| EV-013 | approve: graph pauses for human | True | True | PASS |
| EV-014 | approve: nothing written before decision | 0 | 0 | PASS |
| EV-015 | approve: proposals written | True | True | PASS |
| EV-016 | tampering with evidence is detected | True | True | PASS |

**Scope:** local Spark, synthetic fixtures, mock LLM (agent findings are canned; only the workflow and approval gate are tested). Lineage is declared, not Unity Catalog. Databricks deployment, Delta/CDC, streaming, ML, live LLM quality and RAG quality are NOT verified here.
