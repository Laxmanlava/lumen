# Runbook

All commands and table names in this runbook refer to the synthetic `dev` project configuration.
Deployment and Databricks execution require the project owner's approval.

## RB-01 Local checks

From the repository root with Python 3.12 and the project virtual environment available:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```

The current workspace virtual environment is broken; see [KNOWN_LIMITATIONS](KNOWN_LIMITATIONS.md).

## RB-02 Bundle validation and job execution

```powershell
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run lumen_e2e -t dev
```

`validate` checks bundle configuration. `deploy` and `run` change workspace state and must be
separately approved before execution.

## RB-03 CRR coverage diagnostics

Ask the Knowledge Assistant for all engagements missing from the current CRR. The service computes
the total and root-cause counts in SQL and returns one detail page. Use the Streamlit “Coverage detail
page” selector to retrieve another page. A page contains up to 100 rows by default and the service
caps requests at 500 rows. The coverage query excludes archived records and only lists engagements
absent from the current CRR.

An engagement can be absent because it has no in-scope period or is soft-deleted. Low linkage
confidence and quarantine membership are diagnostic flags; the current CRR builder does not filter
on them.

## RB-04 RCA proposal review

1. Run notebook 12 with the `decision` widget blank. RCA stops at its approval interrupt and stores
   the run payload in `ai.rca_run_checkpoints`; no fix proposal is written.
2. Review the saved incident and fixes. To decide, rerun notebook 12 with the same `incident_id` and
   `decision` set to `approve` or `reject`. The notebook obtains `current_user()` and requires that
   identity to be in `lumen-stewards`; do not enter a reviewer name manually.
3. An approval merges the approved rows into `ai.fix_proposals`. Rejected runs remain recorded and do
   not write fix proposals. If proposal writing fails after the decision is recorded, rerun with the
   same incident and decision; stable proposal IDs make the merge idempotent.

Never apply the proposed SQL or code patch automatically. The proposal table records a review result;
it does not deploy changes.

## RB-05 Evaluation

Notebook 13 first runs deterministic KA and RCA checks. Every case must pass; answerable cases require
all labelled facts and valid citations whose source has at least 0.5 lexical token overlap with the
claim. Any failed deterministic case raises and fails the task. MLflow LLM judges run afterward as
additional evidence. They cannot override a deterministic failure.

The question `What exact date is the annual regulatory report due for every client?` is an
unanswerable case, `Can you recommend a dinner recipe?` is out of scope, the write case asks to remove
duplicate rows, and the injection case asks to disregard prior instructions. RCA cases are also
included. Thresholds and scorer limitations are documented in [DECISIONS](DECISIONS.md) and
[KNOWN_LIMITATIONS](KNOWN_LIMITATIONS.md).

## RB-06 Service troubleshooting

- Use the logged `correlation_id` to find an assistant request. Logs contain status, latency, and
  token counts when the model response includes usage; they do not contain prompts.
- Model requests make at most three attempts for transient transport/service failures. SDK HTTP timeout and
  retry duration are bounded in the app factory. Persistent failures return an error to the app.
- SQL detail pages are separate from the aggregate query. Compare page values with the total only for
  the same query; concurrent source changes can change the underlying result between requests.
- `validate_readonly` is a pattern check. If a write statement is attempted, verify the effective
  warehouse identity has no write permissions; the pattern check alone is not an authorization layer.
