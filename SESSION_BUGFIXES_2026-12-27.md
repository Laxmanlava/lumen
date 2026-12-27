# Bug Fixes and Root Causes — 2026-12-27

> Historical session log. Deployment, run IDs, endpoint availability, and app status below describe the 2026-12-27 snapshot and are not current readiness claims. See [docs/KNOWN_LIMITATIONS.md](docs/KNOWN_LIMITATIONS.md) for current verification status.

This report records the issues found and addressed during today's Databricks deployment and Knowledge Assistant session.

## 1. Knowledge index timed out

**Symptom:** The `ka_index` task failed with `TimeoutError: Timed out after 0:05:00` while embedding the corpus.

**Root cause:** The indexer sent up to 64 documents in one serving-endpoint request. A large or cold endpoint request could exceed the request timeout.

**Fix:** `embed()` now sends batches of 8 and checks that the endpoint returned one vector per input. The `ka_index` task timeout was raised to 3600 seconds.

**Files:** `src/lumen/agents/knowledge_assistant/index.py`, `resources/jobs.yml`.

## 2. Spark could not infer the embedding field type

**Symptom:** Spark raised `CANNOT_INFER_TYPE_FOR_FIELD` for `embedding` in `createDataFrame(rows)`.

**Root cause:** Embedding values came from the serving SDK and were not guaranteed to be plain Python float lists, so Spark inference could not reliably determine the nested array type.

**Fix:** Embedding values are normalized to `list[float]`, the vector count is checked against the chunk count, and DataFrame creation now uses an explicit schema with `embedding` as `array<double>`.

**File:** `src/lumen/agents/knowledge_assistant/index.py`.

## 3. Configured chat endpoints did not exist in the workspace

**Symptom:** `ka_index` failed during the assistant `classify` node with `ENDPOINT_NOT_FOUND`.

**Root cause:** `conf/models.yml` named Claude Haiku and Sonnet endpoints that were absent from this workspace. The workspace endpoint list contained ready `databricks-gpt-oss-20b` and `databricks-gpt-oss-120b` chat endpoints, plus `databricks-gte-large-en` for embeddings.

**Fix:** The model defaults now use GPT OSS 20B for routing and GPT OSS 120B for answering/reasoning. Bundle endpoint variables are passed to the LLM notebooks and applied through environment overrides, so another workspace can select its own endpoint names.

**Files:** `conf/models.yml`, `databricks.yml`, `src/lumen/common/config.py`, `resources/jobs.yml`, `notebooks/11_knowledge_assistant.py`, `notebooks/12_rca_multi_agent.py`, `notebooks/13_llmops_evaluate_register.py`.

## 4. RCA and evaluation tasks lacked `langgraph`

**Symptom:** `rca_agent` failed with `ModuleNotFoundError: No module named 'langgraph'`; the downstream evaluation task was skipped.

**Root cause:** Job notebook tasks run in isolated Python environments. The Knowledge Assistant notebook installed the project requirements, but the RCA and evaluation notebooks did not.

**Fix:** Both notebooks now install `requirements.txt` and restart Python before importing project dependencies.

**Files:** `notebooks/12_rca_multi_agent.py`, `notebooks/13_llmops_evaluate_register.py`.

**Verification:** The dev bundle was validated and deployed. End-to-end run `398659929197552` completed successfully; `ka_index`, `rca_agent`, and `evaluate_agents` all succeeded.

## 5. Chat app called a nonexistent Knowledge Assistant endpoint

**Symptom:** The app displayed `NotFound: The given endpoint does not exist` when a user submitted a question.

**Root cause:** `apps/business_assistant/app.py` called the custom endpoint `lumen-ka-agent-dev`, which was not deployed in the workspace. The app resource existed, but the custom agent endpoint did not.

**Fix:** The app now performs retrieval directly: it reads `lumen_dev.ai.ka_chunks` through a SQL warehouse, embeds the question with `databricks-gte-large-en`, retrieves the nearest chunks, and sends the grounded prompt to `databricks-gpt-oss-120b`. The app bundle declares `CAN_USE`/`CAN_QUERY`/`SELECT` resources for the warehouse, model endpoints, and required tables.

**Files:** `apps/business_assistant/app.py`, `apps/business_assistant/app.yaml`, `resources/apps.yml`, `databricks.yml`.

## 6. The app could not check live engagement status or explain omissions

**Symptom:** A broad question returned only a count and sample IDs. The assistant then told users to run an engagement-status lookup themselves and could not provide the cause for each omitted engagement.

**Root cause:** The app had no live SQL path. The original app only invoked an agent endpoint; the first working replacement queried current CRR membership but did not join the source and diagnostic tables to explain each omission.

**Fix:** The app now runs read-only SQL for a specific engagement ID or a broad coverage request. The diagnostic query joins:

- `silver.engagement` for status, fiscal year, and `_is_deleted`;
- `silver.scope_period_selection` for selection and in-scope counts;
- `silver.entity_linkage` for match confidence;
- `quality.quarantine` for associated quarantine rule IDs;
- `gold.crr_submission` for current CRR membership.

For broad requests, the app displays a row for every non-archived engagement absent from the current CRR, including a `root_cause` and diagnostic columns. For a specific ID, it runs the same checks for that engagement. The system prompt distinguishes actual exclusion causes from linkage/quarantine diagnostics and no longer tells users to run an unavailable tool.

**Files:** `apps/business_assistant/app.py`, `resources/apps.yml`.

## 7. SQL response sometimes had no result schema yet

**Symptom:** The app showed `'NoneType' object has no attribute 'schema'` while reading a Statement Execution response.

**Root cause:** The app assumed a SQL statement had already reached a terminal state and that its manifest schema was available immediately after submission.

**Fix:** SQL execution now polls pending/running statements, checks for `SUCCEEDED`, and surfaces the warehouse error if the statement fails instead of dereferencing a missing manifest. The quarantine array expression was also simplified.

**File:** `apps/business_assistant/app.py`.

## 8. App service principal lacked access to diagnostic tables

**Symptom:** The live root-cause request failed with `INSUFFICIENT_PERMISSIONS` because the app identity did not have `SELECT` on `lumen_dev.silver.scope_period_selection`.

**Root cause:** The app's resource list included the knowledge chunks, engagement, and CRR tables but omitted the scope-period, linkage, and quarantine tables read by the diagnostic SQL.

**Fix:** Added app resources granting read-only `SELECT` on `silver.scope_period_selection`, `silver.entity_linkage`, and `quality.quarantine`. The app bundle was redeployed and the active deployment now lists all diagnostic tables.

**File:** `resources/apps.yml`.

## Live root-cause result

The read-only diagnostic SQL was executed against the dev warehouse. It returned **73 non-archived engagements absent from the current CRR**, and the aggregate confirmed **all 73 are soft-deleted in Silver**. The CRR builder filters soft-deleted engagements in `src/lumen/gold/crr.py`, which explains their absence.

Low linkage confidence and quarantine rules are returned as diagnostics, not labeled as the exclusion cause. The current CRR builder does not filter on either of those signals. If an engagement has no in-scope period for its fiscal year, that is also an actual exclusion cause; if neither soft deletion nor scope explains an omission, the app labels it for further CRR materialization/run investigation.

## Deployment state

- Databricks bundle target: `dev`.
- Knowledge Assistant app: `lumen-assistant-dev`.
- App URL: <https://lumen-assistant-dev-7474651215360850.aws.databricksapps.com>.
- Bundle validation passed and app deployment traffic switched successfully after the latest changes.
- End-to-end job run `398659929197552` passed after the missing notebook dependencies were fixed.
