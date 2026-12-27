# ADR-006: Shared application services for assistant consumers

- **Status:** Accepted and implemented locally
- **Date:** 2026-12-27

## Context

The Streamlit Business Assistant and LangGraph Knowledge Assistant independently performed chunk loading, retrieval, live CRR diagnostics, prompt construction, and citation checks. That duplication had already produced different retrieval behavior and different diagnostic presentation. The app also created WorkspaceClient instances in request paths and its SQL adapter did not consistently wait for Statement Execution to finish.

## Decision

Create a framework-independent `lumen.application` layer with four shared services:

- `RetrievalService` owns query embedding, the existing `hybrid_rank` algorithm, top-k selection, and context construction.
- `DiagnosticsService` owns specific engagement lookups, broad CRR coverage checks, and explanation of the live evidence.
- `SafetyService` reuses the existing input and output guardrails.
- `AnswerService` builds the grounded prompt, invokes a model port, and checks citations against the evidence supplied to it.

Databricks details live in adapters for embedding, chat, SQL Warehouse, and chunk loading. A runtime factory creates one WorkspaceClient and injects it into all adapters. SQL passes through the existing read-only statement validator. The chunk adapter caches its corpus for five minutes per app process.

The Streamlit consumer calls `BusinessAssistant.ask()` and renders its typed result. LangGraph keeps routing and tracing but delegates retrieval, diagnostics, answer construction, and output checks to the same services. Existing callers can still construct the graph with the original loader/embedder/tools arguments; those are wrapped as ports.

The Databricks App bundle source is the `src` tree, where the app entrypoint, app configuration, and app-only requirements sit beside the `lumen` package. This keeps the shared package available in the app's source snapshot without duplicating it under `apps/business_assistant`.

## Root-cause policy

Diagnostics reflect the current CRR implementation. Soft deletion and absence of an in-scope period are classified as known exclusion causes. Low linkage confidence and quarantine membership are returned as diagnostic flags; they are not described as CRR exclusion causes because the current CRR builder does not filter on either. Unknown cases are reported as needing inspection of the CRR materialization/run state.

## Consequences

- Both consumers use the same ranking, SQL diagnostic, and citation-validation code.
- Service behavior can be tested with fake ports without a Databricks workspace.
- Databricks SDK types and environment setup are confined to adapter construction.
- Broad coverage returns at most 1,000 engagement rows; the UI may display a large table.
- Diagnostics require the app identity to have SELECT on the six source tables bound in `resources/apps.yml`.
- This ADR changes no Bronze, Silver, or Gold business logic and does not deploy the app.

## Validation

See `PROJECT_PROGRESS.md` for the local test and compilation results for this milestone.
