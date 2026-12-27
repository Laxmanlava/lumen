# Lumen: standing rules

## Project
Synthetic Databricks Data + AI portfolio project. The owner must be able to explain and defend every change.

## Environment
- Windows, PowerShell, Python 3.12, Java 17.
- Databricks Free Edition, serverless, `dev` target only.
- Models: databricks-gpt-oss-120b, databricks-gpt-oss-20b, databricks-gte-large-en.
- Tests: `.\.venv\Scripts\python.exe -m pytest -q`

## Rules
1. Read the relevant code before changing it. The code is the source of truth, not the docs.
2. Reuse the services in `src/lumen/application`. No parallel implementations.
3. Do not change Bronze/Silver/Gold rules, CDC behaviour or data contracts. If a change seems needed, stop and ask.
4. Do not deploy, run jobs, or delete data or files without my approval.
5. No real data, credentials or invented pricing.
6. Never report a test as passed unless you ran it. Show the command and result.
7. Do not weaken or delete a test to make it pass. Explain any expectation you change.
8. No new dependency or abstraction without a one-line reason.
9. Label each claim: locally tested, Databricks tested, or not verified.

## Each task
1. State the plan and the files you expect to change, then wait for my OK.
2. Make small changes and add a test for each fix.
3. Report: what changed, why, test results, what remains.
4. End with 3 interview questions about the change, without answers.
