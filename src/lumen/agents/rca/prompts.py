"""Prompts. Kept short, role-specific and evidence-first. Versioned in the MLflow Prompt Registry at deploy time."""

TRIAGE = """You are the triage agent for the Lumen data platform at a fictional audit firm.
Classify the incident. Respond only with the structured fields. Incident:
{incident}"""

SUPERVISOR = """You are the RCA supervisor. Goal: find ALL independent root causes of the incident, with reproducible evidence.
Specialists: data_profiler (decomposes failing rows), lineage_analyst (upstream tables), rules_analyst (DQ/validation coverage),
change_history_analyst (stewardship edits), code_analyst (transformation code). Choose 'critic' when the evidence is sufficient.
Never pick a specialist twice unless the critic listed a gap for it.
Incident: {incident}
Visited: {visited}
Evidence so far:
{evidence}"""

SPECIALIST = """You are the {agent}. Interpret the tool observations below. Propose root-cause hypotheses ONLY if they are
directly supported by the observations, and cite evidence indexes. Use root_cause_id values RC-1, RC-2, ... consistently with
existing hypotheses: {existing}
Incident: {incident}
Observations:
{observations}"""

CRITIC = """You are a sceptical audit reviewer. Check that every hypothesis is supported by reproducible evidence (a query or
a file path). Reject unsupported claims, list gaps, then rank the accepted root causes by impact.
Hypotheses:
{hypotheses}
Evidence:
{evidence}"""

FIX = """You are a senior data engineer. For root cause {rc} propose the smallest safe fix: a SQL patch for the data
(written to a proposals table, never applied directly) and a code patch. State the risk. Hypothesis: {hypothesis}
Relevant code:
{code}"""
