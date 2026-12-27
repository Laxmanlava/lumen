"""Live read-only CRR diagnostics and evidence-based root-cause classification."""
from __future__ import annotations

import re
from collections import Counter

from lumen.application.contracts import DiagnosticResult
from lumen.application.ports import SqlExecutor

_ENGAGEMENT_ID = re.compile(r"E-[A-Za-z0-9]{8,12}", re.IGNORECASE)
_COVERAGE_TERMS = re.compile(r"\b(any|which|how many|list|show|are there|currently|each|every|root cause)\b", re.I)
_MISSING_TERMS = re.compile(r"\b(missing|absent|excluded|left out|not in|omitted)\b", re.I)


class DiagnosticsService:
    def __init__(self, sql: SqlExecutor, catalog: str):
        if not re.fullmatch(r"[A-Za-z_][\w-]*", catalog):
            raise ValueError("Invalid catalog identifier")
        self.sql = sql
        self.catalog = catalog

    def should_investigate(self, question: str) -> bool:
        return self.has_engagement_id(question) or bool(
            _COVERAGE_TERMS.search(question) and _MISSING_TERMS.search(question)
        )

    @staticmethod
    def has_engagement_id(question: str) -> bool:
        return bool(_ENGAGEMENT_ID.search(question))

    def for_question(self, question: str) -> DiagnosticResult | None:
        match = _ENGAGEMENT_ID.search(question)
        if match:
            return self.engagement(match.group(0).upper())
        if _COVERAGE_TERMS.search(question) and _MISSING_TERMS.search(question):
            return self.coverage()
        return None

    def engagement(self, engagement_id: str) -> DiagnosticResult:
        if not _ENGAGEMENT_ID.fullmatch(engagement_id):
            raise ValueError("Invalid engagement ID")
        rows = self.sql.query(self._query(f"e.engagement_id = '{engagement_id.upper()}'"))
        classified = [self._classify(row) for row in rows]
        return DiagnosticResult(kind="engagement", rows=classified)

    def coverage(self) -> DiagnosticResult:
        statement = self._query(
            "c.engagement_id IS NULL AND COALESCE(e.status, '') <> 'ARCHIVED'"
        ) + " LIMIT 1000"
        rows = [self._classify(row) for row in self.sql.query(statement)]
        counts = dict(Counter(row["root_cause"] for row in rows))
        return DiagnosticResult(kind="coverage", rows=rows, root_cause_counts=counts)

    @staticmethod
    def _truth(value) -> bool:
        return value is True or (isinstance(value, str) and value.lower() == "true")

    @staticmethod
    def _number(value) -> float | None:
        return None if value is None else float(value)

    def _classify(self, source: dict) -> dict:
        row = dict(source)
        deleted = self._truth(row.get("is_soft_deleted"))
        included = self._truth(row.get("in_current_crr"))
        in_scope = int(row.get("in_scope_rows") or 0)
        if included:
            cause = "Included in current CRR"
        elif deleted:
            cause = "Soft-deleted in Silver; CRR filters out soft-deleted engagements"
        elif in_scope == 0:
            cause = "No in-scope period for this dataset year; CRR scope join excludes the engagement"
        else:
            cause = "No known exclusion predicate found; inspect CRR materialization and run state"
        confidence = self._number(row.get("match_confidence"))
        flags = []
        if confidence is not None and confidence < 0.80:
            flags.append(
                "Linkage confidence is below 0.80; current CRR builder records this value but does not filter on it"
            )
        quarantine_rules = row.get("quarantine_rules") or []
        if isinstance(quarantine_rules, str):
            quarantine_rules = [quarantine_rules]
        if quarantine_rules:
            flags.append("Associated quality quarantine rules: " + ", ".join(quarantine_rules))
        row.update(root_cause=cause, diagnostic_flags=flags)
        return row

    def _query(self, where: str) -> str:
        c = self.catalog
        return f"""WITH scope AS (
                     SELECT engagement_id, dataset_year, COUNT(*) AS selection_rows,
                            SUM(CASE WHEN in_scope THEN 1 ELSE 0 END) AS in_scope_rows
                     FROM `{c}`.silver.scope_period_selection
                     GROUP BY engagement_id, dataset_year
                 ),
                 linkage AS (
                     SELECT entity_id, MIN(match_confidence) AS match_confidence
                     FROM `{c}`.silver.entity_linkage GROUP BY entity_id
                 ),
                 quarantines AS (
                     SELECT e.engagement_id, COLLECT_SET(q.rule_id) AS quarantine_rules
                     FROM `{c}`.silver.engagement e
                     JOIN `{c}`.quality.quarantine q
                       ON GET_JSON_OBJECT(q.record_json, '$.engagement_id') = e.engagement_id
                       OR GET_JSON_OBJECT(q.record_json, '$.entity_id') = e.entity_id
                     GROUP BY e.engagement_id
                 ),
                 current_crr AS (
                     SELECT DISTINCT engagement_id FROM `{c}`.gold.crr_submission
                 )
                 SELECT e.engagement_id, e.status, e.fiscal_year AS dataset_year,
                        COALESCE(e._is_deleted, FALSE) AS is_soft_deleted,
                        c.engagement_id IS NOT NULL AS in_current_crr,
                        COALESCE(s.selection_rows, 0) AS scope_selection_rows,
                        COALESCE(s.in_scope_rows, 0) AS in_scope_rows,
                        l.match_confidence, q.quarantine_rules
                 FROM `{c}`.silver.engagement e
                 LEFT JOIN scope s ON s.engagement_id = e.engagement_id AND s.dataset_year = e.fiscal_year
                 LEFT JOIN linkage l ON l.entity_id = e.entity_id
                 LEFT JOIN quarantines q ON q.engagement_id = e.engagement_id
                 LEFT JOIN current_crr c ON c.engagement_id = e.engagement_id
                 WHERE {where}
                 ORDER BY e.engagement_id"""
