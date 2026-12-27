"""Single source of truth for agent tools. Used directly by LangGraph and exposed through the MCP server.

All tools are READ-ONLY except propose_fix, which requires explicit approval and writes only to ai.fix_proposals.
"""
from __future__ import annotations

import json
import hashlib
import re
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

READONLY_SQL = re.compile(r"^\s*(select|with|describe|show)\b", re.I)
FORBIDDEN = re.compile(r"\b(insert|update|delete|merge|drop|alter|create|grant|revoke|truncate|copy|optimize|vacuum)\b", re.I)
MAX_ROWS = 200


class SqlBackend(Protocol):
    def sql(self, query: str) -> list[dict]: ...


@dataclass
class SparkBackend:
    spark: object

    def sql(self, query: str) -> list[dict]:
        return [r.asDict(recursive=True) for r in self.spark.sql(query).limit(MAX_ROWS).collect()]


@dataclass
class WarehouseBackend:
    """Databricks SQL Statement Execution API (used by the MCP server and the App)."""
    warehouse_id: str
    client: object | None = None
    timeout_seconds: int = 90
    row_limit: int = MAX_ROWS

    def sql(self, query: str) -> list[dict]:
        w = self.client
        if w is None:
            from databricks.sdk import WorkspaceClient
            from databricks.sdk.core import Config
            w = WorkspaceClient(config=Config(http_timeout_seconds=15, retry_timeout_seconds=10))
            self.client = w
        r = w.statement_execution.execute_statement(statement=query, warehouse_id=self.warehouse_id,
                                                     wait_timeout="50s", row_limit=self.row_limit)
        deadline = time.monotonic() + self.timeout_seconds
        while str(r.status.state).rsplit(".", 1)[-1].upper() in {"PENDING", "RUNNING"} and time.monotonic() < deadline:
            time.sleep(1)
            r = w.statement_execution.get_statement(statement_id=r.statement_id)
        state = str(r.status.state).rsplit(".", 1)[-1].upper()
        if state != "SUCCEEDED":
            error = getattr(getattr(r.status, "error", None), "message", None)
            raise RuntimeError(f"Read-only SQL failed ({state}): {error or r.status}")
        schema = getattr(getattr(r, "manifest", None), "schema", None)
        if schema is None:
            raise RuntimeError("Read-only SQL succeeded without returning a result schema")
        cols = [c.name for c in schema.columns]
        return [dict(zip(cols, row)) for row in (getattr(getattr(r, "result", None), "data_array", None) or [])]


def validate_readonly(query: str) -> None:
    statement = query.strip()
    if statement.endswith(";"):
        statement = statement[:-1]
    if not READONLY_SQL.match(query) or FORBIDDEN.search(query) or ";" in statement:
        raise PermissionError("Only single read-only SELECT/WITH/DESCRIBE/SHOW statements are allowed")


class LumenTools:
    def __init__(self, backend: SqlBackend, catalog: str, code_root: str | None = None):
        self.b, self.cat = backend, catalog
        self.code_root = Path(code_root) if code_root else Path(__file__).resolve().parents[1]

    # ---- generic ----
    def run_readonly_sql(self, query: str) -> list[dict]:
        validate_readonly(query)
        return self.b.sql(query)

    # ---- DQ / CRR ----
    def get_cv_results(self, cv_id: str) -> list[dict]:
        return self.b.sql(f"SELECT run_id, cv_id, description, rule_expr, total, failed, evaluated_at FROM {self.cat}.gold.crr_validation_results "
                          f"WHERE cv_id = '{_safe(cv_id)}' ORDER BY evaluated_at DESC LIMIT 5")

    def profile_cv07(self) -> list[dict]:
        """Decompose CV-07 failures by where the NULL tier comes from (KAR row present? steward touched? ORBIT fallback?)."""
        return self.b.sql(f"""
          SELECT CASE WHEN s._kar_row IS NULL THEN 'kar_row_missing' WHEN s.kar_tier IS NULL THEN 'kar_tier_null' ELSE 'kar_tier_present' END AS kar_state,
                 k.steward_touched, s.fallback_reporting_tier IS NOT NULL AS orbit_fallback_available, count(*) AS rows
          FROM {self.cat}.gold.crr_submission s LEFT JOIN {self.cat}.silver.key_attribute_current k USING (entity_id)
          WHERE s.regulated_issuer_flag = 'Y' AND s.reporting_tier IS NULL GROUP BY ALL ORDER BY rows DESC""")

    def kar_history_for_failures(self, limit: int = 20) -> list[dict]:
        return self.b.sql(f"""
          WITH f AS (SELECT DISTINCT entity_id FROM {self.cat}.gold.crr_submission WHERE regulated_issuer_flag='Y' AND reporting_tier IS NULL LIMIT {int(limit)})
          SELECT h.entity_id, h.load_date, h.reporting_tier FROM {self.cat}.silver.key_attribute_history h JOIN f USING (entity_id)
          ORDER BY h.entity_id, h.load_date""")

    def get_change_history(self, column: str = "reporting_tier") -> list[dict]:
        return self.b.sql(f"""SELECT process_type, new_value IS NULL AS new_value_is_null, count(*) AS changes, count(DISTINCT steward_id) AS stewards
                              FROM {self.cat}.silver.stewardship_change_log WHERE column_name = '{_safe(column)}' GROUP BY ALL""")

    def get_dq_results(self, category: str | None = None) -> list[dict]:
        where = f"WHERE category = '{_safe(category)}'" if category else ""
        return self.b.sql(f"SELECT rule_id, table_name, category, severity, total, failed, evaluated_at FROM {self.cat}.quality.dq_results {where} ORDER BY evaluated_at DESC LIMIT 50")

    def get_table_lineage(self, table: str) -> list[dict]:
        return self.b.sql(f"""SELECT DISTINCT source_table_full_name, target_table_full_name FROM system.access.table_lineage
                              WHERE target_table_full_name = '{_safe(table)}' AND source_table_full_name IS NOT NULL LIMIT 50""")

    # ---- code ----
    def list_code_artifacts(self) -> list[str]:
        return sorted(str(p.relative_to(self.code_root)) for p in self.code_root.rglob("*.py") if "agents" not in p.parts)

    def read_code_artifact(self, rel_path: str, strip_hints: bool = True) -> str:
        p = (self.code_root / rel_path).resolve()
        if self.code_root.resolve() not in p.parents:
            raise PermissionError("path outside code root")
        src = p.read_text()
        return strip_ground_truth_hints(src) if strip_hints else src

    # ---- the only write ----
    def propose_fix(self, incident_id: str, root_cause_id: str, summary: str, sql_patch: str, code_patch: str,
                    confidence: float, evidence: list, *, decision: str, reviewer: str, writer=None) -> str:
        if decision != "approve" or not reviewer.strip():
            raise PermissionError("A named reviewer must explicitly approve a proposal before it can be written")
        stable_key = hashlib.sha256(f"{incident_id}:{root_cause_id}".encode()).hexdigest()[:16]
        pid = f"FP-{stable_key}"
        row = dict(proposal_id=pid, incident_id=incident_id, root_cause_id=root_cause_id, summary=summary, sql_patch=sql_patch,
                   code_patch=code_patch, confidence=float(confidence), evidence_json=json.dumps(evidence, default=str),
                   status="APPROVED", proposed_by="lumen-rca-agent", reviewed_by=reviewer.strip())
        if writer is not None:
            writer(row)
        return pid


def _safe(v: str) -> str:
    if not re.fullmatch(r"[\w.\-]+", v or ""):
        raise ValueError(f"unsafe identifier: {v!r}")
    return v


_HINT_LINE = re.compile(r"#.*\b(BUG|RC-\d|ground truth)\b.*$", re.I)


def strip_ground_truth_hints(src: str) -> str:
    """Remove the synthetic ground-truth comments and NOTE docstrings, so agents must reason from code, not labels."""
    src = re.sub(r'NOTE \(synthetic ground truth.*?(?=\n\s*\n|""")', "", src, flags=re.S)
    return "\n".join(_HINT_LINE.sub("", line) for line in src.splitlines())
