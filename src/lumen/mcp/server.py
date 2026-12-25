"""MCP server exposing Lumen's governed tools (FastMCP, streamable HTTP or stdio).

Run locally:  python -m lumen.mcp.server --transport stdio
Deploy:       as a Databricks App (apps/mcp_server) so that OAuth and UC permissions apply per user.
"""
from __future__ import annotations

import argparse
import os

from mcp.server.fastmcp import FastMCP

from lumen.agents.tools import LumenTools, WarehouseBackend

mcp = FastMCP("lumen-tools", instructions="Read-only tools over the Lumen audit data platform (synthetic). "
                                          "propose_fix writes a proposal for human review and never changes data.")
_tools = LumenTools(WarehouseBackend(os.environ.get("LUMEN_WAREHOUSE_ID", "")), os.environ.get("LUMEN_CATALOG", "lumen_dev"))


@mcp.tool()
def run_readonly_sql(query: str) -> list[dict]:
    """Run ONE read-only SELECT/WITH/DESCRIBE/SHOW statement (max 200 rows)."""
    return _tools.run_readonly_sql(query)


@mcp.tool()
def get_cv_results(cv_id: str) -> list[dict]:
    """Latest CRR critical validation results for an id such as CV-07."""
    return _tools.get_cv_results(cv_id)


@mcp.tool()
def profile_cv07() -> list[dict]:
    """Break down CV-07 failures by KAR state, stewardship touch and ORBIT fallback availability."""
    return _tools.profile_cv07()


@mcp.tool()
def get_change_history(column: str = "reporting_tier") -> list[dict]:
    """Aggregate Stewardship Console changes for a column."""
    return _tools.get_change_history(column)


@mcp.tool()
def get_dq_results(category: str | None = None) -> list[dict]:
    """Data quality rule results, optionally filtered by category."""
    return _tools.get_dq_results(category)


@mcp.tool()
def get_table_lineage(table: str) -> list[dict]:
    """Upstream tables of a fully qualified table from Unity Catalog lineage."""
    return _tools.get_table_lineage(table)


@mcp.tool()
def read_code_artifact(rel_path: str) -> str:
    """Read a transformation source file (relative to src/lumen) for code analysis."""
    return _tools.read_code_artifact(rel_path)


@mcp.resource("lumen://rules")
def rules() -> str:
    """The declarative DQ rule catalogue."""
    from lumen.common.config import _CONF_DIR
    return (_CONF_DIR / "dq_rules.yml").read_text()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--transport", default="streamable-http", choices=["stdio", "streamable-http"])
    mcp.run(transport=ap.parse_args().transport)
