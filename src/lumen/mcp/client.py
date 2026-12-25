"""Load MCP tools into LangGraph/LangChain agents (custom server and Databricks managed MCP servers)."""
from __future__ import annotations


async def load_mcp_tools(host: str, catalog: str, schema: str = "ai", custom_url: str | None = None):
    from databricks.sdk import WorkspaceClient
    from langchain_mcp_adapters.client import MultiServerMCPClient

    token = WorkspaceClient().config.authenticate()["Authorization"]
    servers = {
        # Databricks managed MCP: UC functions in <catalog>.<schema> become tools automatically
        "uc_functions": {"transport": "streamable_http", "url": f"{host}/api/2.0/mcp/functions/{catalog}/{schema}",
                         "headers": {"Authorization": token}},
    }
    if custom_url:
        servers["lumen"] = {"transport": "streamable_http", "url": custom_url, "headers": {"Authorization": token}}
    return await MultiServerMCPClient(servers).get_tools()
