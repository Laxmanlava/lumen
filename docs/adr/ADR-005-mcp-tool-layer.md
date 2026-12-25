# ADR-005: MCP as the agent tool contract
* **Status**: Accepted
* **Decision**: All agent tools are exposed through MCP and backed by UC functions or read-only SQL.
* **Why**: One governed tool surface for the in-house agents, IDE assistants, and Databricks managed MCP.
  Tool permissions follow UC grants.
