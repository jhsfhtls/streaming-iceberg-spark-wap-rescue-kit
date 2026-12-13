"""Read-only stdio MCP server (sis-mcp) with <untrusted_data> OWASP LLM01 containment."""

from sis_kit.mcp.server import SisMcpServer, main, wrap_untrusted_data

__all__ = ["SisMcpServer", "main", "wrap_untrusted_data"]
