"""Read-only JSON-RPC 2.0 stdio MCP server (`sis-mcp`) with <untrusted_data> containment."""

from __future__ import annotations

import json
import re
import sys

from sis_kit.sdk import StreamingIcebergRescueKit
from sis_kit.shield import FloatForbiddenError, reject_nested_floats

_CLOSING_TAG_RE = re.compile(r"</\s*untrusted_data\s*>", re.IGNORECASE)


def wrap_untrusted_data(payload_text: str, *, source: str = "sis-mcp") -> str:
    """Wrap untrusted outputs in <untrusted_data> while neutralizing closing tags (OWASP LLM01)."""
    sanitized = _CLOSING_TAG_RE.sub("&lt;/untrusted_data&gt;", payload_text)
    return f'<untrusted_data source="{source}">\n{sanitized}\n</untrusted_data>'


class SisMcpServer:
    """Read-only MCP tool server inspecting snapshots, WAP manifests, and OTel metrics."""

    TOOLS: tuple[dict[str, object], ...] = (
        {
            "name": "sis_inspect_snapshots",
            "description": "Read-only inspection of Apache Iceberg v2 snapshots and branch refs.",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
        },
        {
            "name": "sis_list_wap_manifests",
            "description": "Read-only listing of promoted/frozen WAP audit SHA-256 manifests.",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
        },
        {
            "name": "sis_get_metrics",
            "description": "Read-only export of low-cardinality OTLP JSON metrics.",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
        },
    )

    def __init__(self, kit: StreamingIcebergRescueKit | None = None) -> None:
        self.kit = kit or StreamingIcebergRescueKit()

    @staticmethod
    def _error_response(req_id: object, code: int, message: str) -> dict[str, object]:
        return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}

    def handle_request(self, request: dict[str, object]) -> dict[str, object]:
        """Dispatch a single JSON-RPC 2.0 request deterministically."""
        req_id = request.get("id")
        method = request.get("method")
        params = request.get("params", {})

        try:
            reject_nested_floats(params)
        except FloatForbiddenError as exc:
            return self._error_response(req_id, -32602, str(exc))

        if method == "initialize":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "sis-mcp", "version": "0.1.0"},
                },
            }

        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": list(self.TOOLS)}}

        if method == "tools/call":
            if not isinstance(params, dict):
                return self._error_response(req_id, -32602, "params must be an object.")
            tool_name = params.get("name")
            arguments = params.get("arguments", {})
            if not isinstance(arguments, dict) or arguments:
                return self._error_response(req_id, -32602, "Read-only tools accept no arguments.")

            if tool_name == "sis_inspect_snapshots":
                data: object = [s.model_dump(mode="json") for s in self.kit.inspect_snapshots()]
            elif tool_name == "sis_list_wap_manifests":
                data = self.kit.list_wap_manifests()
            elif tool_name == "sis_get_metrics":
                data = self.kit.get_metrics()
            else:
                return self._error_response(req_id, -32601, f"Unknown tool: {tool_name}")

            wrapped = wrap_untrusted_data(
                json.dumps(data, indent=2, sort_keys=True), source=str(tool_name)
            )
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"content": [{"type": "text", "text": wrapped}], "isError": False},
            }

        return self._error_response(req_id, -32601, f"Method not found: {method}")


def main() -> int:
    """Run stdio JSON-RPC loop for sis-mcp."""
    server = SisMcpServer()
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        req = json.loads(line)
        resp = server.handle_request(req)
        sys.stdout.write(json.dumps(resp, separators=(",", ":")) + "\n")
        sys.stdout.flush()
    return 0
