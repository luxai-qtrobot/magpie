import base64
import json
from typing import Callable

from .json_rpc_schema import JsonRpcSchema


MCP_PROTOCOL_VERSION = "2024-11-05"


def _to_text(value) -> str:
    if isinstance(value, (dict, list)):
        return json.dumps(value)
    return str(value)


def _is_tool_result(value) -> bool:
    """Return whether *value* is an already-formed MCP CallToolResult."""
    return (
        isinstance(value, dict)
        and isinstance(value.get("content"), list)
        and all(isinstance(item, dict) and isinstance(item.get("type"), str)
                for item in value["content"])
    )


class McpSchema(JsonRpcSchema):
    """
    MCP-over-MAGPIE schema.

    Extends JsonRpcSchema with built-in handlers for the MCP handshake and
    tool-dispatch protocol (``initialize``, ``tools/list``, ``tools/call``).
    Any method registered via ``register()`` or ``@schema.method()`` is
    automatically exposed as an MCP tool.

    Usage::

        schema = McpSchema(name="qtrobot")

        @schema.method()
        def move_motor(motor: str, angle: float) -> dict:
            \"\"\"Move a robot motor to a specific angle.\"\"\"
            return {"success": True}

        server = MqttRpcResponder(conn, service_name="robot-01", schema=schema)
        while True:
            server.respond(timeout=1.0)
    """

    # Built-in MCP method names — never exposed as tools
    _BUILTIN_METHODS = frozenset({
        "initialize",
        "notifications/initialized",
        "notifications/cancelled",
        "tools/list",
        "tools/call",
        "ping",
    })

    def __init__(self, name: str = "magpie", version: str = "1.0.0"):
        super().__init__()
        self._server_name = name
        self._server_version = version
        self._tools: dict = {}  # tool_name → {"description", "input_schema", "output_schema"}

        # Register built-in MCP handlers directly into _methods so they
        # bypass the tools-tracking logic in our overridden register().
        self._methods["initialize"] = {
            "func": self._mcp_initialize,
            "description": "MCP initialize handshake",
            "input_schema": {"type": "object"},
            "output_schema": None,
        }
        self._methods["notifications/initialized"] = {
            "func": lambda **_kwargs: None,
            "description": "",
            "input_schema": {"type": "object"},
            "output_schema": None,
        }
        self._methods["notifications/cancelled"] = {
            "func": lambda **_kwargs: None,
            "description": "",
            "input_schema": {"type": "object"},
            "output_schema": None,
        }
        self._methods["ping"] = {
            "func": lambda **_kwargs: {},
            "description": "MCP ping",
            "input_schema": {"type": "object"},
            "output_schema": None,
        }
        self._methods["tools/list"] = {
            "func": self._mcp_tools_list,
            "description": "List available tools",
            "input_schema": {"type": "object"},
            "output_schema": None,
        }
        self._methods["tools/call"] = {
            "func": self._mcp_tools_call,
            "description": "Call a tool by name",
            "input_schema": {
                "type": "object",
                "properties": {
                    "name":      {"type": "string"},
                    "arguments": {"type": "object"},
                },
                "required": ["name"],
            },
            "output_schema": None,
        }

    @staticmethod
    def image_result(data, mime_type: str = "image/jpeg", text: str = None) -> dict:
        """Build a native MCP image result from encoded image bytes or base64."""
        if isinstance(data, str):
            encoded = data
        elif isinstance(data, (bytes, bytearray, memoryview)):
            encoded = base64.b64encode(bytes(data)).decode("ascii")
        else:
            raise TypeError("image data must be encoded bytes or a base64 string")

        content = [{"type": "image", "data": encoded, "mimeType": mime_type}]
        if text:
            content.append({"type": "text", "text": text})
        return {"content": content, "isError": False}

    # ------------------------------------------------------------------
    # Registration — tracks user methods as tools
    # ------------------------------------------------------------------

    def register(
        self,
        name: str,
        func: Callable = None,
        description: str = None,
        input_schema: dict = None,
        output_schema: dict = None,
    ) -> None:
        super().register(name, func, description=description, input_schema=input_schema, output_schema=output_schema)
        if name not in self._BUILTIN_METHODS:
            # super() already resolved description, input_schema and output_schema —
            # read them back so func type hints are always reflected correctly.
            entry = self._methods[name]
            tool = {
                "description": entry["description"],
                "input_schema": entry["input_schema"],
            }
            output_schema = entry["output_schema"]
            # MCP structuredContent must be a dict, so only expose outputSchema
            # when the return type is an object schema.
            if output_schema is not None and output_schema.get("type") == "object":
                tool["output_schema"] = output_schema
            self._tools[name] = tool

    # ------------------------------------------------------------------
    # Load — accepts {"tools": [...]} wrapper or plain list
    # ------------------------------------------------------------------

    @classmethod
    def from_json(cls, data, **kwargs) -> "McpSchema":
        if isinstance(data, dict):
            data = data.get("tools", [])
        return super().from_json(data, **kwargs)

    # ------------------------------------------------------------------
    # Built-in MCP handlers
    # ------------------------------------------------------------------

    def _mcp_initialize(self, **_kwargs) -> dict:
        return {
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {"tools": {}},
            "serverInfo": {
                "name": self._server_name,
                "version": self._server_version,
            },
        }

    def _mcp_tools_list(self, **_kwargs) -> dict:
        tools = []
        for tool_name, meta in self._tools.items():
            entry = {
                "name": tool_name,
                "description": meta["description"],
                "inputSchema": meta["input_schema"],
            }
            if meta.get("output_schema") is not None:
                entry["outputSchema"] = meta["output_schema"]
            tools.append(entry)
        return {"tools": tools}

    def _mcp_tools_call(self, name: str = None, arguments: dict = None, **_kwargs) -> dict:
        if not name:
            raise ValueError("'name' is required")
        entry = self._methods.get(name)
        if entry is None or name not in self._tools:
            return {
                "content": [{"type": "text", "text": f"Unknown tool: {name}"}],
                "isError": True,
            }
        try:
            result = entry["func"](**(arguments or {}))
            if _is_tool_result(result):
                response = dict(result)
                response.setdefault("isError", False)
                return response
            response = {
                "content": [{"type": "text", "text": _to_text(result)}],
                "isError": False,
            }
            if self._tools[name].get("output_schema") is not None and isinstance(result, dict):
                response["structuredContent"] = result
            return response
        except Exception as e:
            return {
                "content": [{"type": "text", "text": str(e)}],
                "isError": True,
            }
