"""Per-turn MCP entrypoint. No admin, shell, messaging or approval tools."""
import json
import sys
import urllib.request

from mcp.server.fastmcp import FastMCP


def main(port: int, recipient: str, current: str):
    mcp = FastMCP("agent_mail")
    local = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def call(operation, **data):
        url = f"http://127.0.0.1:{port}/api/agents/{operation}"
        req = urllib.request.Request(url, json.dumps(data).encode(),
                                     {"Content-Type": "application/json"})
        with local.open(req, timeout=10) as response:
            return json.load(response)

    @mcp.tool()
    def my_message() -> dict:
        """Read the message addressed to this turn."""
        return call("inbox", agent_id=recipient, message_id=current)

    @mcp.tool()
    def delegate(target_id: str, task: str, request_id: str) -> dict:
        """Delegate an explicitly authorized subtask to a named agent ID. Return to wait
        for the result. Do not delegate an incoming completion notification."""
        return call("send", source_id=recipient, target_id=target_id, task=task,
                    request_id=current + ":" + request_id, parent_id=current)

    mcp.run(transport="stdio")


if __name__ == "__main__":
    main(int(sys.argv[1]), sys.argv[2], sys.argv[3])
