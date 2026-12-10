"""MCP server exposing read-only observation tools for the go-raft-kv cluster.

Read-only by design: it can inspect nodes, but never kill or freeze them.
Fault injection stays in the test harness.

The client must set RAFT_LOG_DIR to the folder holding node-1.log, node-2.log, node-3.log.
Never print() to stdout here: with stdio transport, stdout is the protocol channel.
"""
import json
import os
from typing import Literal

from mcp.server.mcpserver import MCPServer

from cluster import node_status, read_log_tail

NodeId = Literal["node-1", "node-2", "node-3"]   # becomes an enum in the tool schema

mcp = MCPServer("raft-cluster")
LOG_DIR = os.environ.get("RAFT_LOG_DIR")


@mcp.tool()
def get_status(node: NodeId) -> str:
    """Query a node's /status endpoint (role, term, commit index, log length).
    Returns an error if the node is unreachable: "connection refused" means the
    process is dead; "timeout" means it accepted the connection but never answered."""
    return json.dumps(node_status(node))


@mcp.tool()
def get_recent_logs(node: NodeId, n: int = 30) -> str:
    """Return the last n lines (1-100) of a node's log file. Works even if the node is dead."""
    if not LOG_DIR:
        return "error: RAFT_LOG_DIR is not set, so log files can't be found"
    n = max(1, min(int(n), 100))   # never trust inputs from an AI client
    return read_log_tail(LOG_DIR, node, n)


if __name__ == "__main__":
    mcp.run(transport="stdio")   # stdio transport by default