import asyncio
import os
import sys

import anthropic
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

client = anthropic.AsyncAnthropic()   # reads ANTHROPIC_API_KEY
MODEL = "claude-sonnet-5-5"

CATEGORIES = ["no_fault", "follower_crash", "leader_crash", "quorum_lost", "hung_node"]

SYSTEM = """..."""   # <- keep your existing SYSTEM prompt exactly as it is

SERVER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "mcp_server.py")

# Stays local: it's how this agent reports its answer, not a cluster capability.
SUBMIT_TOOL = {
    "name": "submit_diagnosis",
    "description": "Submit the final diagnosis.",
    "input_schema": {"type": "object",
                     "properties": {"category": {"type": "string", "enum": CATEGORIES},
                                    "explanation": {"type": "string"}},
                     "required": ["category", "explanation"]},
}


def _to_claude_tool(tool):
    """Convert an MCP tool definition into the Claude API's tool format."""
    return {"name": tool.name,
            "description": tool.description or "",
            "input_schema": tool.input_schema}


def _result_text(result):
    """Flatten an MCP tool result into text for Claude."""
    text = "".join(getattr(part, "text", "") for part in result.content)
    return f"error: {text}" if result.is_error else text


async def _run_agent(cluster, max_turns=8):
    # Launch the MCP server as a subprocess and tell it where this run's logs are.
    params = StdioServerParameters(
        command=sys.executable,
        args=[SERVER],
        env={**os.environ, "RAFT_LOG_DIR": cluster.dir},
    )
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()

            # Discover tools from the server instead of hard-coding them.
            listed = await session.list_tools()
            tools = [_to_claude_tool(t) for t in listed.tools] + [SUBMIT_TOOL]

            messages = [{"role": "user", "content":
                         "A user reported possible problems with the cluster. "
                         "Investigate and report what, if anything, is wrong."}]
            tool_calls = 0
            for _ in range(max_turns):
                resp = await client.messages.create(model=MODEL, max_tokens=1024, system=SYSTEM,
                                                    tools=tools, messages=messages)
                messages.append({"role": "assistant", "content": resp.content})
                if resp.stop_reason != "tool_use":
                    break
                results = []
                for block in resp.content:
                    if block.type != "tool_use":
                        continue
                    if block.name == "submit_diagnosis":
                        return {"category": block.input.get("category"),
                                "explanation": block.input.get("explanation", ""),
                                "tool_calls": tool_calls}
                    tool_calls += 1
                    # Forward the call to the MCP server.
                    result = await session.call_tool(block.name, block.input)
                    results.append({"type": "tool_result", "tool_use_id": block.id,
                                    "content": _result_text(result)})
                messages.append({"role": "user", "content": results})
            return {"category": None, "explanation": "no diagnosis submitted",
                    "tool_calls": tool_calls}


def run_agent(cluster, max_turns=8):
    """Same signature as before, so eval.py doesn't change."""
    return asyncio.run(_run_agent(cluster, max_turns))