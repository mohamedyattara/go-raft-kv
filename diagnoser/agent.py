import json
import anthropic
from cluster import NODES

client = anthropic.Anthropic()   # reads ANTHROPIC_API_KEY
MODEL = "claude-sonnet-5-5"      # swap if your account uses a different model string

CATEGORIES = ["no_fault", "follower_crash", "leader_crash", "quorum_lost", "hung_node"]

SYSTEM = """You are diagnosing a 3-node Raft key-value cluster (node-1, node-2, node-3).
Use the tools to investigate, then call submit_diagnosis exactly once.

Categories:
- no_fault: all nodes respond, exactly one leader, terms agree.
- follower_crash: a follower's process is dead (connection refused); the leader is unaffected.
- leader_crash: the leader's process is dead (connection refused); the survivors held a new election.
- quorum_lost: two or more nodes are dead, so no leader can be elected.
- hung_node: a node accepts connections but never responds (timeouts); the process is alive but frozen.

Base your answer on evidence from the tools. Do not guess."""

TOOLS = [
    {
        "name": "get_status",
        "description": "Query a node's /status endpoint (role, term, commit index, log length). "
                       "Returns an error string if the node is unreachable.",
        "input_schema": {"type": "object",
                         "properties": {"node": {"type": "string", "enum": list(NODES)}},
                         "required": ["node"]},
    },
    {
        "name": "get_recent_logs",
        "description": "Return the last n lines of a node's log file (works even if the node is dead).",
        "input_schema": {"type": "object",
                         "properties": {"node": {"type": "string", "enum": list(NODES)},
                                        "n": {"type": "integer", "minimum": 1, "maximum": 100}},
                         "required": ["node"]},
    },
    {
        "name": "submit_diagnosis",
        "description": "Submit the final diagnosis.",
        "input_schema": {"type": "object",
                         "properties": {"category": {"type": "string", "enum": CATEGORIES},
                                        "explanation": {"type": "string"}},
                         "required": ["category", "explanation"]},
    },
]


def _dispatch(cluster, name, args):
    node = args.get("node")
    if node not in NODES:
        return f"unknown node: {node}"
    if name == "get_status":
        return json.dumps(cluster.status(node))
    if name == "get_recent_logs":
        return cluster.tail_logs(node, min(int(args.get("n", 30)), 100))
    return f"unknown tool: {name}"


def run_agent(cluster, max_turns=8):
    messages = [{"role": "user", "content":
                 "A user reported possible problems with the cluster. "
                 "Investigate and report what, if anything, is wrong."}]
    tool_calls = 0
    for _ in range(max_turns):
        resp = client.messages.create(model=MODEL, max_tokens=1024, system=SYSTEM,
                                      tools=TOOLS, messages=messages)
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
            results.append({"type": "tool_result", "tool_use_id": block.id,
                            "content": _dispatch(cluster, block.name, block.input)})
        messages.append({"role": "user", "content": results})
    return {"category": None, "explanation": "no diagnosis submitted", "tool_calls": tool_calls}