"""Launch component.py as a real stdio MCP server and call it with the real `mcp` client
library -- not a mock. Required for every MCP-importing component (see
tests/test_mcp_components_inventory.py)."""
import asyncio
import json
import os
import sys

import networkx as nx
import pytest

mcp = pytest.importorskip("mcp")
from mcp import ClientSession, StdioServerParameters  # noqa: E402
from mcp.client.stdio import stdio_client  # noqa: E402

HERE = __import__("pathlib").Path(__file__).resolve().parent
SERVER = str(HERE.parent / "component.py")


@pytest.fixture()
def graph_path(tmp_path):
    path = str(tmp_path / "kg.json")
    g = nx.MultiDiGraph()
    g.add_node("Acme Corp", type="ORG", aliases=["Acme Corp"], mention_count=1)
    g.add_node("Seattle", type=None, aliases=["Seattle"], mention_count=1)
    g.add_edge("Acme Corp", "Seattle", relation="headquarters", confidence=0.9, mention_count=1,
               chunk_ids=["c1"], source_ids=["d1"], content_hashes=["h1"], evidences=["ev1"],
               conflict_group_id="g1", conflict_status="sole", competing_objects=[])
    data = nx.node_link_data(g, edges="edges")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f)
    return path


def _run(coro_fn, env_extra):
    env = {**os.environ, **env_extra}
    params = StdioServerParameters(command=sys.executable, args=[SERVER], env=env)

    async def go():
        async with stdio_client(params) as (r, w):
            async with ClientSession(r, w) as s:
                await s.initialize()
                return await coro_fn(s)
    return asyncio.run(asyncio.wait_for(go(), 90))


def _json(res):
    return json.loads(res.content[0].text)


def test_stdio_server_lists_and_serves_capture_triple(graph_path):
    async def body(s):
        names = sorted(t.name for t in (await s.list_tools()).tools)
        result = _json(await s.call_tool("capture_triple", {
            "subject": "Acme Corp", "relation": "headquarters", "object": "Austin",
            "evidence": "customer said Austin now", "source": "chat",
        }))
        return names, result

    names, result = _run(body, {"KNOWLEDGE_GRAPH_CAPTURE_PROVIDER": "networkx", "KNOWLEDGE_GRAPH_CAPTURE_PATH": graph_path})
    assert names == ["capture_text", "capture_triple"]
    assert result["written"] is True
    # Seattle already had 1 mention (from the fixture); this capture is Austin's 1st -- tie,
    # Seattle (seen first in the existing lookup) keeps majority.
    assert result["conflict_status"] == "minority"
    assert result["competing_objects"] == [{"object": "Seattle", "mention_count": 1, "status": "majority"}]

    # confirm it was actually persisted to disk, not just returned
    with open(graph_path, encoding="utf-8") as f:
        data = json.load(f)
    g = nx.node_link_graph(data, directed=True, multigraph=True, edges="edges")
    assert g.has_edge("Acme Corp", "Austin")


def test_stdio_server_validates_entity_schema_fields_via_env_var(graph_path):
    """KNOWLEDGE_GRAPH_CAPTURE_ENTITY_SCHEMA (JSON-encoded) is how the standalone stdio server
    picks up entity_schema -- same path a real mcp_server_resource_key-spawned process uses."""
    entity_schema = {"Hypothesis": {"fields": {"domain": {"type": "string", "required": True}}}}

    async def body(s):
        return _json(await s.call_tool("capture_triple", {
            "subject": "Hyp1", "relation": "r", "object": "ObjX", "subject_type": "Hypothesis",
            "subject_fields": {"domain": "biology", "unused": "dropped"},
        }))

    result = _run(body, {
        "KNOWLEDGE_GRAPH_CAPTURE_PROVIDER": "networkx", "KNOWLEDGE_GRAPH_CAPTURE_PATH": graph_path,
        "KNOWLEDGE_GRAPH_CAPTURE_ENTITY_SCHEMA": json.dumps(entity_schema),
    })
    assert result["written"] is True
    with open(graph_path, encoding="utf-8") as f:
        data = json.load(f)
    g = nx.node_link_graph(data, directed=True, multigraph=True, edges="edges")
    assert g.nodes["Hyp1"]["fields"] == {"domain": "biology"}  # "unused" silently dropped


def test_stdio_server_lists_and_serves_capture_text(graph_path):
    """Real stdio round-trip for capture_text. Doesn't exercise the live LLM extraction call
    itself (that would need a real paid API call from inside the spawned subprocess, which
    in-process monkeypatching can't reach) -- instead proves the tool is genuinely wired into
    the stdio server end to end by exercising its real, deterministic `model` config-validation
    path, the same way test_stdio_server_missing_field_is_a_real_isError_result below proves
    capture_triple's own validation is live. capture_text's own LLM-extraction logic is unit
    tested directly (in-process, litellm.completion mocked) in
    test_knowledge_graph_capture_server.py."""
    async def body(s):
        names = sorted(t.name for t in (await s.list_tools()).tools)
        return names, await s.call_tool("capture_text", {"text": "Acme Corp is headquartered in Austin."})

    names, res = _run(body, {"KNOWLEDGE_GRAPH_CAPTURE_PROVIDER": "networkx", "KNOWLEDGE_GRAPH_CAPTURE_PATH": graph_path})
    assert names == ["capture_text", "capture_triple"]
    assert getattr(res, "is_error", None) or getattr(res, "isError", None)
    assert "model" in res.content[0].text


def test_stdio_server_missing_field_is_a_real_isError_result(graph_path):
    """A tool-level failure (missing required field) must come back as a REAL isError result, not
    a quiet non-error {"error": ...} dict an agent loop's failed-call accounting would miss."""
    async def body(s):
        return await s.call_tool("capture_triple", {"subject": "", "relation": "headquarters", "object": "Austin"})

    res = _run(body, {"KNOWLEDGE_GRAPH_CAPTURE_PROVIDER": "networkx", "KNOWLEDGE_GRAPH_CAPTURE_PATH": graph_path})
    assert getattr(res, "is_error", None) or getattr(res, "isError", None)
    assert "subject" in res.content[0].text


def test_stdio_server_capture_triple_with_valid_at(graph_path):
    """A real stdio round-trip exercising the new valid_at parameter -- Austin's explicit
    valid_at is later than Seattle's implicit (no valid_at given anywhere upstream, so the
    fixture's Seattle edge has no timestamps at all) -- missing timestamp data on one side of
    the group means this still falls back to mention_count, not recency; this proves `valid_at`
    is accepted and threaded through over the real stdio transport, not that it always wins."""
    async def body(s):
        return _json(await s.call_tool("capture_triple", {
            "subject": "Acme Corp", "relation": "headquarters", "object": "Austin",
            "valid_at": "2024-06-01T00:00:00+00:00",
        }))

    result = _run(body, {"KNOWLEDGE_GRAPH_CAPTURE_PROVIDER": "networkx", "KNOWLEDGE_GRAPH_CAPTURE_PATH": graph_path})
    assert result["written"] is True
    assert result["timestamp_basis"] == "mention_count"  # Seattle has no timestamps -> not all-present
    with open(graph_path, encoding="utf-8") as f:
        data = json.load(f)
    g = nx.node_link_graph(data, directed=True, multigraph=True, edges="edges")
    assert g.get_edge_data("Acme Corp", "Austin")[0]["timestamps"] == ["2024-06-01T00:00:00+00:00"]


def test_stdio_server_rejects_unparseable_valid_at(graph_path):
    async def body(s):
        return await s.call_tool("capture_triple", {
            "subject": "Acme Corp", "relation": "headquarters", "object": "Austin", "valid_at": "not-a-date",
        })

    res = _run(body, {"KNOWLEDGE_GRAPH_CAPTURE_PROVIDER": "networkx", "KNOWLEDGE_GRAPH_CAPTURE_PATH": graph_path})
    assert getattr(res, "is_error", None) or getattr(res, "isError", None)
    assert "valid_at" in res.content[0].text
