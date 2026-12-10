"""End to end: agentic_pipeline's tool_use_loop -> this component's REAL stdio MCP server (registered via
mcp_server_resource_key, referenced via server_resource_key) -> a local fake Tavily HTTP server. Only the LLM is
scripted (agentic_pipeline's own FakeLiteLLM) and Tavily is a local http.server; the MCP transport, the resource
wiring and the tool limits are all real."""
import importlib.util
import json
import pathlib
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import dagster as dg
import pytest

pytest.importorskip("mcp")

HERE = pathlib.Path(__file__).resolve().parent
SERVER_PY = str(HERE.parent / "component.py")
AP_TESTS = HERE.parent.parent / "agentic_pipeline" / "tests"


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def fake_tavily_http():
    seen = []

    class H(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            seen.append({"path": self.path, "auth": self.headers.get("Authorization"), "body": body})
            payload = {"results": [
                {"title": "Q3 results", "url": "https://acme.com/q3", "content": "Revenue grew 12%", "score": 0.8},
                {"title": "Blocked", "url": "https://spam.com/x", "content": "spam", "score": 0.7}]}
            data = json.dumps(payload).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_port}", seen
    srv.shutdown()


def test_tool_use_loop_searches_through_the_registered_tool_server(monkeypatch, fake_tavily_http):
    base_url, seen = fake_tavily_http
    ap_conftest = _load("ap_tests_conftest", AP_TESTS / "conftest.py")
    fake_llm = ap_conftest.FakeLiteLLM()
    monkeypatch.setitem(sys.modules, "litellm", fake_llm)
    monkeypatch.setenv("OPENAI_API_KEY", "k")
    monkeypatch.setenv("TAVILY_API_KEY", "tvly-e2e")
    ap = ap_conftest.load_component_module()
    tv = _load("tavily_tool_server_component_e2e", SERVER_PY)

    tool_defs = tv.TavilyToolServerComponent(api_base_url=base_url, blocked_domains=["spam.com"], max_results=3,
                                             mcp_server_resource_key="web_mcp").build_defs(None)
    registered = tool_defs.resources["web_mcp"]
    # The registered command is `python -m <package module>`; this checkout isn't pip-installed, so run the same
    # file directly. Everything else (env, settings, key passthrough) is what the component registered.
    web_mcp = tv._McpServerShapeResource(name=registered.name, type="stdio", command=[sys.executable, SERVER_PY],
                                         env=registered.env, live_env_passthrough=registered.live_env_passthrough)

    fake_llm.reply("", tool_calls=[ap_conftest.tool_call("web_mcp__web_search", {"query": "acme q3 earnings", "max_results": 10})])
    fake_llm.reply("Acme's revenue grew 12% in Q3.")

    pipeline = ap.AgenticPipelineComponent(
        asset_name_prefix="r", source={"kind": "literal", "text": "How did Acme do in Q3?"},
        steps=[{"id": "research", "op": "tool_use_loop", "model": "gpt-4o-mini", "api_key_env_var": "OPENAI_API_KEY",
                "mcp_servers": [{"server_resource_key": "web_mcp"}], "max_iterations": 3}],
        outputs={"assets": ["research"]},
    )
    result = dg.materialize(pipeline.build_defs(None).assets, resources={"web_mcp": web_mcp}, raise_on_error=False)
    assert result.success, [e.event_specific_data.error.message for e in result.get_step_failure_events()]

    offered = [t["function"]["name"] for t in fake_llm.calls[0]["tools"]]
    assert "web_mcp__web_search" in offered and "web_mcp__extract_urls" in offered

    (req,) = seen                                                     # one real HTTP call reached "Tavily"
    assert req["path"] == "/search" and req["auth"] == "Bearer tvly-e2e"
    assert req["body"]["max_results"] == 3 and req["body"]["exclude_domains"] == ["spam.com"]

    tool_msg = [m for m in fake_llm.calls[1]["messages"] if m.get("role") == "tool"][0]
    assert "acme.com/q3" in str(tool_msg["content"]) and "spam.com" not in str(tool_msg["content"])
