"""TavilyTools limits against a fake Tavily HTTP layer: every refusal happens before any request is sent (no credits
spent), blocked domains never reach the model, and errors come back as {"error": ...}, never a crash."""
import json

import pytest


def test_search_sends_fixed_depth_and_capped_results_and_filters_blocked_domains(make_tools, fake):
    t = make_tools(search_depth="basic", max_results=3, blocked_domains=["spam.example.com"])
    out = t.call("web_search", {"query": "dagster release", "max_results": 50, "include_answer": True})

    body = fake.calls[0]["json"]
    assert fake.calls[0]["url"] == "https://api.tavily.com/search"
    assert fake.calls[0]["headers"]["Authorization"] == "Bearer tvly-test"
    assert body["search_depth"] == "basic" and body["max_results"] == 3        # model asked for 50
    assert body["exclude_domains"] == ["spam.example.com"]
    assert [r["url"] for r in out["results"]] == ["https://dagster.io/blog/1-13"]  # blocked result dropped
    assert out["answer"] == "Dagster 1.13 is out."


def test_allowed_domains_restrict_search_and_can_only_be_narrowed(make_tools, fake):
    t = make_tools(allowed_domains=["https://www.dagster.io/"])
    t.call("web_search", {"query": "assets"})
    assert fake.calls[0]["json"]["include_domains"] == ["dagster.io"]
    out = t.call("web_search", {"query": "assets", "include_domains": ["evil.com"]})
    assert "outside allowed_domains" in out["error"] and len(fake.calls) == 1
    t.call("web_search", {"query": "assets", "include_domains": ["docs.dagster.io"]})   # a subdomain narrows: fine
    assert fake.calls[1]["json"]["include_domains"] == ["docs.dagster.io"]


@pytest.mark.parametrize("args, fragment", [
    ({"query": ""}, "query is required"),
    ({"query": "x" * 401}, "over 400"),
    ({"query": "x", "topic": "sports"}, "not allowed"),
    ({"query": "x", "time_range": "decade"}, "time_range"),
])
def test_bad_searches_are_refused_without_spending_a_call(make_tools, fake, args, fragment):
    t = make_tools()
    assert fragment in t.call("web_search", args)["error"]
    assert fake.calls == [] and t.calls_made == 0


def test_call_budget_is_enforced(make_tools, fake):
    t = make_tools(max_calls_per_server=2)
    t.call("web_search", {"query": "a"})
    t.call("web_search", {"query": "b"})
    assert "max_calls_per_server" in t.call("web_search", {"query": "c"})["error"]
    assert len(fake.calls) == 2


def test_extract_checks_every_url_first_and_clips_content(make_tools, fake):
    t = make_tools(blocked_domains=["spam.example.com"], max_extract_urls=3, max_content_chars=100)
    out = t.call("extract_urls", {"urls": ["https://spam.example.com/x", "https://dagster.io/a"]})
    assert "spam.example.com is in blocked_domains" in out["error"] and fake.calls == []
    assert "max_extract_urls" in t.call("extract_urls", {"urls": [f"https://a.com/{i}" for i in range(4)]})["error"]
    assert "not an http(s) URL" in t.call("extract_urls", {"urls": ["file:///etc/passwd"]})["error"]

    out = t.call("extract_urls", {"urls": ["https://dagster.io/a", "https://dagster.io/b"], "query": "assets"})
    assert fake.calls[0]["json"] == {"urls": ["https://dagster.io/a", "https://dagster.io/b"], "extract_depth": "basic",
                                     "format": "markdown", "query": "assets"}
    assert out["pages"][0]["content"].endswith("[... clipped at 100 chars]")
    assert out["failed"] == [{"url": "https://dagster.io/b", "error": "timeout"}]


def test_allowed_domains_also_gate_extract(make_tools, fake):
    out = make_tools(allowed_domains=["dagster.io"]).call("extract_urls", {"urls": ["https://notdagster.io/x"]})
    assert "not in allowed_domains" in out["error"]


@pytest.mark.parametrize("status, fragment", [(401, "refused the API key"), (429, "rate limit"), (500, "HTTP 500")])
def test_api_errors_are_readable(make_tools, fake, status, fragment):
    fake.status = status
    assert fragment in make_tools().call("web_search", {"query": "x"})["error"]


def test_missing_key_and_allow_list(mod, fake):
    assert "no Tavily API key" in mod.TavilyTools(api_key="", http=fake).call("web_search", {"query": "x"})["error"]
    t = mod.TavilyTools(api_key="k", http=fake, allow=["web_search"])
    assert t.tool_names() == ["web_search"]
    assert "not allowed" in t.call("extract_urls", {"urls": ["https://a.com"]})["error"]


def test_component_registers_resource_and_mcp_server(mod, monkeypatch):
    monkeypatch.setenv("TAVILY_API_KEY", "tvly-live")
    c = mod.TavilyToolServerComponent(blocked_domains="spam.com, ads.com", max_results=4, mcp_server_resource_key="web_mcp")
    defs = c.build_defs(None)
    dumped = defs.resources["web_mcp"].model_dump()
    settings = json.loads(dumped["env"]["TAVILY_TOOLS_SETTINGS"])
    assert settings["blocked_domains"] == ["spam.com", "ads.com"] and settings["max_results"] == 4
    assert dumped["env"]["TAVILY_API_KEY"] == "tvly-live"                       # live passthrough, not in YAML
    assert "tavily_tools" in defs.resources
    with pytest.raises(Exception, match="unknown tool"):
        mod.TavilyToolServerComponent(allow=["web_search", "crawl_everything"])
