"""TavilyToolServerComponent -- live web search and page extraction (Tavily) as agent tools, with cost and domain
limits enforced in code.

`tavily_ingestion` runs FIXED queries on a schedule and lands rows (good for RAG corpora). This component is the
other half: an agent decides what to search for, mid-reasoning, and reads the results right away.

Same dual-mode shape as github_pr_tools / alpaca_trading_tools:
  1. An importable toolset (`TavilyTools`), registered as a Dagster resource under `resource_key`.
  2. A self-contained stdio MCP server: `python -m <dotted.path.to.this.module>` (or `python component.py`).
`mcp_server_resource_key`, if set, ALSO registers a stdio MCP-server-shaped resource, so agentic_pipeline's
`tool_use_loop` / `mcp_call` -- and anthropic_agent / openai_agent / litellm_agent / gemini_agent, or any other
mcp_servers-aware component -- reference it via `server_resource_key`.

Tools:
  web_search(query, max_results=5, topic="general", time_range=None, include_domains=None, exclude_domains=None,
             include_answer=False)
      -- ranked results: title, url, content snippet, score, published_date (+ a short answer if asked).
  extract_urls(urls, query=None)
      -- the full readable content of up to max_extract_urls pages (markdown), optionally narrowed to `query`.

Limits (the model can read them via get_limits() but cannot change them):
  max_calls_per_server (per server process; agentic_pipeline starts one per step run), max_results (cap on
  web_search's max_results), search_depth (fixed: basic/advanced/fast/ultra-fast -- advanced costs 2 credits),
  allowed_topics, allowed_domains (if set, search is restricted to them and extract refuses anything else),
  blocked_domains (always excluded from search, refused by extract), max_extract_urls, max_content_chars (per
  result, so one huge page can't flood the context window).
"""
import json
import os
import sys
from typing import Any, Callable, Dict, List, Literal, Optional
from urllib.parse import urlparse

import dagster as dg
from pydantic import Field, model_validator

TAVILY_URL = "https://api.tavily.com"
ALL_TOOLS = ("web_search", "extract_urls", "get_limits")
_TIME_RANGES = ("day", "week", "month", "year")


class TavilyToolError(Exception):
    """A refused or failed call -- returned to the agent as {"error": message}, never a crash."""


def _host(url_or_domain: str) -> str:
    s = (url_or_domain or "").strip().lower()
    host = urlparse(s).hostname if "://" in s else s.split("/")[0]
    return (host or "").removeprefix("www.")


def _domain_match(host: str, domains: List[str]) -> bool:
    """`example.com` matches example.com and any subdomain (docs.example.com), not notexample.com."""
    return any(host == d or host.endswith("." + d) for d in domains)


class TavilyTools:
    """The toolset. `http` is injectable (tests); by default it is requests.post."""

    def __init__(
        self, *, api_key: str, search_depth: str = "basic", max_results: int = 5,
        allowed_topics: Optional[List[str]] = None, allowed_domains: Optional[List[str]] = None,
        blocked_domains: Optional[List[str]] = None, max_calls_per_server: int = 30, max_extract_urls: int = 5,
        max_content_chars: int = 4000, allow: Optional[List[str]] = None, max_result_chars: int = 40000,
        api_base_url: str = TAVILY_URL, http: Optional[Callable[..., Any]] = None,
    ):
        self.api_key = api_key
        self.api_base_url = (api_base_url or TAVILY_URL).rstrip("/")
        self.search_depth = search_depth
        self.max_results = max(1, min(int(max_results), 20))
        self.allowed_topics = list(allowed_topics or ["general", "news", "finance"])
        self.allowed_domains = [_host(d) for d in allowed_domains] if allowed_domains else None
        self.blocked_domains = [_host(d) for d in (blocked_domains or [])]
        self.max_calls_per_server = int(max_calls_per_server)
        self.max_extract_urls = max(1, min(int(max_extract_urls), 20))
        self.max_content_chars = int(max_content_chars)
        self.allow = set(allow) if allow else set(ALL_TOOLS)
        self.max_result_chars = int(max_result_chars)
        self.calls_made = 0
        if http is None:
            import requests
            http = requests.post
        self._http = http

    # ── plumbing ──────────────────────────────────────────────────────────────────────────────────────────────────
    def tool_names(self) -> List[str]:
        return [t for t in ALL_TOOLS if t in self.allow]

    def call(self, tool: str, args: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Dispatch one tool call. Never raises: a refusal or failure comes back as {"error": message}."""
        if tool not in self.allow:
            return {"error": f"tool {tool!r} is not allowed here; allowed: {self.tool_names()}"}
        fn = getattr(self, f"t_{tool}", None)
        if fn is None:
            return {"error": f"unknown tool {tool!r}"}
        try:
            return self._fit(fn(**(args or {})))
        except TavilyToolError as e:
            return {"error": str(e)}
        except TypeError as e:
            return {"error": f"bad arguments for {tool}: {e}"}
        except Exception as e:  # network / API errors: report, don't crash the agent loop
            return {"error": f"{tool} failed: {type(e).__name__}: {e}"}

    def _fit(self, result: Dict[str, Any]) -> Dict[str, Any]:
        text = json.dumps(result, default=str)
        if len(text) <= self.max_result_chars:
            return result
        return {"truncated": True, "max_result_chars": self.max_result_chars, "partial": text[: self.max_result_chars]}

    def _spend(self) -> None:
        if self.calls_made >= self.max_calls_per_server:
            raise TavilyToolError(f"max_calls_per_server ({self.max_calls_per_server}) reached; answer with what you have")
        self.calls_made += 1

    def _post(self, path: str, body: Dict[str, Any]) -> Dict[str, Any]:
        if not self.api_key:
            raise TavilyToolError("no Tavily API key: set the env var named by api_key_env_var (default TAVILY_API_KEY)")
        resp = self._http(f"{self.api_base_url}{path}", headers={"Authorization": f"Bearer {self.api_key}",
                                                          "Content-Type": "application/json"}, json=body, timeout=60)
        if resp.status_code >= 400:
            try:
                detail = resp.json().get("detail") or resp.text
            except Exception:
                detail = getattr(resp, "text", "")
            if resp.status_code in (401, 403):
                raise TavilyToolError(f"Tavily refused the API key (HTTP {resp.status_code})")
            if resp.status_code == 429:
                raise TavilyToolError("Tavily rate limit or credit limit reached (HTTP 429)")
            raise TavilyToolError(f"Tavily {path} -> HTTP {resp.status_code}: {detail}")
        return resp.json()

    def _clip(self, text: Optional[str]) -> Optional[str]:
        if text is None or len(text) <= self.max_content_chars:
            return text
        return text[: self.max_content_chars] + f"\n[... clipped at {self.max_content_chars} chars]"

    def _url_allowed(self, url: str) -> Optional[str]:
        """None if allowed, else the reason."""
        host = _host(url)
        if not host or not url.lower().startswith(("http://", "https://")):
            return "not an http(s) URL"
        if _domain_match(host, self.blocked_domains):
            return f"{host} is in blocked_domains"
        if self.allowed_domains is not None and not _domain_match(host, self.allowed_domains):
            return f"{host} is not in allowed_domains"
        return None

    # ── tools ─────────────────────────────────────────────────────────────────────────────────────────────────────
    def t_get_limits(self) -> Dict[str, Any]:
        return {"max_calls_per_server": self.max_calls_per_server, "calls_made": self.calls_made,
                "max_results": self.max_results, "search_depth": self.search_depth,
                "allowed_topics": self.allowed_topics, "allowed_domains": self.allowed_domains,
                "blocked_domains": self.blocked_domains, "max_extract_urls": self.max_extract_urls,
                "max_content_chars": self.max_content_chars}

    def t_web_search(self, query: str, max_results: int = 5, topic: str = "general", time_range: Optional[str] = None,
                     include_domains: Optional[List[str]] = None, exclude_domains: Optional[List[str]] = None,
                     include_answer: bool = False) -> Dict[str, Any]:
        query = (query or "").strip()
        if not query:
            raise TavilyToolError("query is required")
        if len(query) > 400:
            raise TavilyToolError("query is over 400 characters; search for something shorter")
        if topic not in self.allowed_topics:
            raise TavilyToolError(f"topic {topic!r} not allowed; allowed: {self.allowed_topics}")
        if time_range is not None and time_range not in _TIME_RANGES:
            raise TavilyToolError(f"time_range must be one of {list(_TIME_RANGES)}")

        include = [_host(d) for d in (include_domains or []) if _host(d)]
        if self.allowed_domains is not None:  # the model may narrow the allow-list, never widen it
            bad = [d for d in include if not _domain_match(d, self.allowed_domains)]
            if bad:
                raise TavilyToolError(f"include_domains {bad} are outside allowed_domains {self.allowed_domains}")
            include = include or list(self.allowed_domains)
        exclude = sorted({_host(d) for d in (exclude_domains or []) if _host(d)} | set(self.blocked_domains))

        self._spend()
        body: Dict[str, Any] = {"query": query, "search_depth": self.search_depth, "topic": topic,
                                "max_results": max(1, min(int(max_results), self.max_results)),
                                "include_answer": bool(include_answer)}
        if time_range:
            body["time_range"] = time_range
        if include:
            body["include_domains"] = include
        if exclude:
            body["exclude_domains"] = exclude
        data = self._post("/search", body)

        results = []
        for r in data.get("results") or []:
            if self._url_allowed(r.get("url") or ""):  # belt and braces: never hand back a blocked/out-of-scope URL
                continue
            results.append({"title": r.get("title"), "url": r.get("url"), "content": self._clip(r.get("content")),
                            "score": r.get("score"), "published_date": r.get("published_date")})
        out: Dict[str, Any] = {"query": query, "results": results}
        if include_answer and data.get("answer"):
            out["answer"] = data["answer"]
        return out

    def t_extract_urls(self, urls: List[str], query: Optional[str] = None) -> Dict[str, Any]:
        if isinstance(urls, str):
            urls = [urls]
        urls = [u.strip() for u in (urls or []) if isinstance(u, str) and u.strip()]
        if not urls:
            raise TavilyToolError("urls is required (a list of http(s) URLs)")
        if len(urls) > self.max_extract_urls:
            raise TavilyToolError(f"{len(urls)} URLs requested, max_extract_urls is {self.max_extract_urls}")
        refused = {u: why for u in urls if (why := self._url_allowed(u))}
        if refused:
            raise TavilyToolError("refused: " + "; ".join(f"{u} ({w})" for u, w in refused.items()))

        self._spend()
        body: Dict[str, Any] = {"urls": urls, "extract_depth": "advanced" if self.search_depth == "advanced" else "basic",
                                "format": "markdown"}
        if query:
            body["query"] = str(query)[:400]
        data = self._post("/extract", body)
        return {
            "pages": [{"url": r.get("url"), "content": self._clip(r.get("raw_content"))} for r in data.get("results") or []],
            "failed": [{"url": f.get("url"), "error": f.get("error")} for f in data.get("failed_results") or []],
        }


def _this_module_name() -> str:
    if __spec__ is not None:
        return __spec__.name
    raise RuntimeError("tavily_tool_server's mcp_server_resource_key path must be run as `python -m <module>`; see README.md.")


class _McpServerShapeResource(dg.ConfigurableResource):
    """Minimal MCPServerResource-shaped resource -- inlined, the same copy github_pr_tools / alpaca_trading_tools carry."""

    name: str
    type: Literal["http", "sse", "stdio"] = "stdio"
    command: Optional[List[str]] = None
    url: Optional[str] = None
    env: Optional[Dict[str, str]] = None
    headers: Optional[Dict[str, str]] = None
    headers_env: Optional[Dict[str, str]] = None
    live_env_passthrough: Optional[List[str]] = None

    def model_dump(self, *args, **kwargs):
        dumped = super().model_dump(*args, **kwargs)
        passthrough = dumped.pop("live_env_passthrough", None)
        if dumped.get("type") == "stdio" and passthrough:
            env = dict(dumped.get("env") or {})
            for var_name in passthrough:
                value = os.environ.get(var_name)
                if value:
                    env[var_name] = value
            dumped["env"] = env
        return dumped


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


class TavilyToolServerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers Tavily web search + page extraction as agent tools (resource, and optionally a stdio MCP server
    resource that agentic_pipeline and the agent components reference via server_resource_key)."""

    resource_key: str = Field(default="tavily_tools", description="Resource key the toolset is registered under.")
    connection_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Tavily login in this project (a service_login_resource component). It fills in whichever of these are left empty: api_key_env_var, api_base_url.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_key_env_var: str = Field(default="TAVILY_API_KEY", description="Env var holding the Tavily API key.",
                                 json_schema_extra={"ui:widget": "env_var"})
    search_depth: Literal["basic", "advanced", "fast", "ultra-fast"] = Field(
        default="basic", description="Fixed for every search (the model can't raise it): advanced costs 2 credits per search, the others 1.")
    max_results: int = Field(default=5, description="Upper bound on results per web_search call (1-20).")
    allowed_topics: List[str] = Field(default_factory=lambda: ["general", "news", "finance"], description="Topics web_search may use.")
    allowed_domains: Optional[List[str]] = Field(
        default=None, description="If set, search is restricted to these domains (and their subdomains) and extract_urls refuses any other site.")
    blocked_domains: Optional[List[str]] = Field(default=None, description="Always excluded from search results and refused by extract_urls.")
    max_calls_per_server: int = Field(default=30, description="Search + extract calls allowed per server process (one per agent step run).")
    max_extract_urls: int = Field(default=5, description="Max URLs per extract_urls call (1-20).")
    max_content_chars: int = Field(default=4000, description="Each result's / page's content is clipped to this many characters.")
    allow: Optional[List[str]] = Field(default=None, description=f"Hard allow-list of tools (default: all). Valid: {', '.join(ALL_TOOLS)}.")
    max_result_chars: int = Field(default=40000, description="Upper bound on the serialized size of any tool result.")
    api_base_url: str = Field(default=TAVILY_URL, description="Tavily API base URL. Change only for a proxy or gateway in front of Tavily.")
    mcp_server_resource_key: Optional[str] = Field(
        default=None,
        description="If set, ALSO registers a stdio MCP-server resource under this key, so a tool_use_loop / agent component uses it via server_resource_key.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce(cls, data):
        if isinstance(data, dict):
            data = dict(data)
            for k in ("allowed_topics", "allowed_domains", "blocked_domains", "allow"):
                if isinstance(data.get(k), str):
                    data[k] = [s.strip() for s in data[k].split(",") if s.strip()]
        return data

    @model_validator(mode="after")
    def _check(self):
        if self.allow:
            bad = sorted(set(self.allow) - set(ALL_TOOLS))
            if bad:
                raise ValueError(f"unknown tool(s) in allow: {bad}; valid: {list(ALL_TOOLS)}")
        bad_topics = sorted(set(self.allowed_topics) - {"general", "news", "finance"})
        if bad_topics:
            raise ValueError(f"unknown topic(s) {bad_topics}; valid: general, news, finance")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Tavily Tool Server", editable=True)

    def _settings(self) -> Dict[str, Any]:
        return dict(search_depth=self.search_depth, max_results=self.max_results, allowed_topics=list(self.allowed_topics),
                    allowed_domains=self.allowed_domains, blocked_domains=self.blocked_domains,
                    max_calls_per_server=self.max_calls_per_server, max_extract_urls=self.max_extract_urls,
                    max_content_chars=self.max_content_chars, allow=list(self.allow) if self.allow else None,
                    max_result_chars=self.max_result_chars, api_base_url=self.api_base_url)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"api_key_env_var": "secret_env_var", "api_base_url": "base_url"}, service="Tavily", key="connection_resource_key")
        settings, key_env = self._settings(), self.api_key_env_var

        def _init(init_context):
            return TavilyTools(api_key=os.environ.get(key_env, ""), **settings)

        resources: Dict[str, Any] = {self.resource_key: dg.ResourceDefinition(
            resource_fn=_init, description="Tavily web search + extract tools for agents (limits enforced in code).")}
        if self.mcp_server_resource_key:
            resources[self.mcp_server_resource_key] = _McpServerShapeResource(
                name=self.mcp_server_resource_key, type="stdio", command=[sys.executable, "-m", _this_module_name()],
                env={"TAVILY_TOOLS_SETTINGS": json.dumps(settings), "TAVILY_TOOLS_API_KEY_ENV_VAR": key_env},
                live_env_passthrough=[key_env])
        return dg.Definitions(resources=resources)


# ── stdio MCP server entrypoint:  python -m <this module>  (or  python component.py) ────────────────────────────────
def build_mcp_server(tools: TavilyTools):
    """MCP server (official `mcp` package) exposing exactly the allowed tools. Works on mcp 1.x and 2.x."""
    try:  # mcp 2.x renamed FastMCP -> MCPServer
        from mcp.server.mcpserver import MCPServer as _Server
    except ImportError:
        from mcp.server.fastmcp import FastMCP as _Server
    try:  # must be the SDK's own ToolError, or the SDK replaces the message with a generic one (see github_pr_tools)
        from mcp.server.mcpserver.exceptions import ToolError as _SdkToolError
    except ImportError:
        from mcp.server.fastmcp.exceptions import ToolError as _SdkToolError

    mcp = _Server("tavily-tools")
    allowed = set(tools.tool_names())

    def _tool(fn):
        if fn.__name__ in allowed:
            mcp.tool()(fn)
        return fn

    def _call(name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        result = tools.call(name, args)
        if isinstance(result, dict) and "error" in result:
            raise _SdkToolError(result["error"])  # a real isError result the agent loop counts as a failed call
        return result

    @_tool
    def web_search(query: str, max_results: int = 5, topic: str = "general", time_range: str = None,
                   include_domains: list = None, exclude_domains: list = None, include_answer: bool = False) -> dict:
        """Search the web. Returns ranked results (title, url, content snippet, score, published_date).
        topic: general, news or finance. time_range: day, week, month or year. include_domains narrows to specific
        sites. Set include_answer for a short synthesized answer. Use extract_urls to read a result in full."""
        return _call("web_search", {"query": query, "max_results": max_results, "topic": topic, "time_range": time_range,
                                    "include_domains": include_domains, "exclude_domains": exclude_domains,
                                    "include_answer": include_answer})

    @_tool
    def extract_urls(urls: list, query: str = None) -> dict:
        """Read the full content of web pages (markdown). Pass `query` to keep only the parts relevant to it."""
        return _call("extract_urls", {"urls": urls, "query": query})

    @_tool
    def get_limits() -> dict:
        """The search limits in force (calls left, max results, allowed/blocked domains). They cannot be changed from here."""
        return _call("get_limits", {})

    return mcp


def main() -> None:
    """Env: TAVILY_TOOLS_SETTINGS (JSON of the component's settings; optional), TAVILY_TOOLS_API_KEY_ENV_VAR (name of
    the env var holding the key; default TAVILY_API_KEY)."""
    import logging
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(message)s")  # stdout is the MCP channel
    settings = json.loads(os.environ.get("TAVILY_TOOLS_SETTINGS") or "{}")
    key_env = os.environ.get("TAVILY_TOOLS_API_KEY_ENV_VAR", "TAVILY_API_KEY")
    build_mcp_server(TavilyTools(api_key=os.environ.get(key_env, ""), **settings)).run(transport="stdio")


if __name__ == "__main__":
    main()
