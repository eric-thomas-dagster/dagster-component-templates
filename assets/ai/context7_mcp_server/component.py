"""Context7McpServerComponent -- Up-to-date library and API documentation for agents, via Context7's MCP server.

Context7 (Upstash) serves current, version-specific docs and code examples for thousands of libraries. Agents
call `resolve-library-id` (find the library) then `query-docs` (named `get-library-docs` in older versions) before
writing code against an API, instead of trusting stale training data.

transport: http (default) -- the hosted endpoint https://mcp.context7.com/mcp, with the API key sent as the
`CONTEXT7_API_KEY` header from api_key_env_var. transport: stdio -- `npx -y @upstash/context7-mcp`, which works
without a key at lower rate limits. A free key from context7.com raises the limits.

Any mcp_servers-aware component -- agentic_pipeline (tool_use_loop, mcp_call), anthropic_agent, openai_agent,
litellm_agent, gemini_agent -- references the registered resource via `server_resource_key`.
"""
from typing import Dict, List, Literal, Optional  # noqa: F401

import dagster as dg
from pydantic import Field, model_validator  # noqa: F401

# BEGIN mcp server wrapper (inlined per component; keep copies identical -- see tests/test_<component>.py drift test)
import os as _msw_os  # noqa: E402
import shutil as _msw_shutil  # noqa: E402
import sys as _msw_sys  # noqa: E402
from typing import Dict as _Dict, List as _List, Literal as _Literal, Optional as _Optional  # noqa: E402

import dagster as _msw_dg  # noqa: E402


class _McpServerShapeResource(_msw_dg.ConfigurableResource):
    """MCPServerResource-shaped resource. `env_from` maps an env var the server expects to the env var that holds the
    value on the worker; it is resolved when a consumer reads the resource (model_dump), so secrets never sit in the
    definitions or the UI."""

    name: str
    type: _Literal["http", "sse", "stdio"] = "stdio"
    command: _Optional[_List[str]] = None
    url: _Optional[str] = None
    env: _Optional[_Dict[str, str]] = None
    headers: _Optional[_Dict[str, str]] = None
    headers_env: _Optional[_Dict[str, str]] = None
    instructions: _Optional[str] = None
    env_from: _Optional[_Dict[str, str]] = None

    def model_dump(self, *args, **kwargs):
        dumped = super().model_dump(*args, **kwargs)
        env_from = dumped.pop("env_from", None)
        if dumped.get("type") == "stdio" and env_from:
            env = dict(dumped.get("env") or {})
            for target, source in env_from.items():
                value = _msw_os.environ.get(source)
                if value:
                    env[target] = value
            dumped["env"] = env or None
        return dumped


def _msw_runner(name: str, override: _Optional[str] = None) -> str:
    """Full path of npx / uvx / docker (npx.cmd on Windows), so a stdio client can start it without a shell."""
    if override:
        return override
    found = _msw_shutil.which(name)
    if found:
        return found
    return f"{name}.cmd" if _msw_sys.platform == "win32" and name == "npx" else name
# END mcp server wrapper

DEFAULT_INSTRUCTIONS = 'Before writing code that uses a library or API, call resolve-library-id, then fetch its docs (query-docs) for the exact topic. Prefer these docs over memory.'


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


class Context7McpServerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers Upstash's Context7 MCP server so agents fetch current, version-specific documentation and code examples for libraries, frameworks and APIs (resolve-library-id, query-docs) instead of relying on training data. Hosted HTTP endpoint with an API key header, or the npx stdio server."""

    resource_key: str = Field(default='context7', description="Resource key agents reference via server_resource_key.")
    transport: Literal["http", "stdio"] = Field(default="http", description="http: hosted endpoint with the API key header. stdio: npx package (no key, lower rate limits).")
    connection_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Context7 login in this project (a service_login_resource component). It fills in whichever of these are left empty: api_key_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_key_env_var: Optional[str] = Field(default="CONTEXT7_API_KEY", description="http: env var holding the Context7 API key (sent as the CONTEXT7_API_KEY header). Optional, raises rate limits.", json_schema_extra={"ui:widget": "env_var"})
    url: str = Field(default="https://mcp.context7.com/mcp", description="http: endpoint URL.")
    package_version: str = Field(default="latest", description="stdio: @upstash/context7-mcp version.")
    npx_command: Optional[str] = Field(default=None, description="stdio: npx to run (default: found on PATH).")
    extra_args: Optional[List[str]] = Field(default=None, description="Any other server flags, passed through as-is.")
    env: Optional[Dict[str, str]] = Field(default=None, description="Extra literal environment variables for the server process (no secrets).")
    env_from: Optional[Dict[str, str]] = Field(
        default=None, description="More env vars for the server, as {VAR_THE_SERVER_READS: VAR_ON_YOUR_WORKER}; values are read at call time.")
    instructions: Optional[str] = Field(default=DEFAULT_INSTRUCTIONS, description="Usage guidance appended to the system prompt of every agent that references this server.")

    @model_validator(mode="before")
    @classmethod
    def _coerce(cls, data):
        if isinstance(data, dict):
            data = dict(data)
            for k in ("servers", "features", "extra_args"):
                if isinstance(data.get(k), str):
                    data[k] = data[k].split() if k == "extra_args" else [x.strip() for x in data[k].split(",") if x.strip()]
        return data

    @model_validator(mode="after")
    def _check(self):
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Context7 MCP Server', editable=True)

    def server_config(self) -> Dict:
        """The MCP server spec (type + command/url + env) this component registers."""
        if self.transport == "http":
            return dict(type="http", url=self.url, headers_env={"CONTEXT7_API_KEY": self.api_key_env_var} if self.api_key_env_var else None)
        return dict(type="stdio", command=[_msw_runner("npx", self.npx_command), "-y", f"@upstash/context7-mcp@{self.package_version}", *(self.extra_args or [])])

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"api_key_env_var": "secret_env_var"}, service="Context7", key="connection_resource_key")
        spec = self.server_config()
        env = {**(spec.get("env") or {}), **(self.env or {})} or None
        env_from = {**(spec.get("env_from") or {}), **(self.env_from or {})} or None
        resource = _McpServerShapeResource(
            name=self.resource_key, type=spec["type"], command=spec.get("command"), url=spec.get("url"),
            headers_env=spec.get("headers_env"), env=env, env_from=env_from, instructions=self.instructions)
        return dg.Definitions(resources={self.resource_key: resource})

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""
