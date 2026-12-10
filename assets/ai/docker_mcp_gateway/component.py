"""DockerMcpGatewayComponent -- Docker's MCP Gateway: many containerized MCP servers from the Docker MCP Catalog behind one stdio server.

Runs `docker mcp gateway run` (Docker Desktop's MCP Toolkit, or the docker-mcp CLI plugin) over stdio. The
gateway starts each selected MCP server from the Docker MCP Catalog in its own container and exposes all their
tools through one connection. Pick servers with `servers`, a saved `profile`, or a custom `catalog`. Secrets for
the catalog servers are configured with `docker mcp secret set`, not here.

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

DEFAULT_INSTRUCTIONS = 'Tools come from several containerized servers; their names say which. Use only the ones the task needs.'


class DockerMcpGatewayComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers Docker's MCP Gateway (`docker mcp gateway run`) as one stdio MCP server that fronts any servers from the Docker MCP Catalog (each running in its own container), selected by servers, a profile or a custom catalog. One resource gives an agent many vetted, isolated tool servers."""

    resource_key: str = Field(default='docker_mcp', description="Resource key agents reference via server_resource_key.")
    servers: Optional[List[str]] = Field(default=None, description="Catalog servers to enable, e.g. [duckduckgo, fetch].")
    profile: Optional[str] = Field(default=None, description="Saved gateway profile to use.")
    catalog: Optional[str] = Field(default=None, description="Custom catalog (OCI reference or path) instead of Docker's default.")
    docker_command: Optional[str] = Field(default=None, description="docker to run (default: found on PATH).")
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
        return ComponentFormConfig(label='Docker MCP Gateway', editable=True)

    def server_config(self) -> Dict:
        """The MCP server spec (type + command/url + env) this component registers."""
        cmd = [_msw_runner("docker", self.docker_command), "mcp", "gateway", "run"]
        if self.servers:
            cmd.append("--servers=" + ",".join(self.servers))
        if self.profile:
            cmd.append(f"--profile={self.profile}")
        if self.catalog:
            cmd.append(f"--catalog={self.catalog}")
        return dict(type="stdio", command=cmd + list(self.extra_args or []))

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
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
