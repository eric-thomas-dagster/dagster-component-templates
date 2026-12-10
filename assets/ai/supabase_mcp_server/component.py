"""SupabaseMcpServerComponent -- Supabase projects as agent tools: SQL, schema, logs, edge functions, docs.

Runs `npx -y @supabase/mcp-server-supabase` over stdio with a Supabase personal access token
(access_token_env_var -> SUPABASE_ACCESS_TOKEN).

Defaults follow Supabase's own advice for projects with real data: read_only (SQL runs as a read-only Postgres
user), scoped to one project_ref (account-level tools such as list_projects disappear), and `features` to limit
tool groups (account, docs, database, debugging, development, functions, storage, branching).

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

DEFAULT_INSTRUCTIONS = 'Inspect the schema (list_tables) before writing SQL. Prefer read queries; never run destructive statements unless the user asked.'


class SupabaseMcpServerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers Supabase's official MCP server (@supabase/mcp-server-supabase) so agents can inspect and query a Supabase project: list tables, run SQL, read logs and advisors, search Supabase docs, and (when allowed) manage migrations, edge functions, storage and branches. Read-only and scoped to one project by default."""

    resource_key: str = Field(default='supabase_mcp', description="Resource key agents reference via server_resource_key.")
    project_ref: Optional[str] = Field(default=None, description="Scope the server to this project (Project ID in project settings). Strongly recommended.")
    read_only: bool = Field(default=True, description="Read-only: SQL runs as a read-only Postgres user and write tools are hidden.")
    features: Optional[List[str]] = Field(default=None, description="Tool groups to enable: account, docs, database, debugging, development, functions, storage, branching. Default: the server's own default set.")
    access_token_env_var: str = Field(default="SUPABASE_ACCESS_TOKEN", description="Env var holding a Supabase personal access token.", json_schema_extra={"ui:widget": "env_var"})
    package_version: str = Field(default="latest", description="@supabase/mcp-server-supabase version.")
    npx_command: Optional[str] = Field(default=None, description="npx to run (default: found on PATH).")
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
        bad = sorted(set(self.features or []) - {"account", "docs", "database", "debugging", "development", "functions", "storage", "branching"})
        if bad:
            raise ValueError(f"unknown features {bad}")
        if self.project_ref and "account" in (self.features or []):
            raise ValueError("the account feature group can't be used when the server is scoped to a project_ref")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Supabase MCP Server', editable=True)

    def server_config(self) -> Dict:
        """The MCP server spec (type + command/url + env) this component registers."""
        cmd = [_msw_runner("npx", self.npx_command), "-y", f"@supabase/mcp-server-supabase@{self.package_version}"]
        if self.project_ref:
            cmd.append(f"--project-ref={self.project_ref}")
        if self.read_only:
            cmd.append("--read-only")
        if self.features:
            cmd.append("--features=" + ",".join(self.features))
        return dict(type="stdio", command=cmd + list(self.extra_args or []), env_from={"SUPABASE_ACCESS_TOKEN": self.access_token_env_var})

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
