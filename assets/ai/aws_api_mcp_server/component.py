"""AwsApiMcpServerComponent -- AWS as agent tools via awslabs' AWS API MCP server (CLI commands, read-only by default).

Runs `uvx awslabs.aws-api-mcp-server@<version>` over stdio. Credentials follow boto3's default chain (instance
role, env vars, ~/.aws), or a named profile (AWS_API_MCP_PROFILE_NAME). read_only (default) sets
READ_OPERATIONS_ONLY=true; IAM permissions remain the real control. require_mutation_consent asks the client to
confirm each write (needs an MCP client that supports elicitation).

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

DEFAULT_INSTRUCTIONS = "Use read-only describe/list/get commands to investigate. State the account and region you looked at. Don't change resources unless the user asked."


class AwsApiMcpServerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers AWS Labs' AWS API MCP server (awslabs.aws-api-mcp-server, run with uvx) so agents can inspect and operate AWS resources through validated AWS CLI commands. Read-only by default (READ_OPERATIONS_ONLY); credentials come from the worker's normal AWS credential chain or a named profile."""

    resource_key: str = Field(default='aws_mcp', description="Resource key agents reference via server_resource_key.")
    region: str = Field(default="us-east-1", description="AWS_REGION for commands.")
    profile: Optional[str] = Field(default=None, description="Named AWS profile (AWS_API_MCP_PROFILE_NAME). Default: boto3's credential chain.")
    read_only: bool = Field(default=True, description="Only read-only AWS operations (READ_OPERATIONS_ONLY=true).")
    require_mutation_consent: bool = Field(default=False, description="Ask for explicit consent before any write (REQUIRE_MUTATION_CONSENT; client must support elicitation).")
    package_version: str = Field(default="latest", description="awslabs.aws-api-mcp-server version.")
    uvx_command: Optional[str] = Field(default=None, description="uvx to run (default: found on PATH).")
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
        return ComponentFormConfig(label='AWS API MCP Server', editable=True)

    def server_config(self) -> Dict:
        """The MCP server spec (type + command/url + env) this component registers."""
        env = {"AWS_REGION": self.region, "READ_OPERATIONS_ONLY": "true" if self.read_only else "false"}
        if self.profile:
            env["AWS_API_MCP_PROFILE_NAME"] = self.profile
        if self.require_mutation_consent:
            env["REQUIRE_MUTATION_CONSENT"] = "true"
        return dict(type="stdio", command=[_msw_runner("uvx", self.uvx_command), f"awslabs.aws-api-mcp-server@{self.package_version}", *(self.extra_args or [])], env=env)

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
