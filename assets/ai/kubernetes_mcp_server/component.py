"""KubernetesMcpServerComponent -- Kubernetes / OpenShift clusters as agent tools (pods, logs, events, resources), read-only by default.

Runs `npx -y kubernetes-mcp-server` (the containers/kubernetes-mcp-server project) over stdio, using the worker's
kubeconfig (or `kubeconfig`). read_only (default) removes every state-changing tool; disable_destructive keeps
create/update but removes delete.

Settings are passed in a file (`--config`): version 0.2.0 removed the command line options for them, and earlier
versions read the same file. The file holds no secrets.

Any mcp_servers-aware component -- agentic_pipeline (tool_use_loop, mcp_call), anthropic_agent, openai_agent,
litellm_agent, gemini_agent -- references the registered resource via `server_resource_key`.
"""
import hashlib
import json
import os
import tempfile
from pathlib import Path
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

DEFAULT_INSTRUCTIONS = "Start from namespaces, events and pod status; read logs of failing pods. Don't change resources unless the user asked."


def _settings_file(settings: Dict) -> str:
    """The settings as a TOML file, named after what is in it: every process that loads the definitions writes the same one."""
    text = "".join(f"{k} = {json.dumps(v)}\n" for k, v in settings.items())
    path = Path(tempfile.gettempdir()) / f"kubernetes_mcp_{hashlib.sha256(text.encode()).hexdigest()[:16]}.toml"
    if not path.is_file() or path.read_text(encoding="utf-8") != text:
        fd, new = tempfile.mkstemp(dir=path.parent, suffix=".toml")
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
        os.replace(new, path)
    return str(path)


class KubernetesMcpServerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers the containers/kubernetes-mcp-server (npm kubernetes-mcp-server) so agents can inspect a Kubernetes or OpenShift cluster: list and describe resources, read pod logs and events, check node and pod usage, and (when allowed) create, update or delete. Read-only by default."""

    resource_key: str = Field(default='kubernetes_mcp', description="Resource key agents reference via server_resource_key.")
    read_only: bool = Field(default=True, description="Only read tools.")
    disable_destructive: bool = Field(default=False, description="Allow create/update but not delete. No effect with read_only.")
    kubeconfig: Optional[str] = Field(default=None, description="Path to a kubeconfig. Default: the worker's (KUBECONFIG / ~/.kube/config / in-cluster).")
    toolsets: Optional[List[str]] = Field(default=None, description="Only these groups of tools, such as core, config, helm. Default: the server's own choice.")
    package_version: str = Field(default="latest", description="kubernetes-mcp-server version.")
    npx_command: Optional[str] = Field(default=None, description="npx to run (default: found on PATH).")
    extra_args: Optional[List[str]] = Field(default=None, description="Any other command line options, passed through as-is. Since 0.2.0 the server takes nearly all its settings from a file, which this component writes.")
    env: Optional[Dict[str, str]] = Field(default=None, description="Extra literal environment variables for the server process (no secrets).")
    env_from: Optional[Dict[str, str]] = Field(
        default=None, description="More env vars for the server, as {VAR_THE_SERVER_READS: VAR_ON_YOUR_WORKER}; values are read at call time.")
    instructions: Optional[str] = Field(default=DEFAULT_INSTRUCTIONS, description="Usage guidance appended to the system prompt of every agent that references this server.")

    @model_validator(mode="before")
    @classmethod
    def _coerce(cls, data):
        if isinstance(data, dict):
            data = dict(data)
            for k in ("toolsets", "extra_args"):
                if isinstance(data.get(k), str):
                    data[k] = data[k].split() if k == "extra_args" else [x.strip() for x in data[k].split(",") if x.strip()]
        return data

    @model_validator(mode="after")
    def _check(self):
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Kubernetes MCP Server', editable=True)

    def server_config(self) -> Dict:
        """The MCP server spec (type + command/url + env) this component registers."""
        cmd = [_msw_runner("npx", self.npx_command), "-y", f"kubernetes-mcp-server@{self.package_version}"]
        settings: Dict = {}
        if self.read_only:
            settings["read_only"] = True
        elif self.disable_destructive:
            settings["disable_destructive"] = True
        if self.kubeconfig:
            settings["kubeconfig"] = os.path.abspath(os.path.expanduser(self.kubeconfig))
        if self.toolsets:
            settings["toolsets"] = list(self.toolsets)
        if settings:
            cmd += ["--config", _settings_file(settings)]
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
