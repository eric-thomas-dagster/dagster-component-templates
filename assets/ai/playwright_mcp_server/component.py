"""PlaywrightMcpServerComponent -- give an agent a real browser through Microsoft's Playwright MCP server
(`@playwright/mcp`, https://github.com/microsoft/playwright-mcp).

Registers an MCPServerResource-shaped resource (stdio, launched with `npx`) that any mcp_servers-aware agent
component -- agentic_pipeline, the litellm/openai/anthropic/gemini agents -- references via `server_resource_key`.
The agent then gets Playwright's browser tools: browser_navigate, browser_snapshot (an accessibility-tree snapshot
the model reads instead of pixels), browser_click, browser_type, browser_fill_form, browser_select_option,
browser_hover, browser_drag, browser_press_key, browser_wait_for, browser_tabs, browser_navigate_back,
browser_take_screenshot, browser_console_messages, browser_network_requests, browser_evaluate, browser_file_upload,
browser_handle_dialog, and more with `caps` (pdf, vision, devtools).

When to use which:
  * playwright_site_audit -- deterministic, scheduled checks (crawl, broken links, scripted journeys) whose
    findings become a DataFrame and asset checks. No LLM.
  * this component        -- an LLM explores or operates a site itself: "find the pricing page and summarize the
    plans", "try to sign up and tell me where it gets confusing", "check every product page for a missing price".

No Python dependency: the server is a Node package. The worker needs Node.js 18+ (`npx`) and, the first time,
`npx @playwright/mcp@<version> install-browser chromium` (or set `browser: chrome` to use an installed Chrome).

Safety: defaults are headless, an in-memory profile (`isolated`), and no file access outside the output dir.
`allowed_origins` / `blocked_origins` keep the browser on the sites you name, but Playwright documents that they are
NOT a security boundary (redirects are not checked) -- don't hand an agent credentials for sites it shouldn't touch.
Pass secrets through `secrets_file` (a dotenv file Playwright MCP reads; the model sees the variable names, not the
values) rather than in prompts.
"""
import shutil
import sys
from typing import Dict, List, Literal, Optional

import dagster as dg
from pydantic import Field, model_validator

CAPS = ("vision", "pdf", "devtools")


class _McpServerShapeResource(dg.ConfigurableResource):
    """Minimal MCPServerResource-shaped resource -- inlined rather than imported, same shape as
    stripe_mcp_server / notion_mcp_server's own copies."""

    name: str
    type: Literal["http", "sse", "stdio"] = "stdio"
    command: Optional[List[str]] = None
    url: Optional[str] = None
    env: Optional[Dict[str, str]] = None
    headers: Optional[Dict[str, str]] = None
    headers_env: Optional[Dict[str, str]] = None
    instructions: Optional[str] = None


DEFAULT_INSTRUCTIONS = (
    "Browser tools (Playwright). Call browser_snapshot to see the page as an accessibility tree and use the element "
    "refs it returns for clicks and typing. Prefer snapshots over screenshots. Close the browser when you are done."
)


class PlaywrightMcpServerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers Microsoft's Playwright MCP server (@playwright/mcp, via npx) so agents can drive a real browser:
    navigate, read accessibility snapshots, click, type, fill forms, take screenshots, read console/network."""

    resource_key: str = Field(default="playwright_mcp", description="Resource key agents reference via server_resource_key.")
    package_version: str = Field(default="latest", description="@playwright/mcp version to run with npx. Pin one (e.g. 0.0.40) for reproducible runs.")
    browser: Literal["chromium", "chrome", "msedge", "firefox", "webkit"] = Field(
        default="chromium", description="Browser or Chrome channel. chrome/msedge use the browser installed on the worker.")
    headless: bool = Field(default=True, description="Run without a visible window (the server's own default is headed).")
    isolated: bool = Field(default=True, description="Keep the browser profile in memory; nothing persists between sessions.")
    storage_state_path: Optional[str] = Field(default=None, description="Playwright storage-state JSON to start signed in (needs isolated: true).")
    user_data_dir: Optional[str] = Field(default=None, description="Persistent profile directory (with isolated: false), to keep a login between runs.")
    allowed_origins: Optional[List[str]] = Field(
        default=None, description="Only let the browser request these origins (e.g. https://example.com). Not a security boundary: redirects aren't checked.")
    blocked_origins: Optional[List[str]] = Field(default=None, description="Origins the browser may not request (checked before allowed_origins).")
    caps: Optional[List[str]] = Field(default=None, description=f"Extra tool groups: {', '.join(CAPS)} (vision = coordinate clicks from screenshots).")
    device: Optional[str] = Field(default=None, description="Emulate a device, e.g. 'iPhone 15'.")
    viewport_size: Optional[str] = Field(default=None, description="Viewport as WIDTHxHEIGHT, e.g. 1280x720.")
    user_agent: Optional[str] = Field(default=None, description="Custom User-Agent.")
    ignore_https_errors: bool = Field(default=False, description="Accept invalid / self-signed certificates (staging sites).")
    output_dir: Optional[str] = Field(default=None, description="Where screenshots, PDFs, traces and other output files go.")
    save_session: bool = Field(default=False, description="Save the session (and a trace with caps: [devtools]) into output_dir.")
    secrets_file: Optional[str] = Field(
        default=None, description="dotenv file of secrets the agent can type by name without seeing their values (e.g. a test login).")
    console_level: Optional[Literal["error", "warning", "info", "debug"]] = Field(default=None, description="Console messages returned to the agent.")
    image_responses: Optional[Literal["allow", "omit", "only"]] = Field(
        default=None, description="Whether screenshots are sent to the model. 'omit' saves tokens for text-only models.")
    snapshot_mode: Optional[Literal["full", "none"]] = Field(default=None, description="Snapshot attached to each tool response.")
    timeout_action_ms: Optional[int] = Field(default=None, description="Action timeout (server default 5000).")
    timeout_navigation_ms: Optional[int] = Field(default=None, description="Navigation timeout (server default 60000).")
    redact_url_params: Optional[List[str]] = Field(default=None, description="Query/fragment parameters redacted from tool responses (e.g. access_token, code).")
    proxy_server: Optional[str] = Field(default=None, description="Proxy, e.g. http://proxy:3128.")
    cdp_endpoint: Optional[str] = Field(default=None, description="Attach to an already-running browser over CDP instead of launching one.")
    extra_args: Optional[List[str]] = Field(default=None, description="Any other @playwright/mcp flags, passed through as-is.")
    npx_command: Optional[str] = Field(default=None, description="npx to run. Default: npx found on PATH (npx.cmd on Windows).")
    env: Optional[Dict[str, str]] = Field(default=None, description="Extra environment variables for the server process (e.g. PLAYWRIGHT_BROWSERS_PATH).")
    instructions: Optional[str] = Field(
        default=DEFAULT_INSTRUCTIONS,
        description="Usage guidance appended to the system prompt of every agent that references this server.")

    @model_validator(mode="before")
    @classmethod
    def _coerce(cls, data):
        if isinstance(data, dict):
            data = dict(data)
            for k in ("allowed_origins", "blocked_origins", "caps", "redact_url_params", "extra_args"):
                v = data.get(k)
                if isinstance(v, str):
                    sep = ";" if k.endswith("origins") else ","
                    data[k] = [s.strip() for s in v.split(sep) if s.strip()] if k != "extra_args" else v.split()
        return data

    @model_validator(mode="after")
    def _check(self):
        bad = sorted(set(self.caps or []) - set(CAPS))
        if bad:
            raise ValueError(f"unknown caps {bad}; valid: {list(CAPS)}")
        if self.storage_state_path and not self.isolated:
            raise ValueError("storage_state_path needs isolated: true (use user_data_dir for a persistent profile)")
        if self.user_data_dir and self.isolated:
            raise ValueError("user_data_dir needs isolated: false")
        if self.device and self.viewport_size:
            raise ValueError("set device or viewport_size, not both")
        if self.viewport_size and "x" not in self.viewport_size.lower():
            raise ValueError("viewport_size must look like 1280x720")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Playwright MCP Server", editable=True)

    def command(self) -> List[str]:
        npx = self.npx_command or shutil.which("npx") or ("npx.cmd" if sys.platform == "win32" else "npx")
        cmd = [npx, "-y", f"@playwright/mcp@{self.package_version}", "--browser", self.browser]
        flags = {"--headless": self.headless, "--isolated": self.isolated, "--ignore-https-errors": self.ignore_https_errors,
                 "--save-session": self.save_session}
        cmd += [f for f, on in flags.items() if on]
        opts = {
            "--storage-state": self.storage_state_path, "--user-data-dir": self.user_data_dir,
            "--allowed-origins": ";".join(self.allowed_origins) if self.allowed_origins else None,
            "--blocked-origins": ";".join(self.blocked_origins) if self.blocked_origins else None,
            "--caps": ",".join(self.caps) if self.caps else None, "--device": self.device,
            "--viewport-size": self.viewport_size, "--user-agent": self.user_agent, "--output-dir": self.output_dir,
            "--secrets": self.secrets_file, "--console-level": self.console_level,
            "--image-responses": self.image_responses, "--snapshot-mode": self.snapshot_mode,
            "--timeout-action": self.timeout_action_ms, "--timeout-navigation": self.timeout_navigation_ms,
            "--redact-url-params": ",".join(self.redact_url_params) if self.redact_url_params else None,
            "--proxy-server": self.proxy_server, "--cdp-endpoint": self.cdp_endpoint,
        }
        for flag, value in opts.items():
            if value is not None:
                cmd += [flag, str(value)]
        return cmd + list(self.extra_args or [])

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = _McpServerShapeResource(name=self.resource_key, type="stdio", command=self.command(),
                                           env=dict(self.env) if self.env else None, instructions=self.instructions)
        return dg.Definitions(resources={self.resource_key: resource})

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""
