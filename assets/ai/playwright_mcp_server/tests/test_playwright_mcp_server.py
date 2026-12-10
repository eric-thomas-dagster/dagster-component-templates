"""Command construction, plus a live check (skipped without Node or with no network) that the registered command
really starts @playwright/mcp and lists its browser tools over stdio."""
import os
import shutil

import pytest


def test_defaults(mod):
    r = mod.PlaywrightMcpServerComponent(npx_command="npx").build_defs(None).resources["playwright_mcp"]
    assert r.type == "stdio"
    assert r.command[:3] == ["npx", "-y", "@playwright/mcp@latest"]
    assert "--headless" in r.command and "--isolated" in r.command
    assert r.command[r.command.index("--browser") + 1] == "chromium"
    assert "browser_snapshot" in r.instructions


def test_options_map_to_flags(mod):
    c = mod.PlaywrightMcpServerComponent(
        npx_command="npx", package_version="0.0.40", allowed_origins="https://a.com; https://b.com", caps=["pdf", "devtools"],
        device="iPhone 15", output_dir="/tmp/out", secrets_file=".env.audit", timeout_action_ms=8000,
        image_responses="omit", redact_url_params=["code", "access_token"], extra_args=["--block-service-workers"])
    cmd = c.command()
    def arg(flag):
        return cmd[cmd.index(flag) + 1]
    assert cmd[2] == "@playwright/mcp@0.0.40"
    assert arg("--allowed-origins") == "https://a.com;https://b.com"
    assert arg("--caps") == "pdf,devtools" and arg("--device") == "iPhone 15"
    assert arg("--timeout-action") == "8000" and arg("--image-responses") == "omit"
    assert arg("--redact-url-params") == "code,access_token" and cmd[-1] == "--block-service-workers"


def test_validation(mod):
    with pytest.raises(Exception, match="unknown caps"):
        mod.PlaywrightMcpServerComponent(caps=["teleport"])
    with pytest.raises(Exception, match="user_data_dir needs isolated: false"):
        mod.PlaywrightMcpServerComponent(user_data_dir="/p")
    with pytest.raises(Exception, match="device or viewport_size"):
        mod.PlaywrightMcpServerComponent(device="iPhone 15", viewport_size="800x600")


@pytest.mark.skipif(not shutil.which("npx") or os.environ.get("PLAYWRIGHT_MCP_LIVE") != "1",
                    reason="set PLAYWRIGHT_MCP_LIVE=1 (needs Node + network) to start the real server")
def test_live_server_lists_browser_tools(mod):
    import anyio
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    cmd = mod.PlaywrightMcpServerComponent().command()

    async def run():
        params = StdioServerParameters(command=cmd[0], args=cmd[1:], env=dict(os.environ))
        async with stdio_client(params) as (r, w), ClientSession(r, w) as s:
            await s.initialize()
            return {t.name for t in (await s.list_tools()).tools}
    names = anyio.run(run)
    assert {"browser_navigate", "browser_snapshot", "browser_click"} <= names
