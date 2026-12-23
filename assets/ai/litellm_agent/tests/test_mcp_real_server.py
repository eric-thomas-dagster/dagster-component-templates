"""REAL MCP client-path tests for litellm_agent.

A tiny real MCP server (written to tmp_path, run as a subprocess over stdio / streamable-http / sse) is driven through
the component's own MCP code. Drives the component's real `_run_agent` loop (MCP discovery + tool calls); only the paid model call is faked. Runs under whichever `mcp` major is installed (1.x or 2.x -- 2.x renamed
model attributes, the streamable-http client API and FastMCP; mocks hid that). Skipped when `mcp` is missing.
"""
import asyncio
import json
import logging
import os
import socket
import subprocess
import sys
import time
import types

import pytest

pytest.importorskip("mcp")

from .conftest import load_component_module  # noqa: E402

LOG = logging.getLogger("mcp_real_server_test")

SERVER_SRC = """
import sys
try:
    from mcp.server.mcpserver import MCPServer as Server, Context  # mcp 2.x
except ImportError:
    from mcp.server.fastmcp import FastMCP as Server, Context  # mcp 1.x

server = Server("mini")


@server.tool()
def echo(text: str, times: int = 1) -> dict:
    "Echo text back `times` times."
    return {"echo": text * times}


@server.tool()
def boom(reason: str) -> dict:
    "Always fails."
    raise ValueError(f"boom: {reason}")


@server.tool()
async def echo_meta(ctx: Context) -> dict:
    "Echo back whatever the caller sent as out-of-band request _meta (e.g. a Dagster run id)."
    meta = ctx.request_context.meta
    # mcp 2.x's Meta is a TypedDict (a real dict at runtime) -- .get() works. mcp 1.x's
    # Meta is a pydantic BaseModel with extra="allow", which has no .get() but exposes
    # extra keys as real attributes. Handle both without assuming either shape.
    dagster_run_id = meta.get("dagster_run_id") if isinstance(meta, dict) else getattr(meta, "dagster_run_id", None)
    return {"dagster_run_id": dagster_run_id}


@server.tool()
def read_env(name: str) -> dict:
    "Read one env var from this (sub)process's own environment."
    import os as _os
    return {"value": _os.environ.get(name)}


def _bearer_app(app):
    async def wrapped(scope, receive, send):
        if scope["type"] == "http":
            hdrs = {k.decode().lower(): v.decode() for k, v in scope["headers"]}
            if hdrs.get("authorization") != "Bearer t0k":
                await send({"type": "http.response.start", "status": 401, "headers": [(b"content-type", b"text/plain")]})
                await send({"type": "http.response.body", "body": b"unauthorized"})
                return
        await app(scope, receive, send)
    return wrapped


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "stdio":
        server.run(transport="stdio")
    else:
        import uvicorn
        app = server.streamable_http_app() if mode == "http" else server.sse_app()
        uvicorn.run(_bearer_app(app), host="127.0.0.1", port=int(sys.argv[2]), log_level="warning")
"""


def _child_env():
    # Keep inherited PYTHONPATH entries that exist as dirs (a per-major mcp install used to verify 1.x vs 2.x); this repo's
    # path contains ':' so PYTHONPATH can be split into junk entries.
    inherited = [p for p in os.environ.get("PYTHONPATH", "").split(os.pathsep) if p and os.path.isdir(p)]
    return {"PYTHONPATH": os.pathsep.join(inherited)}


@pytest.fixture(scope="module")
def server_py(tmp_path_factory):
    d = tmp_path_factory.mktemp("mini_mcp")
    p = d / "mini_mcp_server.py"
    p.write_text(SERVER_SRC, encoding="utf-8")
    return str(p)


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def stdio_cfg(server_py):
    return {"name": "mini", "type": "stdio", "command": [sys.executable, server_py, "stdio"], "env": _child_env()}


@pytest.fixture()
def http_cfg(server_py):
    procs = []

    def start(kind, headers):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        p = subprocess.Popen([sys.executable, server_py, kind, str(port)], stdout=subprocess.DEVNULL,
                             stderr=subprocess.PIPE, env={**os.environ, **_child_env()})
        procs.append(p)
        deadline = time.time() + 30
        while time.time() < deadline:
            if p.poll() is not None:
                raise RuntimeError(f"{kind} server died: {p.stderr.read().decode()[-2000:]}")
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.5).close()
                break
            except OSError:
                time.sleep(0.2)
        else:
            raise RuntimeError("server did not start")
        url = f"http://127.0.0.1:{port}" + ("/mcp" if kind == "http" else "/sse")
        return {"name": "mini", "type": "http" if kind == "http" else "sse", "url": url,
                "headers": headers}

    yield start
    for p in procs:
        p.terminate()
        try:
            p.wait(timeout=10)
        except Exception:
            p.kill()


class _Log:
    def __getattr__(self, _):
        return lambda *a, **k: None



def _call_kwargs(fn, cfg, **extra):
    import inspect
    cand = dict(log=_Log(), prompt="go", system_prompt=None, model="m", temperature=0.0, max_tokens=64,
                max_output_tokens=64, thinking_budget=None, max_iterations=3, mcp_servers=[cfg],
                request_timeout_seconds=30)
    cand.update(extra)
    params = inspect.signature(fn).parameters
    return {k: v for k, v in cand.items() if k in params}


def _tool_details(result):
    d = result["tool_call_details"][0]
    assert result["stopped_reason"] == "final_answer", result
    return d["result_preview"], d["is_error"]

def drive(mod, cfg, tool, args, monkeypatch, run_id=None):
    seen = {}
    state = {"n": 0}

    class Msg:
        def __init__(self, content, tool_calls=None):
            self.content, self.tool_calls = content, tool_calls

        def model_dump(self, exclude_none=True):
            d = {"role": "assistant", "content": self.content}
            return {k: v for k, v in d.items() if v is not None}

    async def acompletion(messages, **kw):
        state["n"] += 1
        if state["n"] == 1:
            seen["tools"] = kw["tools"]
            tc = types.SimpleNamespace(id="c1", type="function",
                                       function=types.SimpleNamespace(name=f"mini__{tool}", arguments=json.dumps(args)))
            msg = Msg(None, [tc])
        else:
            msg = Msg("done")
        return types.SimpleNamespace(choices=[types.SimpleNamespace(message=msg)])

    fake = types.ModuleType("litellm")
    fake.acompletion = acompletion
    monkeypatch.setitem(sys.modules, "litellm", fake)
    extra = {"run_id": run_id} if run_id is not None else {}
    res = _run(mod._run_agent(**_call_kwargs(mod._run_agent, cfg, api_key_env_var=None, api_base_env_var=None, **extra)))
    out, is_error = _tool_details(res)
    return seen["tools"][0]["function"]["parameters"], out, is_error



def _run(coro, timeout=90):
    return asyncio.run(asyncio.wait_for(coro, timeout))


# ---- tests -----------------------------------------------------------------------------------------------------

def test_stdio_call_success_and_schema(mod, stdio_cfg, monkeypatch):
    schema, out, is_error = drive(mod, stdio_cfg, "echo", {"text": "hi", "times": 2}, monkeypatch)
    assert is_error is False
    assert "hihi" in out
    if schema is not None:  # components that forward the MCP tool's JSON schema to the model
        assert "text" in (schema.get("properties") or {}), f"input schema was dropped: {schema!r}"


def test_stdio_tool_error_is_reported_as_error(mod, stdio_cfg, monkeypatch):
    schema, out, is_error = drive(mod, stdio_cfg, "boom", {"reason": "x"}, monkeypatch)
    assert is_error is True, f"tool error reported as success: {out!r}"
    assert "boom" in out


@pytest.mark.parametrize("kind", ["http", "sse"])
def test_http_transports_with_bearer_header(mod, http_cfg, monkeypatch, kind):
    cfg = http_cfg(kind, {"Authorization": "Bearer t0k"})
    schema, out, is_error = drive(mod, cfg, "echo", {"text": "yo", "times": 2}, monkeypatch)
    assert is_error is False
    assert "yoyo" in out


def test_http_without_header_is_rejected(mod, http_cfg, monkeypatch):
    cfg = http_cfg("http", {})
    try:
        _, out, is_error = drive(mod, cfg, "echo", {"text": "yo"}, monkeypatch)
    except BaseException:  # noqa: BLE001 -- connection-level 401 surfaces as an exception group
        return
    assert is_error or "yo" not in out, "server requires a bearer token; the call must not succeed without it"


def test_result_helper_structured_only_and_snake_case(mod):
    """Synthetic result shapes (mcp 2.x snake_case / structured-content-only) against the helper's contract."""
    R = types.SimpleNamespace
    parts, err = mod._mcp_result_parts(R(content=[], structured_content={"a": 1}, is_error=True))
    assert err is True and json.loads(parts[0]) == {"a": 1}
    parts, err = mod._mcp_result_parts(R(content=[R(text="t")], structuredContent=None, isError=False))
    assert parts == ["t"] and err is False
    tool = R(name="x", inputSchema=None, input_schema={"type": "object", "properties": {"q": {}}})
    assert mod._mcp_field(tool, "inputSchema", None)["properties"] == {"q": {}}
    assert mod._mcp_field({"inputSchema": {"k": 1}}, "inputSchema", None) == {"k": 1}


def test_tool_name_allowed_exact_and_wildcard_and_default(mod):
    assert mod._tool_name_allowed("mini__echo", None) is True  # no allowlist = everything allowed
    assert mod._tool_name_allowed("mini__echo", ["mini__echo"]) is True
    assert mod._tool_name_allowed("mini__boom", ["mini__echo"]) is False
    assert mod._tool_name_allowed("mini__echo", ["mini__ec*"]) is True
    assert mod._tool_name_allowed("mini__boom", ["mini__ec*"]) is False


def test_run_id_reaches_the_tool_server_via_mcp_meta(mod, stdio_cfg, monkeypatch):
    """A real round trip, not a mock: the real stdio server's echo_meta tool reads
    ctx.request_context.meta (MCP's own out-of-band request metadata) and echoes back whatever
    the client sent as dagster_run_id -- confirms _run_agent actually threads run_id through
    session.call_tool's meta kwarg, not just that the parameter exists."""
    _, out, is_error = drive(mod, stdio_cfg, "echo_meta", {}, monkeypatch, run_id="test-run-xyz")
    assert is_error is False
    assert "test-run-xyz" in out


def test_no_run_id_means_no_meta_sent(mod, stdio_cfg, monkeypatch):
    _, out, is_error = drive(mod, stdio_cfg, "echo_meta", {}, monkeypatch, run_id=None)
    assert is_error is False
    assert '"dagster_run_id": null' in out or "null" in out


def test_stdio_server_inherits_the_parent_process_environment(mod, stdio_cfg, monkeypatch):
    """A real subprocess round trip, not a mock: `stdio_cfg["env"]` (_child_env()) never sets
    DAGSTER_PLUS_FEEDBACK_TEST_VAR -- MCP's own stdio client default env is a short allowlist
    (PATH/HOME/...), not the parent process's environment, so this var reaching the spawned
    server's own os.environ confirms _run_agent's StdioServerParameters merges {**os.environ,
    **cfg['env']} rather than using cfg['env'] alone (a real production bug: a Dagster+
    deployment's own env vars -- tokens, ENG_*/DAGSTER_PLUS_* settings -- otherwise never reach
    the tool server, and every tool call fails as if the vars were never set)."""
    monkeypatch.setenv("DAGSTER_PLUS_FEEDBACK_TEST_VAR", "reached-the-child")
    _, out, is_error = drive(mod, stdio_cfg, "read_env", {"name": "DAGSTER_PLUS_FEEDBACK_TEST_VAR"}, monkeypatch)
    assert is_error is False
    assert "reached-the-child" in out


def test_allowed_tools_filters_the_tool_list_sent_to_the_model(mod, stdio_cfg, monkeypatch):
    """The real stdio server exposes echo + boom; allowed_tools restricts the model to
    only the matching one -- this is the lever for a server exposing tools an agent
    shouldn't be able to call (terminate_run/rerun_run alongside read-only ones)."""
    seen = {}

    class Msg:
        def __init__(self, content):
            self.content, self.tool_calls = content, None

        def model_dump(self, exclude_none=True):
            return {"role": "assistant", "content": self.content}

    async def acompletion(messages, **kw):
        seen["tools"] = kw["tools"]
        return types.SimpleNamespace(choices=[types.SimpleNamespace(message=Msg("done"))])

    fake = types.ModuleType("litellm")
    fake.acompletion = acompletion
    monkeypatch.setitem(sys.modules, "litellm", fake)
    _run(mod._run_agent(**_call_kwargs(
        mod._run_agent, stdio_cfg, api_key_env_var=None, api_base_env_var=None,
        allowed_tools=["mini__echo"],  # exact match -- not a wildcard, so adding more mini__echo* tools can't collide
    )))
    names = {t["function"]["name"] for t in seen["tools"]}
    assert names == {"mini__echo"}, f"allowed_tools did not filter out mini__boom: {names}"


def test_per_server_instructions_saved_and_server_provided_combine_into_system_prompt(tmp_path, mod, monkeypatch):
    """Saved config `instructions` + the real server's own initialize() `instructions`
    (mcp's FastMCP/MCPServer constructor's own `instructions=` kwarg -- confirmed via the
    installed mcp package to populate InitializeResult.instructions) both end up under one
    heading in the system prompt and in the returned combined_server_instructions."""
    server_src = SERVER_SRC.replace(
        'server = Server("mini")',
        'server = Server("mini", instructions="(from server) read-only, do not write.")',
    )
    p = tmp_path / "mini_mcp_server_instructions.py"
    p.write_text(server_src, encoding="utf-8")
    cfg = {
        "name": "mini", "type": "stdio", "command": [sys.executable, str(p), "stdio"], "env": _child_env(),
        "instructions": "Saved note: always cite the ticket number.",
    }

    seen = {}

    class Msg:
        def __init__(self, content):
            self.content, self.tool_calls = content, None

        def model_dump(self, exclude_none=True):
            return {"role": "assistant", "content": self.content}

    async def acompletion(messages, **kw):
        seen["messages"] = messages
        return types.SimpleNamespace(choices=[types.SimpleNamespace(message=Msg("done"))])

    fake = types.ModuleType("litellm")
    fake.acompletion = acompletion
    monkeypatch.setitem(sys.modules, "litellm", fake)
    res = _run(mod._run_agent(**_call_kwargs(mod._run_agent, cfg, api_key_env_var=None, api_base_env_var=None)))

    combined = res["combined_server_instructions"]
    assert combined is not None
    assert "## mini" in combined
    assert "Saved note: always cite the ticket number." in combined
    assert "(server-provided): (from server) read-only, do not write." in combined
    system_msg = next(m for m in seen["messages"] if m["role"] == "system")
    assert combined in system_msg["content"]


def test_no_instructions_means_no_combined_block(mod, stdio_cfg, monkeypatch):
    """The plain `mini` server (no instructions= set) and a config with no saved
    `instructions` must not manufacture a combined-instructions block at all."""
    seen = {}

    class Msg:
        def __init__(self, content):
            self.content, self.tool_calls = content, None

        def model_dump(self, exclude_none=True):
            return {"role": "assistant", "content": self.content}

    async def acompletion(messages, **kw):
        seen["messages"] = messages
        return types.SimpleNamespace(choices=[types.SimpleNamespace(message=Msg("done"))])

    fake = types.ModuleType("litellm")
    fake.acompletion = acompletion
    monkeypatch.setitem(sys.modules, "litellm", fake)
    res = _run(mod._run_agent(**_call_kwargs(mod._run_agent, stdio_cfg, api_key_env_var=None, api_base_env_var=None)))

    assert res["combined_server_instructions"] is None
    assert not any(m["role"] == "system" for m in seen["messages"])
