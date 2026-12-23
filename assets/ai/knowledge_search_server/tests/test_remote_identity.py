"""Remote (streamable-HTTP) knowledge_search_server: who is asking comes from each request, never from the server's
environment. Unit tests for RequestIdentity, then the real server over HTTP called by the real MCP client."""
import importlib.util
import json
import os
import socket
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

jwt = pytest.importorskip("jwt")
HERE = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("kss_remote_identity", HERE / "component.py")
kss = importlib.util.module_from_spec(spec)
spec.loader.exec_module(kss)
RequestIdentity = kss.RequestIdentity

SECRET = "test-secret-not-real-0123456789abcdef"


def tok(claims, key=SECRET, alg="HS256"):
    base = {"email": "Ann@Acme.com", "aud": "kss", "exp": int(time.time()) + 300}
    base.update(claims)
    return jwt.encode({k: v for k, v in base.items() if v is not None}, key, algorithm=alg)


@pytest.fixture
def hs(monkeypatch):
    monkeypatch.setenv("KSS_TEST_JWT_SECRET", SECRET)
    return RequestIdentity("jwt", jwt_secret_env_var="KSS_TEST_JWT_SECRET", audience="kss")


def test_fixed_mode_defers_to_configured_user():
    assert RequestIdentity().user({"authorization": "Bearer x", "x-user-email": "eve@x.com"}) is None


def test_jwt_valid_token(hs):
    assert hs.user({"Authorization": "Bearer " + tok({})}) == "Ann@Acme.com"


@pytest.mark.parametrize("headers", [
    {}, {"authorization": "Basic abc"}, {"authorization": "Bearer not-a-jwt"},
    {"authorization": "Bearer " + tok({"exp": int(time.time()) - 10})},          # expired
    {"authorization": "Bearer " + tok({"aud": "other-app"})},                    # minted for another app
    {"authorization": "Bearer " + tok({}, key="wrong-secret-0123456789abcdef")},  # forged
    {"authorization": "Bearer " + tok({"exp": None})},                           # no expiry
    {"x-user-email": "eve@x.com"},                                               # header ignored in jwt mode
])
def test_jwt_bad_or_missing_is_no_identity(hs, headers):
    assert hs.user(headers) == ""


def test_jwt_issuer_and_claim(monkeypatch):
    monkeypatch.setenv("KSS_TEST_JWT_SECRET", SECRET)
    r = RequestIdentity("jwt", jwt_secret_env_var="KSS_TEST_JWT_SECRET", audience="kss", issuer="https://id.acme.com", claim="sub")
    assert r.user({"authorization": "Bearer " + tok({"iss": "https://id.acme.com", "sub": "u-42"})}) == "u-42"
    assert r.user({"authorization": "Bearer " + tok({"iss": "https://evil.example", "sub": "u-42"})}) == ""


def test_jwt_with_published_keys(monkeypatch):
    """jwks_url: the issuer's RSA public key verifies; an HS256 token signed with that public key text is refused."""
    pytest.importorskip("cryptography")
    from cryptography.hazmat.primitives.asymmetric import rsa
    priv = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    r = RequestIdentity("jwt", jwks_url="https://id.acme.com/.well-known/jwks.json", audience="kss")
    r._jwks = type("K", (), {"get_signing_key_from_jwt": lambda self, t: type("S", (), {"key": priv.public_key()})()})()
    assert r.user({"authorization": "Bearer " + tok({}, key=priv, alg="RS256")}) == "Ann@Acme.com"
    assert r.user({"authorization": "Bearer " + tok({}, key=SECRET)}) == ""


def test_gateway_header(monkeypatch):
    monkeypatch.setenv("KSS_TEST_GW", "gw-secret")
    r = RequestIdentity("gateway_header", gateway_secret_env_var="KSS_TEST_GW")
    assert r.user({"X-Gateway-Secret": "gw-secret", "X-User-Email": "ann@acme.com"}) == "ann@acme.com"
    assert r.user({"x-gateway-secret": "wrong", "x-user-email": "ann@acme.com"}) == ""
    assert r.user({"x-user-email": "ann@acme.com"}) == ""
    assert r.user({"x-gateway-secret": "gw-secret"}) == ""


@pytest.mark.parametrize("kwargs,msg", [
    ({"mode": "jwt", "jwt_secret_env_var": "KSS_TEST_JWT_SECRET"}, "audience"),
    ({"mode": "jwt", "audience": "kss"}, "exactly one"),
    ({"mode": "jwt", "audience": "kss", "jwt_secret_env_var": "KSS_TEST_JWT_SECRET", "jwks_url": "https://x"}, "exactly one"),
    ({"mode": "jwt", "audience": "kss", "jwt_secret_env_var": "KSS_TEST_UNSET_VAR"}, "not set"),
    ({"mode": "gateway_header"}, "gateway_secret_env_var"),
    ({"mode": "oauth"}, "must be one of"),
])
def test_misconfiguration_refused(monkeypatch, kwargs, msg):
    monkeypatch.setenv("KSS_TEST_JWT_SECRET", SECRET)
    monkeypatch.delenv("KSS_TEST_UNSET_VAR", raising=False)
    with pytest.raises(ValueError, match=msg):
        RequestIdentity(kwargs.pop("mode"), **kwargs)


# ---- the real server over streamable HTTP ------------------------------------------------------------------
SERVER = textwrap.dedent('''
    import importlib.util, os, sys, types
    spec = importlib.util.spec_from_file_location("kss_srv", sys.argv[1])
    kss = importlib.util.module_from_spec(spec); spec.loader.exec_module(kss)
    calls = []
    res = types.SimpleNamespace(receipts_db_path=None, receipts_sql_url_env_var=None, receipts_sql_connection=None,
        remember_sql_url_env_var="X", scope_metadata_key="owner",
        search=lambda q, top_k=5, scope_user=None: {"chunks": [], "asked_as": scope_user},
        remember=lambda note, scope_user=None: {"saved": bool(kss._scope_user_value(scope_user)), "owner": kss._scope_user_value(scope_user)},
        forget=lambda note_id, scope_user=None: {"deleted": False, "owner": kss._scope_user_value(scope_user)})
    srv = kss.build_mcp_server(res, identity=kss.RequestIdentity.from_env())
    try:  # mcp 2.x / fastmcp: transport options are run() kwargs
        srv.run(transport="streamable-http", host="127.0.0.1", port=int(sys.argv[2]), stateless_http=True)
    except TypeError:  # mcp 1.x: they are server settings (same fallback as the component's main())
        srv.settings.host, srv.settings.port, srv.settings.stateless_http = "127.0.0.1", int(sys.argv[2]), True
        srv.run(transport="streamable-http")
''')


def _free_port():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p


async def _call(url, headers, tool, args):
    import httpx
    from mcp import ClientSession
    try:
        from mcp.client.streamable_http import streamable_http_client as client
        async with httpx.AsyncClient(headers=headers) as http, client(url, http_client=http) as streams:
            async with ClientSession(streams[0], streams[1]) as s:
                await s.initialize()
                r = await s.call_tool(tool, args)
    except ImportError:  # mcp 1.x
        from mcp.client.streamable_http import streamablehttp_client as client
        async with client(url, headers=headers) as streams:
            async with ClientSession(streams[0], streams[1]) as s:
                await s.initialize()
                r = await s.call_tool(tool, args)
    return json.loads(r.content[0].text)


@pytest.fixture
def server(tmp_path):
    pytest.importorskip("mcp")
    procs = []

    def start(env):
        port = _free_port()
        (tmp_path / "srv.py").write_text(SERVER, encoding="utf-8")
        # stderr to a file, not a PIPE nobody drains: mcp 1.x logs every request, and a full pipe blocks the server.
        err = open(tmp_path / f"srv-{port}.err", "w+b")
        p = subprocess.Popen([sys.executable, str(tmp_path / "srv.py"), str(HERE / "component.py"), str(port)],
                             env={**os.environ, **env}, stdout=subprocess.DEVNULL, stderr=err)
        procs.append((p, err))
        for _ in range(100):
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
                return f"http://127.0.0.1:{port}/mcp"
            except OSError:
                if p.poll() is not None:
                    err.seek(0)
                    raise RuntimeError(err.read().decode(errors="replace")[-2000:])
                time.sleep(0.1)
        raise RuntimeError("server did not start")
    yield start
    for p, err in procs:
        p.kill()
        p.wait()
        err.close()


def test_http_server_reads_identity_per_request(server):
    import anyio
    url = server({"KNOWLEDGE_SEARCH_IDENTITY": "jwt", "KNOWLEDGE_SEARCH_JWT_SECRET_ENV_VAR": "KSS_TEST_JWT_SECRET",
                  "KSS_TEST_JWT_SECRET": SECRET, "KNOWLEDGE_SEARCH_JWT_AUDIENCE": "kss"})
    ann = {"Authorization": "Bearer " + tok({})}
    bob = {"Authorization": "Bearer " + tok({"email": "bob@acme.com"})}
    forged = {"Authorization": "Bearer " + tok({"email": "bob@acme.com"}, key="attacker-secret-0123456789abcdef")}
    assert anyio.run(_call, url, ann, "search_knowledge", {"query": "q"})["asked_as"] == "Ann@Acme.com"
    assert anyio.run(_call, url, bob, "search_knowledge", {"query": "q"})["asked_as"] == "bob@acme.com"
    assert anyio.run(_call, url, forged, "search_knowledge", {"query": "q"})["asked_as"] == ""
    assert anyio.run(_call, url, {}, "search_knowledge", {"query": "q"})["asked_as"] == ""
    assert anyio.run(_call, url, ann, "remember", {"note": "weekly"}) == {"saved": True, "owner": "ann@acme.com"}
    assert anyio.run(_call, url, {}, "remember", {"note": "weekly"}) == {"saved": False, "owner": None}
    assert anyio.run(_call, url, bob, "forget", {"note_id": "n1"})["owner"] == "bob@acme.com"


def test_http_server_gateway_mode(server):
    import anyio
    url = server({"KNOWLEDGE_SEARCH_IDENTITY": "gateway_header", "KNOWLEDGE_SEARCH_GATEWAY_SECRET_ENV_VAR": "KSS_TEST_GW", "KSS_TEST_GW": "gw"})
    assert anyio.run(_call, url, {"x-gateway-secret": "gw", "x-user-email": "ann@acme.com"}, "search_knowledge", {"query": "q"})["asked_as"] == "ann@acme.com"
    assert anyio.run(_call, url, {"x-user-email": "ann@acme.com"}, "search_knowledge", {"query": "q"})["asked_as"] == ""


def test_main_refuses_unsafe_setups(monkeypatch):
    base = {"KNOWLEDGE_SEARCH_COLLECTION_NAME": "c", "KNOWLEDGE_SEARCH_PROVIDER": "chromadb"}
    cases = [
        ({"KNOWLEDGE_SEARCH_TRANSPORT": "streamable-http", "KNOWLEDGE_SEARCH_SCOPE_KEY": "owner", "KNOWLEDGE_SEARCH_SCOPE_USER": "ann@acme.com"}, "hands that person"),
        ({"KNOWLEDGE_SEARCH_IDENTITY": "gateway_header", "KNOWLEDGE_SEARCH_GATEWAY_SECRET_ENV_VAR": "KSS_TEST_GW", "KSS_TEST_GW": "gw"}, "streamable-http"),
        ({"KNOWLEDGE_SEARCH_TRANSPORT": "streamable-http", "KNOWLEDGE_SEARCH_IDENTITY": "gateway_header",
          "KNOWLEDGE_SEARCH_GATEWAY_SECRET_ENV_VAR": "KSS_TEST_GW", "KSS_TEST_GW": "gw", "KNOWLEDGE_SEARCH_SCOPE_USER": "ann@acme.com"}, "leave it unset"),
        ({"KNOWLEDGE_SEARCH_TRANSPORT": "websocket"}, "stdio or streamable-http"),
    ]
    for env, msg in cases:
        for k in list(os.environ):
            if k.startswith("KNOWLEDGE_SEARCH_"):
                monkeypatch.delenv(k)
        for k, v in {**base, **env}.items():
            monkeypatch.setenv(k, v)
        with pytest.raises(SystemExit, match=msg):
            kss.main([])
