"""Sites with functions (written for Vercel) on netlify, cloudflare_pages and aws_lambda: the layout each host gets, the
shared shim run under node through every adapter, the password gate, the protection rules, and each deploy with its API
and CLI faked."""
import json
import shutil
import subprocess
import sys
import types

import pytest

NODE = shutil.which("node")
needs_node = pytest.mark.skipif(not NODE, reason="node not installed")

ECHO_JS = r"""const L = require("./_lib.js");
module.exports = async function handler(req, res) {
  if (req.query.boom) throw new Error("kaboom");
  res.setHeader("Set-Cookie", ["a=1; Path=/", "b=2; Path=/"]);
  res.setHeader("X-Lib", L.name);
  res.status(req.method === "POST" ? 201 : 200).json({ method: req.method, url: req.url, query: req.query, body: req.body,
    cookies: req.cookies, host: req.headers.host, token: process.env.ECHO_TOKEN || null, cfg: require("./_config.json").k });
};
"""
STREAM_JS = r"""module.exports = async (req, res) => {
  res.writeHead(200, { "Content-Type": "application/x-ndjson" });
  for (const n of [1, 2, 3]) { res.write(JSON.stringify({ n }) + "\n"); await new Promise((r) => setTimeout(r, 5)); }
  res.end();
};
"""


@pytest.fixture()
def fsite(tmp_path):
    d = tmp_path / "site"
    (d / "api" / "nested").mkdir(parents=True)
    (d / "docs").mkdir()
    (d / "index.html").write_text("<h1>home</h1>", encoding="utf-8")
    (d / "docs" / "index.html").write_text("<h1>docs</h1>", encoding="utf-8")
    (d / "api" / "echo.js").write_text(ECHO_JS, encoding="utf-8")
    (d / "api" / "stream.js").write_text(STREAM_JS, encoding="utf-8")
    (d / "api" / "nested" / "deep.js").write_text("module.exports = (req, res) => res.send('deep');", encoding="utf-8")
    (d / "api" / "_lib.js").write_text('module.exports = { name: "lib" };', encoding="utf-8")
    (d / "api" / "_config.json").write_text('{"k": "v"}', encoding="utf-8")
    (d / "package.json").write_text('{"private": true, "dependencies": {}}', encoding="utf-8")
    (d / "vercel.json").write_text('{"functions": {"api/echo.js": {"maxDuration": 120}}}', encoding="utf-8")
    return d


def _files(d):
    return sorted(str(p.relative_to(d)).replace("\\", "/") for p in d.rglob("*") if p.is_file())


AZURE_STUB = "exports.app = { http(name, o) { (global.AZ = global.AZ || {})[name] = o; } };\n"
# GET/POST against the Cloud Run server on a local port (http, since the tests replace fetch).
HTTP_JS = r"""
const http = require("http");
const call = (port, method, p, headers, body) => new Promise((ok, fail) => {
  const r = http.request({ host: "127.0.0.1", port, method, path: p, headers: Object.assign({ host: "mon.example" }, headers || {}) }, (res) => {
    const parts = []; res.on("data", (c) => parts.push(c)); res.on("end", () => ok({ status: res.statusCode, headers: res.headers, body: Buffer.concat(parts).toString("utf8") }));
  });
  r.on("error", fail); if (body) r.write(body); r.end();
});
const listen = () => new Promise((ok) => { const s = require("./server.js").server; s.listen(0, "127.0.0.1", () => ok(s)); });
"""


def _build(mod, d, out, protection=None):
    """Every host's layout merged into one folder (they share public/, _src/, _host/ and package.json; Azure's own copies
    go under api/), plus a stand-in for @azure/functions that records what each function registers."""
    merged = {}
    for host in mod.FUNCTION_HOSTS:
        merged.update(mod.host_layout(str(d), _files(d), host, protection=protection, project="mon"))
    merged["api/node_modules/@azure/functions/index.js"] = AZURE_STUB.encode()
    for rel, data in merged.items():
        p = out / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    return out


def _node(build, script):
    f = build / "_drive.js"
    f.write_text("const { pathToFileURL } = require('url'); const path = require('path');\n"
                 "const imp = (rel) => import(pathToFileURL(path.join(__dirname, rel)).href);\n"
                 "const out = (o) => console.log(JSON.stringify(o));\n" + HTTP_JS + "(async () => {\n" + script
                 + "\n})().catch((e) => { console.error(e && e.stack || e); process.exit(1); });\n", encoding="utf-8")
    r = subprocess.run([NODE, str(f)], capture_output=True, text=True, timeout=60, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout.strip().splitlines()[-1])


# ---- layout ----------------------------------------------------------------------------------------------------------

def test_routes_skip_shared_modules_and_reject_dynamic_routes(mod):
    assert mod.function_routes(["api/a.js", "api/_lib.js", "api/x/index.js", "api/_p/q.js", "api/c.json", "index.html"]) == {
        "/api/a": "api/a.js", "/api/x": "api/x/index.js"}
    with pytest.raises(ValueError, match="dynamic"):
        mod.function_routes(["api/[id].js"])


def test_each_host_layout_keeps_functions_out_of_the_static_files(mod, fsite):
    files = _files(fsite)
    net = mod.host_layout(str(fsite), files, "netlify", protection="password")
    cf = mod.host_layout(str(fsite), files, "cloudflare_pages", protection="password", project="mon")
    lam = mod.host_layout(str(fsite), files, "aws_lambda")
    for lay in (net, cf, lam):
        public = [k for k in lay if k.startswith("public/")]
        assert sorted(public) == ["public/docs/index.html", "public/index.html"]  # no api/, package.json or vercel.json served
        assert "_src/api/_config.json" in lay and "_src/api/echo.js" in lay and "_host/shim.js" in lay
    assert {"netlify/functions/api__echo.mjs", "netlify/functions/api__nested__deep.mjs", "netlify.toml",
            "netlify/edge-functions/site-gate.js"} <= set(net)
    assert b'path: "/api/nested/deep"' in net["netlify/functions/api__nested__deep.mjs"]
    assert {"functions/api/echo.js", "functions/api/nested/deep.js", "functions/_middleware.js", "wrangler.toml"} <= set(cf)
    assert b'"../../../_src/api/nested/deep.js"' in cf["functions/api/nested/deep.js"]
    assert b'compatibility_flags = ["nodejs_compat"]' in cf["wrangler.toml"] and b'name = "mon"' in cf["wrangler.toml"]
    assert "functions/_middleware.js" not in mod.host_layout(str(fsite), files, "cloudflare_pages")
    assert b'"/api/echo": "./_src/api/echo.js"' in lam["index.js"] and b"const GATE = false" in lam["index.js"]
    assert mod.lambda_timeout(str(fsite), files) == 120
    (fsite / "middleware.js").write_text("export default () => {}", encoding="utf-8")
    with pytest.raises(ValueError, match="Vercel Routing Middleware"):
        mod.host_layout(str(fsite), _files(fsite), "netlify")


# ---- protection rules --------------------------------------------------------------------------------------------------

HOSTS = (("netlify", {"site_id": "s"}), ("cloudflare_pages", {"cloudflare_project": "mon"}),
         ("aws_lambda", {"lambda_function_name": "mon"}), ("azure_static_web_apps", {"azure_static_web_app": "mon"}),
         ("cloud_run", {"cloud_run_service": "mon"}))


def test_protection_is_optional_and_unprotected_functions_are_flagged(mod, fsite):
    for target, extra in HOSTS:
        open_ = mod.StaticSitePublishComponent(asset_name="p", target=target, source_dir=str(fsite), dry_run=True, **extra).publish()
        assert open_["protection"] == "none" and "api/echo.js" in open_["warning"] and "no protection" in open_["warning"], target
        assert any(f.endswith("_host/shim.js") for f in open_["host_files"])
        mode = "managed"
        pw = mod.StaticSitePublishComponent(asset_name="p", target=target, source_dir=str(fsite), dry_run=True,
                                            protection={"mode": mode, "managed_by": "the host"}, **extra).publish()
        assert pw["protection"] == "managed: the host" and "warning" not in pw
    # a static site needs nothing
    static = fsite.parent / "static"
    static.mkdir()
    (static / "index.html").write_text("<p>x</p>", encoding="utf-8")
    assert mod.StaticSitePublishComponent(asset_name="p", target="cloudflare_pages", source_dir=str(static), dry_run=True,
                                          cloudflare_project="mon").publish()["host_files"]


@pytest.mark.parametrize("kw,msg", [
    (dict(target="netlify", site_id="s", protection={"mode": "cloudflare_access", "allowed_emails": ["a@b.co"]}), "offers password, signin, managed"),
    (dict(target="cloud_run", cloud_run_service="m", protection={"mode": "azure_entra"}), "offers password, signin, iap, managed"),
    (dict(target="cloud_run", cloud_run_service="m", gcp_project="p", protection={"mode": "iap"}), "allowed_email_domains"),
    (dict(target="cloud_run", cloud_run_service="m", protection={"mode": "iap", "allowed_emails": ["a@b.co"]}), "gcp_project"),
    (dict(target="azure_static_web_apps", azure_static_web_app="m", azure_resource_group="rg",
          protection={"mode": "azure_entra", "azure_tenant_id": "nope"}), "azure_tenant_id"),
    (dict(target="azure_static_web_apps", azure_static_web_app="m", protection={"mode": "password"}), "azure_resource_group"),
    (dict(target="azure_static_web_apps", azure_static_web_app="m", function_env={"A": "B"}), "azure_resource_group"),
    (dict(target="azure_static_web_apps"), "azure_static_web_app"),
    (dict(target="cloud_run"), "cloud_run_service"),
    (dict(target="cloudflare_pages", cloudflare_project="m", protection={"mode": "cloudflare_access"}), "allowed_email_domains"),
    (dict(target="aws_lambda", lambda_function_name="m", protection={"mode": "managed"}), "managed_by"),
    (dict(target="vercel", vercel_project="m", protection={"mode": "password"}), "vercel_protection"),
    (dict(target="aws_lambda", lambda_function_name="m", protection={"mode": "password", "password_env_var": "hunter2 x"}), "name an environment"),
    (dict(target="aws_lambda", lambda_function_name="m", function_env={"TOKEN": "sk-live-123"}), "names to env var names"),
    (dict(target="vercel", vercel_project="m", function_env={"A": "B"}), "vercel_env"),
    (dict(target="cloudflare_pages"), "cloudflare_project"),
    (dict(target="aws_lambda"), "lambda_function_name"),
])
def test_host_validation(mod, fsite, kw, msg):
    with pytest.raises(ValueError, match=msg):
        mod.StaticSitePublishComponent(asset_name="p", source_dir=str(fsite), **kw)


def test_model_loads_from_yaml_shapes(mod):
    m = mod.StaticSitePublishComponent.model()
    assert "protection" in m.model_fields and "function_env" in m.model_fields


# ---- the shim under node -----------------------------------------------------------------------------------------------

@needs_node
def test_every_adapter_gives_the_handler_the_same_req_and_res(mod, fsite, tmp_path):
    b = _build(mod, fsite, tmp_path / "b")
    got = _node(b, r"""
      const mk = () => new Request("https://mon.example/api/echo?a=1&a=2&x=y", { method: "POST",
        headers: { "content-type": "application/json", cookie: "sid=abc%20d; theme=dark" }, body: JSON.stringify({ hi: [1, 2] }) });
      const web = async (r) => ({ status: r.status, cookies: r.headers.getSetCookie(), lib: r.headers.get("x-lib"), body: await r.json() });
      const netlify = await web(await (await imp("netlify/functions/api__echo.mjs")).default(mk(), {}));
      const cloudflare = await web(await (await imp("functions/api/echo.js")).onRequest({ request: mk(), env: { ECHO_TOKEN: "from-env-binding", KV: {} }, waitUntil() {} }));
      const l = await require("./index.js").handler({ rawPath: "/api/echo", rawQueryString: "a=1&a=2&x=y", cookies: ["sid=abc%20d", "theme=dark"],
        headers: { "content-type": "application/json", host: "mon.example" }, body: Buffer.from(JSON.stringify({ hi: [1, 2] })).toString("base64"),
        isBase64Encoded: true, requestContext: { http: { method: "POST" } } });
      const lambda = { status: l.statusCode, cookies: l.cookies, lib: l.headers["x-lib"], body: JSON.parse(l.body) };
      require("./api/functions/api__echo.js");
      const az = AZ.api__echo;
      const ar = await az.handler(mk(), {});
      const azure = { status: ar.status, cookies: ar.headers.getSetCookie(), lib: ar.headers.get("x-lib"), body: JSON.parse(ar.body.toString()), route: az.route, auth: az.authLevel };
      const srv = await listen();
      const cr = await call(srv.address().port, "POST", "/api/echo?a=1&a=2&x=y", { "content-type": "application/json", cookie: "sid=abc%20d; theme=dark" }, JSON.stringify({ hi: [1, 2] }));
      srv.close();
      const cloudrun = { status: cr.status, cookies: cr.headers["set-cookie"], lib: cr.headers["x-lib"], body: JSON.parse(cr.body) };
      const boom = await (await imp("functions/api/echo.js")).onRequest({ request: new Request("https://mon.example/api/echo?boom=1"), env: {} });
      const deep = await (await imp("functions/api/nested/deep.js")).onRequest({ request: new Request("https://mon.example/api/nested/deep"), env: {} });
      out({ netlify, cloudflare, lambda, azure, cloudrun, boom: [boom.status, await boom.json()], deep: [deep.headers.get("content-type"), await deep.text()] });""")
    want = {"method": "POST", "url": "/api/echo?a=1&a=2&x=y", "query": {"a": ["1", "2"], "x": "y"}, "body": {"hi": [1, 2]},
            "cookies": {"sid": "abc d", "theme": "dark"}, "host": "mon.example", "cfg": "v"}
    assert got["azure"]["route"] == "echo" and got["azure"]["auth"] == "anonymous"
    for host in ("netlify", "cloudflare", "lambda", "azure", "cloudrun"):
        r = got[host]
        assert r["status"] == 201 and r["lib"] == "lib" and r["cookies"] == ["a=1; Path=/", "b=2; Path=/"], (host, r)
        assert {k: v for k, v in r["body"].items() if k != "token"} == want, host
    assert got["cloudflare"]["body"]["token"] == "from-env-binding"  # process.env from the env binding
    assert got["boom"] == [500, {"error": "function failed: kaboom"}]
    assert got["deep"] == ["text/html; charset=utf-8", "deep"]


@needs_node
def test_streaming_responses_stream_on_web_hosts(mod, fsite, tmp_path):
    b = _build(mod, fsite, tmp_path / "b")
    got = _node(b, r"""
      const r = await (await imp("netlify/functions/api__stream.mjs")).default(new Request("https://mon.example/api/stream"), {});
      const reader = r.body.getReader(); const chunks = []; const dec = new TextDecoder();
      for (;;) { const { done, value } = await reader.read(); if (done) break; chunks.push(dec.decode(value)); }
      const l = await require("./index.js").handler({ rawPath: "/api/stream", headers: {}, requestContext: { http: { method: "GET" } } });
      const srv = await listen();
      const cr = await call(srv.address().port, "GET", "/api/stream");
      srv.close();
      out({ type: r.headers.get("content-type"), chunks: chunks.length, text: chunks.join(""), lambda: l.body, cloudrun: cr.body });""")
    assert got["type"] == "application/x-ndjson" and got["chunks"] >= 3  # arrives in pieces, not buffered
    assert got["text"] == got["lambda"] == got["cloudrun"] == '{"n":1}\n{"n":2}\n{"n":3}\n'


@needs_node
def test_password_gate_on_every_host(mod, fsite, tmp_path):
    b = _build(mod, fsite, tmp_path / "b", protection="password")
    got = _node(b, r"""
      const basic = (u, p) => "Basic " + Buffer.from(u + ":" + p).toString("base64");
      const env = { SITE_PASSWORD: "correct horse battery" };
      const mw = (await imp("functions/_middleware.js")).onRequest;
      const cf = async (auth, e) => { const r = await mw({ request: new Request("https://mon.pages.dev/", { headers: auth ? { authorization: auth } : {} }), env: e || env, next: async () => new Response("site") }); return [r.status, r.headers.get("www-authenticate")]; };
      globalThis.Netlify = { env: { get: (k) => ({ SITE_PASSWORD: "correct horse battery", SITE_USER: "ops" })[k] } };
      const edge = (await imp("netlify/edge-functions/site-gate.js")).default;
      const nf = async (auth) => (await edge(new Request("https://mon.netlify.app/api/echo", { headers: auth ? { authorization: auth } : {} }), { next: async () => new Response("site") })).status;
      process.env.SITE_PASSWORD = "correct horse battery";
      const L = require("./index.js").handler;
      const lam = async (path, auth) => { const r = await L({ rawPath: path, headers: auth ? { authorization: auth } : {}, requestContext: { http: { method: "GET" } } }); return [r.statusCode, r.statusCode === 200 ? r.body.slice(0, 30) : null]; };
      const srv = await listen(); const port = srv.address().port;
      const cr = async (p, auth) => { const r = await call(port, "GET", p, auth ? { authorization: auth } : {}); return [r.status, r.status === 200 ? r.body.slice(0, 30) : null]; };
      const cloudrun = [await cr("/", null), await cr("/docs", basic("x", "correct horse battery")), await cr("/%2e%2e/package.json", basic("x", "correct horse battery")),
                        await cr("/api/echo", basic("x", "nope"))];
      srv.close();
      out({ cloudrun,
        cf: [await cf(null), await cf(basic("anyone", "correct horse battery")), await cf(basic("anyone", "wrong")), await cf("Bearer x"), await cf(basic("a", "b"), {})],
        netlify: [await nf(null), await nf(basic("ops", "correct horse battery")), await nf(basic("other", "correct horse battery"))],
        lambda: [await lam("/", null), await lam("/", basic("x", "correct horse battery")), await lam("/docs/", basic("x", "correct horse battery")),
                 await lam("/docs", basic("x", "correct horse battery")), await lam("/../package.json", basic("x", "correct horse battery")),
                 await lam("/api/echo", basic("x", "nope"))],
      });""")
    assert got["cf"] == [[401, 'Basic realm="site", charset="UTF-8"'], [200, None], [401, 'Basic realm="site", charset="UTF-8"'],
                         [401, 'Basic realm="site", charset="UTF-8"'], [500, None]]  # no SITE_PASSWORD set: fail closed
    assert got["cloudrun"] == [[401, None], [200, "<h1>docs</h1>"], [404, None], [401, None]]
    assert got["netlify"] == [401, 200, 401]  # SITE_USER is checked when set
    assert got["lambda"] == [[401, None], [200, "<h1>home</h1>"], [200, "<h1>docs</h1>"], [200, "<h1>docs</h1>"], [404, None], [401, None]]


# ---- deploys (APIs and CLIs faked) --------------------------------------------------------------------------------------

class R:
    def __init__(self, code, body=None):
        self.status_code, self._b, self.text = code, body or {}, json.dumps(body or {})

    def json(self):
        return self._b


def test_cloudflare_deploy_sets_access_then_secrets_then_runs_wrangler(mod, fsite, monkeypatch):
    calls, runs = [], []

    def fake(method, url, **kw):
        path = url.replace("https://api.cloudflare.com/client/v4/accounts/acc1", "")
        calls.append((method, path, kw.get("json")))
        if method == "GET" and path == "/pages/projects/mon":
            return R(404)
        if method == "GET" and path.startswith("/access/"):
            return R(200, {"result": []})
        if method == "POST" and path == "/access/policies":
            return R(200, {"result": {"id": "pol1"}})
        return R(200, {"result": {}})

    def fake_run(self, args, cwd, env):
        runs.append((args, env, None))
        assert (__import__("pathlib").Path(cwd) / "functions" / "api" / "echo.js").exists()
        return "Deployment complete! https://abc123.mon.pages.dev\n"

    monkeypatch.setattr(mod, "_http", fake)
    monkeypatch.setattr(mod.StaticSitePublishComponent, "_run", fake_run)
    monkeypatch.setattr(shutil, "which", lambda n: f"/usr/bin/{n}")
    monkeypatch.setenv("CLOUDFLARE_API_TOKEN", "cf-secret-token")
    monkeypatch.setenv("CLOUDFLARE_ACCOUNT_ID", "acc1")
    monkeypatch.setenv("DAGSTER_CHAT_API_TOKEN", "dagster-secret")
    out = mod.StaticSitePublishComponent(
        asset_name="p", target="cloudflare_pages", source_dir=str(fsite), cloudflare_project="mon",
        function_env={"DAGSTER_CHAT_API_TOKEN": "DAGSTER_CHAT_API_TOKEN"},
        protection={"mode": "cloudflare_access", "allowed_email_domains": ["example.com"], "allowed_emails": ["c@contractor.io"]}).publish()
    steps = [(m, p) for m, p, _ in calls]
    assert steps == [("GET", "/pages/projects/mon"), ("POST", "/pages/projects"), ("GET", "/access/policies"), ("POST", "/access/policies"),
                     ("GET", "/access/apps"), ("POST", "/access/apps"), ("PATCH", "/pages/projects/mon")]
    assert calls[3][2]["include"] == [{"email_domain": {"domain": "example.com"}}, {"email": {"email": "c@contractor.io"}}]
    app = calls[5][2]
    assert app["domain"] == "mon.pages.dev" and app["policies"] == [{"id": "pol1", "precedence": 1}]
    assert {"type": "public", "uri": "*.mon.pages.dev"} in app["destinations"]
    assert calls[6][2]["deployment_configs"]["production"]["env_vars"]["DAGSTER_CHAT_API_TOKEN"] == {"type": "secret_text", "value": "dagster-secret"}
    args, env, _ = runs[0]
    assert args[1:6] == ["--yes", "wrangler", "pages", "deploy", "public"] and "--project-name" in args
    assert env == {"CLOUDFLARE_API_TOKEN": "cf-secret-token", "CLOUDFLARE_ACCOUNT_ID": "acc1"}
    assert "cf-secret-token" not in " ".join(args) and "dagster-secret" not in " ".join(args)
    assert out["url"] == "https://mon.pages.dev" and out["deploy_url"] == "https://abc123.mon.pages.dev"
    assert out["protection"] == "cloudflare_access" and out["env_set"] == ["DAGSTER_CHAT_API_TOKEN"]


def test_netlify_with_functions_sets_env_and_deploys_with_the_cli(mod, fsite, monkeypatch):
    calls, runs = [], []

    def fake(method, url, **kw):
        path = url.replace("https://api.netlify.com/api/v1", "")
        calls.append((method, path, kw.get("params"), kw.get("json")))
        if method == "GET":
            return R(200, {"id": "site-uuid", "account_id": "acct9"})
        if method == "PUT":
            return R(404)
        return R(201, [{}])

    def fake_run(self, args, cwd, env):
        runs.append((args, env))
        assert (__import__("pathlib").Path(cwd) / "netlify" / "edge-functions" / "site-gate.js").exists()
        return 'deploying...\n{"deploy_id": "d1", "url": "https://mon.netlify.app", "deploy_url": "https://d1--mon.netlify.app"}'

    monkeypatch.setattr(mod, "_http", fake)
    monkeypatch.setattr(mod.StaticSitePublishComponent, "_run", fake_run)
    monkeypatch.setattr(shutil, "which", lambda n: f"/usr/bin/{n}")
    monkeypatch.setenv("NETLIFY_AUTH_TOKEN", "nf-secret")
    monkeypatch.setenv("MON_PASSWORD", "a long site password")
    out = mod.StaticSitePublishComponent(asset_name="p", target="netlify", source_dir=str(fsite), site_id="mon",
                                         protection={"mode": "password", "password_env_var": "MON_PASSWORD", "user": "ops"}).publish()
    assert [(m, p) for m, p, _, _ in calls] == [("GET", "/sites/mon"), ("PUT", "/accounts/acct9/env/SITE_PASSWORD"),
                                                ("POST", "/accounts/acct9/env"), ("PUT", "/accounts/acct9/env/SITE_USER"), ("POST", "/accounts/acct9/env")]
    assert calls[2][2] == {"site_id": "site-uuid"} and calls[2][3] == [{"key": "SITE_PASSWORD", "values": [{"value": "a long site password", "context": "all"}]}]
    args, env = runs[0]
    assert "netlify-cli" in args and "--prod" in args and args[args.index("--site") + 1] == "mon" and env == {"NETLIFY_AUTH_TOKEN": "nf-secret"}
    assert out["deploy_id"] == "d1" and out["url"] == "https://mon.netlify.app" and out["protection"] == "password"
    monkeypatch.setenv("MON_PASSWORD", "short")
    with pytest.raises(ValueError, match="at least 12"):
        mod.StaticSitePublishComponent(asset_name="p", target="netlify", source_dir=str(fsite), site_id="mon",
                                       protection={"mode": "password", "password_env_var": "MON_PASSWORD"}).publish()


def test_aws_lambda_creates_function_and_url(mod, fsite, monkeypatch):
    ops = []

    class NotFound(Exception):
        def __init__(self):
            self.response = {"Error": {"Code": "ResourceNotFoundException"}}

    class Waiter:
        def wait(self, **kw):
            ops.append(("wait",))

    class Lambda:
        def __getattr__(self, name):
            def call(**kw):
                ops.append((name, kw))
                if name in ("get_function", "get_function_url_config"):
                    raise NotFound()
                if name == "create_function_url_config":
                    return {"FunctionUrl": "https://xyz.lambda-url.us-east-1.on.aws/", "FunctionArn": "arn:fn", "AuthType": kw["AuthType"]}
                return {}
            return call

        def get_waiter(self, name):
            return Waiter()

    botocore = types.ModuleType("botocore")
    exc = types.ModuleType("botocore.exceptions")
    exc.ClientError = NotFound
    boto3 = types.ModuleType("boto3")
    boto3.client = lambda svc, **kw: Lambda()
    monkeypatch.setitem(sys.modules, "boto3", boto3)
    monkeypatch.setitem(sys.modules, "botocore", botocore)
    monkeypatch.setitem(sys.modules, "botocore.exceptions", exc)
    monkeypatch.setenv("SITE_PASSWORD", "another long password")
    monkeypatch.setenv("TOK", "dagster-secret")
    c = dict(asset_name="p", target="aws_lambda", source_dir=str(fsite), lambda_function_name="mon", function_env={"DAGSTER_CHAT_API_TOKEN": "TOK"},
             protection={"mode": "password"})
    with pytest.raises(ValueError, match="lambda_role_arn"):
        mod.StaticSitePublishComponent(**c).publish()
    ops.clear()
    out = mod.StaticSitePublishComponent(lambda_role_arn="arn:aws:iam::1:role/r", **c).publish()
    create = next(kw for n, *kw in ops if n == "create_function")[0]
    assert create["Handler"] == "index.handler" and create["Timeout"] == 120 and create["Runtime"] == "nodejs22.x"
    assert create["Environment"]["Variables"] == {"DAGSTER_CHAT_API_TOKEN": "dagster-secret", "SITE_PASSWORD": "another long password"}
    import io
    import zipfile
    names = zipfile.ZipFile(io.BytesIO(create["Code"]["ZipFile"])).namelist()
    assert "index.js" in names and "public/index.html" in names and "_src/api/echo.js" in names and "api/echo.js" not in names
    url = next(kw for n, *kw in ops if n == "create_function_url_config")[0]
    assert url["AuthType"] == "NONE"
    assert [kw[0]["Action"] for n, *kw in ops if n == "add_permission"] == ["lambda:InvokeFunctionUrl", "lambda:InvokeFunction"]
    assert out["url"].endswith(".on.aws/") and out["auth_type"] == "NONE" and out["protection"] == "password"
    ops.clear()
    managed = mod.StaticSitePublishComponent(lambda_role_arn="arn:r", **dict(c, protection={"mode": "managed", "managed_by": "CloudFront + Cognito"})).publish()
    assert managed["auth_type"] == "AWS_IAM" and managed["protection"] == "managed: CloudFront + Cognito"
    assert not [n for n, *kw in ops if n == "add_permission"]


def test_azure_layout_puts_functions_in_api_and_entra_in_the_config(mod, fsite):
    lay = mod.host_layout(str(fsite), _files(fsite), "azure_static_web_apps", protection="azure_entra",
                          azure_tenant_id="11111111-2222-3333-4444-555555555555")
    assert {"api/functions/api__echo.js", "api/functions/api__nested__deep.js", "api/host.json", "api/_host/shim.js",
            "api/_src/api/_config.json"} <= set(lay)
    assert not [k for k in lay if k.startswith(("_src/", "_host/", "public/api/"))] and "package.json" not in lay
    pkg = json.loads(lay["api/package.json"])
    assert pkg["main"] == "functions/*.js" and "@azure/functions" in pkg["dependencies"]
    assert b'route: "nested/deep"' in lay["api/functions/api__nested__deep.js"]
    cfg = json.loads(lay["public/staticwebapp.config.json"])
    reg = cfg["auth"]["identityProviders"]["azureActiveDirectory"]["registration"]
    assert reg["openIdIssuer"] == "https://login.microsoftonline.com/11111111-2222-3333-4444-555555555555/v2.0"
    assert cfg["routes"][-1] == {"route": "/*", "allowedRoles": ["authenticated"]}
    assert {"route": "/.auth/login/github", "statusCode": 404} in cfg["routes"]
    assert cfg["responseOverrides"]["401"]["statusCode"] == 302
    plain = json.loads(mod.host_layout(str(fsite), _files(fsite), "azure_static_web_apps")["public/staticwebapp.config.json"])
    assert "auth" not in plain and "routes" not in plain


def test_cloud_run_layout_is_a_container(mod, fsite):
    lay = mod.host_layout(str(fsite), _files(fsite), "cloud_run", protection="password")
    assert {"server.js", "Dockerfile", "_host/static.js", "_host/shim.js", "_src/api/echo.js", "public/index.html"} <= set(lay)
    assert b'CMD ["node", "server.js"]' in lay["Dockerfile"] and b"const GATE = true" in lay["server.js"]


def test_azure_deploy_through_resource_manager(mod, fsite, monkeypatch):
    calls, runs = [], []

    def fake(method, url, **kw):
        path = url.split("/staticSites/mon")[-1]
        calls.append((method, path, kw.get("json")))
        if method == "GET":
            return R(404)
        if method == "PUT" and path == "":
            return R(201, {"sku": {"name": "Standard"}, "properties": {"defaultHostname": "happy-sea-1.azurestaticapps.net"}})
        if path == "/listAppSettings":
            return R(200, {"properties": {"KEEP": "me"}})
        if path == "/listSecrets":
            return R(200, {"properties": {"apiKey": "deploy-token-xyz"}})
        return R(200, {})

    def fake_run(self, args, cwd, env):
        if "install" in args:  # npm install in api/ (@azure/functions)
            assert cwd.replace("\\", "/").endswith("/api")
            return ""
        runs.append((args, env))
        assert (__import__("pathlib").Path(cwd) / "api" / "functions" / "api__echo.js").exists()
        return "Project deployed to https://happy-sea-1.azurestaticapps.net"

    identity = types.ModuleType("azure.identity")
    identity.DefaultAzureCredential = lambda: types.SimpleNamespace(get_token=lambda scope: types.SimpleNamespace(token="arm-token"))
    monkeypatch.setitem(sys.modules, "azure", types.ModuleType("azure"))
    monkeypatch.setitem(sys.modules, "azure.identity", identity)
    monkeypatch.setattr(mod, "_http", fake)
    monkeypatch.setattr(mod.StaticSitePublishComponent, "_run", fake_run)
    monkeypatch.setattr(shutil, "which", lambda n: f"/usr/bin/{n}")
    monkeypatch.setenv("AZURE_SUBSCRIPTION_ID", "sub1")
    monkeypatch.setenv("TOK", "dagster-secret")
    monkeypatch.setenv("SITE_PASSWORD", "a long azure password")
    out = mod.StaticSitePublishComponent(asset_name="p", target="azure_static_web_apps", source_dir=str(fsite), azure_static_web_app="mon",
                                         azure_resource_group="rg", azure_sku="Standard", function_env={"DAGSTER_CHAT_API_TOKEN": "TOK"},
                                         protection={"mode": "password"}).publish()
    assert [(m, p) for m, p, _ in calls] == [("GET", ""), ("PUT", ""), ("POST", "/listAppSettings"), ("PUT", "/config/appsettings"),
                                             ("PUT", "/basicAuth/default"), ("POST", "/listSecrets")]
    assert calls[1][2]["sku"] == {"name": "Standard", "tier": "Standard"}
    assert calls[3][2] == {"properties": {"KEEP": "me", "DAGSTER_CHAT_API_TOKEN": "dagster-secret"}}  # merged, password not a setting
    assert calls[4][2]["properties"]["password"] == "a long azure password"
    args, env = runs[0]
    assert "@azure/static-web-apps-cli" in args and args[args.index("--api-location") + 1] == "api"
    assert env == {"SWA_CLI_DEPLOYMENT_TOKEN": "deploy-token-xyz"} and "deploy-token-xyz" not in " ".join(args)
    assert out["url"] == "https://happy-sea-1.azurestaticapps.net" and out["protection"] == "password"
    assert out["env_set"] == ["DAGSTER_CHAT_API_TOKEN"]


def test_azure_deploy_with_only_a_deployment_token(mod, fsite, monkeypatch):
    runs = []
    monkeypatch.setattr(mod.StaticSitePublishComponent, "_run", lambda self, a, c, e: ("install" in a) or runs.append(e) or "")
    monkeypatch.setattr(shutil, "which", lambda n: f"/usr/bin/{n}")
    monkeypatch.setenv("AZURE_STATIC_WEB_APPS_API_TOKEN", "tok")
    out = mod.StaticSitePublishComponent(asset_name="p", target="azure_static_web_apps", source_dir=str(fsite), azure_static_web_app="mon").publish()
    assert runs[-1] == {"SWA_CLI_DEPLOYMENT_TOKEN": "tok"} and out["protection"] == "none" and "warning" in out


def test_cloud_run_deploy_with_iap(mod, fsite, monkeypatch, tmp_path):
    runs = []

    def fake_run(self, args, cwd, env):
        runs.append(list(args))
        if args[1:3] == ["run", "deploy"]:
            if "--env-vars-file" in args:
                runs[-1].append(json.load(open(args[args.index("--env-vars-file") + 1], encoding="utf-8")))
            assert (__import__("pathlib").Path(args[args.index("--source") + 1]) / "server.js").exists()
            return '{"status": {"url": "https://mon-abc-uc.a.run.app"}}'
        if args[1:3] == ["projects", "describe"]:
            return "123456\n"
        return ""

    monkeypatch.setattr(mod.StaticSitePublishComponent, "_run", fake_run)
    monkeypatch.setattr(shutil, "which", lambda n: f"/usr/bin/{n}")
    monkeypatch.setenv("TOK", "dagster-secret")
    out = mod.StaticSitePublishComponent(asset_name="p", target="cloud_run", source_dir=str(fsite), cloud_run_service="mon", gcp_project="proj",
                                         function_env={"DAGSTER_CHAT_API_TOKEN": "TOK"},
                                         protection={"mode": "iap", "allowed_email_domains": ["example.com"], "allowed_emails": ["c@x.io"]}).publish()
    deploy = runs[0]
    assert "--no-allow-unauthenticated" in deploy and "--iap" in deploy and deploy[deploy.index("--timeout") + 1] == "120"
    assert deploy[-1] == {"DAGSTER_CHAT_API_TOKEN": "dagster-secret"} and "dagster-secret" not in " ".join(map(str, deploy[:-1]))
    assert "--member=serviceAccount:service-123456@gcp-sa-iap.iam.gserviceaccount.com" in runs[2]
    assert [a for r in runs[3:] for a in r if a.startswith("--member=")] == ["--member=domain:example.com", "--member=user:c@x.io"]
    assert out["url"] == "https://mon-abc-uc.a.run.app" and out["protection"] == "iap (2 members)"
    runs.clear()
    open_ = mod.StaticSitePublishComponent(asset_name="p", target="cloud_run", source_dir=str(fsite), cloud_run_service="mon").publish()
    assert "--allow-unauthenticated" in runs[0] and "--env-vars-file" not in runs[0] and "warning" in open_
