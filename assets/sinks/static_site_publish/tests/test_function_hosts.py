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


def _build(mod, d, out, protection=None):
    """All three layouts merged into one folder (they share public/, _src/, _host/ and package.json)."""
    merged = {}
    for host in mod.FUNCTION_HOSTS:
        merged.update(mod.host_layout(str(d), _files(d), host, protection=protection, project="mon"))
    for rel, data in merged.items():
        p = out / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    return out


def _node(build, script):
    f = build / "_drive.js"
    f.write_text("const { pathToFileURL } = require('url'); const path = require('path');\n"
                 "const imp = (rel) => import(pathToFileURL(path.join(__dirname, rel)).href);\n"
                 "const out = (o) => console.log(JSON.stringify(o));\n(async () => {\n" + script
                 + "\n})().catch((e) => { console.error(e && e.stack || e); process.exit(1); });\n", encoding="utf-8")
    r = subprocess.run([NODE, str(f)], capture_output=True, text=True, timeout=60)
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
    (fsite / "middleware.js").write_text("export default () => {}")
    with pytest.raises(ValueError, match="Vercel Routing Middleware"):
        mod.host_layout(str(fsite), _files(fsite), "netlify")


# ---- protection rules --------------------------------------------------------------------------------------------------

def test_functions_off_vercel_need_protection(mod, fsite):
    for target, extra in (("netlify", {"site_id": "s"}), ("cloudflare_pages", {"cloudflare_project": "mon"}),
                          ("aws_lambda", {"lambda_function_name": "mon"})):
        c = mod.StaticSitePublishComponent(asset_name="p", target=target, source_dir=str(fsite), dry_run=True, **extra)
        with pytest.raises(ValueError, match="must be protected"):
            c.publish()
        open_ = mod.StaticSitePublishComponent(asset_name="p", target=target, source_dir=str(fsite), dry_run=True,
                                               allow_unprotected=True, **extra).publish()
        assert open_["protection"] == "none (allow_unprotected)" and "_host/shim.js" in open_["host_files"]
        pw = mod.StaticSitePublishComponent(asset_name="p", target=target, source_dir=str(fsite), dry_run=True,
                                            protection={"mode": "password"}, **extra).publish()
        assert pw["protection"] == "password"
    # a static site needs nothing
    static = fsite.parent / "static"
    static.mkdir()
    (static / "index.html").write_text("<p>x</p>")
    assert mod.StaticSitePublishComponent(asset_name="p", target="cloudflare_pages", source_dir=str(static), dry_run=True,
                                          cloudflare_project="mon").publish()["host_files"]


@pytest.mark.parametrize("kw,msg", [
    (dict(target="netlify", site_id="s", protection={"mode": "cloudflare_access", "allowed_emails": ["a@b.co"]}), "cloudflare_pages only"),
    (dict(target="cloudflare_pages", cloudflare_project="m", protection={"mode": "cloudflare_access"}), "allowed_email_domains"),
    (dict(target="aws_lambda", lambda_function_name="m", protection={"mode": "managed"}), "managed_by"),
    (dict(target="vercel", vercel_project="m", protection={"mode": "password"}), "vercel_protection"),
    (dict(target="aws_lambda", lambda_function_name="m", protection={"mode": "password", "password_env_var": "hunter2 x"}), "name an environment"),
    (dict(target="aws_lambda", lambda_function_name="m", protection={"mode": "password"}, allow_unprotected=True), "not both"),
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
      const boom = await (await imp("functions/api/echo.js")).onRequest({ request: new Request("https://mon.example/api/echo?boom=1"), env: {} });
      const deep = await (await imp("functions/api/nested/deep.js")).onRequest({ request: new Request("https://mon.example/api/nested/deep"), env: {} });
      out({ netlify, cloudflare, lambda, boom: [boom.status, await boom.json()], deep: [deep.headers.get("content-type"), await deep.text()] });""")
    want = {"method": "POST", "url": "/api/echo?a=1&a=2&x=y", "query": {"a": ["1", "2"], "x": "y"}, "body": {"hi": [1, 2]},
            "cookies": {"sid": "abc d", "theme": "dark"}, "host": "mon.example", "cfg": "v"}
    for host in ("netlify", "cloudflare", "lambda"):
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
      out({ type: r.headers.get("content-type"), chunks: chunks.length, text: chunks.join(""), lambda: l.body });""")
    assert got["type"] == "application/x-ndjson" and got["chunks"] >= 3  # arrives in pieces, not buffered
    assert got["text"] == got["lambda"] == '{"n":1}\n{"n":2}\n{"n":3}\n'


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
      out({
        cf: [await cf(null), await cf(basic("anyone", "correct horse battery")), await cf(basic("anyone", "wrong")), await cf("Bearer x"), await cf(basic("a", "b"), {})],
        netlify: [await nf(null), await nf(basic("ops", "correct horse battery")), await nf(basic("other", "correct horse battery"))],
        lambda: [await lam("/", null), await lam("/", basic("x", "correct horse battery")), await lam("/docs/", basic("x", "correct horse battery")),
                 await lam("/docs", basic("x", "correct horse battery")), await lam("/../package.json", basic("x", "correct horse battery")),
                 await lam("/api/echo", basic("x", "nope"))],
      });""")
    assert got["cf"] == [[401, 'Basic realm="site", charset="UTF-8"'], [200, None], [401, 'Basic realm="site", charset="UTF-8"'],
                         [401, 'Basic realm="site", charset="UTF-8"'], [500, None]]  # no SITE_PASSWORD set: fail closed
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
