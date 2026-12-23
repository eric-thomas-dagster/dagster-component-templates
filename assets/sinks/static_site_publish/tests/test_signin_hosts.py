"""protection: signin on netlify, aws_lambda and cloud_run: the whole sign-in flow under node through each host's own
entry (Netlify Edge Function + Functions, the Lambda handler, the Cloud Run server), with the identity provider stubbed.
Same checks as vercel_signin's middleware: pages redirect to sign-in, functions get 401, the callback's session cookie
opens the site, a forged cookie or another domain's email doesn't."""
import types

import pytest

from .test_function_hosts import _files, _node, fsite, needs_node  # noqa: F401  (fsite is a fixture)

HOSTS = ("netlify", "aws_lambda", "cloud_run")
AZURE_STUB = "exports.app = { http() {} };\n"


def _build_signin(mod, d, out, **signin):
    cfg = mod.VercelSignIn(allowed_email_domains=["example.com"], **signin).site_config()
    merged = {}
    for host in HOSTS:
        merged.update(mod.host_layout(str(d), _files(d), host, protection="signin", project="mon", signin=cfg))
    for rel, data in merged.items():
        p = out / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    return out, merged


FLOW = r"""
  process.env.SIGNIN_CLIENT_ID = "cid.apps.example"; process.env.SIGNIN_CLIENT_SECRET = "csecret"; process.env.SIGNIN_SESSION_SECRET = "s".repeat(40);
  global.Netlify = { env: { get: (k) => process.env[k] } };
  let claims = null;
  const idt = (c) => "h." + Buffer.from(JSON.stringify(c)).toString("base64url") + ".sig";
  global.fetch = async (url) => {
    if (String(url).endsWith("/.well-known/openid-configuration"))
      return new Response(JSON.stringify({ authorization_endpoint: "https://idp/auth", token_endpoint: "https://idp/token" }), { headers: { "content-type": "application/json" } });
    return new Response(JSON.stringify({ id_token: idt(claims) }), { headers: { "content-type": "application/json" } });
  };
  const gateMod = await imp("netlify/edge-functions/site-gate.js");
  const lambda = require("./index.js");
  const srv = await listen(); const port = srv.address().port;

  // One request through a host: {status, location, cookies: [set-cookie...], body}
  async function hit(host, method, p, cookie, accept) {
    const headers = { accept: accept || "text/html", host: "mon.example" };
    if (cookie) headers.cookie = cookie;
    if (host === "netlify") {
      const req = new Request("https://mon.example" + p, { method, headers });
      const r = await gateMod.default(req, { next: async () => null });
      if (r) return { status: r.status, location: r.headers.get("location"), cookies: r.headers.getSetCookie(), body: await r.text() };
      const u = new URL(req.url);
      if (u.pathname.startsWith("/api/")) {
        const name = u.pathname.slice(1).replace(/\//g, "__");
        const fr = await (await imp(`netlify/functions/${name}.mjs`)).default(new Request(req.url, { method, headers }), {});
        return { status: fr.status, location: fr.headers.get("location"), cookies: fr.headers.getSetCookie(), body: await fr.text() };
      }
      return { status: 200, location: null, cookies: [], body: "static " + u.pathname };
    }
    if (host === "aws_lambda") {
      const [pathPart, qs] = p.split("?");
      const l = await lambda.handler({ rawPath: pathPart, rawQueryString: qs || "", cookies: cookie ? cookie.split("; ") : undefined,
        headers: { accept: headers.accept, host: "mon.example" }, requestContext: { http: { method } } });
      const h = l.headers || {};
      return { status: l.statusCode, location: h.location || h.Location || null, cookies: l.cookies || [].concat(h["set-cookie"] || []),
               body: l.isBase64Encoded ? Buffer.from(l.body, "base64").toString() : (l.body || "") };
    }
    const r = await call(port, method, p, headers);
    return { status: r.status, location: r.headers.location || null, cookies: [].concat(r.headers["set-cookie"] || []), body: r.body };
  }
  const jar = (cookies, name) => { const c = (cookies || []).find((x) => x.startsWith(name + "=")); return c ? c.split(";")[0] : null; };

  const res = {};
  for (const host of ["netlify", "aws_lambda", "cloud_run"]) {
    const o = {};
    const page = await hit(host, "GET", "/docs/");
    o.page = [page.status, page.location];
    o.api = (await hit(host, "GET", "/api/echo", null, "application/json")).status;
    const login = await hit(host, "GET", "/api/auth/login?next=%2Fdocs%2F");
    const loc = new URL(login.location);
    o.login = [login.status, loc.origin + loc.pathname, loc.searchParams.get("redirect_uri")];
    const stateCookie = jar(login.cookies, "__Host-signin-state");
    const st = JSON.parse(decodeURIComponent(stateCookie.split("=").slice(1).join("=")));
    const base = { iss: "https://accounts.google.com", aud: "cid.apps.example", exp: Date.now() / 1000 + 600, nonce: st.nonce, email_verified: true };
    claims = { ...base, email: "bob@gmail.com" };
    o.other = (await hit(host, "GET", `/api/auth/callback?code=abc&state=${st.state}`, stateCookie)).status;
    claims = { ...base, email: "Ann@Example.com" };
    const cb = await hit(host, "GET", `/api/auth/callback?code=abc&state=${st.state}`, stateCookie);
    const sess = jar(cb.cookies, "__Host-signin");
    o.callback = [cb.status, cb.location, !!sess];
    const inPage = await hit(host, "GET", "/docs/", sess);
    o.signed_page = [inPage.status, /docs/.test(inPage.body)];
    const inApi = await hit(host, "POST", "/api/echo", sess, "application/json");
    o.signed_api = inApi.status;
    const forged = sess.slice(0, -2) + (sess.endsWith("A") ? "BB" : "AA");
    o.forged = (await hit(host, "GET", "/docs/", forged)).status;
    o.privacy_public = (await hit(host, "GET", "/api/auth/privacy")).status;
    res[host] = o;
  }
  srv.close();
  out(res);"""


@needs_node
def test_signin_flow_on_every_signin_host(mod, fsite, tmp_path):  # noqa: F811
    build, layout = _build_signin(mod, fsite, tmp_path / "b")
    assert "middleware.js" not in layout and "_src/api/auth/callback.js" in layout and "netlify/functions/api__auth__login.mjs" in layout
    got = _node(build, FLOW)
    for host in HOSTS:
        o = got[host]
        assert o["page"] == [302, "/api/auth/login?next=%2Fdocs%2F"], (host, o)
        assert o["api"] == 401, (host, o)
        assert o["login"] == [302, "https://idp/auth", "https://mon.example/api/auth/callback"], (host, o)
        assert o["other"] == 403, (host, o)
        assert o["callback"] == [302, "/docs/", True], (host, o)
        assert o["signed_page"] == [200, True], (host, o)
        assert o["signed_api"] == 201, (host, o)
        assert o["forged"] == 302, (host, o)
        assert o["privacy_public"] == 200, (host, o)


def test_signin_needs_config_and_a_signin_host(mod, fsite):  # noqa: F811
    with pytest.raises(Exception, match="needs signin"):
        mod.StaticSitePublishComponent(asset_name="p", target="netlify", source_dir="x", site_id="m", protection={"mode": "signin"})
    with pytest.raises(Exception, match="doesn't work with target cloudflare_pages"):
        mod.StaticSitePublishComponent(asset_name="p", target="cloudflare_pages", source_dir="x", cloudflare_project="m",
                                       protection={"mode": "signin", "signin": {"allowed_email_domains": ["example.com"]}})
    with pytest.raises(Exception, match="is for mode: signin"):
        mod.StaticSitePublishComponent(asset_name="p", target="netlify", source_dir="x", site_id="m",
                                       protection={"mode": "password", "signin": {"allowed_email_domains": ["example.com"]}})
    with pytest.raises(Exception, match="set by protection: signin"):
        mod.StaticSitePublishComponent(asset_name="p", target="netlify", source_dir="x", site_id="m",
                                       function_env={"SIGNIN_SESSION_SECRET": "X"},
                                       protection={"mode": "signin", "signin": {"allowed_email_domains": ["example.com"]}})
    (fsite / "api" / "auth").mkdir()
    (fsite / "api" / "auth" / "login.js").write_text("module.exports = () => {};", encoding="utf-8")
    with pytest.raises(ValueError, match="already has api/auth/login.js"):
        mod.host_layout(str(fsite), _files(fsite), "aws_lambda", protection="signin", signin={"emails": [], "domains": ["x.com"], "public": []})


def test_signin_secrets_go_to_the_host(mod, fsite, monkeypatch):  # noqa: F811
    monkeypatch.setenv("SIGNIN_CLIENT_ID", "cid")
    monkeypatch.setenv("SIGNIN_CLIENT_SECRET", "csec")
    monkeypatch.setenv("SIGNIN_SESSION_SECRET", "short")
    c = mod.StaticSitePublishComponent(asset_name="p", target="aws_lambda", source_dir=str(fsite), lambda_function_name="mon",
                                       protection={"mode": "signin", "signin": {"allowed_email_domains": ["example.com"]}})
    with pytest.raises(ValueError, match="at least 32 characters"):
        c._host_secrets()
    monkeypatch.setenv("SIGNIN_SESSION_SECRET", "s" * 40)
    assert c._host_secrets() == {"SIGNIN_CLIENT_ID": "cid", "SIGNIN_CLIENT_SECRET": "csec", "SIGNIN_SESSION_SECRET": "s" * 40}
