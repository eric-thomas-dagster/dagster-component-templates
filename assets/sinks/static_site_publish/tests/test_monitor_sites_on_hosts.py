"""The two monitor sites (ingestion_monitor_site, asset_check_monitor_site) on every function host: their real api/*.js
(shared modules, api/_config.json, vercel.json durations) laid out for each host and called under node through each
adapter, with fetch stubbed so the Dagster+ request is recorded instead of sent. Each host must load the functions,
read the token from its own environment, call the configured GraphQL URL and answer the same thing."""
import importlib.util
import json
import pathlib

import pytest

from .test_function_hosts import _build, _files, _node, needs_node

SINKS = pathlib.Path(__file__).resolve().parents[2]


def _site_module(name):
    spec = importlib.util.spec_from_file_location(f"{name}_on_hosts", SINKS / name / "component.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def _write_site(name, cls, out):
    comp = getattr(_site_module(name), cls)(asset_name="mon", output_dir=str(out), graphql_url="https://acme.dagster.cloud/prod/graphql",
                                            token_env_var="DAGSTER_TOKEN")
    for rel, text in comp.site_files().items():
        p = out / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, encoding="utf-8")
    return out


DRIVE = r"""
  const seen = [];
  global.fetch = async (url, init) => {
    seen.push({ url: String(url), auth: (init && init.headers && (init.headers["Dagster-Cloud-Api-Token"] || init.headers.Authorization)) || null });
    return new Response(JSON.stringify({ errors: [{ message: "stubbed dagster" }] }), { status: 200, headers: { "content-type": "application/json" } });
  };
  process.env.DAGSTER_TOKEN = "tok-123";
  const mk = () => new Request("https://mon.example/api/state", { method: "GET" });
  const web = async (r) => ({ status: r.status, type: (r.headers.get("content-type") || "").split(";")[0], body: await r.text() });
  const res = {};
  res.netlify = await web(await (await imp("netlify/functions/api__state.mjs")).default(mk(), {}));
  res.cloudflare = await web(await (await imp("functions/api/state.js")).onRequest({ request: mk(), env: { DAGSTER_TOKEN: "tok-123" }, waitUntil() {} }));
  const l = await require("./index.js").handler({ rawPath: "/api/state", rawQueryString: "", headers: { host: "mon.example" }, requestContext: { http: { method: "GET" } } });
  res.lambda = { status: l.statusCode, type: String(l.headers["content-type"] || "").split(";")[0], body: l.isBase64Encoded ? Buffer.from(l.body, "base64").toString() : l.body };
  require("./api/functions/api__state.js");
  const ar = await AZ.api__state.handler(mk(), {});
  res.azure = { status: ar.status, type: (ar.headers.get("content-type") || "").split(";")[0], body: Buffer.from(ar.body).toString() };
  const srv = await listen();
  const cr = await call(srv.address().port, "GET", "/api/state");
  srv.close();
  res.cloudrun = { status: cr.status, type: String(cr.headers["content-type"] || "").split(";")[0], body: cr.body };
  out({ res, seen });"""


@needs_node
@pytest.mark.parametrize("name,cls", [("ingestion_monitor_site", "IngestionMonitorSiteComponent"),
                                      ("asset_check_monitor_site", "AssetCheckMonitorSiteComponent")])
def test_monitor_site_state_function_runs_the_same_on_every_host(mod, tmp_path, name, cls):
    site = _write_site(name, cls, tmp_path / "site")
    assert (site / "vercel.json").exists() and (site / "api" / "_config.json").exists()
    got = _node(_build(mod, site, tmp_path / "b"), DRIVE)
    hosts = ("netlify", "cloudflare", "lambda", "azure", "cloudrun")
    first = got["res"]["netlify"]
    for h in hosts:
        r = got["res"][h]
        assert r["type"] == "application/json", (h, r)
        assert "function failed" not in r["body"] and "Cannot find module" not in r["body"], (h, r["body"][:300])
        assert (r["status"], r["body"]) == (first["status"], first["body"]), (h, r, first)
    assert "stubbed dagster" in first["body"], first
    # Every host reached the configured Dagster+ URL with the token from its own environment.
    assert got["seen"] and all(s["url"] == "https://acme.dagster.cloud/prod/graphql" for s in got["seen"]), got["seen"][:3]
    assert all(s["auth"] == "tok-123" for s in got["seen"]), got["seen"][:3]
    assert len(got["seen"]) >= len(hosts)


def test_monitor_sites_need_a_function_host(mod, tmp_path):
    """A static host can't run the functions, so publishing a monitor site there must fail loudly, not ship a dead page."""
    site = _write_site("ingestion_monitor_site", "IngestionMonitorSiteComponent", tmp_path / "site")
    with pytest.raises(Exception) as e:
        mod.StaticSitePublishComponent(asset_name="p", target="github_pages", source_dir=str(site), repo="acme/mon", dry_run=True).publish()
    assert "function" in str(e.value).lower(), str(e.value)
