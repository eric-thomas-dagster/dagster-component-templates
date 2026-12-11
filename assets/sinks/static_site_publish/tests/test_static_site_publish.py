"""Every target with its SDK / HTTP faked, plus a local copy and an end-to-end chain from html_dashboard."""
import base64
import io
import json
import sys
import types
import zipfile

import pytest


@pytest.fixture()
def site(tmp_path):
    d = tmp_path / "site"
    (d / "archive").mkdir(parents=True)
    (d / "index.html").write_text("<h1>today</h1>", encoding="utf-8")
    (d / "archive" / "2026-12-10.html").write_text("<h1>old</h1>", encoding="utf-8")
    (d / "data.json").write_text("{}", encoding="utf-8")
    (d / "archive" / "2026-12-09.html").write_text("<h1>older</h1>", encoding="utf-8")
    return {"output_dir": str(d), "files": ["index.html", "archive/2026-12-10.html", "data.json"]}


def test_local_only_changed_and_all(mod, site, tmp_path):
    c = mod.StaticSitePublishComponent(asset_name="p", target="local", upstream_asset_key="d", dest_dir=str(tmp_path / "www"), prefix="stocks")
    out = c.publish(site)
    assert out["files"] == ["stocks/index.html", "stocks/archive/2026-12-10.html", "stocks/data.json"]
    assert (tmp_path / "www" / "stocks" / "index.html").read_text(encoding="utf-8") == "<h1>today</h1>"
    assert not (tmp_path / "www" / "stocks" / "archive" / "2026-12-09.html").exists()
    c2 = mod.StaticSitePublishComponent(asset_name="p", target="local", source_dir=site["output_dir"], dest_dir=str(tmp_path / "all"))
    assert len(c2.publish()["files"]) == 4


def test_s3_with_cloudfront(mod, site, monkeypatch):
    calls = []

    class Client:
        def __init__(self, name):
            self.name = name

        def put_object(self, **kw):
            calls.append(("put", kw["Key"], kw["ContentType"], kw["CacheControl"]))

        def create_invalidation(self, **kw):
            calls.append(("inv", kw["InvalidationBatch"]["Paths"]["Items"]))
            return {"Invalidation": {"Id": "I1"}}

    monkeypatch.setitem(sys.modules, "boto3", types.SimpleNamespace(client=lambda name, **kw: Client(name)))
    c = mod.StaticSitePublishComponent(asset_name="p", target="s3", upstream_asset_key="d", bucket="b", prefix="dash",
                                       cloudfront_distribution_id="E1", public_url="https://x.example.com/dash/")
    out = c.publish(site)
    assert ("put", "dash/index.html", "text/html; charset=utf-8", "max-age=300") in calls
    assert calls[-1] == ("inv", ["/dash/index.html", "/dash/archive/2026-12-10.html", "/dash/data.json"])
    assert out["invalidation_id"] == "I1" and out["url"] == "https://x.example.com/dash/"


def test_gcs_and_azure(mod, site, monkeypatch):
    uploaded = []

    class Blob:
        def __init__(self, k):
            self.k = k
            self.cache_control = None

        def upload_from_filename(self, path, content_type):
            uploaded.append(("gcs", self.k, content_type, self.cache_control))

    bucket = types.SimpleNamespace(blob=Blob)
    storage = types.SimpleNamespace(Client=lambda: types.SimpleNamespace(bucket=lambda name: bucket))
    google = types.ModuleType("google")
    cloud = types.ModuleType("google.cloud")
    cloud.storage = storage
    google.cloud = cloud
    monkeypatch.setitem(sys.modules, "google", google)
    monkeypatch.setitem(sys.modules, "google.cloud", cloud)
    mod.StaticSitePublishComponent(asset_name="p", target="gcs", upstream_asset_key="d", bucket="b").publish(site)
    assert ("gcs", "data.json", "application/json", "max-age=300") in uploaded

    class Container:
        def upload_blob(self, name, data, overwrite, content_settings):
            uploaded.append(("az", name, content_settings["content_type"]))

    blob_mod = types.ModuleType("azure.storage.blob")
    blob_mod.ContentSettings = lambda **kw: kw
    blob_mod.BlobServiceClient = types.SimpleNamespace(from_connection_string=lambda s: types.SimpleNamespace(
        get_container_client=lambda c: Container()))
    for name in ("azure", "azure.storage"):
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    monkeypatch.setitem(sys.modules, "azure.storage.blob", blob_mod)
    monkeypatch.setenv("AZURE_STORAGE_CONNECTION_STRING", "cs")
    mod.StaticSitePublishComponent(asset_name="p", target="azure_blob", upstream_asset_key="d").publish(site)
    assert ("az", "index.html", "text/html; charset=utf-8") in uploaded


def test_netlify_deploys_whole_folder_as_zip(mod, site, monkeypatch):
    got = {}

    def fake(method, url, **kw):
        got.update(url=url, data=kw["data"], headers=kw["headers"])
        return types.SimpleNamespace(status_code=200, json=lambda: {"id": "d1", "ssl_url": "https://s.netlify.app"}, text="")

    monkeypatch.setattr(mod, "_http", fake)
    monkeypatch.setenv("NETLIFY_AUTH_TOKEN", "n")
    out = mod.StaticSitePublishComponent(asset_name="p", target="netlify", upstream_asset_key="d", site_id="s1").publish(site)
    assert got["url"].endswith("/sites/s1/deploys") and got["headers"]["Content-Type"] == "application/zip"
    assert sorted(zipfile.ZipFile(io.BytesIO(got["data"])).namelist()) == [
        "archive/2026-12-09.html", "archive/2026-12-10.html", "data.json", "index.html"]
    assert out["url"] == "https://s.netlify.app" and out["deploy_id"] == "d1"


def test_validation_dry_run_and_missing_token(mod, site, monkeypatch):
    with pytest.raises(Exception, match="needs bucket"):
        mod.StaticSitePublishComponent(asset_name="p", target="s3", source_dir="x")
    with pytest.raises(Exception, match="upstream_asset_key or source_dir"):
        mod.StaticSitePublishComponent(asset_name="p", target="local", dest_dir="x")
    out = mod.StaticSitePublishComponent(asset_name="p", target="s3", upstream_asset_key="d", bucket="b", dry_run=True).publish(site)
    assert out["dry_run"] and len(out["files"]) == 3
    monkeypatch.delenv("NETLIFY_AUTH_TOKEN", raising=False)
    with pytest.raises(RuntimeError, match="NETLIFY_AUTH_TOKEN"):
        mod.StaticSitePublishComponent(asset_name="p", target="netlify", upstream_asset_key="d", site_id="s").publish(site)


def test_chain_from_html_dashboard(mod, tmp_path):
    import importlib.util
    import pathlib

    import dagster as dg

    path = pathlib.Path(mod.__file__).resolve().parents[1] / "html_dashboard" / "component.py"
    spec = importlib.util.spec_from_file_location("html_dashboard_for_chain", path)
    hd = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(hd)

    @dg.asset(name="analysis")
    def analysis():
        return {"items": [{"key": "META", "title": "Meta", "badge": "HOLD"}]}

    dash = hd.HtmlDashboardComponent(asset_name="dashboard", output_dir=str(tmp_path / "site"), content_asset_key="analysis")
    pub = mod.StaticSitePublishComponent(asset_name="published", target="local", upstream_asset_key="dashboard", dest_dir=str(tmp_path / "www"))
    result = dg.materialize([analysis, *dash.build_defs(None).assets, *pub.build_defs(None).assets], resources={"io_manager": dg.mem_io_manager})
    assert result.success
    assert (tmp_path / "www" / "index.html").exists() and len(result.output_for_node("published")) == 3


def test_vercel_deploys_whole_folder_inline(mod, site, monkeypatch):
    got = {}

    def fake(method, url, **kw):
        got.update(url=url, params=kw.get("params"), body=kw["json"], headers=kw["headers"])
        return types.SimpleNamespace(status_code=200, json=lambda: {"id": "dpl_1", "url": "stocks-abc.vercel.app"}, text="")

    monkeypatch.setattr(mod, "_http", fake)
    monkeypatch.setenv("VERCEL_TOKEN", "v")
    out = mod.StaticSitePublishComponent(asset_name="p", target="vercel", upstream_asset_key="d", vercel_project="stocks",
                                         vercel_team_id="team_1").publish(site)
    assert got["url"] == "https://api.vercel.com/v13/deployments" and got["params"] == {"teamId": "team_1"}
    assert got["body"]["target"] == "production" and got["body"]["name"] == "stocks"
    assert sorted(f["file"] for f in got["body"]["files"]) == ["archive/2026-12-09.html", "archive/2026-12-10.html", "data.json", "index.html"]
    assert out["url"] == "https://stocks-abc.vercel.app" and out["deploy_id"] == "dpl_1"
    with pytest.raises(Exception, match="needs vercel_project"):
        mod.StaticSitePublishComponent(asset_name="p", target="vercel", source_dir="x")


def test_vercel_env_protection_and_functions_only_on_vercel(mod, tmp_path, monkeypatch):
    site = tmp_path / "chat"
    (site / "api").mkdir(parents=True)
    (site / "index.html").write_text("<h1>chat</h1>")
    (site / "api" / "ask.js").write_text("module.exports = () => {}")
    calls = []

    def fake(method, url, **kw):
        calls.append((method, url, kw.get("params"), kw.get("json")))
        if method == "GET":
            return types.SimpleNamespace(status_code=404, json=lambda: {}, text="")
        return types.SimpleNamespace(status_code=200, json=lambda: {"id": "dpl_2", "url": "chat-x.vercel.app"}, text="")

    monkeypatch.setattr(mod, "_http", fake)
    monkeypatch.setenv("VERCEL_TOKEN", "v")
    monkeypatch.setenv("DAGSTER_CHAT_API_TOKEN", "dagster-secret")
    out = mod.StaticSitePublishComponent(asset_name="p", target="vercel", source_dir=str(site), vercel_project="chat",
                                         vercel_env={"DAGSTER_API_TOKEN": "DAGSTER_CHAT_API_TOKEN"},
                                         vercel_protection="all").publish()
    steps = [(m, u.replace("https://api.vercel.com", "")) for m, u, _, _ in calls]
    assert steps == [("GET", "/v9/projects/chat"), ("POST", "/v11/projects"), ("POST", "/v10/projects/chat/env"),
                     ("PATCH", "/v9/projects/chat"), ("POST", "/v13/deployments")]
    env = calls[2]
    assert env[2] == {"upsert": "true"} and env[3]["key"] == "DAGSTER_API_TOKEN" and env[3]["value"] == "dagster-secret"
    assert env[3]["type"] == "encrypted" and calls[3][3] == {"ssoProtection": {"deploymentType": "all"}}
    assert sorted(f["file"] for f in calls[4][3]["files"]) == ["api/ask.js", "index.html"]
    assert "dagster-secret" not in json.dumps(calls[4][3])
    assert out["env_set"] == ["DAGSTER_API_TOKEN"] and out["protection"] == "all" and out["production_url"] == "https://chat.vercel.app"
    monkeypatch.setenv("GITHUB_TOKEN", "t")
    with pytest.raises(ValueError, match="target: vercel"):
        mod.StaticSitePublishComponent(asset_name="p", target="github_pages", source_dir=str(site), repo="me/chat").publish()


class FakeGitHub:
    """Just enough of the GitHub REST API: repos, contents (first commit), Git Data refs/commits/trees/blobs, Pages."""

    def __init__(self, repo_exists=True, branch_exists=True, login="me"):
        self.repo_exists, self.branch_exists, self.login = repo_exists, branch_exists, login
        self.calls, self.trees, self.n = [], [], 0

    class R:
        def __init__(self, code, body):
            self.status_code, self._b, self.text = code, body, json.dumps(body)

        def json(self):
            return self._b

    def __call__(self, method, url, **kw):
        body = kw.get("json")
        self.calls.append((method, url.replace("https://api.github.com", ""), body))
        path = url.replace("https://api.github.com", "")
        R = self.R
        if path == "/user":
            return R(200, {"login": self.login})
        if method == "GET" and path.count("/") == 3:  # /repos/o/n
            return R(200, {}) if self.repo_exists else R(404, {})
        if method == "POST" and path.endswith("/repos"):
            self.repo_exists = True
            return R(201, {})
        if method == "PUT" and "/contents/" in path:
            self.branch_exists = True
            return R(201, {"commit": {"sha": "c0"}})
        if method == "GET" and "/git/ref/heads/" in path:
            return R(200, {"object": {"sha": "c0"}}) if self.branch_exists else R(404, {})
        if method == "GET" and "/git/commits/" in path:
            return R(200, {"tree": {"sha": "t0"}})
        if method == "POST" and path.endswith("/git/blobs"):
            return R(201, {"sha": "b1"})
        if method == "POST" and path.endswith("/git/trees"):
            self.n += 1
            self.trees.append(body)
            return R(201, {"sha": f"t{self.n}"})
        if method == "POST" and path.endswith("/git/commits"):
            return R(201, {"sha": "c1"})
        if method == "PATCH" and "/git/refs/heads/" in path:
            return R(200, {})
        if method == "GET" and path.endswith("/pages"):
            return R(404, {})
        return R(201, {})


def test_github_pages_publishes_one_commit(mod, site, monkeypatch):
    gh = FakeGitHub()
    monkeypatch.setattr(mod, "_http", gh)
    monkeypatch.setenv("GITHUB_TOKEN", "t")
    out = mod.StaticSitePublishComponent(asset_name="p", target="github_pages", upstream_asset_key="d", repo="me/site").publish(site)
    assert out["commits"] == ["c1"] and len(out["files"]) == 3
    (tree,) = gh.trees
    assert tree["base_tree"] == "t0"
    index = next(e for e in tree["tree"] if e["path"] == "index.html")
    assert index["content"] == "<h1>today</h1>" and index["mode"] == "100644"
    commit = next(c for c in gh.calls if c[1].endswith("/git/commits") and c[0] == "POST")
    assert commit[2]["tree"] == "t1" and commit[2]["parents"] == ["c0"]
    assert ("PATCH", "/repos/me/site/git/refs/heads/gh-pages", {"sha": "c1"}) in gh.calls
    posts = [c[1] for c in gh.calls if c[0] == "POST"]
    assert posts[-2:] == ["/repos/me/site/pages", "/repos/me/site/pages/builds"]
    assert out["pages"] == "enabled now; build requested"
    assert not any(c[0] == "PUT" for c in gh.calls)  # no per-file commits


def test_github_pages_creates_missing_repo_and_branch(mod, site, monkeypatch):
    gh = FakeGitHub(repo_exists=False, branch_exists=False, login="Me")
    monkeypatch.setattr(mod, "_http", gh)
    monkeypatch.setenv("GITHUB_TOKEN", "t")
    mod.StaticSitePublishComponent(asset_name="p", target="github_pages", upstream_asset_key="d", repo="me/site").publish(site)
    assert ("POST", "/user/repos", {"name": "site", "private": False, "auto_init": False,
                                    "description": "Published by Dagster (p)"}) in gh.calls
    put = next(c for c in gh.calls if c[0] == "PUT")
    assert put[1] == "/repos/me/site/contents/.nojekyll" and put[2]["branch"] == "gh-pages"
    with pytest.raises(RuntimeError, match="doesn't exist"):
        monkeypatch.setattr(mod, "_http", FakeGitHub(repo_exists=False))
        mod.StaticSitePublishComponent(asset_name="p", target="github_pages", upstream_asset_key="d", repo="org/site",
                                       create_repo=False).publish(site)


def test_github_pages_binary_files_go_as_blobs_and_big_sites_chunk(mod, tmp_path, monkeypatch):
    folder = tmp_path / "big"
    (folder / "items").mkdir(parents=True)
    for i in range(450):
        (folder / "items" / f"{i}.html").write_text(f"<p>{i}</p>")
    (folder / "logo.png").write_bytes(b"\x89PNG\x00\xff")
    gh = FakeGitHub()
    monkeypatch.setattr(mod, "_http", gh)
    monkeypatch.setenv("GITHUB_TOKEN", "t")
    out = mod.StaticSitePublishComponent(asset_name="p", target="github_pages", upstream_asset_key="d", repo="me/site",
                                         only_changed=False).publish({"output_dir": str(folder)})
    assert len(out["files"]) == 451 and len(gh.trees) == 2 and gh.trees[1]["base_tree"] == "t1"
    png = next(e for t in gh.trees for e in t["tree"] if e["path"] == "logo.png")
    assert png["sha"] == "b1" and "content" not in png
