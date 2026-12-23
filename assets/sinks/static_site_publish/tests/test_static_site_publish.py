"""Every target with its SDK / HTTP faked, plus a local copy and an end-to-end chain from html_dashboard."""
import base64
import io
import json
import shutil
import subprocess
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
    (site / "index.html").write_text("<h1>chat</h1>", encoding="utf-8")
    (site / "api" / "ask.js").write_text("module.exports = () => {}", encoding="utf-8")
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


def test_github_pages_create_repo_private(mod, site, monkeypatch):
    gh = FakeGitHub(repo_exists=False, branch_exists=False, login="Me")
    monkeypatch.setattr(mod, "_http", gh)
    monkeypatch.setenv("GITHUB_TOKEN", "t")
    mod.StaticSitePublishComponent(asset_name="p", target="github_pages", upstream_asset_key="d", repo="me/site",
                                   repo_visibility="private").publish(site)
    create = next(c for c in gh.calls if c[:2] == ("POST", "/user/repos"))
    assert create[2]["private"] is True


def test_github_pages_create_repo_403_says_create_it_by_hand(mod, site, monkeypatch):
    class NoAdmin(FakeGitHub):
        def __call__(self, method, url, **kw):
            if method == "POST" and url.endswith("/repos"):
                self.calls.append((method, url, kw.get("json")))
                return self.R(403, {"message": "Resource not accessible by personal access token"})
            return super().__call__(method, url, **kw)

    gh = NoAdmin(repo_exists=False)
    monkeypatch.setattr(mod, "_http", gh)
    monkeypatch.setenv("GITHUB_TOKEN", "t")
    with pytest.raises(RuntimeError) as e:
        mod.StaticSitePublishComponent(asset_name="p", target="github_pages", upstream_asset_key="d", repo="acme/site").publish(site)
    msg = str(e.value)
    assert msg.startswith("GitHub refused to create the repository acme/site (HTTP 403)")
    assert "create acme/site by hand (empty, public)" in msg
    assert "Administration: write" in msg and "selected repositories" in msg
    assert "Resource not accessible" in msg
    assert not any(c[0] == "PUT" for c in gh.calls)  # stopped before any upload


def test_github_pages_binary_files_go_as_blobs_and_big_sites_chunk(mod, tmp_path, monkeypatch):
    folder = tmp_path / "big"
    (folder / "items").mkdir(parents=True)
    for i in range(450):
        (folder / "items" / f"{i}.html").write_text(f"<p>{i}</p>", encoding="utf-8")
    (folder / "logo.png").write_bytes(b"\x89PNG\x00\xff")
    gh = FakeGitHub()
    monkeypatch.setattr(mod, "_http", gh)
    monkeypatch.setenv("GITHUB_TOKEN", "t")
    out = mod.StaticSitePublishComponent(asset_name="p", target="github_pages", upstream_asset_key="d", repo="me/site",
                                         only_changed=False).publish({"output_dir": str(folder)})
    assert len(out["files"]) == 451 and len(gh.trees) == 2 and gh.trees[1]["base_tree"] == "t1"
    png = next(e for t in gh.trees for e in t["tree"] if e["path"] == "logo.png")
    assert png["sha"] == "b1" and "content" not in png


class FakeNotion:
    """Just enough of the Notion API: pages, their child blocks, and the calls made."""

    def __init__(self, root="a" * 32):
        self.root, self.calls, self.blocks, self.titles, self.n = root, [], {root: []}, {root: "Old"}, 0

    def __call__(self, method, url, **kw):
        from types import SimpleNamespace
        path = url.split("/v1/", 1)[1]
        self.calls.append((method, path, kw.get("json")))
        ok = lambda d: SimpleNamespace(status_code=200, json=lambda: d, text="", headers={})
        if method == "GET" and path.startswith("blocks/"):
            return ok({"results": self.blocks[path.split("/")[1]], "has_more": False})
        if method == "POST" and path == "pages":
            self.n += 1
            pid = f"{self.n:032x}"
            parent = kw["json"]["parent"]["page_id"]
            self.blocks[pid] = []
            self.titles[pid] = kw["json"]["properties"]["title"]["title"][0]["text"]["content"]
            self.blocks[parent].append({"id": pid, "type": "child_page", "child_page": {"title": self.titles[pid]}})
            return ok({"id": pid})
        if method == "PATCH" and path.startswith("pages/"):
            self.titles[path.split("/")[1]] = kw["json"]["properties"]["title"]["title"][0]["text"]["content"]
            return ok({})
        if method == "PATCH" and path.endswith("/children"):
            pid = path.split("/")[1]
            for i, b in enumerate(kw["json"]["children"]):
                self.blocks[pid].append(dict(b, id=f"{pid}-{len(self.blocks[pid])}"))
            return ok({})
        if method == "DELETE":
            bid = path.split("/")[1]
            for k in self.blocks:
                self.blocks[k] = [b for b in self.blocks[k] if b["id"] != bid]
            return ok({})
        raise AssertionError((method, path))


def _notion_site(tmp_path):
    d = tmp_path / "site"
    (d / "posts").mkdir(parents=True)
    (d / "index.html").write_text(
        "<html><head><title>Team Blog</title><script>x()</script></head><body><nav>menu</nav>"
        "<h1>Welcome</h1><p>Read <a href='posts/first.html'>the <b>first</b> post</a> or <a href='https://dagster.io'>Dagster</a>.</p>"
        "<ul><li>One<ul><li>Nested</li></ul></li><li>Two</li></ul><div id='map'></div>"
        "<img src='img/logo.png' alt='Logo'></body></html>", encoding="utf-8")
    (d / "posts" / "first.html").write_text(
        "<title>First post</title><h2>Hello</h2><pre><code class='language-py'>print(1)</code></pre>"
        "<table><thead><tr><th>a</th><th>b</th></tr></thead><tr><td>1</td><td>2</td></tr></table>"
        "<blockquote>quoted</blockquote><hr><p><a href='../index.html'>home</a></p>", encoding="utf-8")
    return d


def test_notion_converts_pages_and_updates_in_place(mod, tmp_path, monkeypatch):
    site = _notion_site(tmp_path)
    fake = FakeNotion()
    monkeypatch.setattr(mod, "_http", fake)
    monkeypatch.setenv("NOTION_API_KEY", "secret")
    c = mod.StaticSitePublishComponent(asset_name="p", target="notion", source_dir=str(site),
                                       notion_page_id="https://www.notion.so/Blog-" + "a" * 32, public_url="https://blog.example.com/")
    r = c.publish()
    child = r["notion_pages"]["posts/first.html"]
    assert r["url"] == "https://www.notion.so/" + "a" * 32 and r["notion_created"] == ["posts/first.html"]
    assert fake.titles["a" * 32] == "Team Blog" and fake.titles[child] == "First post"
    home = [b for b in fake.blocks["a" * 32] if b["type"] != "child_page"]
    kinds = [b["type"] for b in home]
    assert kinds[:3] == ["callout", "heading_1", "paragraph"] and "menu" not in str(home)  # nav and scripts dropped
    links = [t["text"].get("link", {}).get("url") for t in home[2]["paragraph"]["rich_text"]]
    assert f"https://www.notion.so/{child}" in links and "https://dagster.io" in links
    assert any(t.get("annotations", {}).get("bold") for t in home[2]["paragraph"]["rich_text"])
    assert home[3]["bulleted_list_item"]["children"][0]["type"] == "bulleted_list_item"
    assert home[-1]["image"]["external"]["url"] == "https://blog.example.com/img/logo.png"
    post = fake.blocks[child]
    assert [b["type"] for b in post] == ["heading_2", "code", "table", "quote", "divider", "paragraph"]
    assert post[1]["code"]["language"] == "python" and post[2]["table"]["has_column_header"]
    # republish with the last run's map: same pages, content replaced rather than appended, nothing new created
    before = len(fake.blocks[child])
    r2 = c.publish(notion_page_map=r["notion_pages"])
    assert r2["notion_created"] == [] and r2["notion_pages"] == r["notion_pages"] and len(fake.blocks[child]) == before
    assert sum(1 for b in fake.blocks["a" * 32] if b["type"] == "child_page") == 1
    # lost map: the child page is found again by its title
    assert c.publish()["notion_created"] == []


def test_notion_validation_and_chat_pages(mod, tmp_path):
    import pytest
    with pytest.raises(ValueError, match="notion_page_id"):
        mod.StaticSitePublishComponent(asset_name="p", target="notion", source_dir=str(tmp_path))
    (tmp_path / "api").mkdir()
    (tmp_path / "api" / "ask.js").write_text("x", encoding="utf-8")
    (tmp_path / "index.html").write_text("<p>hi</p>", encoding="utf-8")
    c = mod.StaticSitePublishComponent(asset_name="p", target="notion", source_dir=str(tmp_path), notion_page_id="b" * 32, dry_run=True)
    with pytest.raises(ValueError, match="can't run in Notion"):
        c.publish()


def test_publishes_from_the_snapshot_when_the_folder_is_gone(mod, tmp_path):
    """Dagster+ Serverless: the upstream ran in another run's container, so its output_dir doesn't exist here."""
    import base64
    upstream = {"output_dir": "/gone/out/site", "files": ["index.html", "css/site.css"],
                "snapshot": {"index.html": base64.b64encode(b"<h1>hi</h1>").decode(),
                             "css/site.css": base64.b64encode(b"h1{}").decode()}}
    c = mod.StaticSitePublishComponent(asset_name="p", target="local", upstream_asset_key="d", dest_dir=str(tmp_path / "www"))
    c.publish(upstream)
    assert (tmp_path / "www" / "index.html").read_text(encoding="utf-8") == "<h1>hi</h1>"
    assert (tmp_path / "www" / "css" / "site.css").read_text(encoding="utf-8") == "h1{}"

    with pytest.raises(ValueError, match="unsafe path"):
        c.publish({"output_dir": "/gone", "snapshot": {"../evil.txt": base64.b64encode(b"x").decode()}})
    with pytest.raises(ValueError, match="same run"):
        c.publish({"output_dir": "/gone"})


SIGNIN_ENV = {"SIGNIN_CLIENT_ID": "cid.apps.example", "SIGNIN_CLIENT_SECRET": "csecret", "SIGNIN_SESSION_SECRET": "s" * 40}


def _signin_site(tmp_path):
    site = tmp_path / "mon"
    (site / "api").mkdir(parents=True)
    (site / "index.html").write_text("<h1>mon</h1>", encoding="utf-8")
    (site / "api" / "state.js").write_text("module.exports = () => {}", encoding="utf-8")
    (site / "package.json").write_text(json.dumps({"private": True, "dependencies": {"@anthropic-ai/sdk": "^1.20.0"}}), encoding="utf-8")
    (site / "vercel.json").write_text(json.dumps({"functions": {"api/state.js": {"maxDuration": 60}}}), encoding="utf-8")
    return site


def test_vercel_signin_adds_gate_and_sets_secrets(mod, tmp_path, monkeypatch):
    site = _signin_site(tmp_path)
    calls = []

    states = iter(["BUILDING", "READY"])

    def fake(method, url, **kw):
        calls.append((method, url, kw.get("params"), kw.get("json")))
        if method == "GET" and "/v13/deployments/" in url:
            return types.SimpleNamespace(status_code=200, json=lambda: {"readyState": next(states)}, text="")
        return types.SimpleNamespace(status_code=200, json=lambda: {"id": "dpl_3", "url": "mon-x.vercel.app"}, text="")

    monkeypatch.setattr(mod, "_http", fake)
    monkeypatch.setenv("VERCEL_TOKEN", "v")
    for k, v in SIGNIN_ENV.items():
        monkeypatch.setenv(k, v)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    out = mod.StaticSitePublishComponent(asset_name="p", target="vercel", source_dir=str(site), vercel_project="mon",
                                         vercel_protection="off",
                                         vercel_signin={"allowed_email_domains": ["@Example.com"]}).publish()
    # Vercel's login comes off only after the gated deployment is READY, so the old one is never public in between
    steps = [(m, u.replace("https://api.vercel.com", "")) for m, u, _, _ in calls if "/env" not in u]
    assert steps[-4:] == [("POST", "/v13/deployments"), ("GET", "/v13/deployments/dpl_3"), ("GET", "/v13/deployments/dpl_3"),
                          ("PATCH", "/v9/projects/mon")]
    envs = [c[3]["key"] for c in calls if c[1].endswith("/env")]
    assert envs == ["SIGNIN_CLIENT_ID", "SIGNIN_CLIENT_SECRET", "SIGNIN_SESSION_SECRET"]
    assert [c[3] for c in calls if c[0] == "PATCH"] == [{"ssoProtection": None}]
    deploy = next(c[3] for c in calls if c[1].endswith("/v13/deployments"))
    files = {f["file"]: base64.b64decode(f["data"]).decode() for f in deploy["files"]}
    assert set(mod.SIGNIN_FILES) <= set(files)
    assert '"domains": ["example.com"]' in files["middleware.js"] and "SIGNIN_SESSION_SECRET" in files["middleware.js"]
    pkg = json.loads(files["package.json"])
    assert pkg["dependencies"]["@anthropic-ai/sdk"] == "^1.20.0" and "@vercel/functions" in pkg["dependencies"]
    assert json.loads(files["vercel.json"])["functions"]["api/auth/callback.js"] == {"maxDuration": 15}
    assert not any(v in json.dumps(deploy) for v in SIGNIN_ENV.values())
    assert out["signin"]["domains"] == ["example.com"] and out["protection"] == "off"


def test_vercel_signin_validation(mod, tmp_path, monkeypatch):
    with pytest.raises(Exception, match="allowed_email_domains or allowed_emails"):
        mod.StaticSitePublishComponent(asset_name="p", target="vercel", source_dir="x", vercel_project="m", vercel_signin={})
    with pytest.raises(Exception, match="bare domains"):
        mod.StaticSitePublishComponent(asset_name="p", target="vercel", source_dir="x", vercel_project="m",
                                       vercel_signin={"allowed_email_domains": ["me@example.com"]})
    with pytest.raises(Exception, match="two logins"):
        mod.StaticSitePublishComponent(asset_name="p", target="vercel", source_dir="x", vercel_project="m", vercel_protection="all",
                                       vercel_signin={"allowed_email_domains": ["example.com"]})
    with pytest.raises(Exception, match="target: vercel only"):
        mod.StaticSitePublishComponent(asset_name="p", target="github_pages", source_dir="x", repo="a/b",
                                       vercel_signin={"allowed_email_domains": ["example.com"]})
    site = _signin_site(tmp_path)
    (site / "middleware.js").write_text("export default () => {}", encoding="utf-8")
    monkeypatch.setattr(mod, "_http", lambda *a, **k: types.SimpleNamespace(status_code=200, json=lambda: {}, text=""))
    monkeypatch.setenv("VERCEL_TOKEN", "v")
    with pytest.raises(ValueError, match="already has middleware.js"):
        mod.StaticSitePublishComponent(asset_name="p", target="vercel", source_dir=str(site), vercel_project="m",
                                       vercel_signin={"allowed_email_domains": ["example.com"]}).publish()


NODE_HARNESS = r"""
const fs = require("fs"), path = require("path"), crypto = require("crypto");
const dir = process.argv[2];
process.env.SIGNIN_CLIENT_ID = "cid.apps.example"; process.env.SIGNIN_CLIENT_SECRET = "csecret"; process.env.SIGNIN_SESSION_SECRET = "s".repeat(40);
const idt = (claims) => "h." + Buffer.from(JSON.stringify(claims)).toString("base64url") + ".sig";
let claims = null;
global.fetch = async (url, opts) => {
  if (url.endsWith("/.well-known/openid-configuration"))
    return { ok: true, json: async () => ({ authorization_endpoint: "https://idp/auth", token_endpoint: "https://idp/token" }) };
  return { ok: true, status: 200, json: async () => ({ id_token: idt(claims) }) };
};
function res() { const r = { headers: {}, statusCode: 200, body: "" };
  r.setHeader = (k, v) => { r.headers[k.toLowerCase()] = v; }; r.end = (b) => { r.body = b || ""; }; return r; }
(async () => {
  const login = require(path.join(dir, "api/auth/login.js")), callback = require(path.join(dir, "api/auth/callback.js"));
  const out = {};
  let r = res(); await login({ url: "/api/auth/login?next=%2Fchecks%3Fa%3D1", headers: { host: "mon.vercel.app" } }, r);
  const loc = new URL(r.headers.location); out.login = [r.statusCode, loc.origin + loc.pathname, loc.searchParams.get("hd"), loc.searchParams.get("redirect_uri")];
  const st = JSON.parse(decodeURIComponent(r.headers["set-cookie"].split(";")[0].split("=").slice(1).join("=")));
  const cookie = "__Host-signin-state=" + encodeURIComponent(JSON.stringify(st));
  const call = async (c, state) => { claims = c; const x = res();
    await callback({ url: `/api/auth/callback?code=abc&state=${state || st.state}`, headers: { host: "mon.vercel.app", cookie } }, x); return x; };
  const base = { iss: "https://accounts.google.com", aud: "cid.apps.example", exp: Date.now() / 1000 + 600, nonce: st.nonce, email_verified: true };
  r = await call({ ...base, email: "Ann@Example.com" });
  const sess = [].concat(r.headers["set-cookie"]).find((c) => c.startsWith("__Host-signin="));
  out.ok = [r.statusCode, r.headers.location, !!sess];
  out.other = (await call({ ...base, email: "bob@gmail.com" })).statusCode;
  out.unverified = (await call({ ...base, email: "ann@example.com", email_verified: false })).statusCode;
  out.badnonce = (await call({ ...base, email: "ann@example.com", nonce: "x" })).statusCode;
  out.badaud = (await call({ ...base, email: "ann@example.com", aud: "other" })).statusCode;
  out.badstate = (await call({ ...base, email: "ann@example.com" }, "forged")).statusCode;
  // middleware: verify the session cookie the callback issued (import line swapped for a stand-in next())
  const src = fs.readFileSync(path.join(dir, "middleware.js"), "utf8").replace(/^import .*$/m, 'const next = (o) => ({ next: true, o });');
  const mjs = path.join(dir, "mw_test.mjs"); fs.writeFileSync(mjs, src);
  const mw = (await import("file://" + mjs.replace(/\\/g, "/"))).default;
  const token = decodeURIComponent(sess.split(";")[0].slice("__Host-signin=".length));
  const req = (p, c, accept) => new Request("https://mon.vercel.app" + p, { headers: { cookie: c || "", accept: accept || "text/html" } });
  out.mw_ok = (await mw(req("/", "__Host-signin=" + encodeURIComponent(token)))).next === true;
  const anon = await mw(req("/checks"));
  out.mw_page = [anon.status, anon.headers.get("location")];
  out.mw_api = (await mw(req("/api/state", "", "application/json"))).status;
  const forged = token.slice(0, -2) + (token.endsWith("A") ? "BB" : "AA");
  out.mw_forged = (await mw(req("/", "__Host-signin=" + encodeURIComponent(forged)))).status;
  out.mw_auth_public = (await mw(req("/api/auth/login"))).next === true;
  out.mw_privacy_public = (await mw(req("/api/auth/privacy"))).next === true;
  const pv = res(); await require(path.join(dir, "api/auth/privacy.js"))({ url: "/api/auth/privacy", headers: {} }, pv);
  out.privacy = [pv.statusCode, /@example\.com/.test(pv.body), /12 hours/.test(pv.body), /Questions are kept\./.test(pv.body)];
  console.log(JSON.stringify(out));
})().catch((e) => { console.error(e); process.exit(1); });
"""


@pytest.mark.skipif(shutil.which("node") is None, reason="needs node")
def test_vercel_signin_flow_in_node(mod, tmp_path):
    cfg = mod.VercelSignIn(allowed_email_domains=["example.com"], privacy_note="Questions are kept.").site_config()
    for rel, text in mod.signin_files(cfg).items():
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text(text, encoding="utf-8")
    (tmp_path / "harness.js").write_text(NODE_HARNESS, encoding="utf-8")
    r = subprocess.run(["node", str(tmp_path / "harness.js"), str(tmp_path)], capture_output=True, text=True, timeout=60, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    out = json.loads(r.stdout.strip().splitlines()[-1])
    assert out["login"] == [302, "https://idp/auth", "example.com", "https://mon.vercel.app/api/auth/callback"]
    assert out["ok"] == [302, "/checks?a=1", True]
    assert (out["other"], out["unverified"], out["badnonce"], out["badaud"], out["badstate"]) == (403, 403, 502, 502, 400)
    assert out["mw_ok"] and out["mw_auth_public"] and out["mw_privacy_public"]
    assert out["privacy"] == [200, True, True, True]
    assert out["mw_page"] == [302, "https://mon.vercel.app/api/auth/login?next=%2Fchecks"]
    assert out["mw_api"] == 401 and out["mw_forged"] == 302  # forged cookie: back to sign-in


def test_vercel_protection_bare_off_from_yaml(mod):
    c = mod.StaticSitePublishComponent(asset_name="p", target="vercel", source_dir="x", vercel_project="m", vercel_protection=False)
    assert c.vercel_protection == "off"


def test_vercel_protection_stays_on_when_the_deployment_fails(mod, tmp_path, monkeypatch):
    site = _signin_site(tmp_path)
    calls = []

    def fake(method, url, **kw):
        calls.append((method, url))
        if method == "GET" and "/v13/deployments/" in url:
            return types.SimpleNamespace(status_code=200, json=lambda: {"readyState": "ERROR"}, text="")
        return types.SimpleNamespace(status_code=200, json=lambda: {"id": "dpl_4", "url": "mon-y.vercel.app"}, text="")

    monkeypatch.setattr(mod, "_http", fake)
    monkeypatch.setenv("VERCEL_TOKEN", "v")
    for k, v in SIGNIN_ENV.items():
        monkeypatch.setenv(k, v)
    with pytest.raises(RuntimeError, match="protection was left as it was"):
        mod.StaticSitePublishComponent(asset_name="p", target="vercel", source_dir=str(site), vercel_project="mon",
                                       vercel_protection="off", vercel_signin={"allowed_email_domains": ["example.com"]}).publish()
    assert not any(m == "PATCH" for m, _ in calls)


def test_vercel_uploads_big_files_by_sha(mod, tmp_path, monkeypatch):
    """Over Vercel's 10 MB request cap, the biggest files go up through /v2/files and the deployment names them by SHA-1."""
    import hashlib
    import os
    big = os.urandom(7_000_000)
    (tmp_path / "index.html").write_bytes(big)
    (tmp_path / "workbook").mkdir()
    (tmp_path / "workbook" / "data.parquet").write_bytes(b"P" * 2_000_000)
    (tmp_path / "small.json").write_text("{}", encoding="utf-8")
    calls = []

    def fake(method, url, **kw):
        calls.append((method, url, kw))
        return types.SimpleNamespace(status_code=200, json=lambda: {"id": "dpl_9", "url": "kb.vercel.app"}, text="")

    monkeypatch.setattr(mod, "_http", fake)
    monkeypatch.setenv("VERCEL_TOKEN", "v")
    mod.StaticSitePublishComponent(asset_name="p", target="vercel", upstream_asset_key="d", vercel_project="kb").publish(str(tmp_path))
    uploads = [c for c in calls if c[1].endswith("/v2/files")]
    assert len(uploads) == 1 and uploads[0][2]["data"] == big
    assert uploads[0][2]["headers"]["x-vercel-digest"] == hashlib.sha1(big).hexdigest()
    files = {f["file"]: f for f in next(c[2]["json"] for c in calls if c[1].endswith("/v13/deployments"))["files"]}
    assert files["index.html"] == {"file": "index.html", "sha": hashlib.sha1(big).hexdigest(), "size": len(big)}
    assert files["workbook/data.parquet"]["encoding"] == "base64" and files["small.json"]["encoding"] == "base64"


def test_vercel_signin_accepts_setup_placeholder(mod):
    # The DCC agent leaves __ASK_*__ for values only the customer knows (listed in SETUP_TODO.md); the project must still load.
    c = mod.StaticSitePublishComponent(asset_name="p", target="vercel", source_dir="x", vercel_project="m",
                                       vercel_signin={"allowed_email_domains": ["__ASK_COMPANY_DOMAIN__"]})
    assert c.vercel_signin.allowed_email_domains == ["__ASK_COMPANY_DOMAIN__"]
    # A placeholder inside a larger value is kept as written too (not lowercased into a different token).
    c = mod.StaticSitePublishComponent(asset_name="p", target="vercel", source_dir="x", vercel_project="m",
                                       vercel_signin={"allowed_email_domains": ["__ASK_COMPANY__.com"]})
    assert c.vercel_signin.allowed_email_domains == ["__ASK_COMPANY__.com"]
    with pytest.raises(Exception, match="bare domains"):
        mod.StaticSitePublishComponent(asset_name="p", target="vercel", source_dir="x", vercel_project="m",
                                       vercel_signin={"allowed_email_domains": ["__ASK_nope"]})
