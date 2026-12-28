"""The vendor components that used to need `dlt init`: each reads its service by itself when dlt's own source isn't there.

Nothing goes out: every request is answered here, in the shape that service answers in, on two pages."""
import importlib.util
import json
import re
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
import requests

pytest.importorskip("dlt")
ROOT = Path(__file__).resolve().parents[1] / "assets" / "ingestion"
VENDORS = ["zendesk", "freshdesk", "hubspot", "stripe", "shopify", "github", "jira", "slack", "pipedrive", "asana"]


def load(name):
    spec = importlib.util.spec_from_file_location(f"built_in_{name}", ROOT / f"{name}_ingestion" / "component.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return next(v for k, v in vars(module).items() if k.lower() == f"{name}ingestioncomponent")


def answers(asked):
    """What each service says. `asked` collects (address, params, headers)."""
    def answer(url, q, headers):
        host, path = url.netloc, url.path
        second = lambda k: q.get(k) is not None  # noqa: E731
        links = {}
        if host == "acme.zendesk.com":
            body = {"tickets": [{"id": 2 if second("page[after]") else 1, "subject": "Late", "created_at": "2026-12-01T10:00:00Z"}],
                    "meta": {"has_more": not second("page[after]")}, "links": {"next": "https://acme.zendesk.com/api/v2/tickets.json?page[after]=x"}}
        elif host == "acme.freshdesk.com":
            body = [{"id": 2 if second("page") else 1, "subject": "Late", "description_text": "Where is it?", "created_at": "2026-12-01T10:00:00Z"}]
            links = {} if second("page") else {"Link": '<https://acme.freshdesk.com/api/v2/tickets?page=2>; rel="next"'}
        elif host == "api.hubapi.com" and "/properties/" in path:
            body = {"results": [{"name": "region", "hubspotDefined": False}, {"name": "hs_x", "hubspotDefined": True}]}
        elif host == "api.hubapi.com":
            assert "region" in q["properties"] and "hs_x" not in q["properties"]
            body = {"results": [{"id": "2" if second("after") else "1", "properties": {"dealname": "Big", "amount": "10", "createdate": "2026-12-01T10:00:00Z"}, "createdAt": "2026-12-01T10:00:00Z"}],
                    **({} if second("after") else {"paging": {"next": {"after": "1"}}})}
        elif host == "api.stripe.com":
            body = {"data": [{"id": "ch_2" if second("starting_after") else "ch_1", "amount": 500, "created": 1764583200, "status": "failed"}],
                    "has_more": not second("starting_after")}
        elif host == "acme.myshopify.com":
            body = {"orders": [{"id": 2 if second("page_info") else 1, "created_at": "2026-12-01T10:00:00Z", "line_items": [{"quantity": 2, "name": "Mug"}, {"quantity": 1, "name": "Bowl"}]}]}
            links = {} if second("page_info") else {"Link": '<https://acme.myshopify.com/admin/api/2026-10/orders.json?page_info=x>; rel="next"'}
        elif host == "api.github.com":
            body = [{"id": 2 if second("page") else 1, "number": 1, "title": "Broken", "state": "open", "created_at": "2026-12-01T10:00:00Z"},
                    {"id": 9, "number": 9, "title": "A pull request", "pull_request": {"url": "x"}}]
            links = {} if second("page") else {"Link": '<https://api.github.com/repos/acme/shop/issues?page=2>; rel="next"'}
        elif host == "acme.atlassian.net":
            assert "created" in q["jql"]
            body = {"issues": [{"id": "2" if second("nextPageToken") else "1", "key": "A-1", "fields": {"summary": "Broken", "created": "2026-12-01T10:00:00.000+0000", "status": {"name": "Open", "statusCategory": {"key": "new"}}}}],
                    **({} if second("nextPageToken") else {"nextPageToken": "x"})}
        elif host == "slack.com" and path.endswith("conversations.list"):
            body = {"ok": False, "error": "missing_scope", "needed": "groups:read"} if "private" in q["types"] else {
                "ok": True, "channels": [{"id": "C1", "name": "general", "is_member": True}, {"id": "C2", "name": "other", "is_member": False}]}
        elif host == "slack.com" and path.endswith("users.list"):
            body = {"ok": True, "members": [{"id": "U1", "real_name": "Ada"}]}
        elif host == "slack.com":
            assert q["channel"] == "C1"
            body = {"ok": True, "messages": [{"ts": "1764583200.0002" if second("cursor") else "1764583200.0001", "user": "U1", "text": "Hello"}],
                    "response_metadata": {"next_cursor": "" if second("cursor") else "x"}}
        elif host == "api.pipedrive.com":
            body = {"data": [{"id": 2 if second("cursor") else 1, "title": "Big", "add_time": "2026-12-01T10:00:00Z"}],
                    "additional_data": {"next_cursor": None if second("cursor") else "x"}}
        elif host == "app.asana.com" and path.endswith("/workspaces"):
            body = {"data": [{"gid": "w1", "name": "Us"}]}
        elif host == "app.asana.com" and path.endswith("/projects"):
            body = {"data": [{"gid": "p1", "name": "Launch"}]}
        elif host == "app.asana.com":
            body = {"data": [{"gid": "2" if second("offset") else "1", "name": "Write it", "created_at": "2026-12-01T10:00:00Z"}],
                    "next_page": None if second("offset") else {"offset": "x"}}
        else:
            raise AssertionError(f"asked {host}{path}")
        return body, links

    def send(self, request, **kwargs):
        url = urlsplit(request.url)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        asked.append((url, q, request.headers))
        body, links = answer(url, q, request.headers)
        made = requests.Response()
        made.status_code, made.request, made.url = 200, request, request.url
        made._content = json.dumps(body).encode("utf-8")
        made.headers.update({"Content-Type": "application/json", **links})
        return made
    return send


SETTINGS = {
    "zendesk": dict(subdomain="acme", email="a@acme.test", api_token="k", resources=["tickets"]),
    "freshdesk": dict(domain="acme", api_key="k", resources=["tickets"]),
    "hubspot": dict(api_key="k", resources=["deals"]),
    "stripe": dict(api_key="k", resources="charges"),
    "shopify": dict(shop_url="https://acme.myshopify.com", private_app_password="k", resources=["orders"]),
    "github": dict(access_token="k", owner="acme", repositories=["shop"], resources=["issues"]),
    "jira": dict(domain="acme.atlassian.net", email="a@acme.test", api_token="k", resources=["issues"]),
    "slack": dict(api_token="k", resources=["messages"], newer_than_days=30),
    "pipedrive": dict(api_token="k", resources=["deals"]),
    "asana": dict(access_token="k", resources=["tasks"]),
}
SAYS = {
    "zendesk": {"subject": "Late"}, "freshdesk": {"description_text": "Where is it?"}, "hubspot": {"dealname": "Big"},
    "stripe": {"status": "failed"}, "shopify": {"ordered_items": "2 x Mug, 1 x Bowl"}, "github": {"repository": "shop"},
    "jira": {"fields__summary": "Broken", "fields__status__name": "Open"}, "slack": {"user_name": "Ada", "channel_name": "general"},
    "pipedrive": {"title": "Big"}, "asana": {"project": "Launch"},
}


@pytest.fixture
def service(monkeypatch, tmp_path):
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    monkeypatch.chdir(tmp_path)
    asked = []
    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", answers(asked))
    return asked


@pytest.mark.parametrize("shape", ["single", "multi_asset"])
@pytest.mark.parametrize("vendor", VENDORS)
def test_it_reads_every_page_without_dlt_init(vendor, shape, service):
    from dagster import materialize

    component = load(vendor)(asset_name=f"{vendor}_{shape}", asset_shape=shape, **SETTINGS[vendor])
    assets = list(component.build_defs(None).assets)
    result = materialize(assets)
    df = result.output_for_node(assets[0].node_def.name, *([] if shape == "single" else [assets[0].node_def.output_defs[0].name]))
    assert len(df) == 2, df
    for column, value in SAYS[vendor].items():
        assert set(df[column]) == {value}


@pytest.mark.parametrize("template,app,column", [
    ("support_themes", "zendesk", "subject"), ("support_themes", "freshdesk", "description_text"), ("support_themes", "jira", "fields__summary"),
    ("deals_recap", "hubspot", "dealname"), ("deals_recap", "pipedrive", "title"), ("payments_recap", "stripe", "status"),
    ("orders_recap", "shopify", "ordered_items"), ("issue_triage", "github", "title"), ("issue_triage", "jira", "title"), ("slack_catchup", None, "user_name"),
])
def test_a_template_gets_the_newest_rows_in_few_columns(template, app, column, service, monkeypatch):
    """The steps up to the AI, with what the service answers: the columns the template names are really there."""
    from dagster import materialize

    sys.path.insert(0, str(Path(__file__).parent))
    import test_designer_pipelines as designer

    chosen = next(t for t in designer.FILE["templates"] if t["id"] == template)
    given = {**designer.ways(chosen)[0], **({"app": app} if app else {}), "rows": 1}
    assets, name = [], None
    for step in designer.build(chosen, given):
        if step["component"] in ("agentic_pipeline", "data_enricher"):
            break
        settings = {k: v for k, v in step["attributes"].items() if k != "resource_key"}
        if step["component"].endswith("_ingestion"):
            vendor = step["component"].removesuffix("_ingestion")
            settings.update({k: v for k, v in SETTINGS[vendor].items() if k not in ("resources", "newer_than_days")})
        assets += designer.component_class(step["component"])[0](**settings).build_defs(None).assets
        name = step["attributes"]["asset_name"]
    df = materialize(assets).asset_value(name)
    assert len(df) == 1 and df[column].notna().all() and len(df.columns) <= 10, df


def test_a_refused_sign_in_is_said_in_words(monkeypatch, service):
    from dagster import materialize

    def refuse(self, request, **kwargs):
        made = requests.Response()
        made.status_code, made.request, made.url, made._content = 401, request, request.url, b"{}"
        return made

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", refuse)
    assets = list(load("hubspot")(asset_name="refused", **SETTINGS["hubspot"]).build_defs(None).assets)
    with pytest.raises(Exception) as e:
        materialize(assets)
    said = e.value
    while said.__cause__ is not None:
        said = said.__cause__
    assert "HubSpot refused the request (401)" in str(said) + str(e.value)


def test_the_shared_code_is_the_same_everywhere():
    blocks, loaders = set(), set()
    for path in ROOT.glob("*/component.py"):
        text = path.read_text(encoding="utf-8")
        if "def _import_dlt_verified_source" in text:
            loaders.add(re.search(r"def _import_dlt_verified_source.*?\n\n\n", text, re.S)[0])
        if "# BEGIN built-in-source helper" in text:
            blocks.add(re.search(r"# BEGIN built-in-source helper.*?# END built-in-source helper", text, re.S)[0])
    assert len(blocks) == len(loaders) == 1
