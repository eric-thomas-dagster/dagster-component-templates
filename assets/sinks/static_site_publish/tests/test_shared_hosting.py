"""One site hosting connection, shared by every site and app of a project."""

import importlib.util
import json
import sys
from pathlib import Path

import dagster as dg
import pytest

ROOT = Path(__file__).resolve().parents[4]


def _load(rel, name):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel / "component.py")
    m = importlib.util.module_from_spec(spec)
    sys.modules[name] = m
    spec.loader.exec_module(m)
    return m


pub = _load("assets/sinks/static_site_publish", "shared_pub")
site = _load("assets/sinks/static_site", "shared_site")
host = _load("resources/site_hosting_resource", "shared_host")

SIGNIN = {"allowed_email_domains": ["example.com"]}


def hosting(**kw):
    c = host.SiteHostingResourceComponent(**{"graphql_url": "https://acme.dagster.cloud/prod/graphql", "location_name": "shop", "vercel_signin": SIGNIN, **kw})
    return c.build_defs(None).resources["site_hosting"]


def step(**kw):
    return pub.StaticSitePublishComponent(**{"asset_name": "online", "source_dir": "x", "hosting_resource_key": "site_hosting", "vercel_project": "orders", **kw})


def test_a_step_takes_the_shared_settings_and_keeps_its_own():
    got = step(vercel_env={"OTHER": "OTHER"}).with_hosting(hosting(vercel_token_env_var="TEAM_TOKEN"))
    assert (got.target, got.vercel_project, got.vercel_token_env_var) == ("vercel", "orders", "TEAM_TOKEN")
    assert got.vercel_env == {"DAGSTER_API_TOKEN": "DAGSTER_API_TOKEN", "OTHER": "OTHER"}
    assert got.vercel_signin.allowed_email_domains == ["example.com"] and got.hosting_resource_key is None


def test_a_login_of_its_own_replaces_the_shared_one():
    got = step(vercel_protection="all").with_hosting(hosting())
    assert got.vercel_signin is None and got.vercel_protection == "all"


def test_another_host():
    got = step(vercel_project=None, site_id="orders.netlify.app").with_hosting(hosting(target="netlify", vercel_signin=None, protection={"mode": "password"}))
    assert got.protection.mode == "password" and got.function_env == {"DAGSTER_API_TOKEN": "DAGSTER_API_TOKEN"}


def test_says_what_is_wrong():
    with pytest.raises(ValueError, match="hosting_resource_key"):
        pub.StaticSitePublishComponent(asset_name="a", source_dir="x")
    with pytest.raises(ValueError, match="isn't what the hosting connection"):
        step(target="netlify", site_id="s").with_hosting(hosting())
    with pytest.raises(ValueError, match="needs vercel_project"):
        step(vercel_project=None).with_hosting(hosting())


def _page(tmp_path, **tool):
    return site.StaticSiteComponent(asset_name="page", output_dir=str(tmp_path / "page"), site_type="tool", hosting_resource_key="site_hosting",
                                    tool={"asset_key": "report", "fields": [{"name": "day", "type": "date"}], "fields_as": "run_config", "rows_from": "rows", **tool})


def test_page_and_publish_run_with_the_connection(tmp_path):
    page = _page(tmp_path)
    online = pub.StaticSitePublishComponent(asset_name="online", upstream_asset_key="page", hosting_resource_key="site_hosting", vercel_project="orders", dry_run=True)
    assets = [*page.build_defs(None).assets, *online.build_defs(None).assets]
    result = dg.materialize(assets, resources={"site_hosting": hosting()})
    assert result.success and result.asset_materializations_for_node("online")[0].metadata["target"].value == "vercel"
    code = (tmp_path / "page" / "api" / "tool.js").read_text(encoding="utf-8") + (tmp_path / "page" / "api" / "_tool.js").read_text(encoding="utf-8")
    assert "https://acme.dagster.cloud/prod/graphql" in code and json.dumps("shop") in code


def test_a_page_says_when_the_connection_has_no_address(tmp_path):
    with pytest.raises(ValueError, match="has no graphql_url"):
        _page(tmp_path).with_hosting(hosting(graphql_url=None))
    with pytest.raises(ValueError, match="hosting_resource_key"):
        site.StaticSiteComponent(asset_name="p", output_dir="o", site_type="tool", tool={"asset_key": "r", "fields": [{"name": "d"}]})
