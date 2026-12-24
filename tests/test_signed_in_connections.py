"""Steps that load from one service sign in with that service's connection. The services are a small local web server (or, where
the address has to be https, a replaced `requests`); the loaders built on dlt run for real and write to a DuckDB file."""
import json
import re
import sys
from pathlib import Path
from types import SimpleNamespace

import dagster as dg
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_service_connections import MANIFEST, ROOT, _connection, _make, _run, keys, web  # noqa: E402,F401

LOGIN = {"client_id_env_var": "K1", "client_secret_env_var": "K2"}
SHARED = ["help_scout_ingestion", "ramp_ingestion", "zoho_crm_ingestion", "okta_management_ingestion", "auth0_logs_ingestion",
          "okta_system_log_ingestion", "github_audit_log_ingestion"]
TYPES = {"help_scout_ingestion": "HelpScoutResource", "ramp_ingestion": "RampResource", "zoho_crm_ingestion": "ZohoCrmResource",
         "okta_management_ingestion": "OktaResource", "auth0_logs_ingestion": "Auth0Resource", "okta_system_log_ingestion": "OktaResource",
         "github_audit_log_ingestion": "GitHubResource", "couchdb_reader": "CouchDBResource", "dataframe_to_s3": "S3Resource",
         "docusign_ingestion": "DocuSignResource"}


def _text(name, file="component.py"):
    return (ROOT / MANIFEST[name]["path"] / file).read_text(encoding="utf-8")


def test_the_helper_is_the_same_everywhere():
    found = [re.search(r"# BEGIN shared sign-in.*?# END shared sign-in", _text(n), re.S).group(0) for n in SHARED]
    assert len(set(found)) == 1


@pytest.mark.parametrize("name", TYPES)
def test_the_picker_offers_only_that_service(name):
    field = json.loads(_text(name, "schema.json"))["attributes"]["resource_key"]
    assert field["ui:widget"] == "resource-picker" and field["x-dagster-resource-type"] == [TYPES[name]]


# --- Loaders built on dlt -------------------------------------------------------------------------------------------------

DLT = {  # loader: (connection, its settings, what the server answers, the path that is read, what it's signed with)
    "help_scout_ingestion": ("help_scout_resource", lambda url: {**LOGIN, "base_url": url + "/v2", "token_url": url + "/token"}, "conversations",
                             {"POST /token": {"access_token": "t"}, "GET /v2/conversations": {"_embedded": {"conversations": [{"id": 1}]}}}, "Bearer t"),
    "ramp_ingestion": ("ramp_resource", lambda url: {**LOGIN, "base_url": url, "token_path": "/token"}, "transactions",
                       {"POST /token": {"access_token": "t"}, "GET /developer/v1/transactions": {"data": [{"id": 1}]}}, "Bearer t"),
    "okta_management_ingestion": ("okta_resource", lambda url: {**LOGIN, "org_url": url + "/", "token_path": "/token"}, "users",
                                  {"POST /token": {"access_token": "t"}, "GET /api/v1/users": [{"id": "1"}]}, "Bearer t"),
}


@pytest.mark.parametrize("several", [False, True])
@pytest.mark.parametrize("name", [*DLT, "zoho_crm_ingestion"])
def test_dlt_loaders(name, several, web, tmp_path, monkeypatch):  # noqa: F811
    pytest.importorskip("dlt")
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    if name == "zoho_crm_ingestion":  # its sign-in address is always https
        connection, wanted, login = "zoho_crm_resource", "Leads", "Zoho-oauthtoken t"
        web.replies["GET /crm/v3/Leads"] = {"data": [{"id": "1"}]}
        resources = _connection(connection, **LOGIN, refresh_token_env_var="K3", api_domain=web.url)
        monkeypatch.setattr(type(resources["shared"]), "_get_access", lambda self: {"access_token": "t", "api_domain": self.api_domain})
    else:
        connection, settings, wanted, replies, login = DLT[name]
        web.replies.update(replies)
        resources = _connection(connection, **settings(web.url))
    made = _make(name, asset_name="a", resource_key="shared", resources=wanted, destination="duckdb",
                 destination_credentials_url=str(tmp_path / "out.duckdb"), asset_shape="multi_asset" if several else "single")
    _run(made, resources)
    read = [a for a in web.asked if a.path != "/token"]
    assert read and {a.login for a in read} == {login}


def test_docusign_takes_its_settings_from_the_connection(tmp_path, monkeypatch):
    pytest.importorskip("dlt")
    import yaml

    for folder, kind, attributes in (("docusign", "DocusignResourceComponent", {"resource_key": "docs", "integration_key": "i", "user_id": "u",
                                      "private_key": "{{ env.K1 }}", "account_id": "acc", "use_demo_env": True}),
                                     ("step", "DocusignIngestionComponent", {})):
        (tmp_path / "defs" / folder).mkdir(parents=True)
        (tmp_path / "defs" / folder / "defs.yaml").write_text(yaml.safe_dump({"type": f"x.{kind}", "attributes": attributes}), encoding="utf-8")
    import importlib.util
    spec = importlib.util.spec_from_file_location("docusign_case", ROOT / MANIFEST["docusign_ingestion"]["path"] / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    cls = getattr(module, MANIFEST["docusign_ingestion"]["component_type"].rsplit(".", 1)[-1])
    here = SimpleNamespace(path=tmp_path / "defs" / "step")
    assert cls(asset_name="a", resource_key="docs").build_defs(here).assets
    with pytest.raises(ValueError, match="integration_key, user_id"):
        cls(asset_name="a").build_defs(here)


# --- Audit logs -----------------------------------------------------------------------------------------------------------

def test_okta_system_log(web):  # noqa: F811
    web.replies.update({"POST /token": {"access_token": "t"}, "GET /api/v1/logs": [{"uuid": "1", "eventType": "x"}]})
    resources = _connection("okta_resource", **LOGIN, org_url=web.url, token_path="/token")
    _run(_make("okta_system_log_ingestion", asset_name="a", resource_key="shared"), resources)
    assert [a.login for a in web.asked if a.path == "/api/v1/logs"] == ["Bearer t"]


def test_github_audit_log(web):  # noqa: F811
    web.replies["GET /orgs/acme/audit-log"] = [{"action": "repo.create"}]
    resources = _connection("github_resource", token_env_var="K1", api_base_url=web.url)
    _run(_make("github_audit_log_ingestion", asset_name="a", resource_key="shared", org="acme"), resources)
    assert [a.login for a in web.asked] == ["Bearer value1"]


def test_auth0_logs(monkeypatch):
    import requests

    asked = []

    def answer(data):
        return SimpleNamespace(json=lambda: data, raise_for_status=lambda: None, status_code=200, headers={})

    monkeypatch.setattr(requests, "post", lambda url, **k: (asked.append(url), answer({"access_token": "t"}))[1])
    monkeypatch.setattr(requests, "get", lambda url, headers, **k: (asked.append((url, headers["Authorization"])), answer([]))[1])
    resources = _connection("auth0_resource", **LOGIN, tenant_domain="acme.eu.auth0.com")
    _run(_make("auth0_logs_ingestion", asset_name="a", resource_key="shared"), resources)
    assert asked == ["https://acme.eu.auth0.com/oauth/token", ("https://acme.eu.auth0.com/api/v2/logs", "Bearer t")]


@pytest.mark.parametrize("name,setting", [("okta_management_ingestion", "org_url"), ("okta_system_log_ingestion", "okta_domain"), ("auth0_logs_ingestion", "auth0_domain")])
def test_a_connection_or_an_address_is_needed(name, setting):
    if "dlt" in _text(name):
        pytest.importorskip("dlt")
    with pytest.raises(ValueError, match=f"resource_key, or set {setting}"):
        _make(name, asset_name="a")
    assert _make(name, asset_name="a", **{setting: "x"}).assets


# --- CouchDB and S3 -------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("user,login", [("me", "Basic bWU6dmFsdWUx"), (None, None)])
def test_couchdb(web, user, login):  # noqa: F811
    pytest.importorskip("couchdb")
    web.replies["POST /orders/_find"] = {"docs": [{"_id": "1"}]}
    resources = _connection("couchdb_resource", url=web.url, username=user, password_env_var="K1" if user else None)
    result = _run(_make("couchdb_reader", asset_name="a", resource_key="shared", database="orders"), resources)
    assert len(result.output_for_node("a")) == 1 and [a.login for a in web.asked] == [login]


@pytest.mark.parametrize("settings,files", [
    ({"key": "out/{partition}x.csv", "format": "csv"}, ["out/x.csv"]),
    ({"key": "out/x.json", "format": "json"}, ["out/x.json"]),
    ({"key": "out/x.parquet", "format": "parquet"}, ["out/x.parquet"]),
    ({"key": "out/all", "format": "parquet", "partition_cols": ["grp"]}, ["out/all/grp=a/", "out/all/grp=b/"]),
    ({"key": "out/{row.grp}.csv", "format": "csv"}, ["out/a.csv", "out/b.csv"]),
])
def test_s3(settings, files, monkeypatch):
    if settings["format"] == "parquet":
        pytest.importorskip("pyarrow")
    settings = {**settings, "key": settings["key"].replace("{partition}", "")}
    sent = {}

    class Client:
        def upload_file(self, path, bucket, key):
            sent[key] = (bucket, Path(path).read_bytes())

    made = _make("dataframe_to_s3", asset_name="a", upstream_asset_key="up", bucket="b", resource_key="shared", **settings)
    frame = pd.DataFrame({"id": [1, 2], "grp": ["a", "b"]})
    _run(made, {"shared": dg.ResourceDefinition.hardcoded_resource(SimpleNamespace(get_client=Client))}, up=frame)
    assert len(sent) == len(files) and all(k.startswith(f) for k, f in zip(sorted(sent), files))
    assert all(bucket == "b" and data for bucket, data in sent.values())
