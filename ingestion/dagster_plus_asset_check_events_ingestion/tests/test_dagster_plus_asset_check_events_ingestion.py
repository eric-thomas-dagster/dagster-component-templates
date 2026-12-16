"""dagster_plus_asset_check_events_ingestion with Dagster+ GraphQL mocked."""
import json

import dagster as dg
import pandas as pd
import pytest

NOW = 1_765_000_000.0
DAY = 86400


class R:
    def __init__(self, code, body):
        self.status_code, self._b, self.text = code, body, json.dumps(body)

    def json(self):
        return self._b


def _ex(i, ts, success=True, severity="ERROR", status="SUCCEEDED", meta=None):
    return {"id": f"e{i}", "runId": f"run-{i}", "status": status, "timestamp": ts, "stepKey": None,
            "evaluation": {"severity": severity, "success": success, "timestamp": ts, "description": f"d{i}",
                           "targetMaterialization": {"runId": f"mat-{i}", "timestamp": ts},
                           "metadataEntries": meta or []}}


NODES = [
    {"assetKey": {"path": ["raw", "orders"]}, "groupName": "ingestion",
     "assetChecksOrError": {"__typename": "AssetChecks", "checks": [{"name": "orders_row_count"}, {"name": "orders_null_check"}]}},
    {"assetKey": {"path": ["marts", "revenue"]}, "groupName": "marts",
     "assetChecksOrError": {"__typename": "AssetChecks", "checks": [{"name": "revenue_range_check"}]}},
    {"assetKey": {"path": ["raw", "no_checks"]}, "groupName": "ingestion", "assetChecksOrError": {"__typename": "AssetCheckNeedsMigrationError"}},
]

EXECS = {
    ("raw/orders", "orders_row_count"): [
        _ex(1, NOW - 3600, meta=[{"label": "row_count", "__typename": "IntMetadataEntry", "intValue": 250},
                                 {"label": "dagster/partition", "__typename": "TextMetadataEntry", "text": "2026-12-15"}]),
        _ex(2, NOW - 10 * DAY)],  # outside the 7-day lookback
    ("raw/orders", "orders_null_check"): [
        _ex(3, str(NOW - 7200), success=False, severity="WARN", status="FAILED",
            meta=[{"label": "null_percentage", "__typename": "FloatMetadataEntry", "floatValue": 12.5},
                  {"label": "details", "__typename": "JsonMetadataEntry", "jsonString": "{\"email\": 3}"}])],
    ("marts/revenue", "revenue_range_check"): [_ex(4, NOW - DAY)],
}


class FakeGql:
    def __init__(self):
        self.calls = []

    def __call__(self, url, body, headers):
        self.calls.append((url, body["query"], headers))
        q = body["query"]
        if "CheckEventNodes" in q:
            return R(200, {"data": {"assetNodes": NODES}})
        data = {}
        import re
        for alias, path, name, limit in re.findall(r'(c\d+): assetCheckExecutions\(assetKey: \{ path: (\[[^\]]*\]) \}, checkName: ("[^"]*"), limit: (\d+)\)', q):
            data[alias] = EXECS.get(("/".join(json.loads(path)), json.loads(name)), [])
        return R(200, {"data": data})


@pytest.fixture()
def gql(mod, monkeypatch):
    fake = FakeGql()
    monkeypatch.setattr(mod, "_post", fake)
    monkeypatch.setenv("DAGSTER_CLOUD_API_TOKEN", "tok-123")
    return fake


def _comp(mod, **kw):
    attrs = {"asset_name": "check_events", "graphql_url": "https://acme.dagster.cloud/prod/graphql"}
    attrs.update(kw)
    return mod.DagsterPlusAssetCheckEventsIngestionComponent(**attrs)


def test_one_row_per_execution_within_the_lookback(mod, gql):
    df = _comp(mod).fetch(now=NOW)
    assert list(df.columns) == mod.COLUMNS
    assert len(df) == 3  # e2 is 10 days old
    assert list(df["execution_id"]) == ["e1", "e3", "e4"]  # newest first
    row = df.iloc[0]
    assert row["asset_key"] == "raw/orders" and row["check_name"] == "orders_row_count" and row["run_id"] == "run-1"
    assert row["status"] == "SUCCEEDED" and bool(row["success"]) is True and row["severity"] == "ERROR"
    assert row["partition"] == "2026-12-15" and row["target_materialization_run_id"] == "mat-1"
    assert str(row["timestamp"].tz) == "UTC" and row["timestamp"].timestamp() == NOW - 3600
    assert json.loads(row["metadata"]) == {"dagster/partition": "2026-12-15", "row_count": 250}
    failed = df[df["execution_id"] == "e3"].iloc[0]
    assert failed["status"] == "FAILED" and bool(failed["success"]) is False and failed["severity"] == "WARN"
    assert pd.isna(failed["partition"])
    assert json.loads(failed["metadata"]) == {"details": {"email": 3}, "null_percentage": 12.5}
    # token sent as the Dagster+ header, never in the query
    url, q, headers = gql.calls[1]
    assert url == "https://acme.dagster.cloud/prod/graphql" and headers["Dagster-Cloud-Api-Token"] == "tok-123"
    assert "tok-123" not in q and "limit: 100" in q


def test_filters_and_org_deployment_endpoint(mod, gql):
    df = _comp(mod, graphql_url=None, organization="acme", deployment="staging", groups=["ingestion"],
               check_names="orders_null_check", lookback_days=30).fetch(now=NOW)
    assert list(df["execution_id"]) == ["e3"]
    assert gql.calls[0][0] == "https://acme.dagster.cloud/staging/graphql"
    df = _comp(mod, asset_keys=["marts/revenue"]).fetch(now=NOW)
    assert list(df["check_name"]) == ["revenue_range_check"]


def test_batches_ten_checks_per_request(mod, monkeypatch):
    nodes = [{"assetKey": {"path": ["a", str(i)]}, "groupName": "g",
              "assetChecksOrError": {"checks": [{"name": f"c{i}"}]}} for i in range(23)]
    fake = FakeGql()
    monkeypatch.setattr(mod, "_post", lambda u, b, h: R(200, {"data": {"assetNodes": nodes}}) if "CheckEventNodes" in b["query"]
                        else (fake.calls.append(b["query"]) or R(200, {"data": {}})))
    monkeypatch.setenv("DAGSTER_CLOUD_API_TOKEN", "t")
    assert len(_comp(mod).fetch(now=NOW)) == 0
    assert [q.count("assetCheckExecutions") for q in fake.calls] == [10, 10, 3]


def test_graphql_errors_and_missing_token_fail_clearly(mod, monkeypatch):
    monkeypatch.setattr(mod, "_post", lambda u, b, h: R(200, {"errors": [{"message": "Cannot query field"}]}))
    monkeypatch.setenv("DAGSTER_CLOUD_API_TOKEN", "t")
    with pytest.raises(RuntimeError, match="Cannot query field"):
        _comp(mod).fetch(now=NOW)
    monkeypatch.setattr(mod, "_post", lambda u, b, h: R(401, {"message": "unauthorized"}))
    with pytest.raises(RuntimeError, match="HTTP 401"):
        _comp(mod).fetch(now=NOW)
    monkeypatch.delenv("DAGSTER_CLOUD_API_TOKEN")
    with pytest.raises(KeyError, match="DAGSTER_CLOUD_API_TOKEN"):
        _comp(mod).fetch(now=NOW)


def test_validation_and_setup_placeholders(mod):
    for bad in (dict(graphql_url=None), dict(graphql_url="acme.dagster.cloud/graphql"), dict(token_env_var="user:abc-123"),
                dict(graphql_url=None, organization="acme corp"), dict(lookback_days=0)):
        with pytest.raises(Exception):
            _comp(mod, **bad)
    # __ASK_*__ placeholders (from the DCC agent's SETUP_TODO.md) load, alone or inside a larger value
    _comp(mod, graphql_url="__ASK_DAGSTER_GRAPHQL_URL__")
    _comp(mod, graphql_url="__ASK_DAGSTER_UI_URL__/graphql", token_env_var="__ASK_TOKEN_ENV_VAR__")
    c = _comp(mod, graphql_url=None, organization="__ASK_DAGSTER_ORG__")
    assert c.endpoint() == "https://__ASK_DAGSTER_ORG__.dagster.cloud/prod/graphql"


def test_asset_materializes_the_dataframe(mod, gql, monkeypatch):
    monkeypatch.setattr(mod.time, "time", lambda: NOW)
    defs = _comp(mod, kinds="dagster-plus, quality").build_defs(None)
    (asset,) = defs.assets
    spec = next(iter(asset.specs))
    assert spec.key == dg.AssetKey("check_events") and spec.kinds == {"dagster-plus", "quality"}
    res = dg.materialize([asset])
    assert res.success
    df = res.output_for_node(asset.node_def.name)
    assert len(df) == 3
    md = res.get_asset_materialization_events()[0].materialization.metadata
    assert md["dagster/row_count"].value == 3 and md["failed"].value == 1 and md["checks"].value == 3
