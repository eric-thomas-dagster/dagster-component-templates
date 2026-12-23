"""dbt Semantic Layer query asset through real Dagster materializations; the GraphQL endpoint is a scripted fake."""
import base64

import dagster as dg
import pandas as pd
import pytest

REGION_FILTER = "{{ Dimension('customer__region') }} = 'EMEA'"


def build(mod, **attrs):
    attrs.setdefault("asset_name", "revenue_monthly")
    attrs.setdefault("metrics", ["revenue"])
    return mod.DbtSemanticLayerQueryComponent(**attrs)


def run(mod, partition_key=None, **attrs):
    c = build(mod, **attrs)
    return dg.materialize(c.build_defs(None).assets, partition_key=partition_key, raise_on_error=False)


def meta(result, node="revenue_monthly"):
    mats = result.asset_materializations_for_node(node)
    return {k: v.value for k, v in mats[0].metadata.items()}


def failure_message(result):
    events = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"]
    assert events, "expected a step failure"
    return str(events[0].event_specific_data.error.message)


def test_create_poll_and_result(mod, fake_sl):
    result = run(
        mod, metrics=["revenue", "order_count"], group_by=["metric_time__month", {"name": "customer__region"}],
        where=[REGION_FILTER], order_by=["-revenue", "metric_time__month"], limit=50,
    )
    assert result.success

    create = fake_sl.creates()[0]
    assert create["url"] == "https://semantic-layer.cloud.getdbt.com/api/graphql"
    assert create["headers"]["Authorization"] == "Bearer dbtc_test_token"
    v = create["body"]["variables"]
    assert v["environmentId"] == 123456
    assert v["metrics"] == [{"name": "revenue"}, {"name": "order_count"}]
    assert v["groupBy"] == [{"name": "metric_time", "grain": "MONTH"}, {"name": "customer__region"}]
    assert v["where"] == [{"sql": REGION_FILTER}]
    assert v["orderBy"] == [
        {"metric": {"name": "revenue"}, "descending": True},
        {"groupBy": {"name": "metric_time", "grain": "MONTH"}, "descending": False},
    ]
    assert v["limit"] == 50

    polls = fake_sl.polls()
    assert len(polls) == 3  # PENDING, RUNNING, SUCCESSFUL
    assert all(p["body"]["variables"] == {"environmentId": 123456, "queryId": "QueryID_42", "pageNum": 1} for p in polls)
    assert "jsonResult" in polls[0]["body"]["query"] and "arrowResult" not in polls[0]["body"]["query"]

    df = result.output_for_node("revenue_monthly")
    assert list(df.columns) == ["METRIC_TIME__MONTH", "REVENUE"]
    assert df["REVENUE"].tolist() == [100.0]

    m = meta(result)
    assert m["row_count"] == 1
    assert m["metrics"] == ["revenue", "order_count"]
    assert m["group_by"] == [{"name": "metric_time", "grain": "MONTH"}, {"name": "customer__region"}]
    assert m["query_id"] == "QueryID_42"
    assert fake_sl.sql in m["compiled_sql"]
    assert "REVENUE" in m["preview"]


def test_failed_query_raises_with_dbt_error(mod, fake_sl):
    fake_sl.statuses = ["RUNNING", "FAILED"]
    fake_sl.error = "Metric 'revnue' not found. Did you mean 'revenue'?"
    result = run(mod)
    assert not result.success
    msg = failure_message(result)
    assert "QueryID_42 FAILED" in msg and "Metric 'revnue' not found" in msg


def test_graphql_errors_on_create_raise(mod, fake_sl):
    fake_sl.create_errors = ["INVALID_ARGUMENT: unknown dimension customer__regoin"]
    result = run(mod, group_by=["customer__regoin"])
    assert not result.success
    assert "unknown dimension customer__regoin" in failure_message(result)


def test_http_error_raises(mod, fake_sl):
    fake_sl.http_status = 401
    result = run(mod)
    assert not result.success
    assert "HTTP 401" in failure_message(result)


def test_timeout_fails(mod, fake_sl, monkeypatch):
    fake_sl.statuses = ["RUNNING"]
    clock = iter(range(0, 10_000, 10))
    monkeypatch.setattr(mod.time, "monotonic", lambda: next(clock))
    result = run(mod, timeout_seconds=30)
    assert not result.success
    assert "did not finish within 30s" in failure_message(result)


def test_pages_are_concatenated(mod, fake_sl):
    fake_sl.statuses = ["SUCCESSFUL"]
    fake_sl.pages = {
        1: fake_sl.table_json([{"REGION": "EMEA", "REVENUE": 1.0}]),
        2: fake_sl.table_json([{"REGION": "AMER", "REVENUE": 2.0}], encoded=False),
    }
    result = run(mod, group_by=["customer__region"])
    assert result.success
    df = result.output_for_node("revenue_monthly")
    assert df["REGION"].tolist() == ["EMEA", "AMER"]
    assert [p["body"]["variables"]["pageNum"] for p in fake_sl.polls()] == [1, 2]
    assert meta(result)["pages"] == 2


def test_partition_token_substituted_in_where(mod, fake_sl):
    result = run(
        mod, partition_key="2024-03-05", partition_type="daily", partition_start="2024-01-01",
        group_by=["metric_time__day"],
        where=["{{ TimeDimension('metric_time', 'day') }} = '{partition_date}'", "{{ Dimension('order__key') }} = '{partition_key}'"],
    )
    assert result.success
    where = fake_sl.creates()[0]["body"]["variables"]["where"]
    assert where == [
        {"sql": "{{ TimeDimension('metric_time', 'day') }} = '2024-03-05'"},
        {"sql": "{{ Dimension('order__key') }} = '2024-03-05'"},
    ]


def test_unpartitioned_run_leaves_tokens_alone(mod):
    c = build(mod, where=["{{ Dimension('x') }} = '{partition_key}'"])
    assert c.query_variables(1)["where"] == [{"sql": "{{ Dimension('x') }} = '{partition_key}'"}]


# -- YAML templating: dbt's {{ }} must survive Dagster's own Jinja pass ------------------------

def test_where_filter_survives_dagster_yaml_templating_with_raw(mod):
    yaml = """
asset_name: revenue_monthly
metrics: [revenue]
where:
  - "{% raw %}{{ Dimension('customer__region') }}{% endraw %} = 'EMEA'"
  - "{{ '{{' }} TimeDimension('metric_time', 'day') {{ '}}' }} >= '2024-01-01'"
"""
    c = mod.DbtSemanticLayerQueryComponent.resolve_from_yaml(yaml)
    assert c.where == [
        "{{ Dimension('customer__region') }} = 'EMEA'",
        "{{ TimeDimension('metric_time', 'day') }} >= '2024-01-01'",
    ]


def test_unescaped_where_filter_is_eaten_by_dagster_templating(mod):
    """Documents why the README says to use {% raw %}: Dagster resolves {{ }} itself at load time."""
    yaml = """
asset_name: revenue_monthly
metrics: [revenue]
where:
  - "{{ Dimension('customer__region') }} = 'EMEA'"
"""
    with pytest.raises(Exception, match="Dimension"):
        mod.DbtSemanticLayerQueryComponent.resolve_from_yaml(yaml)


def test_example_yaml_resolves_and_builds(mod):
    import pathlib

    import yaml as pyyaml

    text = (pathlib.Path(__file__).resolve().parent.parent / "example.yaml").read_text(encoding="utf-8")
    attrs_yaml = pyyaml.safe_dump(pyyaml.safe_load(text)["attributes"])
    c = mod.DbtSemanticLayerQueryComponent.resolve_from_yaml(attrs_yaml)
    assert c.where[0] == "{{ TimeDimension('metric_time', 'day') }} = '{partition_date}'"
    assert c.build_defs(None).assets


def test_partition_token_survives_yaml_templating(mod):
    yaml = """
asset_name: revenue_monthly
metrics: [revenue]
where: "{% raw %}{{ TimeDimension('metric_time', 'day') }}{% endraw %} = '{partition_date}'"
"""
    c = mod.DbtSemanticLayerQueryComponent.resolve_from_yaml(yaml)
    assert c.where == ["{{ TimeDimension('metric_time', 'day') }} = '{partition_date}'"]
    assert c.query_variables(1, {"partition_date": "2024-03-05"})["where"] == [
        {"sql": "{{ TimeDimension('metric_time', 'day') }} = '2024-03-05'"}
    ]


# -- field handling ----------------------------------------------------------------------------

def test_secrets_are_not_read_at_build_time(mod, monkeypatch):
    monkeypatch.delenv("DBT_CLOUD_SERVICE_TOKEN", raising=False)
    monkeypatch.delenv("DBT_CLOUD_ENVIRONMENT_ID", raising=False)
    defs = build(mod).build_defs(None)
    assert [a.key for a in defs.assets] == [dg.AssetKey("revenue_monthly")]


def test_missing_env_vars_fail_the_run(mod, fake_sl, monkeypatch):
    monkeypatch.delenv("DBT_CLOUD_ENVIRONMENT_ID")
    result = run(mod)
    assert not result.success
    assert "DBT_CLOUD_ENVIRONMENT_ID" in failure_message(result)
    assert fake_sl.calls == []


def test_non_numeric_environment_id_fails(mod, fake_sl, monkeypatch):
    monkeypatch.setenv("DBT_CLOUD_ENVIRONMENT_ID", "prod")
    result = run(mod)
    assert not result.success
    assert "numeric" in failure_message(result)


@pytest.mark.parametrize("host,url", [
    ("semantic-layer.emea.dbt.com", "https://semantic-layer.emea.dbt.com/api/graphql"),
    ("https://semantic-layer.au.dbt.com/", "https://semantic-layer.au.dbt.com/api/graphql"),
    ("http://localhost:8080/api/graphql", "http://localhost:8080/api/graphql"),
])
def test_graphql_url(mod, host, url):
    assert mod.graphql_url(host) == url


def test_group_by_and_order_by_normalization(mod):
    n = mod.normalize_group_by_item
    assert n("customer__region") == {"name": "customer__region"}
    assert n("order__ordered_at__quarter") == {"name": "order__ordered_at", "grain": "QUARTER"}
    assert n({"name": "metric_time", "grain": "week"}) == {"name": "metric_time", "grain": "WEEK"}
    assert n({"name": "metric_time", "grain": "fiscal_quarter"}) == {"name": "metric_time", "grain": "fiscal_quarter"}
    o = mod.normalize_order_by_item
    assert o({"metric": "revenue", "descending": True}, ["revenue"]) == {"metric": {"name": "revenue"}, "descending": True}
    assert o({"group_by": "metric_time", "grain": "month"}, []) == {
        "groupBy": {"name": "metric_time", "grain": "MONTH"}, "descending": False}


def test_invalid_config_rejected(mod):
    with pytest.raises(ValueError, match="at least one metric"):
        build(mod, metrics=[])
    with pytest.raises(ValueError, match="exactly one of 'metric' or 'group_by'"):
        build(mod, order_by=[{"descending": True}])
    with pytest.raises(ValueError, match="unknown keys"):
        build(mod, group_by=[{"name": "metric_time", "granularity": "day"}])


def test_comma_string_metrics_and_single_where(mod):
    c = build(mod, metrics="revenue, order_count", where=REGION_FILTER)
    assert c.metrics == ["revenue", "order_count"]
    assert c.where == [REGION_FILTER]


def test_arrow_result_decoded(mod, fake_sl):
    pa = pytest.importorskip("pyarrow")
    table = pa.table({"REGION": ["EMEA", "AMER"], "REVENUE": [1.5, 2.5]})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    fake_sl.pages = {1: base64.b64encode(sink.getvalue().to_pybytes()).decode()}
    result = run(mod, result_format="arrow", group_by=["customer__region"])
    assert result.success
    assert "arrowResult" in fake_sl.polls()[0]["body"]["query"]
    pd.testing.assert_frame_equal(result.output_for_node("revenue_monthly"), table.to_pandas())


def test_compiled_sql_metadata_can_be_turned_off(mod, fake_sl):
    result = run(mod, include_compiled_sql=False, include_preview_metadata=False)
    assert result.success
    m = meta(result)
    assert "compiled_sql" not in m and "preview" not in m
