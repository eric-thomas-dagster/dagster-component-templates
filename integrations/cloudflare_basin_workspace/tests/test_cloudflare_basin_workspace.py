"""CloudflareBasinWorkspaceComponent against made-up answers in the shapes of Cloudflare's published OpenAPI file. No Cloudflare is called."""
import json

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
ORDERS = "basin-catalog/shop/namespaces/default/tables/orders"
DEEP = "basin-catalog/shop/namespaces/raw%1Fweb/tables/clicks"


def snapshot(i, operation, added=0, total=0):
    return {"snapshot-id": i, "timestamp-ms": i * 1000, "summary": {"operation": operation, "added-records": str(added), "total-records": str(total), "total-data-files": "3"}}


def table(*snapshots):
    return {"metadata": {"current-schema-id": 1, "schemas": [{"schema-id": 0, "fields": []}, {"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "type": "long", "required": False}, {"id": 2, "name": "tags", "type": {"type": "list", "element": "string"}, "required": False}]}], "snapshots": list(snapshots)}}


@pytest.fixture
def basin(cloudflare, monkeypatch):
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)

    def namespaces(kwargs):
        parent = (kwargs.get("params") or {}).get("parent")
        return {"namespaces": {None: [["default"], ["raw"]], "raw": [["raw", "web"]]}.get(parent, [])}

    def orders(kwargs):  # two pages
        if "page_token" in kwargs["params"]:
            return {"identifiers": [{"name": "scratch", "namespace": ["default"]}], "next_page_token": None}
        return {"identifiers": [{"name": "orders", "namespace": ["default"]}], "next_page_token": "more"}

    cloudflare.answers.update({
        ("GET", "pipelines/v1/streams"): [{"id": "s1", "name": "shop-events", "endpoint": "https://s1.ingest.cloudflare.com", "http": {"enabled": True, "authentication": False}, "schema": {"fields": [{"name": "id", "type": "int64", "required": True}]}}],
        ("GET", "pipelines/v1/sinks"): [
            {"id": "k1", "name": "orders_sink", "type": "basin_catalog", "config": {"bucket": "shop", "namespace": "default", "table_name": "orders"}},
            {"id": "k2", "name": "raw_files", "type": "r2", "config": {"bucket": "lake", "path": "raw"}},
        ],
        ("GET", "pipelines/v1/pipelines"): [{"id": "aaaa-1", "name": "clean orders", "status": "running"}],
        ("GET", "pipelines/v1/pipelines/aaaa-1"): {"id": "aaaa-1", "name": "clean orders", "status": "running", "outdated": False, "sql": "INSERT INTO orders_sink SELECT * FROM shop_events",
                                                   "tables": [{"id": "s1", "type": "stream", "name": "shop-events"}, {"id": "k1", "type": "sink", "name": "orders_sink"}, {"id": "k2", "type": "sink", "name": "raw_files"}]},
        ("GET", "basin-catalog"): {"warehouses": [{"bucket": "shop", "name": "acc_shop", "catalog_uri": "https://catalog.example/acc/shop", "status": "active"}, {"bucket": "old", "name": "acc_old", "catalog_uri": "x", "status": "inactive"}]},
        ("GET", "basin-catalog/shop/namespaces"): namespaces,
        ("GET", "basin-catalog/shop/namespaces/default/tables"): orders,
        ("GET", "basin-catalog/shop/namespaces/raw/tables"): {"identifiers": []},
        ("GET", "basin-catalog/shop/namespaces/raw%1Fweb/tables"): {"identifiers": [{"name": "clicks", "namespace": ["raw", "web"]}]},
        ("GET", ORDERS): table(snapshot(1, "append", 5, 5)),
        ("GET", ORDERS.replace("orders", "scratch")): table(),
        ("GET", DEEP): table(),
    })
    return cloudflare


def make(**more):
    return mod.CloudflareBasinWorkspaceComponent(**{"account_id": "acc", "api_token_env_var": "CF_TOKEN", **more})


def defs_of(component, tmp_path):
    path = tmp_path / "state.json"
    component.write_state_to_path(path)
    return component.build_defs_from_state(None, path)


def specs(defs):
    return {s.key.to_user_string(): s for s in defs.resolve_all_asset_specs()}


def deps(spec):
    return {d.asset_key.to_user_string() for d in spec.deps}


def test_the_path_from_stream_to_table(basin, tmp_path):
    got = specs(defs_of(make(exclude_tables=["*.scratch"], assets_by_name={"shop-events": {"deps": ["shop/api"]}, "raw.web.clicks": {"owners": ["team:web"]}}), tmp_path))
    assert deps(got["basin/stream/shop_events"]) == {"shop/api"}
    assert deps(got["basin/pipeline/clean_orders"]) == {"basin/stream/shop_events"}
    assert deps(got["basin/default/orders"]) == {"basin/pipeline/clean_orders"}
    assert deps(got["basin/files/raw_files"]) == {"basin/pipeline/clean_orders"}
    assert got["basin/raw/web/clicks"].owners == ["team:web"]
    assert "basin/default/scratch" not in got
    metadata = got["basin/default/orders"].metadata
    assert metadata["basin/catalog_uri"] == "https://catalog.example/acc/shop" and metadata["basin/warehouse"] == "acc_shop"
    assert [(c.name, c.type) for c in metadata["dagster/column_schema"].columns] == [("id", "long"), ("tags", "list")]


def test_a_bucket_without_a_catalog_is_named(basin, tmp_path):
    with pytest.raises(ValueError, match="old"):
        defs_of(make(buckets=["shop", "old"]), tmp_path)


def test_sensor_records_new_data_but_not_merged_files(basin, tmp_path):
    defs = defs_of(make(include_tables=["default.orders"], table_sensor=True), tmp_path)
    sensor = defs.resolve_sensor_def("basin_new_data")
    first = sensor.evaluate_tick(dg.build_sensor_context())
    assert first.asset_events[0].metadata["dagster/row_count"].value == 5
    assert "basin/rows_added" not in first.asset_events[0].metadata  # the first look can't know what is new
    assert not sensor.evaluate_tick(dg.build_sensor_context(cursor=first.cursor)).asset_events

    basin.answers[("GET", ORDERS)] = table(snapshot(4, "append", 2, 10), snapshot(1, "append", 5, 5), snapshot(3, "append", 3, 8), snapshot(5, "replace", 10, 10))
    second = sensor.evaluate_tick(dg.build_sensor_context(cursor=first.cursor))
    (event,) = second.asset_events
    assert {k: event.metadata[k].value for k in ("dagster/row_count", "basin/rows_added", "basin/new_versions", "basin/snapshot_id")} == {"dagster/row_count": 10, "basin/rows_added": 5, "basin/new_versions": 2, "basin/snapshot_id": "4"}

    basin.answers[("GET", ORDERS)] = table(snapshot(5, "replace", 10, 10), snapshot(6, "replace", 10, 10))
    third = sensor.evaluate_tick(dg.build_sensor_context(cursor=second.cursor))
    assert not third.asset_events and json.loads(third.cursor)[ORDERS] == 6000

    # Ten new versions shown means there may be more, so no sum is given.
    basin.answers[("GET", ORDERS)] = table(*(snapshot(i, "append", 1, i) for i in range(20, 30)))
    fourth = sensor.evaluate_tick(dg.build_sensor_context(cursor=third.cursor))
    assert "basin/rows_added" not in fourth.asset_events[0].metadata and fourth.asset_events[0].metadata["dagster/row_count"].value == 29


def test_sensor_carries_on_when_a_table_is_gone(basin, tmp_path):
    defs = defs_of(make(table_sensor=True), tmp_path)
    basin.answers[("GET", DEEP)] = (404, [{"code": 40401, "message": "no such table"}])
    tick = defs.resolve_sensor_def("basin_new_data").evaluate_tick(dg.build_sensor_context())
    assert [e.asset_key.to_user_string() for e in tick.asset_events] == ["basin/default/orders"]


def run_checks(defs):
    result = dg.Definitions(asset_checks=defs.asset_checks, assets=defs.assets).resolve_implicit_global_asset_job_def().execute_in_process()
    return {(e.asset_key.path[-1], e.check_name): e for e in result.get_asset_check_evaluations()}


def add_checks(basin, dropped=(), runs=(), reason="scheduled"):
    def metrics(kwargs):
        variables = kwargs["json"]["variables"]
        assert variables["account"] == "acc" and variables["start"] < variables["end"]
        return {"data": {"viewer": {"accounts": [{"pipelinesUserErrorsAdaptiveGroups": [{"count": n, "dimensions": {"pipelineId": "aaaa1", "errorFamily": "deserialization", "errorType": kind}} for kind, n in dropped]}]}}}

    basin.answers[("POST", "https://api.cloudflare.com/client/v4/graphql")] = metrics
    basin.answers[("GET", f"{ORDERS}/maintenance-configs")] = {"maintenance_config": {"compaction": {"state": "enabled", "next_eligible_reason": reason}, "snapshot_expiration": {"state": "disabled", "next_eligible_reason": "disabled"}}}
    basin.answers[("GET", f"{ORDERS}/maintenance-runs")] = {"runs": list(runs)}


def test_checks_pass_when_all_is_well(basin, tmp_path):
    add_checks(basin, runs=[{"configuration_type": "compaction", "status": "succeeded", "started_at": "2026-10-02"}, {"configuration_type": "compaction", "status": "failed", "started_at": "2026-10-01"}])
    got = run_checks(defs_of(make(include_tables=["default.orders"]), tmp_path))
    assert set(got) == {("clean_orders", "is_running"), ("clean_orders", "no_events_dropped"), ("orders", "upkeep_is_working")}
    assert all(e.passed for e in got.values())


def test_checks_say_what_is_wrong(basin, tmp_path):
    defs = defs_of(make(include_tables=["default.orders"]), tmp_path)
    add_checks(basin, dropped=[("missing_field", 7), ("type_mismatch", 2)], runs=[{"configuration_type": "compaction", "status": "failed", "started_at": "2026-10-01", "customer_message": "bad token"}], reason="held_after_user_error")
    basin.answers[("GET", "pipelines/v1/pipelines/aaaa-1")] = {"id": "aaaa-1", "name": "clean orders", "status": "failed", "failure_reason": "sink token expired", "outdated": True}
    got = run_checks(defs)
    assert not any(e.passed for e in got.values())
    assert got[("clean_orders", "is_running")].metadata["reason"].value == "sink token expired"
    assert got[("clean_orders", "no_events_dropped")].metadata["dropped"].value == 9
    assert "on hold" in got[("orders", "upkeep_is_working")].metadata["problems"].value and "bad token" in got[("orders", "upkeep_is_working")].metadata["problems"].value


def test_maintenance_waits_for_its_own_runs(basin, tmp_path):
    defs = defs_of(make(include_tables=["default.orders", "raw.*"], maintenance=["compaction"], maintenance_cron="0 3 * * *", check_cron="0 * * * *"), tmp_path)
    asked, looks = [], []

    def queue(kwargs):
        asked.append(kwargs["json"]["request_id"])
        return {"queued": True, "request_id": asked[-1]}

    def runs(kwargs):
        looks.append(1)
        return {"runs": [{"request_id": "someone-elses", "configuration_type": "compaction", "status": "failed"}, {"request_id": asked[0], "configuration_type": "compaction", "status": "running" if len(looks) < 3 else "succeeded", "operation_results": [{"operation": "compaction", "metrics": {}}]}]}

    basin.answers[("POST", f"{ORDERS}/maintenance-configs/compaction/queue")] = queue
    basin.answers[("GET", f"{ORDERS}/maintenance-runs")] = runs
    basin.answers[("POST", f"{DEEP}/maintenance-configs/compaction/queue")] = (409, [{"code": 40903, "message": "already running"}])
    job = defs.resolve_job_def("basin_maintenance")
    assert job.execute_in_process().success and len(looks) == 3
    assert {s.name for s in defs.schedules} == {"basin_maintenance_schedule", "basin_checks_schedule"}
    defs.resolve_job_def("basin_checks")

    basin.answers[("GET", f"{ORDERS}/maintenance-runs")] = lambda kwargs: {"runs": [{"request_id": asked[-1], "configuration_type": "compaction", "status": "failed", "customer_message": "no credential"}]}
    with pytest.raises(dg.Failure) as failure:
        job.execute_in_process()
    assert "no credential" in failure.value.metadata["default.orders compaction"].value


def test_two_buckets_with_the_same_table_need_the_bucket_in_the_key():
    state = {**mod._DEMO, "catalogs": [*mod._DEMO["catalogs"], {"bucket": "b2", "warehouse": "w", "uri": "u"}], "tables": [*mod._DEMO["tables"], {**mod._DEMO["tables"][0], "bucket": "b2"}]}

    def build(tmp, **more):
        tmp.write_text(json.dumps(state), encoding="utf-8")
        return specs(make(**more).build_defs_from_state(None, tmp))

    import pathlib
    import tempfile
    with tempfile.TemporaryDirectory() as folder:
        with pytest.raises(ValueError, match="table_key_template"):
            build(pathlib.Path(folder) / "s.json")
        assert "basin/b2/default/purchases" in build(pathlib.Path(folder) / "s.json", table_key_template="basin/{bucket}/{namespace}/{table}")


def test_a_missing_token_loads_without_assets(monkeypatch, tmp_path):
    monkeypatch.delenv("CF_TOKEN", raising=False)
    assert not specs(defs_of(make(), tmp_path))


def test_demo_mode_runs(tmp_path):
    defs = defs_of(make(demo_mode=True, table_sensor=True, maintenance=["compaction", "snapshot_expiration"], check_cron="0 * * * *"), tmp_path)
    assert all(e.passed for e in run_checks(defs).values())
    assert defs.resolve_job_def("basin_maintenance").execute_in_process().success
