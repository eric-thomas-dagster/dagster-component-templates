"""dbt_source + dbt_manifest_path: table, loaded_at_field, filter and warn/error thresholds read from a
dbt manifest, then the real check runs against a real DuckDB table."""
import datetime as dt
import json

import dagster as dg
import pytest
from dagster_duckdb import DuckDBResource

from .conftest import load_component_module

mod = load_component_module()
FreshnessCheckComponent = mod.FreshnessCheckComponent


def _manifest(tmp_path, *, nested=False, **source):
    node = {"unique_id": "source.shop.raw.orders", "source_name": "raw", "name": "orders",
            "relation_name": "orders", "loaded_at_field": "updated_at",
            "freshness": {"warn_after": {"count": 2, "period": "hour"},
                          "error_after": {"count": 1, "period": "day"}, "filter": "status = 'success'"}}
    node.update(source)
    if nested:  # dbt 1.10+: under config
        node["config"] = {"loaded_at_field": node.pop("loaded_at_field"), "freshness": node.pop("freshness")}
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps({"sources": {node["unique_id"]: node, "source.shop.raw.other": {
        "unique_id": "source.shop.raw.other", "source_name": "raw", "name": "other"}}}), encoding="utf-8")
    return str(path)


def _duckdb(tmp_path, rows):
    resource = DuckDBResource(database=str(tmp_path / "wh.duckdb"))
    with resource.get_connection() as conn:
        conn.execute("CREATE TABLE orders (id INTEGER, updated_at TIMESTAMP, status VARCHAR)")
        for r in rows:
            conn.execute("INSERT INTO orders VALUES (?, ?, ?)", list(r))
    return resource


def _run(comp, resource):
    @dg.asset(key=dg.AssetKey.from_user_string(comp.asset_key))
    def upstream():
        return 1

    result = dg.materialize([upstream, *comp.build_defs(None).asset_checks], resources={"duckdb": resource},
                            raise_on_error=False)
    (ev,) = result.get_asset_check_evaluations()
    return ev


def _ago(hours):
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None) - dt.timedelta(hours=hours)


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("hours,passed,severity", [(1, True, None), (5, False, "WARN"), (30, False, "ERROR")])
def test_thresholds_and_filter_from_manifest(tmp_path, nested, hours, passed, severity):
    # the 'failed' row is newer but filtered out by the source's freshness filter
    resource = _duckdb(tmp_path, [(1, _ago(hours), "success"), (2, _ago(0), "failed")])
    comp = FreshnessCheckComponent(asset_key="raw/orders", resource_key="duckdb", dbt_source="raw.orders",
                                   dbt_manifest_path=_manifest(tmp_path, nested=nested))
    ev = _run(comp, resource)
    assert ev.passed is passed
    if severity:
        assert ev.severity == dg.AssetCheckSeverity[severity]
    assert ev.metadata["warn_lag_minutes"].value == 120 and ev.metadata["max_lag_minutes"].value == 1440
    assert ev.metadata["dbt_source"].value == "source.shop.raw.orders"


def test_yaml_fields_win_over_manifest(tmp_path):
    resource = _duckdb(tmp_path, [(1, _ago(5), "success")])
    comp = FreshnessCheckComponent(asset_key="raw/orders", resource_key="duckdb", dbt_source="raw.orders",
                                   dbt_manifest_path=_manifest(tmp_path), max_lag_minutes=600)
    ev = _run(comp, resource)
    assert ev.passed and "warn_lag_minutes" not in ev.metadata


def test_loaded_at_query_is_used_when_there_is_no_loaded_at_field(tmp_path):
    resource = _duckdb(tmp_path, [(1, _ago(30), "success")])
    path = _manifest(tmp_path, loaded_at_field=None, loaded_at_query="select max(updated_at) from orders")
    comp = FreshnessCheckComponent(asset_key="raw/orders", resource_key="duckdb", dbt_source="raw.orders",
                                   dbt_manifest_path=path)
    ev = _run(comp, resource)
    assert not ev.passed and ev.severity == dg.AssetCheckSeverity.ERROR


def test_errors_at_load(tmp_path):
    with pytest.raises(ValueError, match="together"):
        FreshnessCheckComponent(asset_key="a", resource_key="r", dbt_source="raw.orders")
    with pytest.raises(ValueError, match="missing"):
        FreshnessCheckComponent(asset_key="a", resource_key="r", max_lag_minutes=5)
    with pytest.raises(ValueError, match="not found"):
        FreshnessCheckComponent(asset_key="a", resource_key="r", dbt_source="raw.nope",
                                dbt_manifest_path=_manifest(tmp_path)).build_defs(None)
    with pytest.raises(ValueError, match="no warn_after"):
        FreshnessCheckComponent(asset_key="a", resource_key="r", dbt_source="raw.orders",
                                dbt_manifest_path=_manifest(tmp_path, freshness={})).build_defs(None)
    with pytest.raises(ValueError, match="Jinja"):
        FreshnessCheckComponent(asset_key="a", resource_key="r", dbt_source="raw.orders", dbt_manifest_path=_manifest(
            tmp_path, loaded_at_field=None, loaded_at_query="select max(x) from {{ this }}")).build_defs(None)


def test_warn_lag_minutes_without_dbt(tmp_path):
    resource = _duckdb(tmp_path, [(1, _ago(2), "success")])
    comp = FreshnessCheckComponent(asset_key="raw/orders", resource_key="duckdb", table_name="orders",
                                   timestamp_column="updated_at", warn_lag_minutes=60, max_lag_minutes=600)
    ev = _run(comp, resource)
    assert not ev.passed and ev.severity == dg.AssetCheckSeverity.WARN
