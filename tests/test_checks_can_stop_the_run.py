"""`blocking: true` on a check component stops the run, the way a failed Airflow check task does."""
import importlib.util
import sqlite3
from pathlib import Path

import dagster as dg
import pytest

ROOT = Path(__file__).resolve().parent.parent
TOKENS = {"api_token_env_var": "TOKEN"}
CHECKS = {
    "acceldata_check": {"api_url_env_var": "URL", "rule_id": "r", **TOKENS},
    "monte_carlo_check": {"mcd_id_env_var": "ID", "mcd_token_env_var": "TOKEN", "rule_uuid": "r"},
    "sifflet_check": {"sifflet_tenant_env_var": "TENANT", "monitor_id": "m", **TOKENS},
    "precisely_dis_dq_check": {"dataset_id": "d", "rule_ids": ["a", "b"], "client_id_env_var": "ID", "client_secret_env_var": "SECRET"},
    "mlflow_model_version_check": {"check_name": "c", "tracking_uri_env_var": "URL", "model_name": "m"},
    "odata_check": {"service_url": "https://example.com", "entity_set": "Orders"},
    "great_expectations_check": {"ge_context_root_dir": "/nowhere", "datasource_name": "d", "data_asset_name": "a", "expectation_suite_name": "s"},
    "sql_check": {"sql": "SELECT 1", "connection_string_env_var": "URL"},
}


def _component(name):
    spec = importlib.util.spec_from_file_location(f"blocking_{name}", ROOT / "asset_checks" / name / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return next(v for v in vars(module).values() if isinstance(v, type) and issubclass(v, dg.Component) and v.__module__ == module.__name__)


@pytest.mark.parametrize("name", sorted(CHECKS))
def test_blocking_reaches_every_check(name):
    component = _component(name)
    for blocking in (False, True):
        made = component(asset_key="orders", blocking=blocking, **CHECKS[name]).build_defs(None).asset_checks
        assert made and all(spec.blocking is blocking for check in made for spec in check.check_specs)
    made = component(asset_key="orders", **CHECKS[name]).build_defs(None).asset_checks
    assert not any(spec.blocking for check in made for spec in check.check_specs)


@pytest.mark.parametrize("blocking", [False, True])
def test_a_failed_blocking_sql_check_stops_what_comes_after(blocking, tmp_path, monkeypatch):
    sqlite3.connect(tmp_path / "shop.db").close()
    monkeypatch.setenv("SHOP_DB", f"sqlite:///{(tmp_path / 'shop.db').as_posix()}")
    ran = []

    @dg.asset
    def orders():
        pass

    @dg.asset(deps=[orders])
    def report():
        ran.append("report")

    checks = _component("sql_check")(asset_key="orders", sql="SELECT 0", connection_string_env_var="SHOP_DB", blocking=blocking).build_defs(None).asset_checks
    result = dg.materialize([orders, report, *checks], raise_on_error=False)
    assert result.success is not blocking
    assert ran == ([] if blocking else ["report"])
