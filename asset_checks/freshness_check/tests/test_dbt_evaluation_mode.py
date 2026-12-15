"""evaluation: dbt -- the check runs `dbt source freshness` on a real dbt-duckdb project and reads
sources.json (dbt applies loaded_at_field, the filter and warn/error thresholds itself).
Skipped without dbt-core + dbt-duckdb."""
import datetime as dt
import pathlib
import shutil
import sys
import textwrap

import dagster as dg
import pytest

pytest.importorskip("dbt.adapters.duckdb")
duckdb = pytest.importorskip("duckdb")

from .conftest import load_component_module

mod = load_component_module()
FreshnessCheckComponent = mod.FreshnessCheckComponent

SOURCES_YML = """
version: 2
sources:
  - name: raw
    schema: main
    tables:
      - name: orders
        loaded_at_field: updated_at
        freshness:
          warn_after: {count: 2, period: hour}
          error_after: {count: 1, period: day}
          filter: "status = 'success'"
"""


def _project(root: pathlib.Path, ages_hours):
    (root / "models").mkdir(parents=True)
    db = (root / "wh.duckdb").as_posix()
    (root / "dbt_project.yml").write_text("name: shop\nversion: '1.0'\nprofile: shop\nconfig-version: 2\n",
                                          encoding="utf-8")
    (root / "profiles.yml").write_text(textwrap.dedent(f"""
        shop:
          target: dev
          outputs:
            dev: {{type: duckdb, path: '{db}'}}
    """), encoding="utf-8")
    (root / "models" / "sources.yml").write_text(SOURCES_YML, encoding="utf-8")
    con = duckdb.connect(db)
    con.execute("CREATE TABLE orders (id INTEGER, updated_at TIMESTAMP, status VARCHAR)")
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    for i, (hours, status) in enumerate(ages_hours):
        con.execute("INSERT INTO orders VALUES (?, ?, ?)", [i, now - dt.timedelta(hours=hours), status])
    con.close()
    return root


def _run(tmp_path, ages_hours):
    root = _project(tmp_path / "p", ages_hours)
    dbt = shutil.which("dbt") or str(pathlib.Path(sys.executable).parent / "dbt")
    comp = FreshnessCheckComponent(asset_key="raw/orders", evaluation="dbt", dbt_source="raw.orders",
                                   dbt_project_dir=str(root), dbt_profiles_dir=str(root), dbt_executable=dbt)

    @dg.asset(key=dg.AssetKey(["raw", "orders"]))
    def orders():
        return None

    defs = dg.Definitions.merge(dg.Definitions(assets=[orders]), comp.build_defs(None))
    job = dg.define_asset_job("j", selection=dg.AssetSelection.checks_for_assets(orders))
    defs = dg.Definitions.merge(defs, dg.Definitions(jobs=[job]))
    result = defs.resolve_job_def("j").execute_in_process()
    (ev,) = result.get_asset_check_evaluations()
    return ev


def test_fresh_rows_pass(tmp_path):
    ev = _run(tmp_path, [(0.5, "success")])
    assert ev.passed, ev.metadata
    assert ev.metadata["dbt_status"].value == "pass"
    assert ev.metadata["max_lag_minutes"].value == 1440


def test_warn_after_is_a_warn_and_the_filter_applies(tmp_path):
    # the newest row is 'failed' and filtered out by dbt; the newest 'success' row is 3h old
    ev = _run(tmp_path, [(0.1, "failed"), (3, "success")])
    assert not ev.passed
    assert ev.severity == dg.AssetCheckSeverity.WARN
    assert ev.metadata["dbt_status"].value == "warn"


def test_error_after_fails_with_error(tmp_path):
    ev = _run(tmp_path, [(30, "success")])
    assert not ev.passed
    assert ev.severity == dg.AssetCheckSeverity.ERROR
    assert ev.metadata["dbt_status"].value == "error"


def test_validation():
    with pytest.raises(Exception, match="dbt_project_dir"):
        FreshnessCheckComponent(asset_key="a", evaluation="dbt", dbt_source="raw.orders")
    with pytest.raises(Exception, match="resource_key"):
        FreshnessCheckComponent(asset_key="a", table_name="t", timestamp_column="c", max_lag_minutes=1)
