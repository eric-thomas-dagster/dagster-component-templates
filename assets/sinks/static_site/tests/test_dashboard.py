"""site_type dashboard: config validation, the data the page gets (only what tiles can use, typed), and the page itself."""
import json
import re

import pandas as pd
import pytest


def _runs():
    return pd.DataFrame({
        "run_id": ["a", "b", "c", "d"],
        "job": ["etl", "etl", "ml", None],
        "status": ["SUCCESS", "FAILURE", "SUCCESS", "FAILURE"],
        "started_at": pd.to_datetime(["2026-12-01 10:00", "2026-12-02 11:30", "2026-12-02 12:00", None], utc=True),
        "credits": [1.5, 2.0, None, 4.0],
        "ok": [True, False, True, False],
        "notes": ["x" * 500, "", "", ""],
    })


def _dash(mod, tmp_path, **dashboard):
    dashboard.setdefault("tiles", [{"title": "Runs per day", "kind": "bar", "x": "started_at", "group": "status"}])
    return mod.StaticSiteComponent(asset_name="ops", site_type="dashboard", upstream_asset_key="runs", output_dir=str(tmp_path / "site"),
                                   dashboard=dashboard)


def _page(tmp_path):
    html = (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    grab = lambda i: json.loads(re.search(rf'id="{i}">(.*?)</script>', html, re.S).group(1))  # noqa: E731
    return html, grab("dashcfg"), grab("dashdata")


def test_page_gets_typed_rows_for_the_tiles(mod, tmp_path):
    _dash(mod, tmp_path, time_column="started_at", default_range="30d", filters=[{"column": "job"}],
          tiles=[{"title": "Runs", "kind": "number", "trend": True},
                 {"title": "Credits by job", "kind": "pie", "x": "job", "value": "credits"},
                 {"title": "Failures", "kind": "table", "where": {"status": "FAILURE"}, "columns": ["run_id", "job"]}]).write(_runs())
    html, cfg, data = _page(tmp_path)
    assert "dashcfg" in html and "function rowsFor" in html and "dgrid" in html
    assert cfg["time_column"] == "started_at" and cfg["default_range"] == "30d" and "max_rows" not in cfg
    assert cfg["tiles"][2]["where"] == {"status": "FAILURE"}
    types = data["types"]
    assert types["started_at"] == "time" and types["credits"] == "number" and types["job"] == "text" and types["ok"] == "text"
    assert "notes" not in data["columns"]  # long free text isn't sent
    rows = [dict(zip(data["columns"], r)) for r in data["rows"]]
    assert rows[0]["started_at"] == "2026-12-01T10:00:00Z" and rows[3]["started_at"] is None
    assert rows[2]["credits"] is None and rows[3]["job"] is None and rows[1]["ok"] == "false"


def test_iso_strings_count_as_time(mod, tmp_path):
    df = pd.DataFrame({"day": ["2026-12-01", "2026-12-02"], "n": [3, 4]})
    _dash(mod, tmp_path, time_column="day", tiles=[{"title": "n", "kind": "line", "x": "day", "value": "n"}]).write(df)
    assert _page(tmp_path)[2]["types"] == {"day": "time", "n": "number"}


def test_clear_errors(mod, tmp_path):
    with pytest.raises(ValueError, match="not in the upstream rows"):
        _dash(mod, tmp_path, tiles=[{"title": "x", "kind": "bar", "x": "nope"}]).write(_runs())
    with pytest.raises(ValueError, match="max_rows"):
        _dash(mod, tmp_path, max_rows=2).write(_runs())
    with pytest.raises(ValueError, match="isn't a date/time column"):
        _dash(mod, tmp_path, time_column="job").write(_runs())
    with pytest.raises(ValueError, match="default_range"):
        _dash(mod, tmp_path, default_range="last month")
    with pytest.raises(ValueError, match="lat and lon"):
        _dash(mod, tmp_path, tiles=[{"title": "m", "kind": "map"}])
    with pytest.raises(ValueError, match="upstream_asset_key"):
        mod.StaticSiteComponent(asset_name="ops", site_type="dashboard", output_dir=str(tmp_path), dashboard={"tiles": [{"title": "t"}]})


def test_materializes_in_dagster(mod, tmp_path):
    import dagster as dg

    @dg.asset(name="runs")
    def runs():
        return _runs()

    comp = _dash(mod, tmp_path)
    defs = comp.build_defs(None)
    res = dg.materialize([runs, *defs.assets], resources={})
    assert res.success and (tmp_path / "site" / "index.html").exists()


def test_component_schema_resolves_like_dg(mod):
    """`dg check defs` builds the component's YAML model through the components resolver, which rejects some pydantic
    field options (e.g. Field(ge=..)) that plain construction accepts. Building it here catches that before a deploy."""
    mod.StaticSiteComponent.model()
