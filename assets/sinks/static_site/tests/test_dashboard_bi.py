"""site_type dashboard, BI features: period over period, text tiles, conditional formatting, top N + Other."""
import json
import re

import pandas as pd
import pytest


def _rows():
    return pd.DataFrame({
        "day": pd.date_range("2026-10-01", periods=60, freq="D", tz="UTC"),
        "product": [f"P{i % 9}" for i in range(60)],
        "revenue": [float(i) for i in range(60)],
        "status": ["ok", "refunded"] * 30,
    })


def _build(mod, tmp_path, tiles, **dash):
    dash.setdefault("time_column", "day")
    comp = mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="rows", output_dir=str(tmp_path / "s"),
                                   dashboard={"tiles": tiles, **dash})
    comp.write(_rows())
    html = (tmp_path / "s" / "index.html").read_text(encoding="utf-8")
    return html, json.loads(re.search(r'id="dashcfg">(.*?)</script>', html, re.S).group(1))


def test_existing_tiles_get_no_new_settings(mod, tmp_path):
    _, cfg = _build(mod, tmp_path, [{"title": "Revenue", "kind": "number", "value": "revenue"}, {"title": "By product", "kind": "bar", "x": "product"}])
    for t in cfg["tiles"]:
        assert not {"compare", "compare_window", "good", "format_rules", "top_n", "text"} & set(t)


def test_bi_settings_reach_the_page(mod, tmp_path):
    tiles = [{"title": "Notes", "kind": "text", "text": "## Hi\n- **bold**"},
             {"title": "Revenue", "kind": "number", "value": "revenue", "compare": "previous_period", "good": "down", "compare_window": "month",
              "format_rules": [{"op": ">", "value": 100, "color": "bad", "background": "#fde2e1"}]},
             {"title": "Per day", "kind": "line", "x": "day", "value": "revenue", "compare": "1y"},
             {"title": "Top products", "kind": "bar", "x": "product", "top_n": 3},
             {"title": "Rows", "kind": "table", "format_rules": [{"column": "status", "op": "=", "value": "refunded", "color": "warn"}]}]
    html, cfg = _build(mod, tmp_path, tiles)
    t = cfg["tiles"]
    assert t[0]["text"].startswith("## Hi") and t[1]["compare"] == "previous_period" and t[1]["good"] == "down"
    assert t[1]["format_rules"][0] == {"op": ">", "value": 100.0, "color": "bad", "background": "#fde2e1"}
    assert t[2]["compare"] == "1y" and t[3]["top_n"] == 3 and t[4]["format_rules"][0]["value"] == "refunded"
    for fn in ("function compareOf", "function changeOf", "function ruleFor", "function otherLabel", "function mdHtml"):
        assert fn in html


@pytest.mark.parametrize("tile, dash, msg", [
    ({"kind": "text"}, {}, "needs text"),
    ({"kind": "pie", "x": "product", "compare": "1y"}, {}, "number, line, bar and area"),
    ({"kind": "number", "compare": "lastweek"}, {}, "previous_period or an offset"),
    ({"kind": "number", "compare": "7d"}, {"time_column": None}, "needs dashboard.time_column"),
    ({"kind": "bar", "x": "product", "compare": "7d"}, {}, "needs x: day"),
    ({"kind": "bar", "x": "product", "top_n": 0}, {}, "top_n is 1-100"),
    ({"kind": "number", "format_rules": [{"op": ">", "value": 1, "color": "red; background:url(x)"}]}, {}, "good, bad, warn"),
    ({"kind": "number", "format_rules": [{"op": "between", "value": 1}]}, {}, "needs value2"),
    ({"kind": "number", "format_rules": [{"op": ">", "value": "abc"}]}, {}, "numeric value"),
])
def test_bi_settings_are_checked(mod, tmp_path, tile, dash, msg):
    dash = {"time_column": "day", **dash}
    with pytest.raises(ValueError, match=msg):
        mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="rows", output_dir=str(tmp_path / "s"),
                                dashboard={"tiles": [{"title": "t", **tile}], **{k: v for k, v in dash.items() if v is not None}})


def test_format_rule_columns_are_sent(mod, tmp_path):
    comp = mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="rows", output_dir=str(tmp_path / "s"),
                                   dashboard={"tiles": [{"title": "t", "kind": "table", "columns": ["day"],
                                                         "format_rules": [{"column": "status", "op": "=", "value": "ok", "color": "good"}]}]})
    assert "status" in comp._dashboard_columns()


def test_drill_and_cascading_filters_reach_the_page(mod, tmp_path):
    html, cfg = _build(mod, tmp_path, [{"title": "By product", "kind": "bar", "x": "product"}], drill=True,
                       filters=[{"column": "status"}, {"column": "product", "depends_on": ["status", "day"]}])
    assert cfg["drill"] is True and cfg["filters"][1]["depends_on"] == ["status", "day"] and "depends_on" not in cfg["filters"][0]
    for fn in ("function drillMenu", "function showRows", "function drillBy", "function cascadeValues", "var CLICK = "):
        assert fn in html


def test_drill_is_off_unless_asked(mod, tmp_path):
    _, cfg = _build(mod, tmp_path, [{"title": "By product", "kind": "bar", "x": "product"}], filters=[{"column": "status"}])
    assert "drill" not in cfg and "depends_on" not in cfg["filters"][0]


@pytest.mark.parametrize("filters", [
    [{"column": "product", "depends_on": ["product"]}],
    [{"column": "product", "depends_on": ["status"]}],
])
def test_depends_on_names_other_filters(mod, tmp_path, filters):
    with pytest.raises(ValueError, match="depends_on"):
        mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="rows", output_dir=str(tmp_path / "s"),
                                dashboard={"time_column": "day", "filters": filters, "tiles": [{"title": "t", "kind": "number"}]})


def test_editable_page_gets_the_tile_schema(mod, tmp_path):
    html, cfg = _build(mod, tmp_path, [{"title": "By product", "kind": "bar", "x": "product"}], editable=True)
    assert cfg["editable"] is True and "compare" in cfg["tile_keys"] and "text" in cfg["tile_kinds"] and cfg["tile_defaults"]["width"] == 2
    for fn in ("function setEditing", "function commitLayout", "function tilesYaml", "function cleanTile", 'p.set("L"'):
        assert fn in html
    _, plain = _build(mod, tmp_path, [{"title": "By product", "kind": "bar", "x": "product"}])
    assert "editable" not in plain and "tile_keys" not in plain


@pytest.mark.skipif(not __import__("shutil").which("node"), reason="needs node")
def test_export_yaml_round_trips(mod, tmp_path):
    """Export YAML (the page's tilesYaml) reads back as the same tiles, and the component accepts them."""
    import subprocess
    import yaml
    js = mod.DASHBOARD_JS
    code = js[js.index("  function yScalar"):js.index("  function exportYaml")]
    tiles = [{"title": "Revenue: total", "kind": "number", "value": "revenue", "compare": "1y", "width": 1,
              "format_rules": [{"op": ">", "value": 0.5, "color": "bad"}]},
             {"title": "yes", "kind": "bar", "x": "product", "top_n": 3, "where": {"status": ["ok", "no"]}, "bucket": "day"},
             {"title": "Notes", "kind": "text", "text": "## Hi\n- one: two\n- **three** #4"}]
    script = tmp_path / "y.js"
    script.write_text("var C = {tile_defaults: {bucket: 'day', width: 2, kind: 'bar'}};\n" + code +
                      f"\nprocess.stdout.write(tilesYaml({json.dumps(tiles)}));\n", encoding="utf-8")
    out = subprocess.run(["node", str(script)], capture_output=True, text=True, timeout=60, check=True).stdout
    back = yaml.safe_load(out)["tiles"]
    tiles[1].pop("bucket")  # equal to its default, so left out
    assert back == tiles
    mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="rows", output_dir=str(tmp_path / "s"),
                            dashboard={"time_column": "day", "tiles": back})
