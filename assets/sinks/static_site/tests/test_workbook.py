"""site_type workbook: data.parquet beside the page, config checks, and the page itself."""
import json
import re
import shutil
import subprocess

import pandas as pd
import pytest

pytest.importorskip("pyarrow")


def _runs(n=4):
    return pd.DataFrame({
        "runId": [f"r{i}" for i in range(n)],
        "jobName": (["etl", "ml"] * n)[:n],
        "status": (["SUCCESS", "FAILURE"] * n)[:n],
        "started_at": pd.date_range("2026-12-01", periods=n, freq="h", tz="US/Eastern"),
        "duration_seconds": [float(i) for i in range(n)],
        "tags": [[{"key": "a", "value": str(i)}] for i in range(n)],
        "secret": ["x"] * n,
    })


def _wb(mod, tmp_path, **workbook):
    return mod.StaticSiteComponent(asset_name="wb", site_type="workbook", upstream_asset_key="runs", output_dir=str(tmp_path / "site"),
                                   workbook=workbook or None)


def _cfg(tmp_path):
    html = (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    return html, json.loads(re.search(r'id="wbcfg">(.*?)</script>', html, re.S).group(1))


def test_writes_parquet_and_page(mod, tmp_path):
    out = _wb(mod, tmp_path, exclude=["secret"], labels={"jobName": "Job"}, group_by=["jobName", "started_at:month"],
              formulas=[{"name": "failed", "formula": 'If([status] = "FAILURE", 1, 0)'}], summarize={"failed": "sum"},
              chart={"x": "started_at", "group": "status"}, links={"runId": "https://x.dagster.cloud/prod/runs/{runId}"}).write(_runs())
    assert set(out["files"]) >= {"index.html", "data.json", "data.parquet"}
    df = pd.read_parquet(tmp_path / "site" / "data.parquet")
    assert "secret" not in df.columns and len(df) == 4
    assert df["started_at"].dt.tz is None and df["started_at"].iloc[0] == pd.Timestamp("2026-12-01 05:00")  # naive UTC
    assert json.loads(df["tags"].iloc[1]) == [{"key": "a", "value": "1"}]  # lists become JSON text
    html, cfg = _cfg(tmp_path)
    assert cfg["rows"] == 4 and cfg["group_by"] == ["jobName", "started_at:month"] and "max_rows" not in cfg and "exclude" not in cfg
    assert "duckdb-wasm" in html and "function compile" in html and "FN_DOC" in html
    data = json.loads((tmp_path / "site" / "data.json").read_text())
    assert data["workbook"]["rows"] == 4 and data["workbook"]["data"] == "data.parquet"


@pytest.mark.parametrize("workbook, msg", [
    ({"formulas": [{"name": "x", "formula": "[nope] + 1"}]}, "nope"),
    ({"formulas": [{"name": "status", "formula": "1"}]}, "already exist"),
    ({"formulas": [{"name": "a", "formula": "1"}, {"name": "a", "formula": "2"}]}, "unique"),
    ({"group_by": ["team"]}, "team"),
    ({"chart": {"x": "missing"}}, "missing"),
    ({"links": {"runId": "javascript:alert(1)"}}, "http"),
    ({"links": {"runId": "https://x/{nope}"}}, "nope"),
    ({"links": {"runId": "{nope}"}}, "nope"),
    ({"max_rows": 3}, "max_rows"),
])
def test_rejects_bad_config(mod, tmp_path, workbook, msg):
    with pytest.raises(ValueError, match=msg):
        _wb(mod, tmp_path, **workbook).write(_runs())


def test_link_to_a_column_of_urls(mod, tmp_path):
    """links: {title: '{url}'} links each cell to that row's URL as it is (not URL-encoded into a template)."""
    _wb(mod, tmp_path, links={"jobName": "{runId}"}).write(_runs())
    html, cfg = _cfg(tmp_path)
    assert cfg["links"] == {"jobName": "{runId}"} and "the column already holds the link" in html


def test_formula_may_use_another_formula(mod, tmp_path):
    _wb(mod, tmp_path, formulas=[{"name": "mins", "formula": "[duration_seconds] / 60"}, {"name": "long", "formula": "If([mins] > 1, 1, 0)"}]).write(_runs())


def test_needs_upstream(mod, tmp_path):
    with pytest.raises(ValueError, match="upstream_asset_key"):
        mod.StaticSiteComponent(asset_name="wb", site_type="workbook", output_dir=str(tmp_path))


def test_page_script_parses(mod, tmp_path):
    node = shutil.which("node")
    if not node:
        pytest.skip("node not installed")
    js = tmp_path / "workbook.js"
    js.write_text(mod.WORKBOOK_JS, encoding="utf-8")
    r = subprocess.run([node, "--check", str(js)], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
